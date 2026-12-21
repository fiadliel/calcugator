//! Optional client-local bookkeeping for background settlement delivery.
use crate::Telemetry;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// Background reports on one Redis client. Excludes active leases and direct store calls.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct SettlementStats {
    /// Reports queued or waiting for a terminal reply, including retries.
    pub pending: usize,
    /// Elapsed time since the oldest pending report was queued.
    pub oldest_pending: Option<Duration>,
    /// Reports with a terminal reply, including expired and replayed receipts.
    pub confirmed: u64,
    /// Reports that ended without confirmation, including cancelled tasks.
    pub unconfirmed: u64,
}

#[derive(Default)]
struct State {
    // Separate reports may receive identical timestamps.
    starts: BTreeMap<Instant, usize>,
    totals: SettlementStats,
}

pub(super) struct Tracker {
    events: Telemetry,
    state: Mutex<State>,
}

impl Tracker {
    pub(super) fn new(events: &Telemetry) -> Option<Arc<Self>> {
        events.enabled().then(|| {
            Arc::new(Self {
                events: events.clone(),
                state: Mutex::default(),
            })
        })
    }

    pub(super) fn snapshot(&self) -> SettlementStats {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        SettlementStats {
            oldest_pending: state.starts.first_key_value().map(|(at, _)| at.elapsed()),
            ..state.totals
        }
    }

    pub(super) fn enqueue(self: Arc<Self>, queued: Instant) -> Delivery {
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *state.starts.entry(queued).or_default() += 1;
            state.totals.pending += 1;
        }
        Delivery {
            tracker: self,
            queued,
            confirmed: false,
        }
    }
}

pub(super) struct Delivery {
    tracker: Arc<Tracker>,
    queued: Instant,
    pub(super) confirmed: bool,
}

impl Drop for Delivery {
    fn drop(&mut self) {
        let mut state = self
            .tracker
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = state.starts.get_mut(&self.queued) {
            *count -= 1;
            if *count == 0 {
                state.starts.remove(&self.queued);
            }
        }
        state.totals.pending -= 1;
        if self.confirmed {
            state.totals.confirmed += 1;
        } else {
            state.totals.unconfirmed += 1;
        }
        drop(state);
        self.tracker.events.delivery(self.queued, self.confirmed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_and_equal_timestamps_survive_event_loss() {
        assert!(Tracker::new(&Telemetry::default()).is_none());
        let (events, rx) = Telemetry::channel(1.try_into().unwrap());
        let tracker = Tracker::new(&events).unwrap();
        let now = Instant::now();
        let earlier = now.checked_sub(Duration::from_secs(1)).unwrap();
        let first = tracker.clone().enqueue(earlier);
        let mut second = tracker.clone().enqueue(earlier);
        let last = tracker.clone().enqueue(now);
        drop(first);
        assert_eq!(tracker.snapshot().pending, 2);
        assert!(tracker.snapshot().oldest_pending.unwrap() >= Duration::from_secs(1));
        second.confirmed = true;
        drop(second);
        assert_eq!(tracker.snapshot().pending, 1);
        drop(last);
        let stats = tracker.snapshot();
        assert_eq!(stats.pending, 0);
        assert_eq!(stats.oldest_pending, None);
        assert_eq!((stats.confirmed, stats.unconfirmed), (1, 2));
        let event = rx.try_recv().unwrap();
        assert_eq!(event.name, "settlement_unconfirmed");
        assert!(event.elapsed.unwrap() >= Duration::from_secs(1));
        assert_eq!(events.dropped(), 2);
    }
}
