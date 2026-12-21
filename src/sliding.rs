//! Sparse sliding counters indexed by the moment each debit stops counting.
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    time::Duration,
};

const SECOND: u128 = 1_000_000_000;

/// Storage and precision for a sliding window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Precision {
    /// Keep a counter for each distinct admission timestamp.
    Exact,
    /// Round expiry up to the end of a time slice. At most `slices + 1`
    /// counters overlap, including the partially elapsed oldest slice.
    Rotating {
        /// Number of slices per period. Slice width rounds up to whole nanoseconds.
        slices: NonZeroU32,
    },
}

impl Precision {
    // u128 leaves room for an expiry beyond Duration::MAX.
    pub(super) fn expiry(self, start: Duration, period: NonZeroU32) -> u128 {
        let span = u128::from(period.get()) * SECOND;
        let at = start.as_nanos();
        match self {
            Self::Exact => at + span,
            Self::Rotating { slices } => {
                let width = span.div_ceil(u128::from(slices.get()));
                at.div_ceil(width) * width + span
            }
        }
    }
}

#[derive(Default)]
struct Counter {
    total: u64,
    held: u64,
}

#[derive(Default)]
struct History {
    total: u64,
    held: u64,
    counters: BTreeMap<u128, Counter>,
}

pub(super) struct Windows<K> {
    histories: BTreeMap<K, History>,
    due: BTreeSet<(u128, K)>,
}

impl<K: Ord + Clone> Windows<K> {
    pub(super) fn new() -> Self {
        Self {
            histories: BTreeMap::new(),
            due: BTreeSet::new(),
        }
    }

    pub(super) fn prune(&mut self, now: Duration, limit: usize) {
        for _ in 0..limit {
            if self.due.first().is_none_or(|(at, _)| *at > now.as_nanos()) {
                break;
            }
            if let Some((at, key)) = self.due.pop_first()
                && let Some(history) = self.histories.get_mut(&key)
                && let Some(counter) = history.counters.remove(&at)
            {
                history.total -= counter.total;
                history.held -= counter.held;
                if history.total == 0 {
                    self.histories.remove(&key);
                }
            }
        }
    }

    // Drain the accessed key even if global cleanup is behind.
    pub(super) fn used(&mut self, key: &K, now: Duration) -> u64 {
        let Some(history) = self.histories.get_mut(key) else {
            return 0;
        };
        while let Some((&at, counter)) = history.counters.first_key_value() {
            if at > now.as_nanos() {
                break;
            }
            history.total -= counter.total;
            history.held -= counter.held;
            history.counters.pop_first();
            self.due.remove(&(at, key.clone()));
        }
        let total = history.total;
        if total == 0 {
            self.histories.remove(key);
        }
        total
    }

    // Call after used() removes expired counters.
    pub(super) fn held(&self, key: &K) -> u64 {
        self.histories.get(key).map_or(0, |h| h.held)
    }

    pub(super) fn next_expiry(&self, key: &K) -> Option<u128> {
        self.histories
            .get(key)?
            .counters
            .first_key_value()
            .map(|(&at, _)| at)
    }

    // Called after used() and only for a shortage within capacity.
    pub(super) fn delay(&self, key: &K, now: Duration, mut missing: u64) -> Option<u64> {
        for (&at, counter) in &self.histories.get(key)?.counters {
            let units = counter.total;
            if units >= missing {
                return u64::try_from((at - now.as_nanos()).div_ceil(SECOND)).ok();
            }
            missing -= units;
        }
        None
    }

    pub(super) fn debit(&mut self, key: &K, at: u128, units: u64) {
        let history = self.histories.entry(key.clone()).or_default();
        let counter = history.counters.entry(at).or_default();
        if counter.total == 0 {
            self.due.insert((at, key.clone()));
        }
        counter.total += units;
        counter.held += units;
        history.held += units;
        history.total += units;
    }

    pub(super) fn can_release(&self, key: &K, at: u128, units: u64) -> bool {
        self.histories
            .get(key)
            .and_then(|h| h.counters.get(&at))
            .is_some_and(|counter| counter.held >= units)
    }

    // The ledger preflights every payer under the same lock.
    pub(super) fn release(&mut self, key: &K, at: u128, maximum: u64, used: u64) {
        if let Some(history) = self.histories.get_mut(key)
            && let Some(counter) = history.counters.get_mut(&at)
        {
            counter.held -= maximum;
            history.held -= maximum;
            counter.total = counter.total - maximum + used;
            history.total = history.total - maximum + used;
            if counter.total == 0 {
                history.counters.remove(&at);
                self.due.remove(&(at, key.clone()));
            }
            if history.total == 0 {
                self.histories.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uneven_slices_keep_a_bounded_history_until_the_last_expiry() {
        let period = NonZeroU32::new(1).unwrap();
        let precision = Precision::Rotating {
            slices: NonZeroU32::new(3).unwrap(),
        };
        let mut windows = Windows::new();
        for millis in 0..5_000 {
            let time = Duration::from_millis(millis);
            let at = precision.expiry(time, period);
            let exact = Precision::Exact.expiry(time, period);
            assert!((exact..exact + SECOND.div_ceil(3)).contains(&at));
            windows.used(&0, time);
            windows.debit(&0, at, 1);
            assert!(windows.due.len() <= 4);
            assert_eq!(windows.due.len(), windows.histories[&0].counters.len());
        }
        windows.prune(Duration::from_secs(7), 4);
        assert!(windows.histories.is_empty() && windows.due.is_empty());
    }
}
