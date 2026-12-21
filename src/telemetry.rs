//! Optional, bounded observations. Consume events away from accounting calls.
//! Delivery can fail or arrive out of order. Never use events to reconstruct balances.
use crate::{Error, Policy, Recovery, ReserveError};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    time::{Duration, Instant},
};

/// Process-local totals for one shadow wrapper, independent of event delivery.
/// Fields are sampled separately and can change during a read.
#[cfg(feature = "shadow")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ShadowStats {
    /// Live admissions, including skipped and outstanding samples.
    pub admitted: u64,
    /// Candidate decisions allowing work.
    pub allowed: u64,
    /// Candidate decisions denying work.
    pub denied: u64,
    /// Candidate evaluation failures, including mapping errors.
    pub failed: u64,
    /// Live admissions skipped before evaluation. Excludes skipped renewals.
    pub skipped: u64,
    /// Total queue entries configured at construction.
    pub capacity: usize,
    /// Entries queued or reserved, including space for future settlement.
    pub occupied: usize,
    /// Time to start the most recently dequeued admission, before mapping.
    pub last_queue_wait: Option<Duration>,
    /// The worker stopped receiving jobs.
    pub worker_closed: bool,
}

/// A low-cardinality measurement. No keys, request IDs, URLs or error text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Event {
    /// Measurement name, such as `reserved`, `expired` or `attempt`.
    pub name: &'static str,
    /// Store operation that produced the measurement.
    pub operation: &'static str,
    /// Number of occurrences. Refunds count affected payers, cleanup counts records.
    pub count: usize,
    /// Denial or failure classification, when applicable.
    pub reason: Option<&'static str>,
    /// Policy kind of the decisive payer for a denial.
    pub policy: Option<&'static str>,
    /// Client-side elapsed time for an attempt or background delivery.
    pub elapsed: Option<Duration>,
}

impl Event {
    fn new(name: &'static str, operation: &'static str, count: usize) -> Self {
        Self {
            name,
            operation,
            count,
            reason: None,
            policy: None,
            elapsed: None,
        }
    }

    /// Forward one event to a tracing subscriber from your consumer thread.
    #[cfg(feature = "tracing")]
    pub fn trace(&self) {
        tracing::info!(
            event = self.name,
            operation = self.operation,
            count = self.count,
            reason = self.reason,
            policy = self.policy,
            elapsed_seconds = self.elapsed.map(|d| d.as_secs_f64()),
            "quota telemetry"
        );
    }
}

struct Sink {
    sender: SyncSender<Event>,
    dropped: AtomicU64,
}

/// Cloneable producer for a bounded event stream. The default is disabled.
#[derive(Clone, Default)]
pub struct Telemetry(Option<Arc<Sink>>);

impl Telemetry {
    /// Create a stream with room for `capacity` events. Drain the receiver
    /// independently. A full or disconnected receiver never stalls accounting.
    #[must_use]
    pub fn channel(capacity: NonZeroUsize) -> (Self, Receiver<Event>) {
        let (sender, receiver) = sync_channel(capacity.get());
        (
            Self(Some(Arc::new(Sink {
                sender,
                dropped: AtomicU64::new(0),
            }))),
            receiver,
        )
    }

    /// Number of failed enqueue attempts across all clones.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.0
            .as_ref()
            .map_or(0, |sink| sink.dropped.load(Ordering::Relaxed))
    }

    pub(crate) fn enabled(&self) -> bool {
        self.0.is_some()
    }

    fn send(&self, event: Event) {
        if let Some(sink) = &self.0
            && sink.sender.try_send(event).is_err()
        {
            sink.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn start(&self) -> Option<Instant> {
        self.enabled().then(Instant::now)
    }

    pub(crate) fn attempt(&self, operation: &'static str, start: Option<Instant>) {
        if let Some(start) = start {
            self.send(Event {
                elapsed: Some(start.elapsed()),
                ..Event::new("attempt", operation, 1)
            });
        }
    }

    pub(crate) fn failure(&self, operation: &'static str, reason: &'static str) {
        self.send(Event {
            reason: Some(reason),
            ..Event::new("backend_failure", operation, 1)
        });
    }

    pub(crate) fn reserved(&self) {
        self.send(Event::new("reserved", "reserve", 1));
    }

    pub(crate) fn settlement_result(&self, result: Result<crate::leases::Outcome, Error>) {
        use crate::leases::Outcome;
        let reason = match result {
            Ok(Outcome::Expired) => "expired",
            Err(Error::BalanceOverflow) => "balance_overflow",
            Err(Error::InvalidUsage) => "invalid_usage",
            Err(Error::Conflict) => "conflict",
            Err(Error::OutsideWindow) => "outside_window",
            Err(Error::Unknown) => "unknown",
            _ => return,
        };
        self.send(Event {
            reason: Some(reason),
            ..Event::new("settlement_rejected", "settle", 1)
        });
    }

    #[cfg(feature = "redis")]
    pub(crate) fn connection(
        &self,
        reconnect: bool,
        start: Option<Instant>,
        error: Option<&Error>,
    ) {
        if let Some(start) = start {
            let operation = if reconnect { "reconnect" } else { "connect" };
            self.send(Event {
                elapsed: Some(start.elapsed()),
                reason: error.map(|e| {
                    if *e == Error::Unavailable {
                        "unavailable"
                    } else {
                        "backend"
                    }
                }),
                ..Event::new("attempt", operation, 1)
            });
        }
    }

    #[cfg(feature = "redis")]
    pub(crate) fn delivery(&self, queued: Instant, confirmed: bool) {
        let name = if confirmed {
            "settlement_confirmed"
        } else {
            "settlement_unconfirmed"
        };
        self.send(Event {
            elapsed: Some(queued.elapsed()),
            ..Event::new(name, "settle", 1)
        });
    }

    pub(crate) fn settled(&self, refunds: usize) {
        self.send(Event::new("settled", "settle", 1));
        if refunds > 0 {
            self.send(Event::new("refunded", "settle", refunds));
        }
    }

    pub(crate) fn expired(&self, operation: &'static str, leases: usize) {
        if leases > 0 {
            self.send(Event::new("expired", operation, leases));
        }
    }

    pub(crate) fn cleanup(&self, records: usize, expired: usize) {
        self.expired("sweep", expired);
        self.send(Event::new("cleanup", "sweep", records));
    }

    pub(crate) fn admission<K: crate::Bucket, T>(&self, result: &Result<T, ReserveError<K>>) {
        self.denial(result, "denied");
    }

    #[cfg(feature = "shadow")]
    pub(crate) fn shadow(
        &self,
        name: &'static str,
        operation: &'static str,
        reason: Option<&'static str>,
    ) {
        self.send(Event {
            reason,
            ..Event::new(name, operation, 1)
        });
    }

    pub(crate) fn denial<K: crate::Bucket, T>(
        &self,
        result: &Result<T, ReserveError<K>>,
        name: &'static str,
    ) {
        if !self.enabled() {
            return;
        }
        if let Err(ReserveError::Denied { payer, recovery }) = result {
            let reason = match recovery {
                Recovery::RetryAfter { .. } => "retry_after",
                Recovery::WaitForCapacity => "wait_for_capacity",
                Recovery::RequestQuota => "request_quota",
                Recovery::ReduceRequest => "reduce_request",
                Recovery::AllowanceClosed => "allowance_closed",
                Recovery::RefreshPlan => "refresh_plan",
                Recovery::Backoff => "backoff",
            };
            let policy = match payer.policy() {
                Policy::Allowance { .. } => "allowance",
                Policy::Grant { .. } => "grant",
                Policy::Concurrent { .. } => "concurrent",
                Policy::TokenBucket { .. } => "token",
                Policy::ScheduledWindow { .. } => "scheduled",
                Policy::FixedWindow { .. } => "window",
                Policy::SlidingWindow { .. } => "sliding",
            };
            self.send(Event {
                reason: Some(reason),
                policy: Some(policy),
                ..Event::new(name, "reserve", 1)
            });
        }
    }

    pub(crate) fn memory_failure(&self, operation: &'static str, error: Error) {
        if matches!(error, Error::Internal | Error::Unavailable) {
            self.failure(operation, "unavailable");
        }
    }
}
