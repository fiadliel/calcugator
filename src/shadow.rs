//! Replay admitted traffic on a dedicated thread, in queue order.
use crate::telemetry::ShadowStats;
use crate::{
    Bucket, BucketConfig, MemoryClient, QuotaClient, Reservation, ReserveError, Telemetry,
};
use std::{
    collections::BTreeMap,
    io,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
};

type Job = Box<dyn FnOnce(&Runtime) + Send>;

#[derive(Default)]
struct Counters {
    admitted: AtomicU64,
    allowed: AtomicU64,
    denied: AtomicU64,
    skipped: AtomicU64,
    failed: AtomicU64,
    wait_ns: AtomicU64,
}

impl Counters {
    fn failure(&self, events: &Telemetry, reason: &'static str) {
        self.failed.fetch_add(1, Relaxed);
        events.shadow("shadow_failed", "reserve", Some(reason));
    }
}

/// Observe a candidate policy for traffic admitted by a live client.
///
/// Share one wrapper across requests. The candidate runs on a private worker
/// with its own local balances. Only the original payers participate. Later
/// attachments affect live enforcement only. Keep the live client for admin
/// operations and reports.
pub struct ShadowClient<C, S: Bucket, F> {
    live: Arc<C>,
    counters: Arc<Counters>,
    capacity: usize,
    candidate: Arc<MemoryClient<S>>,
    map: Arc<F>,
    queue: Queue,
    events: Telemetry,
}

impl<C, S: Bucket, F> ShadowClient<C, S, F> {
    /// Read coverage and queue occupancy without waiting for the worker.
    /// After drain, coverage is (allowed + denied) divided by admitted.
    #[must_use]
    pub fn stats(&self) -> ShadowStats {
        let counters = &self.counters;
        ShadowStats {
            allowed: counters.allowed.load(Relaxed),
            denied: counters.denied.load(Relaxed),
            failed: counters.failed.load(Relaxed),
            skipped: counters.skipped.load(Relaxed),
            admitted: counters.admitted.load(Relaxed),
            capacity: self.capacity,
            occupied: self.capacity - self.queue.slots.available_permits(),
            last_queue_wait: counters
                .wait_ns
                .load(Relaxed)
                .checked_sub(1)
                .map(Duration::from_nanos),
            worker_closed: self.queue.sender.is_closed(),
        }
    }

    /// Move an independent, real-time memory client into the experiment.
    /// Map each live key and optional expected plan to a unique candidate
    /// key and optional expected plan. Publish candidate plans before moving
    /// the client. The worker calls the mapper in queue order.
    ///
    /// Each sample needs two queue entries initially. One stays reserved
    /// for settlement. Renewals use spare entries. A full queue skips work.
    ///
    /// # Errors
    /// Returns an I/O error for a manual or unavailable candidate clock,
    /// invalid queue sizes or worker startup failure.
    pub fn new<K: Bucket>(
        live: Arc<C>,
        candidate: MemoryClient<S>,
        map: F,
        queue_entries: NonZeroUsize,
        events: Telemetry,
    ) -> io::Result<Self>
    where
        C: QuotaClient<K>,
        F: Fn(&K, Option<BucketConfig>) -> (S, Option<BucketConfig>) + Send + Sync + 'static,
    {
        if !(2..=Semaphore::MAX_PERMITS).contains(&queue_entries.get()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid shadow queue capacity",
            ));
        }
        if !candidate.has_realtime_clock() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shadow candidate requires a working real-time clock",
            ));
        }
        let runtime = Builder::new_current_thread().build()?;
        let (queue, mut jobs) = Queue::new(queue_entries.get());
        thread::Builder::new()
            .name("calcugator-shadow".into())
            .spawn(move || {
                while let Some((permit, job)) = jobs.blocking_recv() {
                    drop(permit);
                    job(&runtime);
                }
            })?;
        Ok(Self {
            live,
            counters: Arc::default(),
            capacity: queue_entries.get(),
            candidate: Arc::new(candidate),
            map: Arc::new(map),
            queue,
            events,
        })
    }
}

// Each queued job owns one permit until dequeue. Acquire both slots for a
// sample atomically so concurrent callers cannot split the last pair.
type Entry = (OwnedSemaphorePermit, Job);

#[derive(Clone)]
struct Queue {
    slots: Arc<Semaphore>,
    sender: mpsc::UnboundedSender<Entry>,
}

impl Queue {
    fn new(capacity: usize) -> (Self, mpsc::UnboundedReceiver<Entry>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (
            Self {
                slots: Arc::new(Semaphore::new(capacity)),
                sender,
            },
            receiver,
        )
    }

    fn failure(&self) -> &'static str {
        if self.sender.is_closed() {
            "worker_closed"
        } else {
            "queue_full"
        }
    }

    fn pair(&self) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        let mut permits = self.slots.clone().try_acquire_many_owned(2).ok()?;
        Some((permits.split(1)?, permits))
    }

    fn submit(
        &self,
        permit: OwnedSemaphorePermit,
        job: Job,
        events: &Telemetry,
        operation: &'static str,
    ) -> bool {
        if self.sender.send((permit, job)).is_err() {
            events.shadow("shadow_skipped", operation, Some("worker_closed"));
            return false;
        }
        true
    }
}

enum Update<const N: usize> {
    Renew(Duration),
    Finish([u64; N]),
}

type Apply<const N: usize> = Arc<dyn Fn(&Runtime, Update<N>) + Send + Sync>;

pub(crate) struct Sample<const N: usize> {
    queue: Queue,
    finish: OwnedSemaphorePermit,
    apply: Apply<N>,
    events: Telemetry,
}

impl<const N: usize> Sample<N> {
    pub(crate) fn renew(&self, lifetime: Duration) {
        let Ok(permit) = self.queue.slots.clone().try_acquire_owned() else {
            self.events
                .shadow("shadow_skipped", "renew", Some(self.queue.failure()));
            return;
        };
        let apply = self.apply.clone();
        self.queue.submit(
            permit,
            Box::new(move |rt| apply(rt, Update::Renew(lifetime))),
            &self.events,
            "renew",
        );
    }

    pub(crate) fn finish(self, used: [u64; N]) {
        self.queue.submit(
            self.finish,
            Box::new(move |rt| (self.apply)(rt, Update::Finish(used))),
            &self.events,
            "settle",
        );
    }
}

impl<K, C, S, F> QuotaClient<K> for ShadowClient<C, S, F>
where
    K: Bucket + Send + Sync + 'static,
    C: QuotaClient<K>,
    S: Bucket + Send + Sync + 'static,
    F: Fn(&K, Option<BucketConfig>) -> (S, Option<BucketConfig>) + Send + Sync + 'static,
{
    async fn reserve_configured<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
        configs: BTreeMap<K, BucketConfig>,
    ) -> Result<Reservation<K, N>, ReserveError<K>> {
        // Binding consumes the plans. Keep a copy only when the worker
        // has room. The original lease still owns its debits after admission.
        let plans = (configs.is_empty()
            || (self.queue.slots.available_permits() >= 2 && !self.queue.sender.is_closed()))
        .then(|| configs.clone());
        let mut live = self
            .live
            .reserve_configured(amounts, limits, configs)
            .await?;
        self.counters.admitted.fetch_add(1, Relaxed);
        if live.shadow.is_some() {
            self.counters.skipped.fetch_add(1, Relaxed);
            self.events
                .shadow("shadow_skipped", "reserve", Some("already_sampled"));
            return Ok(live);
        }
        let Some((configs, (open, finish))) =
            plans.and_then(|plans| self.queue.pair().map(|pair| (plans, pair)))
        else {
            self.counters.skipped.fetch_add(1, Relaxed);
            self.events
                .shadow("shadow_skipped", "reserve", Some(self.queue.failure()));
            return Ok(live);
        };
        let amounts = live.original_amounts().clone();

        // Only the worker accesses this cell. The live path sends messages
        // without ever locking or waiting for the candidate.
        let hold = Arc::new(Mutex::new(None));
        let target = hold.clone();
        let candidate = self.candidate.clone();
        let map = self.map.clone();
        let events = self.events.clone();
        let counters = self.counters.clone();
        let queued = Instant::now();
        let job: Job = Box::new(move |rt| {
            // Reserve zero for a worker that hasn't started an admission yet.
            let ns = u64::try_from(queued.elapsed().as_nanos()).unwrap_or(u64::MAX);
            counters.wait_ns.store(ns.saturating_add(1), Relaxed);
            let mut debits = BTreeMap::new();
            let mut plans = BTreeMap::new();
            for (key, amount) in amounts {
                let expected = configs.get(&key).copied();
                // No candidate state has changed. Discard the whole mapping on unwind.
                let Ok((payer, plan)) = catch_unwind(AssertUnwindSafe(|| map(&key, expected)))
                else {
                    counters.failure(&events, "mapper_panic");
                    return;
                };
                if let Some(plan) = plan {
                    plans.insert(payer.clone(), plan);
                }
                if debits.insert(payer, amount).is_some() {
                    counters.failure(&events, "duplicate_payer");
                    return;
                }
            }
            let result = rt.block_on(candidate.reserve_configured(debits, limits, plans));
            match result {
                Ok(reservation) => {
                    *target.lock().unwrap() = Some(reservation);
                    counters.allowed.fetch_add(1, Relaxed);
                    events.shadow("shadow_allowed", "reserve", None);
                }
                Err(ReserveError::Denied { .. }) => {
                    counters.denied.fetch_add(1, Relaxed);
                    events.denial(&result, "shadow_denied");
                }
                Err(ReserveError::Failed(_)) => {
                    counters.failure(&events, "candidate_error");
                }
            }
        });
        if !self.queue.submit(open, job, &self.events, "reserve") {
            self.counters.skipped.fetch_add(1, Relaxed);
            return Ok(live);
        }
        let events = self.events.clone();
        live.shadow = Some(Box::new(Sample {
            queue: self.queue.clone(),
            finish,
            events: events.clone(),
            apply: Arc::new(move |rt, update| {
                let mut slot = hold.lock().unwrap();
                let Some(reservation) = slot.as_ref() else {
                    return;
                };
                match update {
                    Update::Renew(lifetime) => {
                        if rt.block_on(reservation.renew(lifetime)).is_err() {
                            events.shadow("shadow_failed", "renew", Some("candidate_error"));
                        }
                    }
                    Update::Finish(used) => {
                        reservation.record_usage(used);
                        slot.take();
                    }
                }
            }),
        }));
        Ok(live)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn competing_samples_cannot_split_the_last_two_slots() {
        let (queue, _receiver) = Queue::new(2);
        let gate = std::sync::Barrier::new(2);
        thread::scope(|scope| {
            let compete = || {
                gate.wait();
                queue.pair()
            };
            let other = scope.spawn(compete);
            let first = compete();
            let second = other.join().unwrap();
            assert_ne!(first.is_some(), second.is_some());
            assert_eq!(queue.slots.available_permits(), 0);
        });
        assert_eq!(queue.slots.available_permits(), 2);
    }

    #[test]
    fn closed_worker_is_distinct_from_backpressure() {
        let (queue, receiver) = Queue::new(2);
        drop(receiver);
        assert_eq!(queue.failure(), "worker_closed");
    }
}
