//! Optional per-store backpressure for remote operations.
//! Configure before sharing a store. Each class has independent execution and
//! queue capacity. Queue deadlines cover waiting for a permit only.
use crate::Error;
use std::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::{Instant, timeout_at},
};

/// Maximum simultaneous calls per class, plus a bounded queue for each.
/// Set either queue setting to zero to reject immediately on saturation.
/// Waiting requires a Tokio runtime with time enabled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreLimits {
    /// New leases, direct charges, ID issuance, reports and administration.
    pub foreground: usize,
    /// Renewals and settlements of either kind.
    pub completion: usize,
    /// Sweeps and sweep backlog reads.
    pub maintenance: usize,
    /// Maximum waiting calls per class, in addition to those executing.
    pub max_queued: usize,
    /// Maximum local queue delay. Backend timeouts are independent.
    pub max_wait: Duration,
}

/// Point-in-time observations and cumulative totals since limits were installed.
/// Counters are sampled independently and contain no payer or receipt identities.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreLoad {
    /// Admissions, reads and administration.
    pub foreground: QueueStats,
    /// Renewals and settlements.
    pub completion: QueueStats,
    /// Cleanup.
    pub maintenance: QueueStats,
}

/// Pressure on one class of remote calls.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueueStats {
    /// Execution slots currently occupied or assigned to a waking task.
    pub in_flight: usize,
    /// Calls waiting for execution capacity.
    pub queued: usize,
    /// Calls granted a slot, regardless of backend outcome.
    pub admitted: u64,
    /// Calls rejected immediately because waiting was disabled or the queue was full.
    pub rejected: u64,
    /// Calls whose queue deadline expired.
    pub timed_out: u64,
    /// Calls dropped while waiting.
    pub cancelled: u64,
    /// Number of completed waits including timeouts and cancellations.
    pub waits: u64,
    /// Total time across completed waits.
    pub wait_time: Duration,
    /// Longest completed wait.
    pub max_wait: Duration,
}

pub(crate) struct Limiter {
    foreground: Queue,
    completion: Queue,
    maintenance: Queue,
}

pub(crate) enum Class {
    Foreground,
    Completion,
    Maintenance,
}

impl Limiter {
    pub(crate) fn new(limits: StoreLimits, capacity: usize) -> Result<Box<Self>, Error> {
        let StoreLimits {
            foreground,
            completion,
            maintenance,
            max_queued,
            max_wait,
        } = limits;
        let sizes = [foreground, completion, maintenance];
        if sizes.iter().any(|&n| n == 0 || n > Semaphore::MAX_PERMITS)
            || sizes.iter().sum::<usize>() > capacity
            || max_queued > Semaphore::MAX_PERMITS
            || Instant::now().checked_add(max_wait).is_none()
        {
            return Err(Error::InvalidLimits);
        }
        let max_queued = if max_wait.is_zero() { 0 } else { max_queued };
        let queue = |size| Queue {
            size,
            slots: Semaphore::new(size),
            max_queued,
            waiting: Semaphore::new(max_queued),
            max_wait,
            counters: Counters::default(),
        };
        Ok(Box::new(Self {
            foreground: queue(foreground),
            completion: queue(completion),
            maintenance: queue(maintenance),
        }))
    }

    pub(crate) fn snapshot(&self) -> StoreLoad {
        StoreLoad {
            foreground: self.foreground.snapshot(),
            completion: self.completion.snapshot(),
            maintenance: self.maintenance.snapshot(),
        }
    }

    pub(crate) async fn enter(
        limits: Option<&Self>,
        class: Class,
    ) -> Result<Option<SemaphorePermit<'_>>, Error> {
        let Some(limits) = limits else {
            return Ok(None);
        };
        let queue = match class {
            Class::Foreground => &limits.foreground,
            Class::Completion => &limits.completion,
            Class::Maintenance => &limits.maintenance,
        };
        queue.enter().await.map(Some)
    }
}

#[derive(Default)]
struct Counters {
    admitted: AtomicU64,
    rejected: AtomicU64,
    timed_out: AtomicU64,
    cancelled: AtomicU64,
    waits: AtomicU64,
    nanos: AtomicU64,
    max_nanos: AtomicU64,
}

struct Queue {
    size: usize,
    slots: Semaphore,
    max_queued: usize,
    waiting: Semaphore,
    max_wait: Duration,
    counters: Counters,
}

impl Queue {
    async fn enter(&self) -> Result<SemaphorePermit<'_>, Error> {
        let c = &self.counters;
        let slot = if let Ok(slot) = self.slots.try_acquire() {
            slot
        } else {
            let Ok(_place) = self.waiting.try_acquire() else {
                c.rejected.fetch_add(1, Relaxed);
                return Err(Error::Overloaded);
            };
            let mut wait = Wait {
                start: Instant::now(),
                counters: c,
                cancelled: true,
            };
            let deadline = wait
                .start
                .checked_add(self.max_wait)
                .ok_or(Error::InvalidLimits)?;
            let result = timeout_at(deadline, self.slots.acquire()).await;
            wait.cancelled = false;
            // A task can wake with both the timer and a permit ready.
            match result {
                Ok(Ok(slot)) if Instant::now() < deadline => slot,
                _ => {
                    c.timed_out.fetch_add(1, Relaxed);
                    return Err(Error::Overloaded);
                }
            }
        };
        c.admitted.fetch_add(1, Relaxed);
        Ok(slot)
    }

    fn snapshot(&self) -> QueueStats {
        let c = &self.counters;
        QueueStats {
            in_flight: self.size - self.slots.available_permits(),
            queued: self.max_queued - self.waiting.available_permits(),
            admitted: c.admitted.load(Relaxed),
            rejected: c.rejected.load(Relaxed),
            timed_out: c.timed_out.load(Relaxed),
            cancelled: c.cancelled.load(Relaxed),
            waits: c.waits.load(Relaxed),
            wait_time: Duration::from_nanos(c.nanos.load(Relaxed)),
            max_wait: Duration::from_nanos(c.max_nanos.load(Relaxed)),
        }
    }
}

struct Wait<'a> {
    start: Instant,
    counters: &'a Counters,
    cancelled: bool,
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let c = self.counters;
        if self.cancelled {
            c.cancelled.fetch_add(1, Relaxed);
        }
        let nanos = u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        c.nanos.fetch_add(nanos, Relaxed);
        c.max_nanos.fetch_max(nanos, Relaxed);
        c.waits.fetch_add(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::poll;

    const LIMITS: StoreLimits = StoreLimits {
        foreground: 1,
        completion: 1,
        maintenance: 1,
        max_queued: 1,
        max_wait: Duration::from_secs(5),
    };

    #[test]
    fn rejects_invalid_limits() {
        for limits in [
            StoreLimits {
                foreground: 0,
                ..LIMITS
            },
            StoreLimits {
                completion: usize::MAX,
                ..LIMITS
            },
            StoreLimits {
                maintenance: 0,
                ..LIMITS
            },
            StoreLimits {
                max_queued: usize::MAX,
                ..LIMITS
            },
            StoreLimits {
                max_wait: Duration::MAX,
                ..LIMITS
            },
        ] {
            assert!(matches!(
                Limiter::new(limits, usize::MAX),
                Err(Error::InvalidLimits)
            ));
        }
        assert!(matches!(Limiter::new(LIMITS, 2), Err(Error::InvalidLimits)));
    }

    #[tokio::test]
    async fn cancellation_releases_queue_and_handoff() {
        let limits = Limiter::new(LIMITS, 3).unwrap();
        let q = &limits.foreground;
        let active = q.enter().await.unwrap();
        let mut pending = Box::pin(q.enter());
        assert!(poll!(&mut pending).is_pending());
        assert!(matches!(q.enter().await, Err(Error::Overloaded)));
        let snapshot = q.snapshot();
        assert_eq!(
            (snapshot.in_flight, snapshot.queued, snapshot.rejected),
            (1, 1, 1)
        );
        drop(pending);
        assert_eq!(q.snapshot().queued, 0);
        let mut next = Box::pin(q.enter());
        assert!(poll!(&mut next).is_pending());
        drop(active);
        // Drop after the handoff but before the task is polled again.
        drop(next);
        let permit = q.enter().await.unwrap();
        let mut waiter = Box::pin(q.enter());
        assert!(poll!(&mut waiter).is_pending());
        drop(permit);
        drop(waiter.await.unwrap());
        let stats = q.snapshot();
        assert_eq!(
            (
                stats.queued,
                stats.in_flight,
                stats.cancelled,
                stats.waits,
                stats.admitted
            ),
            (0, 0, 2, 3, 3)
        );
    }

    #[tokio::test]
    async fn queue_timeout_and_fail_fast() {
        let limits = Limiter::new(
            StoreLimits {
                max_wait: Duration::from_millis(5),
                ..LIMITS
            },
            3,
        )
        .unwrap();
        let q = &limits.foreground;
        let _active = q.enter().await.unwrap();
        assert!(matches!(q.enter().await, Err(Error::Overloaded)));
        let stats = q.snapshot();
        assert_eq!(
            (stats.timed_out, stats.queued, stats.cancelled, stats.waits),
            (1, 0, 0, 1)
        );
        assert!(stats.wait_time >= q.max_wait);
        assert_eq!(stats.max_wait, stats.wait_time);
        for settings in [
            StoreLimits {
                max_wait: Duration::ZERO,
                ..LIMITS
            },
            StoreLimits {
                max_queued: 0,
                ..LIMITS
            },
        ] {
            let limits = Limiter::new(settings, 3).unwrap();
            let q = &limits.foreground;
            let _slot = q.enter().await.unwrap();
            assert!(matches!(q.enter().await, Err(Error::Overloaded)));
            assert_eq!(q.snapshot().rejected, 1);
            assert_eq!(q.snapshot().waits, 0);
        }
    }
}
