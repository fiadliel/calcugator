use super::{RedisKey, RedisStore};
use crate::{
    BucketConfig, Capabilities, Charge, Error, GrantSettlement, Lease, QuotaAdmin, QuotaClient,
    Reservation, ReserveError,
    client::MARGIN,
    leases::{Outcome, Request, ReservationId},
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

// Reuse a Redis-issued lower bound, never extrapolate from a worker clock.
// The lease starts at admission, independently of this timestamp.
#[derive(Clone, Copy)]
struct Sample {
    started: Instant,
    issued_ms: u64,
}

impl Sample {
    fn fresh(self, now: Instant) -> bool {
        now.duration_since(self.started) < Duration::from_secs(1)
    }
}

/// Time reserved for background settlement, included in the lease TTL.
#[derive(Clone, Copy, Debug)]
pub struct SettlementTiming {
    /// Deadline per Redis call. At most two calls are attempted.
    pub attempt: Duration,
    /// Deadline for both attempts including scheduling overhead.
    pub total: Duration,
}

impl Default for SettlementTiming {
    fn default() -> Self {
        Self {
            attempt: Duration::from_millis(350),
            total: Duration::from_millis(800),
        }
    }
}

/// Redis quota client with fresh reservation IDs and background settlement.
///
/// Share the client across requests to reuse a Redis timestamp for up to
/// one second. Each reservation still has its own nonce.
///
/// Run inside Tokio. Run [`RedisStore::run_sweeper`] independently of requests.
/// If delivery fails or the runtime stops, expiry charges maximum usage
/// and releases concurrency slots on sweep.
pub struct RedisClient<K> {
    store: Arc<RedisStore>,
    ttl: Duration,
    timing: SettlementTiming,
    closing: AtomicBool,
    deliveries: Option<Arc<super::delivery::Tracker>>,
    pending: Arc<tokio::sync::RwLock<()>>,
    sample: Mutex<Option<Sample>>,
    charge: fn(&K) -> Charge,
}

impl<K: RedisKey + Send + Sync + 'static> RedisClient<K> {
    /// Allow 800 ms for settlement and 100 ms for the dispatch margin.
    ///
    /// # Errors
    /// Returns [`Error::InvalidDuration`] unless the timeout is a positive
    /// whole number of milliseconds and the lease fits [`crate::leases::MAX_LEASE_TTL`].
    pub fn new(
        store: Arc<RedisStore>,
        request_timeout: Duration,
        charge: fn(&K) -> Charge,
    ) -> Result<Self, Error> {
        Self::new_with_timing(store, request_timeout, charge, SettlementTiming::default())
    }

    /// Set explicit settlement deadlines. The dispatch margin remains 100 ms.
    ///
    /// # Errors
    /// Durations must be positive whole milliseconds. Both attempts must
    /// fit the total and the resulting lease must fit the store limit.
    pub fn new_with_timing(
        store: Arc<RedisStore>,
        request_timeout: Duration,
        charge: fn(&K) -> Charge,
        timing: SettlementTiming,
    ) -> Result<Self, Error> {
        for duration in [request_timeout, timing.total, timing.attempt] {
            crate::leases::validate_ttl(duration)?;
        }
        if timing.attempt > timing.total / 2 {
            return Err(Error::InvalidDuration);
        }
        let ttl = request_timeout + timing.total + MARGIN;
        crate::leases::validate_ttl(ttl)?;
        Ok(Self {
            deliveries: super::delivery::Tracker::new(&store.telemetry),
            store,
            ttl,
            timing,
            closing: AtomicBool::new(false),
            pending: Arc::default(),
            charge,
            sample: Mutex::new(None),
        })
    }

    /// Read pending delivery age and totals, even when the event channel is full.
    /// Returns `None` if store telemetry was disabled at construction.
    #[must_use]
    pub fn settlement_stats(&self) -> Option<super::SettlementStats> {
        self.deliveries.as_ref().map(|tracker| tracker.snapshot())
    }

    /// Stop accepting leases and wait for pending acquisitions, live leases
    /// and background settlement attempts. Drop all reservations before
    /// awaiting this method. A leaked lease can delay shutdown indefinitely.
    /// Cancelling the wait leaves admission closed. Later acquisitions fail
    /// with [`Error::ClientClosed`]. Expiry still covers lost reports.
    pub async fn shutdown(&self) {
        self.closing.store(true, Ordering::Release);
        drop(self.pending.write().await);
    }

    async fn issue(&self) -> Result<ReservationId, Error> {
        let nonce = rand::random();
        let cached = *self.sample.lock().map_err(|_| Error::Backend)?;
        if let Some(sample) = cached
            && sample.fresh(Instant::now())
        {
            return Ok(ReservationId {
                issued_ms: sample.issued_ms,
                nonce,
            });
        }
        // Allow parallel refreshes. Never hold a lock across the clock RPC.
        let started = Instant::now();
        let id = self.store.issue(nonce).await?;
        let mut slot = self.sample.lock().map_err(|_| Error::Backend)?;
        if slot.is_none_or(|old| old.started < started) {
            *slot = Some(Sample {
                started,
                issued_ms: id.issued_ms,
            });
        }
        Ok(id)
    }

    /// Inspect [usage](crate::Usage) on the primary. Queued settlements may still be pending.
    ///
    /// # Errors
    /// Returns the same errors as [`RedisStore::usage`].
    pub async fn usage(&self, key: &K) -> Result<crate::Usage, Error> {
        self.store.usage(key).await
    }

    /// Publish a tenant plan on the shared store.
    ///
    /// # Errors
    /// Returns the same errors as [`RedisStore::publish`].
    pub async fn publish(&self, key: K, config: BucketConfig) -> Result<(), Error> {
        self.store.publish(key, config).await
    }

    /// Activate a grant before its creation deadline.
    ///
    /// # Errors
    /// Returns the same errors as [`RedisStore::create_grant`].
    pub async fn create_grant(&self, key: K) -> Result<(), Error> {
        self.store.create_grant(key).await
    }

    /// Permanently reject new reservations for this allowance.
    ///
    /// # Errors
    /// Returns the same errors as [`RedisStore::close_allowance`].
    pub async fn close_allowance(&self, key: K) -> Result<(), Error> {
        self.store.close_allowance(key).await
    }

    /// Close a grant and retain its balance until explicit retirement.
    /// See [`crate::QuotaAdmin::finalize_grant`] for the settlement sequence.
    ///
    /// # Errors
    /// Rejects missing or ordinarily closed grants, invalid keys and backend failures.
    pub async fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        self.store.finalize_grant(key).await
    }

    /// Remove a closed allowance's accounting once all receipts have been swept.
    ///
    /// # Errors
    /// Returns the same errors as [`RedisStore::retire_allowance`].
    pub async fn retire_allowance(&self, key: &K) -> Result<bool, Error> {
        self.store.retire_allowance(key).await
    }

    /// Reserve one bucket with the same amount as the sole resource limit.
    /// Map the bucket to `Charge::Meter(0)` to refund unused units, or
    /// `Charge::Fixed` to report the full amount.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::reserve`].
    pub async fn reserve_one(
        &self,
        key: K,
        limit: u64,
    ) -> Result<Reservation<K, 1>, ReserveError<K>> {
        self.reserve(BTreeMap::from([(key, limit)]), [limit]).await
    }

    /// Reserve all payers in Redis and settle when the reservation drops.
    ///
    /// # Errors
    /// Preserves quota denials and retry hints. Invalid mappings and backend
    /// failures reject admission before dispatch.
    pub async fn reserve<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
    ) -> Result<Reservation<K, N>, ReserveError<K>> {
        self.reserve_configured(amounts, limits, BTreeMap::new())
            .await
    }

    /// Supply the expected configuration for every published payer.
    ///
    /// # Errors
    /// Returns [`crate::Recovery::RefreshPlan`] for mismatched plans and the errors of [`Self::reserve`].
    pub async fn reserve_configured<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
        configs: BTreeMap<K, BucketConfig>,
    ) -> Result<Reservation<K, N>, ReserveError<K>> {
        if let Some(key) = crate::leases::extra_config(&amounts, &configs) {
            return Err(ReserveError::denied(key, crate::Recovery::RefreshPlan));
        }
        let charges = Reservation::charges(&amounts, &configs, limits, self.charge)?;
        Reservation::bind(
            self.lease_configured(amounts, configs).await?,
            limits,
            MARGIN,
            self.charge,
            Ok(charges),
        )
        .map_err(Into::into)
    }

    /// Acquire a fresh lease to attach to a local reservation. The local
    /// reservation determines the payer mapping for the attached lease.
    ///
    /// # Errors
    /// Propagates quota denials and rejects unavailable or invalid stores.
    pub async fn lease(&self, amounts: BTreeMap<K, u64>) -> Result<Lease<K>, ReserveError<K>> {
        self.lease_configured(amounts, BTreeMap::new()).await
    }

    /// Acquire a lease with published mappings for attachment to a reservation.
    ///
    /// # Errors
    /// Propagates plan conflicts, quota denials and backend errors.
    pub async fn lease_configured(
        &self,
        amounts: BTreeMap<K, u64>,
        configs: BTreeMap<K, BucketConfig>,
    ) -> Result<Lease<K>, ReserveError<K>> {
        // Take the guard before checking the flag so shutdown cannot miss
        // a racing admission. Transfer it into the task without a gap in Drop.
        let pending = self
            .pending
            .clone()
            .try_read_owned()
            .map_err(|_| Error::ClientClosed)?;
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::ClientClosed.into());
        }
        if amounts.is_empty() {
            return Err(Error::InvalidBucket.into());
        }
        let timing = self.timing;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Internal)?;
        let request = Request {
            configs,
            id: self.issue().await?,
            ttl: self.ttl,
            amounts,
        };
        let issued_ms = request.id.issued_ms;
        let deliveries = self.deliveries.clone();
        let result = Lease::acquire(self.store.clone(), request, move |report| {
            let queued = Instant::now();
            let delivery = deliveries.map(|tracker| tracker.enqueue(queued));
            runtime.spawn(async move {
                let _guard = pending;
                let mut delivery = delivery;
                let timing = SettlementTiming {
                    total: timing.total.saturating_sub(queued.elapsed()),
                    ..timing
                };
                let outcome = settle_with_retry(timing, || report.send()).await;
                if let Some(delivery) = &mut delivery {
                    delivery.confirmed = outcome.is_some();
                }
            });
        })
        .await;
        // A server clock jump can invalidate the lower bound. Never issue
        // another ID for this request, even if the first reply was lost.
        if matches!(result, Err(ReserveError::Failed(Error::OutsideWindow)))
            && let Ok(mut slot) = self.sample.lock()
            && slot.is_some_and(|sample| sample.issued_ms == issued_ms)
        {
            *slot = None;
        }
        result
    }
}

impl<K: RedisKey + Send + Sync + 'static> QuotaAdmin<K> for RedisClient<K> {
    const CAPABILITIES: Capabilities = Capabilities::REDIS;

    async fn publish(&self, key: K, plan: BucketConfig) -> Result<(), Error> {
        self.publish(key, plan).await
    }

    async fn create_grant(&self, key: K) -> Result<(), Error> {
        self.create_grant(key).await
    }

    async fn close_allowance(&self, key: K) -> Result<(), Error> {
        self.close_allowance(key).await
    }

    async fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        self.finalize_grant(key).await
    }

    async fn retire_allowance(&self, key: &K) -> Result<bool, Error> {
        self.retire_allowance(key).await
    }
}

impl<K: RedisKey + Send + Sync + 'static> QuotaClient<K> for RedisClient<K> {
    fn reserve_configured<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
        configs: BTreeMap<K, BucketConfig>,
    ) -> impl Future<Output = Result<Reservation<K, N>, ReserveError<K>>> + Send {
        self.reserve_configured(amounts, limits, configs)
    }
}

async fn settle_with_retry<F, Fut>(timing: SettlementTiming, mut attempt: F) -> Option<Outcome>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<Outcome, Error>>,
{
    if timing.total.is_zero() {
        return None;
    }
    tokio::time::timeout(timing.total, async {
        for _ in 0..2 {
            match tokio::time::timeout(timing.attempt, attempt()).await {
                Ok(Ok(outcome)) => return Some(outcome),
                Ok(Err(Error::Unavailable)) | Err(_) => {}
                Ok(Err(_)) => return None,
            }
        }
        None
    })
    .await
    .unwrap_or_default()
}

impl<K: RedisKey + Send + Sync> crate::QuotaReporter<K> for RedisClient<K> {
    async fn report(&self, keys: &[K]) -> Result<crate::QuotaReport<K>, Error> {
        self.store.report(keys).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
    struct Key(u8);

    impl crate::Bucket for Key {
        fn policy(&self) -> crate::Policy {
            crate::Policy::Allowance {
                capacity: if self.0 == 0 { 5000 } else { 64 },
            }
        }
    }

    impl RedisKey for Key {
        fn redis_key(&self) -> String {
            self.0.to_string()
        }
    }

    #[test]
    fn sample_lifetime_is_independent_of_the_lease() {
        let sample = Sample {
            started: Instant::now(),
            issued_ms: 10,
        };
        assert!(sample.fresh(sample.started + Duration::from_millis(999)));
        assert!(!sample.fresh(sample.started + Duration::from_secs(1)));
    }

    #[tokio::test]
    #[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
    async fn timestamp_reuse_keeps_ids_distinct_and_recovers_from_a_stale_sample() {
        let store = Arc::new(
            RedisStore::new(crate::redis::RedisConfig {
                url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
                namespace: &format!("cached_{}", rand::random::<u128>()),
            })
            .unwrap(),
        );
        let client =
            RedisClient::<Key>::new(store.clone(), Duration::from_secs(5), |_| Charge::Meter(0))
                .unwrap();
        let first = client.issue().await.unwrap();
        let next = client.issue().await.unwrap();
        assert_eq!(first.issued_ms, next.issued_ms);
        assert_ne!(first.nonce, next.nonce);
        *client.sample.lock().unwrap() = Some(Sample {
            started: Instant::now(),
            issued_ms: 0,
        });
        let Err(stale) = client.reserve_one(Key(0), 5000).await else {
            panic!("accepted stale time")
        };
        assert!(matches!(stale, ReserveError::Failed(Error::OutsideWindow)));
        assert!(client.sample.lock().unwrap().is_none());
        assert_eq!(store.usage(&Key(0)).await.unwrap().available(), 5000);
        let hold = client.reserve_one(Key(0), 5000).await.unwrap();
        let Err(denial) = client.reserve_one(Key(0), 5000).await else {
            panic!("duplicate lease")
        };
        assert_eq!(denial.recovery(), Some(crate::Recovery::WaitForCapacity));
        drop(hold);
    }

    #[test]
    fn rejects_deadlines_without_room_for_delivery() {
        let store = Arc::new(
            RedisStore::new(crate::redis::RedisConfig {
                url: "redis://127.0.0.1/",
                namespace: "limits",
            })
            .unwrap(),
        );
        assert!(
            RedisClient::<Key>::new(store.clone(), Duration::from_mins(5), |_| Charge::Fixed)
                .is_ok()
        );
        for timeout in [
            Duration::ZERO,
            Duration::from_nanos(1),
            crate::leases::MAX_LEASE_TTL,
            Duration::MAX,
        ] {
            assert!(RedisClient::<Key>::new(store.clone(), timeout, |_| Charge::Fixed).is_err());
        }
    }

    #[test]
    fn settlement_deadlines_fit_the_lease() {
        let store = Arc::new(
            RedisStore::new(crate::redis::RedisConfig {
                url: "redis://127.0.0.1/",
                namespace: "timing",
            })
            .unwrap(),
        );
        let client = |attempt| {
            RedisClient::<Key>::new_with_timing(
                store.clone(),
                Duration::from_secs(3),
                |_| Charge::Fixed,
                SettlementTiming {
                    attempt,
                    total: Duration::from_millis(500),
                },
            )
        };
        assert_eq!(
            client(Duration::from_millis(200)).unwrap().ttl,
            Duration::from_millis(3600)
        );
        for attempt in [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::from_millis(251),
        ] {
            assert!(matches!(client(attempt), Err(Error::InvalidDuration)));
        }
    }

    #[tokio::test]
    async fn first_timeout_leaves_time_for_a_second_attempt() {
        let calls = Cell::new(0);
        let timing = SettlementTiming {
            attempt: Duration::from_millis(100),
            total: Duration::from_millis(300),
        };
        let settled = settle_with_retry(timing, || async {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            Ok(Outcome::Settled)
        })
        .await;
        assert_eq!(settled, Some(Outcome::Settled));
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test]
    #[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
    async fn ambiguous_settlement_replays_the_same_report() {
        let url = std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap();
        let store = Arc::new(
            RedisStore::new(crate::redis::RedisConfig {
                url: &url,
                namespace: &format!("lost_{}", rand::random::<u128>()),
            })
            .unwrap(),
        );
        let request = Request {
            configs: BTreeMap::new(),
            id: store.issue(rand::random()).await.unwrap(),
            ttl: Duration::from_secs(10),
            amounts: BTreeMap::from([(Key(0), 5000), (Key(1), 2)]),
        };
        let (send, receive) = tokio::sync::oneshot::channel();
        let lease = Lease::acquire(store.clone(), request, move |report| {
            let _ = send.send(report);
        })
        .await
        .unwrap();
        lease.settle(|_, _| 0).unwrap();
        let report = receive.await.unwrap();
        let calls = Cell::new(0);
        let settled = settle_with_retry(SettlementTiming::default(), || async {
            let outcome = report.send().await?;
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                return Err(Error::Unavailable);
            }
            Ok(outcome)
        })
        .await;
        assert_eq!(settled, Some(Outcome::Settled));
        assert_eq!(calls.get(), 2);
        assert_eq!(store.usage(&Key(0)).await.unwrap().available(), 5000);
        assert_eq!(store.usage(&Key(1)).await.unwrap().available(), 64);
    }
}
