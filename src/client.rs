use crate::memory::{Buckets, MemoryHold};
use crate::{
    Bucket, BucketConfig, Capabilities, Charge, Error, GrantSettlement, Lease, QuotaAdmin,
    Reservation, ReserveError,
    leases::{LeaseControl, Renewal},
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Reserve capacity through either high-level client.
///
/// Each reservation owns its settlement. Drop it when work ends. The memory
/// client settles immediately and the Redis client queues a report.
/// Add a separate [`QuotaAdmin`] bound to manage plans and allowances.
///
/// ```compile_fail,E0599
/// use calcugator::{Bucket, QuotaAdmin, QuotaClient};
///
/// async fn handler<K: Bucket>(client: &impl QuotaClient<K>, key: K) {
///     client.close_allowance(key).await.unwrap();
/// }
/// ```
pub trait QuotaClient<K: Bucket>: Send + Sync {
    /// Reserve one static bucket with the same debit and dispatch limit.
    fn reserve_one(
        &self,
        key: K,
        limit: u64,
    ) -> impl Future<Output = Result<Reservation<K, 1>, ReserveError<K>>> + Send {
        self.reserve(BTreeMap::from([(key, limit)]), [limit])
    }

    /// Reserve one or more static payers atomically. Metered amounts must match their limits.
    fn reserve<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
    ) -> impl Future<Output = Result<Reservation<K, N>, ReserveError<K>>> + Send {
        self.reserve_configured(amounts, limits, BTreeMap::new())
    }

    /// Reserve with the expected plan for each published key. Omit static
    /// keys from `configs`. A plan mismatch identifies the payer to refresh.
    fn reserve_configured<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
        configs: BTreeMap<K, BucketConfig>,
    ) -> impl Future<Output = Result<Reservation<K, N>, ReserveError<K>>> + Send;
}

pub(crate) const MARGIN: Duration = Duration::from_millis(100);

// Only the owning Lease can close a local hold. There is no network reply
// to replay, so keep live deadlines and skip terminal receipts.
type Ticket = (Duration, u64);

struct Local<K: Bucket> {
    telemetry: crate::Telemetry,
    buckets: Arc<Buckets<K>>,
    holds: BTreeMap<Ticket, MemoryHold<K>>,
    next: u64,
    start: Option<(Instant, Duration)>,
    now: Duration,
}

impl<K: Bucket> Local<K> {
    fn refresh(&mut self) -> Result<(), Error> {
        if let Some((start, epoch)) = self.start {
            self.advance_to(epoch.checked_add(start.elapsed()).ok_or(Error::Internal)?)?;
        }
        Ok(())
    }

    fn advance_to(&mut self, now: Duration) -> Result<(), Error> {
        self.buckets.advance_to(now, 4)?;
        self.now = now;
        Ok(())
    }

    fn sweep(&mut self, limit: usize) {
        let mut expired = 0;
        for _ in 0..limit {
            if self
                .holds
                .first_key_value()
                .is_none_or(|((deadline, _), _)| *deadline > self.now)
            {
                break;
            }
            // MemoryHold drop releases capacity without refunding usage.
            self.holds.pop_first();
            expired += 1;
        }
        if expired > 0 {
            self.telemetry.cleanup(expired, expired);
        }
    }

    fn open(
        &mut self,
        amounts: Vec<(K, u64, crate::Policy)>,
        configs: &BTreeMap<K, BucketConfig>,
        ttl: Duration,
    ) -> Result<Ticket, ReserveError<K>> {
        self.refresh()?;
        self.sweep(4);
        let deadline = self.now.checked_add(ttl).ok_or(Error::Internal)?;
        self.next = self.next.checked_add(1).ok_or(Error::Internal)?;
        let ticket = (deadline, self.next);
        self.holds
            .insert(ticket, self.buckets.reserve_configured(amounts, configs)?);
        Ok(ticket)
    }

    fn close(&mut self, ticket: Ticket, usage: &BTreeMap<K, u64>) {
        let start = self.telemetry.start();
        if self.refresh().is_err() {
            self.telemetry.failure("settle", "unavailable");
        } else if let Some(mut hold) = self.holds.remove(&ticket) {
            if self.now >= ticket.0 {
                drop(hold);
                self.telemetry.expired("settle", 1);
            } else if let Some(refunds) =
                hold.try_settle(|key, maximum| usage.get(key).copied().unwrap_or(maximum))
            {
                self.telemetry.settled(refunds);
            } else {
                self.telemetry.failure("settle", "unavailable");
            }
        }
        self.telemetry.attempt("settle", start);
    }
}

struct LocalLease<K: Bucket> {
    local: Arc<Mutex<Local<K>>>,
    admitted: Duration,
    started: Option<Instant>,
    id: u64,
    // Updates serialize under the local lock. Real-time dispatch only reads the lifetime.
    lifetime_ms: AtomicU32,
}

impl<K: Bucket> LocalLease<K> {
    fn lifetime(&self) -> Duration {
        Duration::from_millis(u64::from(self.lifetime_ms.load(Ordering::Relaxed)))
    }

    fn ticket(&self) -> Ticket {
        (self.admitted + self.lifetime(), self.id)
    }

    fn extend(&self, local: &mut Local<K>, lifetime: Duration) -> Result<(), Error> {
        local.refresh()?;
        let ticket = self.ticket();
        if local.now >= ticket.0 {
            return Err(Error::Closed);
        }
        let target = self
            .admitted
            .checked_add(lifetime)
            .ok_or(Error::InvalidDuration)?;
        if target > ticket.0 {
            let ms = u32::try_from(lifetime.as_millis()).map_err(|_| Error::InvalidDuration)?;
            let hold = local.holds.remove(&ticket).ok_or(Error::Closed)?;
            local.holds.insert((target, self.id), hold);
            self.lifetime_ms.store(ms, Ordering::Relaxed);
        }
        Ok(())
    }
}

impl<K: Bucket + Send + Sync> LeaseControl<K> for LocalLease<K> {
    fn remaining(&self) -> Duration {
        match self.started {
            Some(start) => self.lifetime().saturating_sub(start.elapsed()),
            None => self.local.lock().map_or(Duration::ZERO, |local| {
                self.ticket().0.saturating_sub(local.now)
            }),
        }
    }

    fn renew(&self, lifetime: Duration) -> Renewal<'_> {
        Box::pin(async move {
            let mut local = self.local.lock().map_err(|_| Error::Internal)?;
            let start = local.telemetry.start();
            let result = self.extend(&mut local, lifetime);
            local.telemetry.attempt("renew", start);
            result
        })
    }

    fn close(self: Box<Self>, usage: BTreeMap<K, u64>) {
        if let Ok(mut local) = self.local.lock() {
            local.close(self.ticket(), &usage);
        }
    }
}

/// A process-local quota client. Share one instance across requests.
///
/// Each reservation gets a fresh local ticket and a lease that defaults to 60 seconds. The client
/// advances the clock before admission and settlement, drains due records
/// during admission, and settles synchronously when the reservation drops.
pub struct MemoryClient<K: Bucket> {
    local: Arc<Mutex<Local<K>>>,
    charge: fn(&K) -> Charge,
    ttl: Duration,
}

#[cfg(feature = "shadow")]
impl<K: Bucket> MemoryClient<K> {
    pub(crate) fn has_realtime_clock(&self) -> bool {
        self.local.lock().is_ok_and(|local| local.start.is_some())
    }
}

impl<K: Bucket + Send + Sync + 'static> MemoryClient<K> {
    /// Start with full buckets. Map each payer to a meter or a fixed fee.
    #[must_use]
    pub fn new(charge: fn(&K) -> Charge) -> Self {
        Self::with_clock(charge, Some(Instant::now()))
    }

    /// Use one manual clock for store updates and dispatch deadlines.
    /// Only [`Self::advance`] moves time forward.
    #[must_use]
    pub fn manual(charge: fn(&K) -> Charge) -> Self {
        Self::with_clock(charge, None)
    }

    fn with_clock(charge: fn(&K) -> Charge, start: Option<Instant>) -> Self {
        // Anchor window boundaries to UTC once. Lease time stays monotonic.
        let now = start.map_or(Duration::ZERO, |_| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
        });
        Self {
            local: Arc::new(Mutex::new(Local {
                telemetry: crate::Telemetry::default(),
                buckets: Buckets::starting_at(now),
                holds: BTreeMap::new(),
                next: 0,
                start: start.map(|instant| (instant, now)),
                now,
            })),
            charge,
            ttl: Duration::from_secs(60),
        }
    }

    /// Enable best-effort observations for this client and its outstanding leases.
    #[must_use]
    pub fn with_telemetry(self, telemetry: crate::Telemetry) -> Self {
        self.local
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .telemetry = telemetry;
        self
    }

    /// Set the lifetime of future leases on either clock.
    ///
    /// # Errors
    /// The TTL must exceed the 100 ms dispatch margin and be a whole number
    /// of milliseconds up to [`crate::leases::MAX_LEASE_TTL`].
    pub fn with_lease_ttl(mut self, ttl: Duration) -> std::result::Result<Self, Error> {
        crate::leases::validate_ttl(ttl)?;
        if ttl <= MARGIN {
            return Err(Error::InvalidDuration);
        }
        self.ttl = ttl;
        Ok(self)
    }

    /// Resolve missing or expired windows on the first new reservation.
    ///
    /// # Errors
    /// Returns an error if accounting is unavailable.
    #[cfg(feature = "calendar")]
    pub fn with_calendar(
        self,
        id: u32,
        calendar: crate::Calendar,
    ) -> std::result::Result<Self, Error> {
        self.local
            .lock()
            .map_err(|_| Error::Unavailable)?
            .buckets
            .register_calendar(id, calendar)?;
        Ok(self)
    }

    /// Read the authoritative UTC schedule, including its period ID and provenance.
    ///
    /// # Errors
    /// Returns an error if the store cannot be read.
    pub fn schedule(&self, id: u32) -> std::result::Result<Option<crate::Schedule>, Error> {
        self.local
            .lock()
            .map_err(|_| Error::Unavailable)?
            .buckets
            .schedule(id)
    }

    /// Publish a UTC window. The first proposal for an active period wins.
    ///
    /// # Errors
    /// Rejects invalid windows, stale periods, premature rollover and store failures.
    pub fn publish_schedule(
        &self,
        id: u32,
        schedule: crate::Schedule,
    ) -> std::result::Result<(), Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh().map_err(|_| Error::Unavailable)?;
        local.buckets.publish_schedule(id, schedule)
    }

    /// Publish a new plan for one key. An identical retry has no effect.
    /// Use [`Self::reserve_configured`] for subsequent requests to this key.
    ///
    /// # Errors
    /// Rejects stale or conflicting revisions, changes of policy kind or
    /// window geometry, and unavailable accounting.
    pub fn publish(&self, key: K, config: BucketConfig) -> std::result::Result<(), Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh().map_err(|_| Error::Unavailable)?;
        local.buckets.publish(key, config)
    }

    /// Activate a grant using the client's clock.
    ///
    /// # Errors
    /// Rejects closed, expired or invalid grants and unavailable accounting.
    pub fn create_grant(&self, key: K) -> std::result::Result<(), Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh().map_err(|_| Error::Unavailable)?;
        local.buckets.create_grant(key)
    }

    /// Permanently reject new work for this allowance. Existing leases can settle.
    ///
    /// # Errors
    /// Rejects other policies and unavailable accounting.
    pub fn close_allowance(&self, key: K) -> std::result::Result<(), Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh().map_err(|_| Error::Unavailable)?;
        local.buckets.close_allowance(key)
    }

    /// Close a grant and retain its balance until explicit retirement.
    /// See [`crate::QuotaAdmin::finalize_grant`] for the settlement sequence.
    ///
    /// # Errors
    /// Rejects missing or ordinarily closed grants, invalid keys and backend failures.
    pub fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh().map_err(|_| Error::Unavailable)?;
        local.sweep(256);
        local.buckets.finalize_grant(key)
    }

    /// Remove the plan and balance once all local debits settle or expire.
    /// Local clients retain no replay receipts. Retry if this returns false.
    ///
    /// # Errors
    /// Rejects active keys and unavailable accounting.
    pub fn retire_allowance(&self, key: &K) -> std::result::Result<bool, Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh().map_err(|_| Error::Unavailable)?;
        local.sweep(256);
        local.buckets.retire_allowance(key, false)
    }

    /// Advance the manual clock and reclaim up to 256 due records.
    ///
    /// # Errors
    /// Rejects automatic clocks, clock overflow and unavailable accounting.
    pub fn advance(&self, elapsed: Duration) -> Result<(), Error> {
        let mut local = self.local.lock().map_err(|_| Error::Internal)?;
        if local.start.is_some() {
            return Err(Error::Internal);
        }
        let now = local.now.checked_add(elapsed).ok_or(Error::Internal)?;
        local.advance_to(now)?;
        local.sweep(256);
        Ok(())
    }

    /// Inspect [usage](crate::Usage) after refreshing the automatic clock.
    /// Manual clocks move only on [`Self::advance`]. This read doesn't sweep holds.
    ///
    /// # Errors
    /// Returns an error if the clock or store is unavailable.
    pub fn usage(&self, key: &K) -> Result<crate::Usage, Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh()?;
        local.buckets.usage(key)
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

    /// Reserve all payers together. Metered amounts must match their limits.
    ///
    /// # Errors
    /// Preserves quota denials and retry hints. Invalid mappings, exhausted
    /// IDs and store failures reject admission before dispatch.
    pub async fn reserve<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
    ) -> Result<Reservation<K, N>, ReserveError<K>> {
        self.reserve_configured(amounts, limits, BTreeMap::new())
            .await
    }

    /// Reserve with the expected plan for each published key. Omit static
    /// keys from `configs`. Published charge mappings override the default.
    ///
    /// # Errors
    /// Returns [`crate::Recovery::RefreshPlan`] on a missing, extra or mismatched plan.
    /// Other errors match [`Self::reserve`].
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "Match Redis and acquire only when polled"
    )]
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
        let started = Instant::now();
        let lifetime_ms =
            u32::try_from(self.ttl.as_millis()).map_err(|_| Error::InvalidDuration)?;
        let local = self.local.clone();
        let debits = Buckets::prepare(&amounts);
        let mut state = local.lock().map_err(|_| Error::Internal)?;
        let start = state.telemetry.enabled().then_some(started);
        let result = state.open(debits, &configs, self.ttl);
        state.telemetry.attempt("reserve", start);
        state.telemetry.admission(&result);
        if let Err(ReserveError::Failed(error)) = &result {
            state.telemetry.memory_failure("reserve", *error);
        }
        let ticket = result?;
        state.telemetry.reserved();
        let admitted = state.now;
        let started = state.start.map(|_| started);
        drop(state);
        let lease = Lease::new(
            amounts,
            configs,
            LocalLease {
                local,
                admitted,
                started,
                id: ticket.1,
                lifetime_ms: AtomicU32::new(lifetime_ms),
            },
        );
        Reservation::bind(lease, limits, MARGIN, self.charge, Ok(charges)).map_err(Into::into)
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "Administration takes effect on first poll"
)]
impl<K: Bucket + Send + Sync + 'static> QuotaAdmin<K> for MemoryClient<K> {
    const CAPABILITIES: Capabilities = Capabilities::MEMORY;
    #[expect(clippy::unused_async_trait_impl, reason = "Publish on first poll")]
    async fn publish_schedule(
        &self,
        id: u32,
        schedule: crate::Schedule,
    ) -> std::result::Result<(), Error> {
        self.publish_schedule(id, schedule)
    }

    async fn publish(&self, key: K, plan: BucketConfig) -> Result<(), Error> {
        self.publish(key, plan)
    }

    async fn create_grant(&self, key: K) -> Result<(), Error> {
        self.create_grant(key)
    }

    async fn close_allowance(&self, key: K) -> Result<(), Error> {
        self.close_allowance(key)
    }

    async fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        self.finalize_grant(key)
    }

    async fn retire_allowance(&self, key: &K) -> Result<bool, Error> {
        self.retire_allowance(key)
    }
}

impl<K: Bucket + Send + Sync + 'static> QuotaClient<K> for MemoryClient<K> {
    fn reserve_configured<const N: usize>(
        &self,
        amounts: BTreeMap<K, u64>,
        limits: [u64; N],
        configs: BTreeMap<K, BucketConfig>,
    ) -> impl Future<Output = Result<Reservation<K, N>, ReserveError<K>>> + Send {
        self.reserve_configured(amounts, limits, configs)
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "Read the snapshot on first poll"
)]
impl<K: Bucket + Send + Sync> crate::QuotaReporter<K> for MemoryClient<K> {
    async fn report(&self, keys: &[K]) -> Result<crate::QuotaReport<K>, Error> {
        let mut local = self.local.lock().map_err(|_| Error::Unavailable)?;
        local.refresh()?;
        local.buckets.report(keys)
    }
}
