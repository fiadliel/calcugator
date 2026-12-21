//! Retryable, asynchronous quota reservations with store-owned expiry.
//! One worker owns each ID. Retrying an RPC never authorizes duplicate work.

use crate::Error;
use crate::ReserveError;
use crate::memory::{Buckets, MemoryHold};
use crate::{Bucket, BucketConfig, GrantSettlement};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

/// Globally unique within the backend. Never recycle an ID for new work.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReservationId {
    /// Backend clock at issuance in milliseconds. Immutable part of the ID.
    pub issued_ms: u64,
    /// Unique per operation, generated before the first reservation attempt.
    pub nonce: u128,
}

/// Maximum age for first admission. Longer leases extend receipt retention.
pub const REPLAY_WINDOW: Duration = Duration::from_secs(60);

/// Maximum total lifetime from admission, including renewals, in whole milliseconds.
pub const MAX_LEASE_TTL: Duration = Duration::from_millis(u32::MAX as u64);

/// Validate a lease lifetime or renewal target before contacting a store.
///
/// # Errors
/// Returns [`Error::InvalidDuration`] unless the duration is a positive whole
/// number of milliseconds within [`MAX_LEASE_TTL`].
pub fn validate_ttl(ttl: Duration) -> Result<(), Error> {
    if ttl.is_zero() || ttl > MAX_LEASE_TTL || !ttl.subsec_nanos().is_multiple_of(1_000_000) {
        return Err(Error::InvalidDuration);
    }
    Ok(())
}

impl ReservationId {
    fn cutoff(self) -> Duration {
        Duration::from_millis(self.issued_ms) + REPLAY_WINDOW
    }

    fn validate(self, now: Duration) -> Result<(), Error> {
        if now < Duration::from_millis(self.issued_ms) || now >= self.cutoff() {
            return Err(Error::OutsideWindow);
        }
        Ok(())
    }
}

/// The entire request is immutable across attempts, including settlement retries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request<K> {
    /// Chosen before the first attempt so a lost reply can be recovered.
    pub id: ReservationId,
    /// Positive whole milliseconds up to [`MAX_LEASE_TTL`], starting at admission.
    pub ttl: Duration,
    /// Maximum debit for each payer. At least one payer is required.
    pub amounts: BTreeMap<K, u64>,
    /// Expected published plans. Omit keys that use static policies.
    pub configs: BTreeMap<K, BucketConfig>,
}

// A configuration for an absent payer cannot be represented in the Redis
// payer tuples. Both stores reject it before looking up a replay receipt.
pub(crate) fn extra_config<'a, K: Ord>(
    amounts: &BTreeMap<K, u64>,
    configs: &'a BTreeMap<K, BucketConfig>,
) -> Option<&'a K> {
    configs.keys().find(|key| !amounts.contains_key(*key))
}

impl<K: Bucket> Request<K> {
    /// Check the common request shape. Stores must also validate supported
    /// policies, numeric limits and published plans.
    ///
    /// # Errors
    /// Rejects invalid lifetimes, empty amounts and plans for absent payers.
    pub fn validate(&self) -> Result<(), ReserveError<K>> {
        validate_ttl(self.ttl)?;
        if self.amounts.is_empty() {
            return Err(Error::InvalidBucket.into());
        }
        if let Some(key) = extra_config(&self.amounts, &self.configs) {
            return Err(ReserveError::denied(key, crate::Recovery::RefreshPlan));
        }
        Ok(())
    }
}

/// Terminal receipts are retained for the entire replay window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// The original usage report was accepted.
    Settled,
    /// Expiry charges maximum usage and releases concurrency slots on sweep.
    Expired,
}

/// Result of either a new reservation or a replay.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum Status {
    /// Remaining time at the store. Count from the start of this RPC locally
    /// and allow a safety margin for clock drift before dispatching.
    Open {
        /// Replays do not extend the deadline.
        remaining: Duration,
    },
    /// No more work may start under this ID.
    Closed(Outcome),
}

/// Atomic, retryable operations. Implementations must serialize changes across
/// all payers and the reservation record. Dropping an RPC future can lose
/// its reply even when the change has committed.
pub trait QuotaStore<K>: Send + Sync {
    /// Remaining time on a locally controlled clock. Remote stores use the
    /// default to measure elapsed time from the start of the reserve RPC.
    /// Manual stores must return zero for unknown or closed IDs. This method
    /// runs on the dispatch path and must never perform network I/O.
    fn local_remaining(&self, _id: ReservationId) -> Option<Duration> {
        None
    }

    /// Reserve once or return the existing status. Only an open lease
    /// permits work, and only for the original worker.
    fn reserve(
        &self,
        request: &Request<K>,
    ) -> impl Future<Output = Result<Status, ReserveError<K>>> + Send;

    /// Extend an open lease to at least `lifetime` from original admission.
    /// Keep the request unchanged. Retry the same target after a lost reply.
    /// Targets must be positive whole milliseconds up to [`MAX_LEASE_TTL`].
    /// Only an open response permits continued work by the original owner.
    fn renew(
        &self,
        request: &Request<K>,
        lifetime: Duration,
    ) -> impl Future<Output = Result<Status, Error>> + Send;

    /// Close once with a complete usage report. An identical retry returns
    /// the same outcome. At the deadline expiry wins, even before a sweep.
    fn settle(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> impl Future<Output = Result<Outcome, Error>> + Send;

    /// Record verified actual usage, including overruns on positive consumable
    /// debits. Zero debits and concurrent slots retain their original bounds.
    /// Retry with the same method and report. Never race automatic settlement.
    /// [`Error::BalanceOverflow`] leaves the lease open for reconciliation.
    fn settle_actual(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> impl Future<Output = Result<Outcome, Error>> + Send;

    /// Process at most `limit` due holds, stale receipts or idle buckets and return the count.
    /// The caller must schedule repeated sweeps independently of workers.
    fn sweep(&self, limit: NonZeroUsize) -> impl Future<Output = Result<usize, Error>> + Send;
}

/// Immutable settlement payload. Retry by sending this same report again.
pub struct SettlementReport<K, S> {
    pub(crate) store: Arc<S>,
    request: Request<K>,
    usage: BTreeMap<K, u64>,
}

impl<K, S: QuotaStore<K>> SettlementReport<K, S> {
    /// Submit the original request and final usage.
    ///
    /// # Errors
    /// Propagates backend and protocol errors.
    pub async fn send(&self) -> Result<Outcome, Error> {
        self.store.settle(&self.request, &self.usage).await
    }
}

impl<K: Bucket> SettlementReport<K, MemoryStore<K>> {
    /// Settle immediately on the in-process backend.
    ///
    /// # Errors
    /// Propagates the same errors as asynchronous settlement.
    pub fn send_now(&self) -> Result<Outcome, Error> {
        self.store.settle_now(&self.request, &self.usage)
    }
}

pub(crate) mod reservation;

pub(crate) type Renewal<'a> =
    std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

// Keep the original request in the same owner for renewal and eventual settlement.
pub(crate) trait LeaseControl<K>: Send + Sync {
    fn remaining(&self) -> Duration;
    fn renew(&self, lifetime: Duration) -> Renewal<'_>;
    fn close(self: Box<Self>, usage: BTreeMap<K, u64>);
}

struct StoreLease<K, S, F> {
    store: Arc<S>,
    request: Request<K>,
    deadline: Mutex<Deadline>,
    close: F,
}

#[derive(Clone, Copy)]
enum Deadline {
    Real {
        sampled: std::time::Instant,
        until: std::time::Instant,
    },
    Manual,
    Closed,
}

impl<K: Send + Sync, S: QuotaStore<K>, F> LeaseControl<K> for StoreLease<K, S, F>
where
    F: FnOnce(SettlementReport<K, S>) + Send + Sync,
{
    fn remaining(&self) -> Duration {
        let Ok(deadline) = self.deadline.lock().map(|guard| *guard) else {
            return Duration::ZERO;
        };
        match deadline {
            Deadline::Real { until, .. } => {
                until.saturating_duration_since(std::time::Instant::now())
            }
            Deadline::Manual => self
                .store
                .local_remaining(self.request.id)
                .unwrap_or_default(),
            Deadline::Closed => Duration::ZERO,
        }
    }

    fn renew(&self, lifetime: Duration) -> Renewal<'_> {
        Box::pin(async move {
            let started = std::time::Instant::now();
            let reply = self.store.renew(&self.request, lifetime).await;
            let mut deadline = self.deadline.lock().map_err(|_| Error::Internal)?;
            match reply {
                Ok(Status::Open { remaining }) => {
                    match *deadline {
                        Deadline::Closed => return Err(Error::Closed),
                        // A newer sample can reveal a forward clock jump. Never
                        // replace it with an older reply delivered out of order.
                        Deadline::Real { sampled, .. } if started >= sampled => {
                            *deadline = Deadline::Real {
                                sampled: started,
                                until: started
                                    .checked_add(remaining)
                                    .ok_or(Error::InvalidDuration)?,
                            };
                        }
                        Deadline::Manual | Deadline::Real { .. } => {}
                    }
                    Ok(())
                }
                Ok(Status::Closed(_)) => {
                    *deadline = Deadline::Closed;
                    Err(Error::Closed)
                }
                Err(error) => {
                    if matches!(
                        error,
                        Error::OutsideWindow | Error::Unknown | Error::Conflict | Error::Closed
                    ) {
                        *deadline = Deadline::Closed;
                    }
                    Err(error)
                }
            }
        })
    }

    fn close(self: Box<Self>, usage: BTreeMap<K, u64>) {
        (self.close)(SettlementReport {
            store: self.store,
            request: self.request,
            usage,
        });
    }
}

/// A single dispatch right. Dropping without a usage report charges the maximum.
/// The close handler must never panic or block on network I/O.
#[must_use]
pub struct Lease<K> {
    pub(crate) configs: BTreeMap<K, BucketConfig>,
    amounts: BTreeMap<K, u64>,
    control: Option<Box<dyn LeaseControl<K>>>,
}

impl<K: Bucket + Send + Sync + 'static> Lease<K> {
    pub(crate) fn new(
        amounts: BTreeMap<K, u64>,
        configs: BTreeMap<K, BucketConfig>,
        control: impl LeaseControl<K> + 'static,
    ) -> Self {
        Self {
            amounts,
            configs,
            control: Some(Box::new(control)),
        }
    }

    /// Acquire once and retry one ambiguous reply with identical terms.
    /// Only call once per ID. The close handler can settle locally or enqueue a report.
    ///
    /// # Errors
    /// Rejects closed leases and propagates denials and backend errors.
    /// An ambiguous first attempt never becomes a definitive denial.
    pub async fn acquire<S: QuotaStore<K> + 'static>(
        store: Arc<S>,
        request: Request<K>,
        close: impl FnOnce(SettlementReport<K, S>) + Send + Sync + 'static,
    ) -> Result<Self, ReserveError<K>> {
        request.validate()?;
        let mut started = std::time::Instant::now();
        let reply = match store.reserve(&request).await {
            Err(ReserveError::Failed(Error::Unavailable)) => {
                started = std::time::Instant::now();
                match store.reserve(&request).await {
                    Err(ReserveError::Denied { .. } | ReserveError::Failed(Error::Overloaded)) => {
                        return Err(Error::Unavailable.into());
                    }
                    result => result?,
                }
            }
            result => result?,
        };
        let Status::Open { remaining } = reply else {
            return Err(Error::Closed.into());
        };
        let id = request.id;
        let deadline = if store.local_remaining(id).is_some() {
            Deadline::Manual
        } else {
            Deadline::Real {
                sampled: started,
                until: started
                    .checked_add(remaining)
                    .ok_or(Error::InvalidDuration)?,
            }
        };
        let lease = Self::new(
            request.amounts.clone(),
            request.configs.clone(),
            StoreLease {
                store,
                request,
                deadline: Mutex::new(deadline),
                close,
            },
        );
        if lease.remaining().is_zero() {
            lease.settle(|_, _| 0)?;
            return Err(Error::Closed.into());
        }
        Ok(lease)
    }

    /// Time left on the manual clock, or a conservative estimate measured
    /// from the start of the successful RPC for remote stores.
    /// Allow a clock margin and check again before each external dispatch.
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.control
            .as_ref()
            .map_or(Duration::ZERO, |control| control.remaining())
    }

    /// Request a total lifetime from admission, including time already used.
    /// Returns the confirmed time remaining. Retry the same target after a lost reply.
    /// Renewal never resets usage or permits another owner to dispatch.
    ///
    /// # Errors
    /// Returns [`Error::InvalidDuration`] for invalid targets, [`Error::Closed`]
    /// on a terminal lease, or the store error. A timeout can hide a commit.
    pub async fn renew(&self, lifetime: Duration) -> Result<Duration, Error> {
        validate_ttl(lifetime)?;
        self.control
            .as_ref()
            .ok_or(Error::Closed)?
            .renew(lifetime)
            .await?;
        let remaining = self.remaining();
        if remaining.is_zero() {
            Err(Error::Closed)
        } else {
            Ok(remaining)
        }
    }

    /// Report actual usage for every reserved payer. If any amount is invalid,
    /// charge the full lease. A panic while computing usage also keeps the debit.
    /// Success means the close handler received the report. Delivery may still be pending.
    ///
    /// # Errors
    /// Returns [`Error::InvalidUsage`] after submitting the full debit if any
    /// payer exceeds its maximum.
    pub fn settle(mut self, usage: impl Fn(&K, u64) -> u64) -> Result<(), Error> {
        let mut report = BTreeMap::new();
        for (key, &max) in &self.amounts {
            let used = usage(key, max);
            if used > max {
                return Err(Error::InvalidUsage);
            }
            report.insert(key.clone(), used);
        }
        if let Some(control) = self.control.take() {
            control.close(report);
        }
        Ok(())
    }
}

impl<K> Drop for Lease<K> {
    fn drop(&mut self) {
        if let Some(control) = self.control.take() {
            control.close(std::mem::take(&mut self.amounts));
        }
    }
}

/// Selects the usage bounds and is part of an accepted settlement's identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    /// Every debit is bounded by the reservation.
    Strict,
    /// Positive consumable debits may exceed their reserved maxima.
    Actual,
}

impl Settlement {
    /// Check exact payer coverage and per-payer usage bounds. The store
    /// still checks balance overflow and receipt replay precedence.
    #[must_use]
    pub fn valid<K: Bucket>(
        self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
        limit: u64,
    ) -> bool {
        usage.len() == request.amounts.len()
            && request.amounts.iter().all(|(key, &maximum)| {
                usage.get(key).is_some_and(|&used| {
                    used <= limit
                        && (used <= maximum
                            || (self == Self::Actual
                                && maximum > 0
                                && !matches!(key.policy(), crate::Policy::Concurrent { .. })))
                })
            })
    }
}

enum Phase<K: Bucket> {
    Open(MemoryHold<K>),
    Settled(Settlement, BTreeMap<K, u64>),
    Expired,
}

struct Record<K: Bucket> {
    request: Request<K>,
    admitted: Duration,
    deadline: Duration,
    phase: Phase<K>,
}

struct State<K: Bucket> {
    now: Duration,
    buckets: Arc<Buckets<K>>,
    records: BTreeMap<ReservationId, Record<K>>,
    // Include terminal receipts, even when the entire hold was refunded.
    references: BTreeMap<K, usize>,
    deadlines: BTreeSet<(Duration, ReservationId)>,
}

/// Deterministic reference backend. Time only moves via [`Self::advance`].
/// Sweep also evicts stale receipts. All operations complete on first poll.
pub struct MemoryStore<K: Bucket> {
    state: Mutex<State<K>>,
    telemetry: crate::Telemetry,
}

impl<K: Bucket> Default for MemoryStore<K> {
    fn default() -> Self {
        Self {
            telemetry: crate::Telemetry::default(),
            state: Mutex::new(State {
                now: Duration::ZERO,
                buckets: Buckets::new(),
                records: BTreeMap::new(),
                references: BTreeMap::new(),
                deadlines: BTreeSet::new(),
            }),
        }
    }
}

impl<K: Bucket> MemoryStore<K> {
    /// Enable best-effort observations before sharing this store.
    #[must_use]
    pub fn with_telemetry(mut self, telemetry: crate::Telemetry) -> Self {
        self.telemetry = telemetry;
        self
    }

    fn lock(&self) -> Result<MutexGuard<'_, State<K>>, Error> {
        self.state.lock().map_err(|_| Error::Unavailable)
    }

    /// Activate a grant on the manual clock.
    ///
    /// # Errors
    /// Rejects closed, expired or invalid grants and unavailable accounting.
    pub fn create_grant(&self, key: K) -> Result<(), Error> {
        self.lock()?.buckets.create_grant(key)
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
        self.lock()?.buckets.register_calendar(id, calendar)?;
        Ok(self)
    }

    /// Read the authoritative UTC schedule, including its period ID and provenance.
    ///
    /// # Errors
    /// Returns an error if the store cannot be read.
    pub fn schedule(&self, id: u32) -> std::result::Result<Option<crate::Schedule>, Error> {
        self.lock()?.buckets.schedule(id)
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
        self.lock()?.buckets.publish_schedule(id, schedule)
    }

    /// Publish a plan for future reservations. Existing leases keep their terms.
    ///
    /// # Errors
    /// Rejects stale or conflicting revisions, changes of policy kind or
    /// window geometry, and unavailable accounting.
    pub fn publish(&self, key: K, config: BucketConfig) -> Result<(), Error> {
        self.lock()?.buckets.publish(key, config)
    }

    /// Permanently reject new work for this allowance. Existing leases can settle.
    ///
    /// # Errors
    /// Rejects other policies and unavailable accounting.
    pub fn close_allowance(&self, key: K) -> Result<(), Error> {
        self.lock()?.buckets.close_allowance(key)
    }

    /// Close a grant and retain its balance until explicit retirement.
    /// See [`crate::QuotaAdmin::finalize_grant`] for the settlement sequence.
    ///
    /// # Errors
    /// Rejects missing or ordinarily closed grants, invalid keys and backend failures.
    pub fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        self.lock()?.buckets.finalize_grant(key)
    }

    /// Retire a closed allowance. Sweep and retry if receipts still exist.
    ///
    /// # Errors
    /// Rejects active keys and unavailable accounting.
    pub fn retire_allowance(&self, key: &K) -> Result<bool, Error> {
        let state = self.lock()?;
        state
            .buckets
            .retire_allowance(key, state.references.contains_key(key))
    }

    /// Issue an ID using the store clock and a unique caller-provided nonce.
    ///
    /// # Errors
    /// Fails if the clock is out of range or accounting is unavailable.
    pub fn issue(&self, nonce: u128) -> Result<ReservationId, Error> {
        let issued_ms = self
            .lock()?
            .now
            .as_millis()
            .try_into()
            .map_err(|_| Error::InvalidDuration)?;
        Ok(ReservationId { issued_ms, nonce })
    }

    /// Advance the backend clock, refill tokens and reset elapsed windows.
    /// Due holds still exclude token refill and occupy slots until swept.
    ///
    /// # Errors
    /// Returns an error on clock overflow or poisoned accounting state.
    pub fn advance(&self, elapsed: Duration) -> Result<(), Error> {
        let mut state = self.lock()?;
        let now = state
            .now
            .checked_add(elapsed)
            .ok_or(Error::InvalidDuration)?;
        state
            .buckets
            .advance_to(now, 0)
            .map_err(|_| Error::Unavailable)?;
        state.now = now;
        Ok(())
    }

    /// Inspect [usage](crate::Usage) at the current manual clock without sweeping.
    ///
    /// # Errors
    /// Returns [`Error::Unavailable`] if the store lock is poisoned.
    pub fn usage(&self, key: &K) -> Result<crate::Usage, Error> {
        self.lock()?.buckets.usage(key)
    }
}

impl<K: Bucket> State<K> {
    fn existing(&mut self, request: &Request<K>) -> Result<&mut Record<K>, Error> {
        request
            .validate()
            .map_err(ReserveError::into_receipt_error)?;
        let Some(record) = self.records.get_mut(&request.id) else {
            request.id.validate(self.now)?;
            return Err(Error::Unknown);
        };
        Ok(record)
    }
}

impl<K: Bucket> Record<K> {
    // A replay cannot extend retention by supplying a different TTL.
    fn cutoff(&self) -> Duration {
        self.request.id.cutoff().max(self.deadline)
    }

    fn status(&self, request: &Request<K>, now: Duration) -> Result<Status, Error> {
        if now >= self.cutoff() {
            return Err(Error::OutsideWindow);
        }
        if self.request != *request {
            return Err(Error::Conflict);
        }
        Ok(match self.phase {
            Phase::Settled(..) => Status::Closed(Outcome::Settled),
            Phase::Open(_) if now < self.deadline => Status::Open {
                remaining: self.deadline.saturating_sub(now),
            },
            Phase::Open(_) | Phase::Expired => Status::Closed(Outcome::Expired),
        })
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "The reference backend commits on first poll, never at future construction"
)]
impl<K: Bucket + Send + Sync> QuotaStore<K> for MemoryStore<K> {
    fn local_remaining(&self, id: ReservationId) -> Option<Duration> {
        Some(
            self.lock()
                .map_or(Duration::ZERO, |state| match state.records.get(&id) {
                    Some(record) if matches!(record.phase, Phase::Open(_)) => {
                        record.deadline.saturating_sub(state.now)
                    }
                    _ => Duration::ZERO,
                }),
        )
    }

    async fn reserve(&self, request: &Request<K>) -> Result<Status, ReserveError<K>> {
        let start = self.telemetry.start();
        let result = self.reserve_now(request);
        self.telemetry.attempt("reserve", start);
        self.telemetry.admission(&result);
        if let Err(ReserveError::Failed(error)) = &result {
            self.telemetry.memory_failure("reserve", *error);
        }
        result
    }

    async fn renew(&self, request: &Request<K>, lifetime: Duration) -> Result<Status, Error> {
        let start = self.telemetry.start();
        let result = self.renew_now(request, lifetime);
        self.telemetry.attempt("renew", start);
        if let Err(error) = result {
            self.telemetry.memory_failure("renew", error);
        }
        result
    }

    async fn settle(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> Result<Outcome, Error> {
        self.settle_now(request, usage)
    }
    async fn settle_actual(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> Result<Outcome, Error> {
        self.submit(request, usage, Settlement::Actual)
    }

    async fn sweep(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        self.sweep_now(limit)
    }
}

impl<K: Bucket> MemoryStore<K> {
    fn reserve_now(&self, request: &Request<K>) -> Result<Status, ReserveError<K>> {
        let mut state = self.lock()?;
        request.validate()?;
        if let Some(record) = state.records.get(&request.id) {
            return record.status(request, state.now).map_err(Into::into);
        }
        request.id.validate(state.now)?;
        let admitted = state.now;
        let deadline = admitted
            .checked_add(request.ttl)
            .ok_or(Error::InvalidDuration)?;
        let hold = state
            .buckets
            .reserve_configured(Buckets::prepare(&request.amounts), &request.configs)?;
        for key in request.amounts.keys() {
            if matches!(
                key.policy(),
                crate::Policy::Allowance { .. } | crate::Policy::Grant { .. }
            ) {
                *state.references.entry(key.clone()).or_default() += 1;
            }
        }
        state.deadlines.insert((deadline, request.id));
        state.records.insert(
            request.id,
            Record {
                request: request.clone(),
                admitted,
                deadline,
                phase: Phase::Open(hold),
            },
        );
        self.telemetry.reserved();
        Ok(Status::Open {
            remaining: deadline.saturating_sub(state.now),
        })
    }

    /// Commit the same report synchronously from a local cleanup handler.
    ///
    /// # Errors
    /// Reports invalid usage, expired IDs, conflicting replays or store failure.
    pub fn settle_now(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> Result<Outcome, Error> {
        self.submit(request, usage, Settlement::Strict)
    }

    fn submit(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
        mode: Settlement,
    ) -> Result<Outcome, Error> {
        let start = self.telemetry.start();
        let result = self.commit(request, usage, mode);
        self.telemetry.attempt("settle", start);
        self.telemetry.settlement_result(result);
        if let Err(error) = result {
            self.telemetry.memory_failure("settle", error);
        }
        result
    }

    fn renew_now(&self, request: &Request<K>, lifetime: Duration) -> Result<Status, Error> {
        validate_ttl(lifetime)?;
        let mut state = self.lock()?;
        let now = state.now;
        let record = state.existing(request)?;
        let status = record.status(request, now)?;
        if let Status::Closed(_) = status {
            return Ok(status);
        }
        let target = record
            .admitted
            .checked_add(lifetime)
            .ok_or(Error::InvalidDuration)?;
        if target <= record.deadline {
            return Ok(status);
        }
        let old = std::mem::replace(&mut record.deadline, target);
        state.deadlines.remove(&(old, request.id));
        state.deadlines.insert((target, request.id));
        Ok(Status::Open {
            remaining: target.saturating_sub(now),
        })
    }

    fn commit(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
        mode: Settlement,
    ) -> Result<Outcome, Error> {
        let mut state = self.lock()?;
        let now = state.now;
        let record = state.existing(request)?;
        if let Status::Closed(outcome) = record.status(request, now)? {
            if let Phase::Settled(accepted, original) = &record.phase
                && (*accepted != mode || original != usage)
            {
                return Err(Error::Conflict);
            }
            return Ok(outcome);
        }
        if !mode.valid(request, usage, crate::Capabilities::MEMORY.max_units) {
            return Err(Error::InvalidUsage);
        }
        let Phase::Open(hold) = &mut record.phase else {
            return Err(Error::Unavailable);
        };
        let actual: Vec<_> = hold.amounts.iter().map(|(key, _, _)| usage[key]).collect();
        let refunds = hold.release(Some(&actual))?;
        record.phase = Phase::Settled(mode, usage.clone());
        let deadline = record.deadline;
        let cutoff = record.cutoff();
        state.deadlines.remove(&(deadline, request.id));
        state.deadlines.insert((cutoff, request.id));
        self.telemetry.settled(refunds);
        Ok(Outcome::Settled)
    }

    /// Reclaim due entries without scheduling a task.
    ///
    /// # Errors
    /// Reports an unavailable store.
    pub fn sweep_now(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        let start = self.telemetry.start();
        let result = self.cleanup(limit);
        self.telemetry.attempt("sweep", start);
        if let Err(error) = result {
            self.telemetry.memory_failure("sweep", error);
        }
        result
    }

    fn cleanup(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        let mut state = self.lock()?;
        let mut expired = 0;
        let mut count = 0;
        while count < limit.get() {
            let Some(&(deadline, id)) = state.deadlines.first() else {
                break;
            };
            if deadline > state.now {
                break;
            }
            let record = state.records.get_mut(&id).ok_or(Error::Unavailable)?;
            if let Phase::Open(hold) = &mut record.phase {
                hold.release(None)?;
                record.phase = Phase::Expired;
                expired += 1;
            }
            let cutoff = record.cutoff();
            state.deadlines.pop_first();
            if state.now >= cutoff {
                let removed = state.records.remove(&id).ok_or(Error::Unavailable)?;
                for key in removed.request.amounts.keys() {
                    if let Some(count) = state.references.get_mut(key) {
                        *count -= 1;
                        if *count == 0 {
                            state.references.remove(key);
                            if let crate::Policy::Grant {
                                create_before_ms, ..
                            } = key.policy()
                            {
                                state.buckets.last_receipt(key, create_before_ms)?;
                            }
                        }
                    }
                }
            } else {
                state.deadlines.insert((cutoff, id));
            }
            count += 1;
        }
        if count < limit.get() {
            count += state.buckets.sweep_grants(limit.get() - count, |key| {
                state.references.contains_key(key)
            })?;
        }
        self.telemetry.cleanup(count, expired);
        Ok(count)
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "Read the snapshot on first poll"
)]
impl<K: Bucket + Send + Sync> crate::QuotaReporter<K> for MemoryStore<K> {
    async fn report(&self, keys: &[K]) -> Result<crate::QuotaReport<K>, Error> {
        self.lock()?.buckets.report(keys)
    }
}
