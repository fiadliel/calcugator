//! Optional Redis backend. Use a dedicated namespace on one writable primary.
mod client;
mod connection;
mod delivery;
mod sweeper;
pub use client::{RedisClient, SettlementTiming};
pub use delivery::SettlementStats;
pub use sweeper::{SweepBacklog, SweeperConfig};

use crate::{
    Bucket, BucketConfig, Capabilities, Charge, Error, GrantSettlement, Recovery, ReserveError,
    leases::{Outcome, QuotaStore, REPLAY_WINDOW, Request, ReservationId, Settlement, Status},
    load::{Class, Limiter, StoreLimits, StoreLoad},
};
use redis::{Client, Script};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

/// Canonical payer identity, unique across all bucket types in a namespace.
pub trait RedisKey: Bucket {
    /// Stable, injective encoding shared by every participating process.
    fn redis_key(&self) -> String;
}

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

type ClockRead = tokio::sync::OnceCell<Result<u64, Error>>;

/// All operations run in a single Redis script in the namespace's hash slot.
pub struct RedisStore {
    limiter: Option<Box<Limiter>>,
    client: Client,
    connections: connection::Connections,
    sample: Mutex<Option<Sample>>,
    refresh: Mutex<Weak<ClockRead>>,
    script: Script,
    #[cfg(feature = "calendar")]
    calendars: BTreeMap<u32, crate::Calendar>,
    prefix: String,
    telemetry: crate::Telemetry,
}

/// Connection and key isolation settings for a Redis quota store.
#[derive(Clone, Copy)]
pub struct RedisConfig<'a> {
    /// Redis connection URL.
    pub url: &'a str,
    /// Dedicated ASCII identifier for one policy and set of bucket limits.
    pub namespace: &'a str,
}

impl RedisStore {
    /// Create a lazy client. Namespace must be a nonempty ASCII identifier.
    ///
    /// # Errors
    /// Invalid namespace or URL.
    pub fn new(config: RedisConfig<'_>) -> Result<Self, Error> {
        let RedisConfig { url, namespace } = config;
        if namespace.is_empty()
            || !namespace
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(Error::InvalidBucket);
        }
        Ok(Self {
            limiter: None,
            client: Client::open(url).map_err(|_| Error::Backend)?,
            connections: connection::Connections::default(),
            sample: Mutex::default(),
            refresh: Mutex::default(),
            script: Script::new(include_str!("leases.lua")),
            telemetry: crate::Telemetry::default(),
            #[cfg(feature = "calendar")]
            calendars: BTreeMap::new(),
            prefix: format!("calcugator:{{{namespace}}}:v1"),
        })
    }

    /// Bound concurrent calls and waiting tasks before sharing this store.
    /// Each remote script call uses one permit, including client background work.
    /// Without this option, the store applies no local limit.
    ///
    /// # Errors
    /// Returns [`Error::InvalidLimits`] for zero or excessive execution limits,
    /// an unsupported queue size or an unrepresentable wait duration.
    pub fn with_limits(mut self, limits: StoreLimits) -> Result<Self, Error> {
        self.limiter = Some(Limiter::new(limits, usize::MAX)?);
        Ok(self)
    }

    /// Read local queue and saturation metrics, if limits were enabled.
    #[must_use]
    pub fn load(&self) -> Option<StoreLoad> {
        self.limiter.as_deref().map(Limiter::snapshot)
    }

    /// Resolve missing or expired windows on demand. Configure before
    /// sharing the store with clients. Existing active windows always win.
    #[cfg(feature = "calendar")]
    #[must_use]
    pub fn with_calendar(mut self, id: u32, calendar: crate::Calendar) -> Self {
        self.calendars.insert(id, calendar);
        self
    }

    /// Enable best-effort telemetry for this store and clients sharing it.
    #[must_use]
    pub fn with_telemetry(mut self, telemetry: crate::Telemetry) -> Self {
        self.telemetry = telemetry;
        self
    }

    fn classify(error: &redis::RedisError) -> Error {
        if error.is_io_error() {
            Error::Unavailable
        } else {
            Error::Backend
        }
    }

    async fn call(&self, args: [&str; 6]) -> Result<(String, u64, usize), Error> {
        if args[0] != "reserve" {
            return self.invoke(args).await;
        }
        // Only a new admission returns a clock sample. On denial the
        // third field is still the payer index, including calendar misses.
        let started = Instant::now();
        let (code, value, third): (String, u64, u64) = self.invoke(args).await?;
        if matches!(code.as_str(), "open" | "reserved") {
            if third != 0 {
                self.remember(Sample {
                    started,
                    issued_ms: third,
                });
            }
            return Ok((code, value, 0));
        }
        Ok((
            code,
            value,
            usize::try_from(third).map_err(|_| Error::Backend)?,
        ))
    }

    async fn invoke<T: redis::FromRedisValue>(&self, args: [&str; 6]) -> Result<T, Error> {
        let class = match args[0] {
            "renew" | "settle" | "settle_actual" => Class::Completion,
            "sweep" | "backlog" => Class::Maintenance,
            _ => Class::Foreground,
        };
        let _permit = Limiter::enter(self.limiter.as_deref(), class).await?;
        let start = self.telemetry.start();
        let result = self.execute(args).await;
        if self.telemetry.enabled() {
            // Only fixed operation labels may leave the store.
            let op = match args[0] {
                "reserve" => "reserve",
                "settle" | "settle_actual" => "settle",
                "renew" => "renew",
                "sweep" => "sweep",
                "time" => "time",
                "report" | "usage" | "available" | "backlog" => "read",
                _ => "admin",
            };
            self.telemetry.attempt(op, start);
            if let Err(error) = &result {
                self.telemetry.failure(
                    op,
                    if *error == Error::Unavailable {
                        "unavailable"
                    } else {
                        "backend"
                    },
                );
            }
        }
        result
    }

    async fn execute<T: redis::FromRedisValue>(&self, args: [&str; 6]) -> Result<T, Error> {
        let (generation, mut connection) = self
            .connections
            .acquire(&self.telemetry, async || {
                self.client
                    .get_multiplexed_async_connection()
                    .await
                    .map_err(|error| Self::classify(&error))
            })
            .await?;
        let mut call = self.script.prepare_invoke();
        for suffix in [
            "buckets",
            "records",
            "deadlines",
            "clock",
            "cleanup",
            "configs",
            "refs",
            "schedules",
        ] {
            call.key(format!("{}:{suffix}", self.prefix));
        }
        for arg in args {
            call.arg(arg);
        }
        call.arg(REPLAY_WINDOW.as_millis().to_string());
        if self.telemetry.enabled() {
            call.arg("observe");
        }
        match call.invoke_async::<T>(&mut connection).await {
            Ok(reply) => Ok(reply),
            Err(error) => {
                let failure = Self::classify(&error);
                if matches!(failure, Error::Unavailable) {
                    self.connections.invalidate(&generation);
                }
                Err(failure)
            }
        }
    }

    /// Issue a timestamp from the Redis clock for a caller-supplied unique nonce.
    ///
    /// # Errors
    /// Returns a transport or backend error if the clock cannot be read.
    pub async fn issue(&self, nonce: u128) -> Result<ReservationId, Error> {
        let started = Instant::now();
        let (_, issued_ms, _) = self.call(["time", "", "", "", "", ""]).await?;
        self.remember(Sample { started, issued_ms });
        Ok(ReservationId { issued_ms, nonce })
    }

    fn remember(&self, sample: Sample) {
        let mut slot = self
            .sample
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_none_or(|old| (old.issued_ms, old.started) < (sample.issued_ms, sample.started))
        {
            *slot = Some(sample);
        }
    }

    fn cached_id(&self, nonce: u128) -> Option<ReservationId> {
        let sample = (*self.sample.lock().ok()?)?;
        sample.fresh(Instant::now()).then_some(ReservationId {
            issued_ms: sample.issued_ms,
            nonce,
        })
    }

    /// Issue an ID using a Redis timestamp sampled less than a second ago.
    /// New admissions refresh the sample. Cold or idle stores fetch Redis time.
    /// Supply a unique nonce for each new request and retain the complete ID
    /// for retries. Use [`Self::issue`] for an explicit clock read.
    ///
    /// # Errors
    /// Returns a transport or backend error if a required clock read fails.
    pub async fn issue_cached(&self, nonce: u128) -> Result<ReservationId, Error> {
        if let Some(id) = self.cached_id(nonce) {
            return Ok(id);
        }
        // Share failures as well as successes. A queue of sequential clock
        // reads during an outage would multiply the reconnect backoff.
        let read = {
            let mut slot = self.refresh.lock().map_err(|_| Error::Internal)?;
            if let Some(id) = self.cached_id(nonce) {
                return Ok(id);
            }
            slot.upgrade()
                .filter(|read| !read.initialized())
                .unwrap_or_else(|| {
                    let read = Arc::new(ClockRead::new());
                    *slot = Arc::downgrade(&read);
                    read
                })
        };
        let issued_ms = *read
            .get_or_init(|| async { self.issue(nonce).await.map(|id| id.issued_ms) })
            .await;
        Ok(ReservationId {
            issued_ms: issued_ms?,
            nonce,
        })
    }

    /// Read the authoritative UTC schedule, including its period ID and provenance.
    ///
    /// # Errors
    /// Returns an error if the store cannot be read.
    pub async fn schedule(&self, id: u32) -> std::result::Result<Option<crate::Schedule>, Error> {
        let (_, raw, _): (String, String, usize) = self
            .invoke(["read_schedule", &id.to_string(), "", "", "", ""])
            .await?;
        if raw.is_empty() {
            return Ok(None);
        }
        let (period_id, period, timezone, tzdb_version, starts_at, ends_at, tolerance_secs) =
            serde_json::from_str(&raw).map_err(|_| Error::Backend)?;
        Ok(Some(crate::Schedule {
            period_id,
            period,
            timezone,
            tzdb_version,
            starts_at,
            ends_at,
            tolerance_secs,
        }))
    }

    /// Publish a UTC window. The first proposal for an active period wins.
    ///
    /// # Errors
    /// Rejects invalid windows, stale periods, premature rollover and store failures.
    pub async fn publish_schedule(
        &self,
        id: u32,
        schedule: crate::Schedule,
    ) -> std::result::Result<(), Error> {
        schedule.validate()?;
        let payload = serde_json::to_string(&(
            schedule.period_id,
            schedule.period,
            schedule.timezone,
            schedule.tzdb_version,
            schedule.starts_at,
            schedule.ends_at,
            schedule.tolerance_secs,
        ))
        .map_err(|_| Error::InvalidBucket)?;
        match self
            .call(["schedule", &id.to_string(), "", "", &payload, ""])
            .await?
            .0
            .as_str()
        {
            "schedule_unavailable" => Err(Error::ScheduleUnavailable),
            "published" => Ok(()),
            "revision" => Err(Error::RevisionConflict),
            "incompatible" => Err(Error::InvalidBucket),
            _ => Err(Error::Backend),
        }
    }

    /// Publish an immutable plan for one payer. Repeating the same plan is safe.
    /// Existing leases retain their original terms.
    ///
    /// # Errors
    /// Rejects unsupported policies, incompatible transitions, stale or
    /// conflicting revisions and backend failures.
    pub async fn publish<K: RedisKey + Send + Sync>(
        &self,
        key: K,
        config: BucketConfig,
    ) -> Result<(), Error> {
        let amounts = BTreeMap::from([(key.clone(), 0)]);
        let original = encode(&amounts, &BTreeMap::new())?;
        let plan = encode(&amounts, &BTreeMap::from([(key, config)]))?;
        match self
            .call(["publish", "", "", "", &plan, &original])
            .await?
            .0
            .as_str()
        {
            "published" => Ok(()),
            "closed" => Err(Error::AllowanceClosed),
            "revision" => Err(Error::RevisionConflict),
            "incompatible" => Err(Error::InvalidBucket),
            _ => Err(Error::Backend),
        }
    }

    /// Activate a grant before its exclusive Redis clock deadline.
    ///
    /// # Errors
    /// Rejects closed, expired or invalid grants and backend failures.
    pub async fn create_grant<K: RedisKey + Send + Sync>(&self, key: K) -> Result<(), Error> {
        let payload = encode(&BTreeMap::from([(key, 0)]), &BTreeMap::new())?;
        match self
            .call(["create_grant", "", "", "", &payload, ""])
            .await?
            .0
            .as_str()
        {
            "active" => Ok(()),
            "closed" => Err(Error::AllowanceClosed),
            "incompatible" => Err(Error::InvalidBucket),
            _ => Err(Error::Backend),
        }
    }

    /// Permanently reject new work for this allowance. Existing leases can settle.
    ///
    /// # Errors
    /// Rejects other policies, invalid keys and backend failures.
    pub async fn close_allowance<K: RedisKey + Send + Sync>(&self, key: K) -> Result<(), Error> {
        let payload = encode(&BTreeMap::from([(key, 0)]), &BTreeMap::new())?;
        match self
            .call(["close_allowance", "", "", "", &payload, ""])
            .await?
            .0
            .as_str()
        {
            "closed" => Ok(()),
            "incompatible" => Err(Error::InvalidBucket),
            _ => Err(Error::Backend),
        }
    }

    /// Close a grant and retain its balance until explicit retirement.
    /// See [`crate::QuotaAdmin::finalize_grant`] for the settlement sequence.
    ///
    /// # Errors
    /// Rejects missing or ordinarily closed grants, invalid keys and backend failures.
    pub async fn finalize_grant<K: RedisKey + Sync>(
        &self,
        key: &K,
    ) -> std::result::Result<GrantSettlement, Error> {
        let payload = encode(&BTreeMap::from([(key.clone(), 0)]), &BTreeMap::new())?;
        let (code, spent, held): (String, u64, u64) = self
            .invoke(["finalize_grant", "", "", "", &payload, ""])
            .await?;
        match code.as_str() {
            "balance" => Ok(GrantSettlement::new(spent, held)),
            "closed" => Err(Error::AllowanceClosed),
            "incompatible" => Err(Error::InvalidBucket),
            _ => Err(Error::Backend),
        }
    }

    /// Retire a closed allowance. Grants leave no marker. Sweep and retry
    /// while a creation window or receipt still pins the key.
    ///
    /// # Errors
    /// Rejects active keys, invalid policies and backend failures.
    pub async fn retire_allowance<K: RedisKey + Sync>(&self, key: &K) -> Result<bool, Error> {
        let payload = encode(&BTreeMap::from([(key.clone(), 0)]), &BTreeMap::new())?;
        match self
            .call(["retire_allowance", "", "", "", &payload, ""])
            .await?
            .0
            .as_str()
        {
            "retired" => Ok(true),
            "pending" => Ok(false),
            "incompatible" => Err(Error::InvalidBucket),
            _ => Err(Error::Backend),
        }
    }

    /// Inspect [usage](crate::Usage) in one script call without sweeping expired holds.
    ///
    /// # Errors
    /// Returns an error on invalid limits or a failed Redis call.
    pub async fn usage<K: RedisKey + Sync>(&self, key: &K) -> Result<crate::Usage, Error> {
        use crate::Usage;
        let payload = encode(&BTreeMap::from([(key.clone(), 0)]), &BTreeMap::new())?;
        let (code, capacity, spent, held): (String, u64, u64, u64) =
            self.invoke(["usage", "", "", "", &payload, ""]).await?;
        match code.as_str() {
            "blocked" => Ok(Usage::Blocked),
            "balance" => Ok(Usage::Balance {
                capacity,
                spent,
                held,
            }),
            _ => Err(Error::Backend),
        }
    }

    async fn submit<K: RedisKey + Sync>(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
        mode: Settlement,
    ) -> Result<Outcome, Error> {
        let operation = match mode {
            Settlement::Strict => "settle",
            Settlement::Actual => "settle_actual",
        };
        // Invalid reports still need the store's conflict and expiry checks.
        let mut report = String::new();
        if mode.valid(request, usage, Capabilities::REDIS.max_units) {
            report = serde_json::to_string(&usage.values().collect::<Vec<_>>())
                .map_err(|_| Error::InvalidUsage)?;
        }
        let result = self
            .apply(request, operation, &report)
            .await
            .map_err(ReserveError::into_receipt_error)
            .and_then(|status| match status {
                Status::Closed(result) => Ok(result),
                Status::Open { .. } => Err(Error::Backend),
            });
        self.telemetry.settlement_result(result);
        result
    }

    #[cfg(feature = "calendar")]
    async fn reserve_with_calendars<K: RedisKey + Sync>(
        &self,
        req: &Request<K>,
        args: [&str; 6],
    ) -> Result<(String, u64, usize), Error> {
        let mut reply = self.call(args).await?;
        // Never retry an ambiguous result here. Only a confirmed coverage
        // miss permits publication and resubmission of the original bytes.
        let mut attempted = BTreeSet::new();
        while reply.0 == "schedule_unavailable" {
            let key = req
                .amounts
                .keys()
                .nth(reply.2.checked_sub(1).ok_or(Error::Backend)?)
                .ok_or(Error::Backend)?;
            let policy = req
                .configs
                .get(key)
                .map_or_else(|| key.policy(), |c| c.policy);
            let crate::Policy::ScheduledWindow { schedule, .. } = policy else {
                return Err(Error::Backend);
            };
            let Some(calendar) = self.calendars.get(&schedule) else {
                break;
            };
            if !attempted.insert(schedule) {
                break;
            }
            let old = self.schedule(schedule).await?;
            let now = reply.1;
            if old.as_ref().is_none_or(|s| s.ends_at <= now) {
                let proposal = calendar.proposal(now, old.as_ref())?;
                match self.publish_schedule(schedule, proposal).await {
                    Ok(()) | Err(Error::RevisionConflict) => {}
                    Err(error) => return Err(error),
                }
            }
            reply = self.call(args).await?;
        }
        Ok(reply)
    }

    async fn apply<K: RedisKey + Sync>(
        &self,
        req: &Request<K>,
        operation: &str,
        report: &str,
    ) -> Result<Status, ReserveError<K>> {
        req.validate()?;
        let payload = encode(&req.amounts, &req.configs)?;
        let args = [
            operation,
            &format!("{:020}:{:039}", req.id.issued_ms, req.id.nonce),
            &req.id.issued_ms.to_string(),
            &req.ttl.as_millis().to_string(),
            &payload,
            report,
        ];
        #[cfg(feature = "calendar")]
        let (code, value, index) = if operation == "reserve" && !self.calendars.is_empty() {
            self.reserve_with_calendars(req, args).await?
        } else {
            self.call(args).await?
        };
        #[cfg(not(feature = "calendar"))]
        let (code, value, index) = self.call(args).await?;
        // Lua indexes the encoded payers in the same order as the request.
        let denied = |recovery| {
            let key = index
                .checked_sub(1)
                .and_then(|i| req.amounts.keys().nth(i))
                .ok_or(Error::Backend)?;
            Err(ReserveError::denied(key, recovery))
        };
        match code.as_str() {
            "reserved" => {
                self.telemetry.reserved();
                Ok(Status::Open {
                    remaining: Duration::from_millis(value),
                })
            }
            "committed" => {
                self.telemetry
                    .settled(usize::try_from(value).unwrap_or(usize::MAX));
                Ok(Status::Closed(Outcome::Settled))
            }
            "open" => Ok(Status::Open {
                remaining: Duration::from_millis(value),
            }),
            "expired" => Ok(Status::Closed(Outcome::Expired)),
            "settled" => Ok(Status::Closed(Outcome::Settled)),
            "quota" if value > 0 => denied(Recovery::RetryAfter { seconds: value }),
            "quota" => denied(Recovery::WaitForCapacity),
            "depleted" => denied(Recovery::RequestQuota),
            "capacity" => denied(Recovery::ReduceRequest),
            "closed" => denied(Recovery::AllowanceClosed),
            "schedule_unavailable" => Err(Error::ScheduleUnavailable.into()),
            "revision" => denied(Recovery::RefreshPlan),
            "invalid_duration" => Err(Error::InvalidDuration.into()),
            "balance_overflow" => Err(Error::BalanceOverflow.into()),
            "invalid" => Err(Error::InvalidUsage.into()),
            "conflict" => Err(Error::Conflict.into()),
            "unknown" => Err(Error::Unknown.into()),
            "stale" => Err(Error::OutsideWindow.into()),
            _ => Err(Error::Backend.into()),
        }
    }

    /// Sweep expired leases first, then evict receipts and idle buckets within the remaining limit.
    ///
    /// # Errors
    /// Returns a transport or backend error if the sweep fails.
    pub async fn sweep(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        let (_, n, expired) = self
            .call([
                "sweep",
                &limit.get().min(Capabilities::REDIS.max_sweep).to_string(),
                "",
                "",
                "",
                "",
            ])
            .await?;
        let count = usize::try_from(n).map_err(|_| Error::Backend)?;
        self.telemetry.cleanup(count, expired);
        Ok(count)
    }
}

fn encode<K: RedisKey>(
    amounts: &BTreeMap<K, u64>,
    configs: &BTreeMap<K, BucketConfig>,
) -> Result<String, Error> {
    let mut keys = BTreeSet::new();
    let mut rows = Vec::new();
    for (key, &amount) in amounts {
        use crate::Policy;
        let config = configs.get(key);
        let default = key.policy();
        let policy = config.map_or(default, |plan| plan.policy);
        if default.grant_deadline() != policy.grant_deadline() {
            return Err(Error::InvalidBucket);
        }
        Capabilities::REDIS.validate(policy)?;
        let capacity = policy.capacity();
        let (kind, rate, period, offset) = match policy {
            Policy::SlidingWindow {
                period_secs,
                precision: crate::Precision::Rotating { slices },
                ..
            } => ("sliding", 0, u64::from(period_secs.get()), slices.get()),
            Policy::SlidingWindow { .. } => return Err(Error::InvalidBucket),
            Policy::Allowance { .. } => ("allowance", 0, 0, 0),
            Policy::Grant {
                create_before_ms, ..
            } => ("grant", 0, create_before_ms, 0),
            Policy::Concurrent { .. } => ("concurrent", 0, 0, 0),
            Policy::TokenBucket { refill_per_sec, .. } => ("token", refill_per_sec, 0, 0),
            Policy::ScheduledWindow { schedule, .. } => ("scheduled", 0, u64::from(schedule), 0),
            Policy::FixedWindow {
                period_secs,
                offset_secs,
                ..
            } => ("window", 0, u64::from(period_secs.get()), offset_secs),
        };
        let name = key.redis_key();
        if !keys.insert(name.clone()) || amount > Capabilities::REDIS.max_units {
            return Err(Error::InvalidBucket);
        }
        // Preserve the full integer range through Lua and cjson. Padded
        // decimal revisions compare lexicographically without rounding.
        let (revision, charge) = config.map_or_else(Default::default, |plan| {
            let charge = match plan.charge {
                Charge::Fixed => "fixed".to_owned(),
                Charge::Meter(index) => index.to_string(),
            };
            (format!("{:020}", plan.revision), charge)
        });
        rows.push((
            name, capacity, rate, amount, kind, period, offset, revision, charge,
        ));
    }
    serde_json::to_string(&rows).map_err(|_| Error::InvalidBucket)
}

impl<K: RedisKey + Send + Sync> crate::QuotaReporter<K> for RedisStore {
    async fn report(&self, keys: &[K]) -> Result<crate::QuotaReport<K>, Error> {
        use crate::{PayerReport, QuotaReport, Usage};
        type Row = (String, u64, u64, u64, String, i64, u64, u64);
        let amounts: BTreeMap<_, _> = keys.iter().cloned().map(|key| (key, 0)).collect();
        if amounts.is_empty() || amounts.len() != keys.len() {
            return Err(Error::InvalidBucket);
        }
        let payload = encode(&amounts, &BTreeMap::new())?;
        let (code, as_of_ms, rows): (String, u64, Vec<Row>) =
            self.invoke(["report", "", "", "", &payload, ""]).await?;
        if code != "report" || rows.len() != amounts.len() {
            return Err(Error::Backend);
        }
        let mut payers = BTreeMap::new();
        for (key, (kind, capacity, spent, held, revision, rate, reset, expiry)) in
            amounts.into_keys().zip(rows)
        {
            let usage = match kind.as_str() {
                "blocked" => Usage::Blocked,
                "balance" => Usage::Balance {
                    capacity,
                    spent,
                    held,
                },
                _ => return Err(Error::Backend),
            };
            let row = PayerReport {
                usage,
                revision: if revision.is_empty() {
                    None
                } else {
                    Some(revision.parse().map_err(|_| Error::Backend)?)
                },
                refill_per_sec: u64::try_from(rate).ok(),
                reset_at_ms: (reset != 0).then_some(reset),
                next_expiry_ms: (expiry != 0).then_some(expiry),
            };
            payers.insert(key, row);
        }
        Ok(QuotaReport { as_of_ms, payers })
    }
}

impl<K: RedisKey + Send + Sync> crate::QuotaAdmin<K> for RedisStore {
    const CAPABILITIES: Capabilities = Capabilities::REDIS;
    async fn publish_schedule(
        &self,
        id: u32,
        schedule: crate::Schedule,
    ) -> std::result::Result<(), Error> {
        self.publish_schedule(id, schedule).await
    }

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

impl<K: RedisKey + Send + Sync> QuotaStore<K> for RedisStore {
    async fn reserve(&self, request: &Request<K>) -> Result<Status, ReserveError<K>> {
        let result = self.apply(request, "reserve", "sample").await;
        // Never reissue this request. A later request may read the clock again.
        if matches!(result, Err(ReserveError::Failed(Error::OutsideWindow)))
            && let Ok(mut slot) = self.sample.lock()
            && slot.is_some_and(|sample| sample.issued_ms == request.id.issued_ms)
        {
            *slot = None;
        }
        self.telemetry.admission(&result);
        result
    }
    async fn renew(&self, request: &Request<K>, lifetime: Duration) -> Result<Status, Error> {
        crate::leases::validate_ttl(lifetime)?;
        self.apply(request, "renew", &lifetime.as_millis().to_string())
            .await
            .map_err(ReserveError::into_receipt_error)
    }

    async fn settle(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> Result<Outcome, Error> {
        self.submit(request, usage, Settlement::Strict).await
    }

    async fn settle_actual(
        &self,
        request: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> Result<Outcome, Error> {
        self.submit(request, usage, Settlement::Actual).await
    }

    async fn sweep(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        self.sweep(limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn connection_loss_is_retryable() {
        let error =
            redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert!(matches!(RedisStore::classify(&error), Error::Unavailable));
    }

    #[tokio::test]
    #[ignore = "requires CALCUGATOR_TEST_REDIS_URL"]
    async fn lua_rejects_invalid_reports_without_closing_the_hold() {
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let (telemetry, events) = crate::Telemetry::channel(128.try_into().unwrap());
        let store = RedisStore::new(crate::redis::RedisConfig {
            url: &std::env::var("CALCUGATOR_TEST_REDIS_URL").unwrap(),
            namespace: &format!("raw_{ns}"),
        })
        .unwrap()
        .with_telemetry(telemetry);
        let issued = store.issue(1).await.unwrap().issued_ms.to_string();
        let payload = r#"[["a",4,0,2,"allowance",0,0],["b",2,0,1,"allowance",0,0],["c",1,0,0,"allowance",0,0]]"#;
        // Submit wire arguments directly so Rust's usage checks cannot mask a Lua bug.
        let call = async |op: &str, report: &str| {
            store
                .call([op, "1", &issued, "30000", payload, report])
                .await
                .unwrap()
        };
        assert_eq!(call("reserve", "").await.0, "reserved");
        // The same payer cannot change capacity while a lease is live.
        let changed = r#"[["a",5,0,2,"allowance",0,0]]"#;
        assert!(matches!(
            store.call(["available", "", "", "", changed, ""]).await,
            Err(Error::Backend)
        ));
        for report in [
            "[0,-1,0]",
            "[0,2,0]",
            "[0,0,1]",
            "[0,0.5,0]",
            "[0,null,0]",
            "[0,0]",
            "[0,0,0,0]",
            "false",
            "invalid",
        ] {
            assert_eq!(call("settle", report).await.0, "invalid", "{report}");
            assert_eq!(call("available", "").await.1, 2);
            assert_eq!(call("reserve", "").await.0, "open");
        }
        for report in ["[4294967296,0,0]", "[3,0,1]", "[3,0,-1]", "[3,0.5,0]"] {
            assert_eq!(call("settle_actual", report).await.0, "invalid", "{report}");
            assert_eq!(call("available", "").await.1, 2);
        }
        assert!(events.try_iter().any(|e| e.name == "backend_failure"
            && e.operation == "read"
            && e.reason == Some("backend")));
        assert_eq!(call("settle", "[1,1,0]").await.0, "committed");
        assert_eq!(call("available", "").await.1, 3);
    }
}
