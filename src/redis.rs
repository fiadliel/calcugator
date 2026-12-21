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
};
use redis::{Client, Script};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    time::Duration,
};

/// Canonical payer identity, unique across all bucket types in a namespace.
pub trait RedisKey: Bucket {
    /// Stable, injective encoding shared by every participating process.
    fn redis_key(&self) -> String;
}

/// All operations run in a single Redis script in the namespace's hash slot.
pub struct RedisStore {
    client: Client,
    connections: connection::Connections,
    script: Script,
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
            client: Client::open(url).map_err(|_| Error::Backend)?,
            connections: connection::Connections::default(),
            script: Script::new(include_str!("leases.lua")),
            telemetry: crate::Telemetry::default(),
            prefix: format!("calcugator:{{{namespace}}}:v1"),
        })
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
        self.invoke(args).await
    }

    async fn invoke<T: redis::FromRedisValue>(&self, args: [&str; 6]) -> Result<T, Error> {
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
        let (_, issued_ms, _) = self.call(["time", "", "", "", "", ""]).await?;
        Ok(ReservationId { issued_ms, nonce })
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

    async fn apply<K: RedisKey + Sync>(
        &self,
        req: &Request<K>,
        operation: &str,
        report: &str,
    ) -> Result<Status, ReserveError<K>> {
        req.validate()?;
        let payload = encode(&req.amounts, &req.configs)?;
        let (code, value, index) = self
            .call([
                operation,
                &format!("{:020}:{:039}", req.id.issued_ms, req.id.nonce),
                &req.id.issued_ms.to_string(),
                &req.ttl.as_millis().to_string(),
                &payload,
                report,
            ])
            .await?;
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
        let result = self.apply(request, "reserve", "").await;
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
