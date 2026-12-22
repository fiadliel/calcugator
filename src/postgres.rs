//! Experimental PostgreSQL 19 store for static allowances and concurrency limits.
//! Install [`SCHEMA`] once in a trusted, dedicated schema. Set the same
//! search path on every pool connection and use Read Committed.
use crate::{
    Bucket, Error, PayerReport, Policy, QuotaReport, QuotaReporter, QuotaStore, Recovery,
    ReserveError, Usage,
    leases::{Outcome, Request, ReservationId, Settlement, Status, validate_ttl},
    load::{Class, Limiter, StoreLimits, StoreLoad},
};
use diesel::{
    QueryableByName,
    deserialize::{self, FromSql},
    pg::{Pg, PgValue},
    result::{DatabaseErrorKind, Error as DbError},
    select, sql_query,
    sql_types::{Array, BigInt, Bool, Nullable, Text},
};
use diesel_async::{
    AsyncPgConnection, RunQueryDsl,
    pooled_connection::bb8::{Pool, PooledConnection},
};
use std::{borrow::Cow, collections::BTreeMap, num::NonZeroUsize, time::Duration};

/// Run once in a transaction on a new schema. All tables and functions
/// belong to that namespace, including the four permanent clock rows.
pub const SCHEMA: &str = include_str!("postgres.sql");

/// A payer with a stable SQL identity.
pub trait PostgresKey: Bucket {
    /// Unique across all payer types sharing the schema. Must not contain NUL.
    fn postgres_key(&self) -> Cow<'_, str>;
}

/// A database-backed lease store. Schedule [`Self::sweep`] independently.
pub struct PostgresStore {
    limiter: Option<Box<Limiter>>,
    pool: Pool<AsyncPgConnection>,
}

mod functions {
    use diesel::{
        declare_sql_function,
        sql_types::{BigInt, Integer},
    };
    #[declare_sql_function]
    extern "SQL" {
        fn quota_now() -> BigInt;
        fn quota_sweep(batch: Integer) -> Integer;
    }
}
use functions::{quota_now, quota_sweep};

#[derive(diesel::deserialize::FromSqlRow)]
enum Code {
    Open,
    Settled,
    Expired,
    Capacity,
    Held,
    Depleted,
    Stale,
    Conflict,
    Unknown,
    Invalid,
    Overflow,
    Policy,
}

impl FromSql<Text, Pg> for Code {
    fn from_sql(bytes: PgValue<'_>) -> deserialize::Result<Self> {
        match bytes.as_bytes() {
            b"open" => Ok(Self::Open),
            b"settled" => Ok(Self::Settled),
            b"expired" => Ok(Self::Expired),
            b"capacity" => Ok(Self::Capacity),
            b"held" => Ok(Self::Held),
            b"depleted" => Ok(Self::Depleted),
            b"stale" => Ok(Self::Stale),
            b"conflict" => Ok(Self::Conflict),
            b"unknown" => Ok(Self::Unknown),
            b"invalid" => Ok(Self::Invalid),
            b"overflow" => Ok(Self::Overflow),
            b"policy" => Ok(Self::Policy),
            _ => Err("unknown quota result".into()),
        }
    }
}

#[derive(QueryableByName)]
#[diesel(check_for_backend(Pg))]
struct Decision {
    #[diesel(sql_type = Text)]
    code: Code,
    #[diesel(sql_type = BigInt)]
    value: i64,
}

#[derive(QueryableByName)]
#[diesel(check_for_backend(Pg))]
struct Snapshot {
    #[diesel(sql_type = BigInt)]
    at_ms: i64,
    #[diesel(sql_type = Array<BigInt>)]
    spent_units: Vec<i64>,
    #[diesel(sql_type = Array<BigInt>)]
    held_units: Vec<i64>,
}

impl Snapshot {
    fn usage(&self, index: usize, capacity: u64) -> Result<Usage, Error> {
        Ok(Usage::Balance {
            capacity,
            spent: unsigned(self.spent_units[index])?,
            held: unsigned(self.held_units[index])?,
        })
    }
}

fn classify(error: &DbError) -> Error {
    match error {
        DbError::DatabaseError(
            DatabaseErrorKind::UnableToSendCommand
            | DatabaseErrorKind::ClosedConnection
            | DatabaseErrorKind::SerializationFailure,
            _,
        ) => Error::Unavailable,
        _ => Error::Backend,
    }
}

fn units(value: u64) -> Result<i64, Error> {
    u32::try_from(value)
        .map(i64::from)
        .map_err(|_| Error::InvalidBucket)
}

fn unsigned(value: i64) -> Result<u64, Error> {
    u64::try_from(value).map_err(|_| Error::Backend)
}

struct Payers<'a> {
    names: Vec<Cow<'a, str>>,
    caps: Vec<i64>,
    slots: Vec<bool>,
}

impl<'a> Payers<'a> {
    fn encode<K: PostgresKey + 'a>(
        keys: impl ExactSizeIterator<Item = &'a K>,
    ) -> Result<Self, Error> {
        let n = keys.len();
        let mut rows = Self {
            names: Vec::with_capacity(n),
            caps: Vec::with_capacity(n),
            slots: Vec::with_capacity(n),
        };
        for key in keys {
            let policy = key.policy();
            rows.slots.push(match policy {
                Policy::Allowance { .. } => false,
                Policy::Concurrent { .. } => true,
                _ => return Err(Error::InvalidBucket),
            });
            rows.caps.push(units(policy.capacity())?);
            let name = key.postgres_key();
            if name.contains('\0') {
                return Err(Error::InvalidBucket);
            }
            rows.names.push(name);
        }
        if n == 0
            || (n > 1 && {
                let mut names: Vec<_> = rows.names.iter().collect();
                names.sort_unstable();
                names.windows(2).any(|pair| pair[0] == pair[1])
            })
        {
            return Err(Error::InvalidBucket);
        }
        Ok(rows)
    }
}

impl PostgresStore {
    /// Use a pool configured for one namespace. Calls run as independent
    /// transactions. Never share sessions carrying an open transaction.
    #[must_use]
    pub fn new(pool: Pool<AsyncPgConnection>) -> Self {
        Self {
            pool,
            limiter: None,
        }
    }

    async fn connection(&self) -> Result<PooledConnection<'_, AsyncPgConnection>, Error> {
        self.pool.get().await.map_err(|_| Error::Unavailable)
    }

    /// Issue an ID using the store clock and a caller-supplied unique nonce.
    /// Keep the entire ID unchanged on retries.
    ///
    /// # Errors
    /// Returns a connection, database or protocol error.
    pub async fn issue(&self, nonce: u128) -> Result<ReservationId, Error> {
        let _permit = Limiter::enter(self.limiter.as_deref(), Class::Foreground).await?;
        let now = select(quota_now())
            .get_result(&mut self.connection().await?)
            .await
            .map_err(|error| classify(&error))?;
        Ok(ReservationId {
            issued_ms: unsigned(now)?,
            nonce,
        })
    }

    /// Bound concurrent calls and waiting tasks before sharing this store.
    /// The sum of execution limits must fit the dedicated pool.
    /// Without this option, the store applies no local limit.
    ///
    /// # Errors
    /// Returns [`Error::InvalidLimits`] for zero or excessive execution limits,
    /// an unsupported queue size or an unrepresentable wait duration.
    pub fn with_limits(mut self, limits: StoreLimits) -> Result<Self, Error> {
        self.limiter = Some(Limiter::new(limits, self.pool.config().max_size as usize)?);
        Ok(self)
    }

    /// Read local queue and saturation metrics, if limits were enabled.
    #[must_use]
    pub fn load(&self) -> Option<StoreLoad> {
        self.limiter.as_deref().map(Limiter::snapshot)
    }

    /// Read one live balance without sweeping expired holds.
    ///
    /// # Errors
    /// Rejects unsupported keys and propagates database errors.
    pub async fn usage<K: PostgresKey + Send + Sync>(&self, key: &K) -> Result<Usage, Error> {
        self.snapshot(std::slice::from_ref(key))
            .await?
            .usage(0, key.policy().capacity())
    }

    async fn snapshot<K: PostgresKey + Sync>(&self, keys: &[K]) -> Result<Snapshot, Error> {
        let _permit = Limiter::enter(self.limiter.as_deref(), Class::Foreground).await?;
        let rows = Payers::encode(keys.iter())?;
        let snapshot: Snapshot =
            sql_query("SELECT at_ms, spent_units, held_units FROM quota_report($1,$2,$3)")
                .bind::<Array<Text>, _>(rows.names)
                .bind::<Array<BigInt>, _>(rows.caps)
                .bind::<Array<Bool>, _>(rows.slots)
                .get_result(&mut self.connection().await?)
                .await
                .map_err(|error| classify(&error))?;
        if snapshot.spent_units.len() != keys.len() || snapshot.held_units.len() != keys.len() {
            return Err(Error::Backend);
        }
        Ok(snapshot)
    }

    /// Process at most 256 due leases or receipts, skipping locked rows.
    ///
    /// # Errors
    /// Returns a connection, database or protocol error.
    pub async fn sweep(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        let _permit = Limiter::enter(self.limiter.as_deref(), Class::Maintenance).await?;
        let batch = i32::try_from(limit.get().min(256)).map_err(|_| Error::Internal)?;
        let count: i32 = select(quota_sweep(batch))
            .get_result(&mut self.connection().await?)
            .await
            .map_err(|error| classify(&error))?;
        usize::try_from(count).map_err(|_| Error::Backend)
    }

    async fn apply<K: PostgresKey + Sync>(
        &self,
        req: &Request<K>,
        op: &'static str,
        report: Option<Vec<i64>>,
        target: Duration,
    ) -> Result<Status, ReserveError<K>> {
        req.validate()?;
        if !req.configs.is_empty() {
            return Err(Error::InvalidBucket.into());
        }
        self.execute(req.id, &req.amounts, req.ttl, op, report, target)
            .await
    }

    /// Atomically charge known costs against static allowances.
    ///
    /// Issue a unique ID before the first call. Retry the identical ID and costs
    /// after a lost reply. Success includes replays and never permits duplicate
    /// work. Charges are final and the receipt expires 60 seconds after issuance.
    ///
    /// # Errors
    /// Returns a payer denial for insufficient capacity. Rejects empty or
    /// unsupported payers, stale IDs, and IDs used for other terms or leases.
    /// Pool and database failures can leave the outcome unknown.
    pub async fn consume<K: PostgresKey + Sync>(
        &self,
        id: ReservationId,
        costs: &BTreeMap<K, u64>,
    ) -> Result<(), ReserveError<K>> {
        match self
            .execute(id, costs, Duration::ZERO, "consume", None, Duration::ZERO)
            .await?
        {
            Status::Closed(Outcome::Settled) => Ok(()),
            _ => Err(Error::Backend.into()),
        }
    }

    async fn execute<K: PostgresKey + Sync>(
        &self,
        id: ReservationId,
        amounts: &BTreeMap<K, u64>,
        ttl: Duration,
        op: &'static str,
        report: Option<Vec<i64>>,
        target: Duration,
    ) -> Result<Status, ReserveError<K>> {
        let class = match op {
            "renew" | "settle" | "actual" => Class::Completion,
            _ => Class::Foreground,
        };
        let _permit = Limiter::enter(self.limiter.as_deref(), class).await?;
        let rows = Payers::encode(amounts.keys())?;
        if op == "consume" && rows.slots.contains(&true) {
            return Err(Error::InvalidBucket.into());
        }
        let maxima = amounts
            .values()
            .copied()
            .map(units)
            .collect::<Result<Vec<_>, _>>()?;
        let issued = i64::try_from(id.issued_ms).map_err(|_| Error::OutsideWindow)?;
        let millis = |d: Duration| i64::try_from(d.as_millis()).map_err(|_| Error::InvalidDuration);
        let Decision { code, value } =
            sql_query("SELECT code, value FROM quota_apply($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)")
                .bind::<Text, _>(op)
                .bind::<BigInt, _>(issued)
                .bind::<Text, _>(id.nonce.to_string())
                .bind::<BigInt, _>(millis(ttl)?)
                .bind::<Array<Text>, _>(rows.names)
                .bind::<Array<BigInt>, _>(rows.caps)
                .bind::<Array<Bool>, _>(rows.slots)
                .bind::<Array<BigInt>, _>(maxima)
                .bind::<Nullable<Array<BigInt>>, _>(report)
                .bind::<BigInt, _>(millis(target)?)
                .get_result(&mut self.connection().await?)
                .await
                .map_err(|error| classify(&error))?;
        let denied = |recovery| {
            let index = usize::try_from(value)
                .ok()
                .and_then(|i| i.checked_sub(1))
                .ok_or(Error::Backend)?;
            let payer = amounts.keys().nth(index).ok_or(Error::Backend)?;
            Err(ReserveError::denied(payer, recovery))
        };
        match code {
            Code::Open => Ok(Status::Open {
                remaining: Duration::from_millis(unsigned(value)?),
            }),
            Code::Settled => Ok(Status::Closed(Outcome::Settled)),
            Code::Expired => Ok(Status::Closed(Outcome::Expired)),
            Code::Capacity => denied(Recovery::ReduceRequest),
            Code::Held => denied(Recovery::WaitForCapacity),
            Code::Depleted => denied(Recovery::RequestQuota),
            Code::Stale => Err(Error::OutsideWindow.into()),
            Code::Conflict => Err(Error::Conflict.into()),
            Code::Unknown => Err(Error::Unknown.into()),
            Code::Invalid => Err(Error::InvalidUsage.into()),
            Code::Overflow => Err(Error::BalanceOverflow.into()),
            Code::Policy => Err(Error::InvalidBucket.into()),
        }
    }

    async fn submit<K: PostgresKey + Sync>(
        &self,
        req: &Request<K>,
        usage: &BTreeMap<K, u64>,
        mode: Settlement,
    ) -> Result<Outcome, Error> {
        // Even malformed reports must respect expiry and replay precedence.
        let report = if mode.valid(req, usage, u32::MAX.into()) {
            Some(
                usage
                    .values()
                    .copied()
                    .map(units)
                    .collect::<Result<Vec<_>, _>>()?,
            )
        } else {
            None
        };
        let op = if mode == Settlement::Strict {
            "settle"
        } else {
            "actual"
        };
        match self
            .apply(req, op, report, Duration::ZERO)
            .await
            .map_err(ReserveError::into_receipt_error)?
        {
            Status::Closed(result) => Ok(result),
            Status::Open { .. } => Err(Error::Backend),
        }
    }
}

impl<K: PostgresKey + Send + Sync> QuotaStore<K> for PostgresStore {
    async fn reserve(&self, req: &Request<K>) -> Result<Status, ReserveError<K>> {
        self.apply(req, "reserve", None, Duration::ZERO).await
    }

    async fn renew(&self, req: &Request<K>, lifetime: Duration) -> Result<Status, Error> {
        validate_ttl(lifetime)?;
        self.apply(req, "renew", None, lifetime)
            .await
            .map_err(ReserveError::into_receipt_error)
    }

    async fn settle(&self, req: &Request<K>, usage: &BTreeMap<K, u64>) -> Result<Outcome, Error> {
        self.submit(req, usage, Settlement::Strict).await
    }

    async fn settle_actual(
        &self,
        req: &Request<K>,
        usage: &BTreeMap<K, u64>,
    ) -> Result<Outcome, Error> {
        self.submit(req, usage, Settlement::Actual).await
    }

    async fn sweep(&self, limit: NonZeroUsize) -> Result<usize, Error> {
        self.sweep(limit).await
    }
}

impl<K: PostgresKey + Send + Sync> QuotaReporter<K> for PostgresStore {
    async fn report(&self, keys: &[K]) -> Result<QuotaReport<K>, Error> {
        let snapshot = self.snapshot(keys).await?;
        let mut payers = BTreeMap::new();
        for (i, key) in keys.iter().enumerate() {
            let usage = snapshot.usage(i, key.policy().capacity())?;
            payers.insert(
                key.clone(),
                PayerReport {
                    usage,
                    revision: None,
                    refill_per_sec: None,
                    reset_at_ms: None,
                    next_expiry_ms: None,
                },
            );
        }
        Ok(QuotaReport {
            as_of_ms: unsigned(snapshot.at_ms)?,
            payers,
        })
    }
}
