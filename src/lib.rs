//! Calcugator reserves capacity across multiple payers in one operation.
//!
//! Implement [`Bucket`] to give each payer a [`Policy`]. Share a [`MemoryClient`]
//! across requests in one process, or enable the `redis` feature for
//! `redis::RedisClient`. Both implement [`QuotaClient`].
//!
//! 1. Call [`QuotaClient::reserve`] with each payer's debit and the resource limits.
//! 2. Call [`Reservation::dispatch`] before starting work. Enforce the maximum
//!    at the provider and report confirmed usage with [`Dispatch::finish`].
//! 3. Drop the [`Reservation`] to submit usage. An unfinished dispatch counts
//!    at its maximum. If settlement misses the lease deadline, the store
//!    charges the full reservation.
//!
//! Read a payer's live [`Usage`] with [`MemoryClient::usage`] or `RedisClient::usage`.
//! Use [`QuotaReporter::report`] to read multiple balances at one store time.
//! Attach [`Telemetry`] for bounded, best-effort observations.
//! Use [`QuotaAdmin`] to publish plans and manage session grants. For direct
//! control over replay and settlement, see the [`leases`] protocol.
#![cfg_attr(doctest, doc = include_str!("../docs/tutorials/first-reservation.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/how-to/renew.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/how-to/reserve.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/reference/quota.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/how-to/telemetry.md"))]
#![cfg_attr(all(doctest, feature = "redis"), doc = include_str!("../docs/how-to/sweep.md"))]
#![cfg_attr(all(doctest, feature = "shadow"), doc = include_str!("../docs/how-to/shadow.md"))]

#[cfg(feature = "shadow")]
mod shadow;
#[cfg(feature = "shadow")]
pub use shadow::ShadowClient;
mod client;
mod report;
mod sliding;
pub use client::{MemoryClient, QuotaClient};
pub use report::{Availability, PayerReport, QuotaReport, QuotaReporter};
pub use sliding::Precision;
pub mod leases;
pub mod telemetry;
pub use leases::reservation::{Charge, Dispatch, RenewalError, Reservation};
pub use telemetry::Telemetry;
#[cfg(feature = "redis")]
pub mod redis;

mod error;
pub use error::{Error, ReserveError};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

/// Suggested next action after quota rejection.
/// Retryability describes quota only. Check operation safety separately.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Recovery {
    /// Refill or a window boundary can cover every shortage.
    RetryAfter {
        /// Longest estimated delay across the affected payers.
        seconds: u64,
    },
    /// Outstanding reservations must release capacity first.
    WaitForCapacity,
    /// Settled usage alone prevents admission and cannot refill.
    RequestQuota,
    /// The operation exceeds at least one payer's maximum.
    ReduceRequest,
    /// An allowance was permanently closed. Stop issuing work for this key.
    AllowanceClosed,
    /// The quota service or lease is unavailable.
    Backoff,
    /// The server must fetch the current tenant plan before admission.
    RefreshPlan,
}

/// A stable, inexpensive key for a quota bucket.
pub trait Bucket: Ord + Clone {
    /// Must be constant for a given key and must never block or panic.
    fn policy(&self) -> Policy;
}

/// Immutable tenant plan. Publish changes under a higher revision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BucketConfig {
    /// Monotonically increasing per payer.
    pub revision: u64,
    /// Capacity and replenishment rules for this revision.
    pub policy: Policy,
    /// How a reservation converts dispatch usage into bucket units.
    pub charge: Charge,
}

/// How a bucket regains capacity. Units are chosen by the application.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Policy {
    /// Spent units stay spent for the lifetime of the store.
    Allowance {
        /// Initial spendable units.
        capacity: u64,
    },
    /// Explicitly created allowance. Bind the deadline to a unique, never-reused
    /// key. Closing blocks new work even before the first creation arrives.
    Grant {
        /// Initial spendable units.
        capacity: u64,
        /// Exclusive creation deadline in milliseconds on the store clock.
        create_before_ms: u64,
    },
    /// Refill spent units on whole seconds, excluding outstanding holds.
    TokenBucket {
        /// Maximum tokens, including outstanding reservations.
        capacity: u64,
        /// Tokens restored each whole second. Zero disables refill.
        refill_per_sec: u64,
    },
    /// Reset at seconds congruent to the offset modulo the period since
    /// the Unix epoch. A hold belongs to its admission window.
    FixedWindow {
        /// Units available at the start of each window.
        capacity: u64,
        /// Whole seconds between resets.
        period_secs: std::num::NonZeroU32,
        /// Reset phase relative to the Unix epoch, modulo the period.
        offset_secs: u32,
    },
    /// Limit units admitted over the preceding period. Check [`Capabilities::validate`] for precision support.
    SlidingWindow {
        /// Maximum admitted units in any rolling period.
        capacity: u64,
        /// Length of the rolling period in seconds.
        period_secs: std::num::NonZeroU32,
        /// Keep exact timestamps or group them conservatively.
        precision: Precision,
    },
    /// Return all slots on settlement or when expiry is swept.
    Concurrent {
        /// Maximum slots held by all live reservations together.
        capacity: u64,
    },
}

impl Policy {
    /// Maximum units a single reservation can request.
    #[must_use]
    pub const fn capacity(self) -> u64 {
        match self {
            Self::Allowance { capacity }
            | Self::Grant { capacity, .. }
            | Self::TokenBucket { capacity, .. }
            | Self::FixedWindow { capacity, .. }
            | Self::SlidingWindow { capacity, .. }
            | Self::Concurrent { capacity } => capacity,
        }
    }

    fn grant_deadline(self) -> Option<u64> {
        match self {
            Self::Grant {
                create_before_ms, ..
            } => Some(create_before_ms),
            _ => None,
        }
    }

    fn compatible(self, next: Self) -> bool {
        match (self, next) {
            (
                Self::Grant {
                    create_before_ms: a,
                    ..
                },
                Self::Grant {
                    create_before_ms: b,
                    ..
                },
            ) => a == b,
            (Self::Allowance { .. }, Self::Allowance { .. })
            | (Self::Concurrent { .. }, Self::Concurrent { .. })
            | (Self::TokenBucket { .. }, Self::TokenBucket { .. }) => true,
            (
                Self::FixedWindow {
                    period_secs,
                    offset_secs,
                    ..
                },
                Self::FixedWindow {
                    period_secs: period,
                    offset_secs: offset,
                    ..
                },
            ) => period_secs == period && offset_secs % period == offset % period,
            (
                Self::SlidingWindow {
                    period_secs,
                    precision,
                    ..
                },
                Self::SlidingWindow {
                    period_secs: period,
                    precision: mode,
                    ..
                },
            ) => period_secs == period && precision == mode,
            _ => false,
        }
    }

    fn sliding_expiry(self, admitted: Duration) -> Option<u128> {
        match self {
            Self::SlidingWindow {
                period_secs,
                precision,
                ..
            } => Some(precision.expiry(admitted, period_secs)),
            _ => None,
        }
    }

    fn window_left(self, second: u64) -> Option<u64> {
        let Self::FixedWindow {
            period_secs,
            offset_secs,
            ..
        } = self
        else {
            return None;
        };
        let period = u64::from(period_secs.get());
        let offset = u64::from(offset_secs) % period;
        Some(period - (second % period + period - offset) % period)
    }

    fn rolled_over(self, start: u64, now: u64) -> bool {
        self.window_left(start)
            .is_some_and(|left| now - start >= left)
    }
}

pub use leases::{Lease, MemoryStore, QuotaStore};

/// Backend limits for startup validation. Units apply to capacity, rate and debit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Capabilities {
    /// Largest supported unit count.
    pub max_units: u64,
    /// Largest supported sum of spent and held units per payer.
    pub max_balance: u64,
    /// Maximum records processed by one explicit sweep.
    pub max_sweep: usize,
    /// Whether individual sliding timestamps are supported.
    pub exact_sliding: bool,
    /// Largest supported rotating slice count.
    pub max_slices: u32,
    /// Time resolution required for each rotating slice.
    pub resolution: Duration,
}

impl Capabilities {
    /// In-process backend limits.
    pub const MEMORY: Self = Self {
        max_units: u64::MAX,
        max_balance: u64::MAX,
        max_sweep: usize::MAX,
        exact_sliding: true,
        max_slices: u32::MAX,
        resolution: Duration::from_nanos(1),
    };

    /// Redis limits. The slice cap bounds Lua work per payer.
    pub const REDIS: Self = Self {
        max_units: u32::MAX as u64,
        max_balance: 2 * u32::MAX as u64,
        max_sweep: 256,
        exact_sliding: false,
        max_slices: 256,
        resolution: Duration::from_millis(1),
    };

    /// Check a policy before creating a client or publishing a plan.
    ///
    /// # Errors
    /// Returns [`Error::InvalidBucket`] for unsupported sizes or precision.
    pub fn validate(self, policy: Policy) -> std::result::Result<(), Error> {
        let supported = match policy {
            // Redis cjson round-trips 14 significant digits.
            Policy::Grant {
                create_before_ms, ..
            } => create_before_ms < 100_000_000_000_000,
            Policy::TokenBucket { refill_per_sec, .. } => refill_per_sec <= self.max_units,
            Policy::SlidingWindow {
                precision: Precision::Exact,
                ..
            } => self.exact_sliding,
            Policy::SlidingWindow {
                precision: Precision::Rotating { slices },
                period_secs,
                ..
            } => {
                let span = Duration::from_secs(u64::from(period_secs.get())).as_nanos();
                let width = span.div_ceil(u128::from(slices.get()));
                slices.get() <= self.max_slices
                    && !self.resolution.is_zero()
                    && width.is_multiple_of(self.resolution.as_nanos())
            }
            _ => true,
        };
        if supported && policy.capacity() <= self.max_units {
            Ok(())
        } else {
            Err(Error::InvalidBucket)
        }
    }
}

/// Accounting for a grant closed for external settlement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrantSettlement {
    /// Existing reservations can still change the total.
    Draining {
        /// Units already charged, including expired holds.
        spent: u64,
        /// Units awaiting settlement or expiry.
        held: u64,
    },
    /// No outstanding debit can change this total.
    Final {
        /// Units to settle with the external ledger.
        spent: u64,
    },
}

impl GrantSettlement {
    fn new(spent: u64, held: u64) -> Self {
        if held == 0 {
            Self::Final { spent }
        } else {
            Self::Draining { spent, held }
        }
    }
}

/// Administrative access to plans and allowances, separate from request settlement.
pub trait QuotaAdmin<K>: Send + Sync {
    /// Storage limits for this backend.
    const CAPABILITIES: Capabilities;
    /// Activate a [grant](Policy::Grant) before its deadline. Duplicate
    /// creation leaves an active grant and its published plan untouched.
    fn create_grant(&self, key: K) -> impl Future<Output = std::result::Result<(), Error>> + Send;
    /// Publish an immutable plan for one key. An identical retry is safe.
    fn publish(
        &self,
        key: K,
        plan: BucketConfig,
    ) -> impl Future<Output = std::result::Result<(), Error>> + Send;
    /// Permanently block new reservations and plan updates for this allowance.
    /// Existing leases can still settle or expire. Repeated closure is safe.
    fn close_allowance(
        &self,
        key: K,
    ) -> impl Future<Output = std::result::Result<(), Error>> + Send;
    /// Close an active grant and retain its accounting until explicit retirement.
    /// Use this in place of ordinary closure. Sweep and repeat until the result
    /// is [final](GrantSettlement::Final). Retire only after external settlement.
    /// Missing and ordinarily closed grants return [`Error::AllowanceClosed`].
    fn finalize_grant(
        &self,
        key: &K,
    ) -> impl Future<Output = std::result::Result<GrantSettlement, Error>> + Send;
    /// Remove a closed allowance's balance and plan. Grants also lose their
    /// marker once creation expires. Ordinary allowances retain it.
    /// Returns false while creation, debits or receipts remain possible. Rejects active keys.
    fn retire_allowance(
        &self,
        key: &K,
    ) -> impl Future<Output = std::result::Result<bool, Error>> + Send;
}

impl<K: Bucket + Send + Sync> QuotaAdmin<K> for MemoryStore<K> {
    const CAPABILITIES: Capabilities = Capabilities::MEMORY;

    #[expect(clippy::unused_async_trait_impl, reason = "Commit on first poll")]
    async fn create_grant(&self, key: K) -> std::result::Result<(), Error> {
        self.create_grant(key)
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Publish on first poll like Redis"
    )]
    async fn publish(&self, key: K, plan: BucketConfig) -> std::result::Result<(), Error> {
        self.publish(key, plan)
    }
    #[expect(clippy::unused_async_trait_impl, reason = "Commit on first poll")]
    async fn close_allowance(&self, key: K) -> std::result::Result<(), Error> {
        self.close_allowance(key)
    }

    #[expect(clippy::unused_async_trait_impl, reason = "Commit on first poll")]
    async fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        self.finalize_grant(key)
    }

    #[expect(clippy::unused_async_trait_impl, reason = "Commit on first poll")]
    async fn retire_allowance(&self, key: &K) -> std::result::Result<bool, Error> {
        self.retire_allowance(key)
    }
}

/// Current usage for one payer. A snapshot never reserves capacity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Usage {
    /// An allowance is closed or a grant is missing. No balance is available.
    Blocked,
    /// Debits that still count against the current policy.
    Balance {
        /// Current plan limit, which can fall below existing debits.
        capacity: u64,
        /// Charges remaining after refill or window rollover.
        spent: u64,
        /// Outstanding debits, including expired holds awaiting cleanup.
        held: u64,
    },
}

impl Usage {
    /// Free units at the time of this snapshot. Blocked payers have none.
    #[must_use]
    pub const fn available(self) -> u64 {
        match self {
            Self::Blocked => 0,
            Self::Balance {
                capacity,
                spent,
                held,
            } => capacity.saturating_sub(held).saturating_sub(spent),
        }
    }
}

struct Buckets<K>(Mutex<Ledger<K>>);

struct Ledger<K> {
    now: Duration,
    windows: sliding::Windows<K>,
    configs: BTreeMap<K, BucketConfig>,
    grants: BTreeSet<K>,
    // Disjoint from ordinary closed keys, which are eligible for automatic cleanup.
    finalizing: BTreeSet<K>,
    grant_cleanup: BTreeSet<(u64, K)>,
    closed: BTreeSet<K>,
    balances: BTreeMap<K, Balance>,
    cleanup: BTreeSet<(u64, K)>,
}

#[derive(Clone, Copy)]
struct Balance {
    spent: u64,
    held: u64,
    tick: u64,
}

impl Balance {
    // A downgrade can put both held and spent above capacity. Only clamp
    // the displayed headroom, so a later refund cannot erase debt.
    fn free(self, policy: Policy) -> u64 {
        policy
            .capacity()
            .saturating_sub(self.held)
            .saturating_sub(self.spent)
    }

    // When this entry can be forgotten without changing any future read.
    fn cleanup_at(self, policy: Policy) -> Option<u64> {
        let delay = match policy {
            Policy::TokenBucket { refill_per_sec, .. } if self.held == 0 && refill_per_sec > 0 => {
                self.spent.div_ceil(refill_per_sec)
            }
            _ => policy.window_left(self.tick)?,
        };
        self.tick.checked_add(delay)
    }
}

impl<K: Bucket> Ledger<K> {
    fn blocked(&self, key: &K, policy: Policy) -> bool {
        self.closed.contains(key)
            || (policy.grant_deadline().is_some() && !self.grants.contains(key))
    }

    // A local release reschedules a pinned grant. Replayable stores also
    // check for retirement when removing the final receipt.
    fn sweep_grants(&mut self, limit: usize, pinned: impl Fn(&K) -> bool) -> usize {
        let mut count = 0;
        while count < limit
            && self
                .grant_cleanup
                .first()
                .is_some_and(|(at, _)| Duration::from_millis(*at) <= self.now)
        {
            let Some((_, key)) = self.grant_cleanup.pop_first() else {
                break;
            };
            if !pinned(&key) && self.balances.get(&key).is_none_or(|b| b.held == 0) {
                self.remove_grant(&key);
            }
            count += 1;
        }
        count
    }

    fn reschedule_grant(&mut self, key: &K, create_before_ms: u64) {
        if self.closed.contains(key) {
            self.grant_cleanup.insert((create_before_ms, key.clone()));
        }
    }

    fn last_receipt(&mut self, key: &K, create_before_ms: u64) {
        if self.now >= Duration::from_millis(create_before_ms) && self.closed.contains(key) {
            self.grant_cleanup.remove(&(create_before_ms, key.clone()));
            self.remove_grant(key);
        }
    }

    fn remove_grant(&mut self, key: &K) {
        self.finalizing.remove(key);
        self.closed.remove(key);
        self.balances.remove(key);
        self.configs.remove(key);
    }

    fn policy(&self, key: &K, fallback: Policy) -> Policy {
        self.configs
            .get(key)
            .map_or(fallback, |config| config.policy)
    }

    fn usage(&mut self, key: &K) -> Usage {
        let default = key.policy();
        if self.blocked(key, default) {
            return Usage::Blocked;
        }
        let policy = self.policy(key, default);
        let capacity = policy.capacity();
        let (spent, held) = if let Policy::SlidingWindow { .. } = policy {
            let used = self.windows.used(key, self.now);
            let held = self.windows.held(key);
            (used - held, held)
        } else {
            let Balance { spent, held, .. } = self.balance(key, policy);
            (spent, held)
        };
        Usage::Balance {
            capacity,
            spent,
            held,
        }
    }

    // The capacity check runs first, so capacity - amount cannot underflow.
    fn shortage(&mut self, key: &K, policy: Policy, amount: u64) -> Option<Recovery> {
        let room = policy.capacity() - amount;
        if let Policy::SlidingWindow { .. } = policy {
            let used = self.windows.used(key, self.now);
            if used <= room {
                return None;
            }
            return Some(
                self.windows
                    .delay(key, self.now, used - room)
                    .map_or(Recovery::WaitForCapacity, |seconds| Recovery::RetryAfter {
                        seconds,
                    }),
            );
        }
        let balance = self.balance(key, policy);
        if amount <= balance.free(policy) {
            return None;
        }
        if let Some(seconds) = policy.window_left(self.now.as_secs()) {
            return Some(Recovery::RetryAfter { seconds });
        }
        if let Policy::TokenBucket { refill_per_sec, .. } = policy
            && refill_per_sec > 0
        {
            return Some(if balance.held > room {
                Recovery::WaitForCapacity
            } else {
                Recovery::RetryAfter {
                    seconds: (balance.spent - (room - balance.held)).div_ceil(refill_per_sec),
                }
            });
        }
        // Even a full refund cannot restore a depleted allowance.
        Some(if balance.spent > room {
            Recovery::RequestQuota
        } else {
            Recovery::WaitForCapacity
        })
    }

    // Cleanup is optional for correctness. Reads always apply elapsed time,
    // including before releasing a hold, when it still excludes refill.
    fn balance(&self, key: &K, policy: Policy) -> Balance {
        let full = Balance {
            spent: 0,
            held: 0,
            tick: self.now.as_secs(),
        };
        let Some(mut b) = self.balances.get(key).copied() else {
            return full;
        };
        if policy.rolled_over(b.tick, self.now.as_secs()) {
            return full;
        }
        if let Policy::TokenBucket { refill_per_sec, .. } = policy {
            let elapsed = self.now.as_secs() - b.tick;
            b.spent = b
                .spent
                .saturating_sub(elapsed.saturating_mul(refill_per_sec));
        }
        b.tick = self.now.as_secs();
        b
    }

    fn save(&mut self, key: &K, policy: Policy, b: Balance) {
        let idle = b.spent == 0 && b.held == 0;
        let old = if idle {
            self.balances.remove(key)
        } else {
            self.balances.insert(key.clone(), b)
        };
        if let Some(at) = old.and_then(|previous| previous.cleanup_at(policy)) {
            self.cleanup.remove(&(at, key.clone()));
        }
        if !idle && let Some(at) = b.cleanup_at(policy) {
            self.cleanup.insert((at, key.clone()));
        }
    }

    fn prune(&mut self, limit: usize) {
        self.windows.prune(self.now, limit);
        for _ in 0..limit {
            if self
                .cleanup
                .first()
                .is_none_or(|(at, _)| *at > self.now.as_secs())
            {
                break;
            }
            if let Some((_, key)) = self.cleanup.pop_first() {
                self.balances.remove(&key);
            }
        }
    }
}

impl<K: Bucket> Buckets<K> {
    /// Start with every bucket at capacity.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Self::starting_at(Duration::ZERO)
    }

    fn starting_at(now: Duration) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Ledger {
            now,
            windows: sliding::Windows::new(),
            configs: BTreeMap::new(),
            grants: BTreeSet::new(),
            finalizing: BTreeSet::new(),
            grant_cleanup: BTreeSet::new(),
            closed: BTreeSet::new(),
            balances: BTreeMap::new(),
            cleanup: BTreeSet::new(),
        })))
    }

    // Local clients have no receipts. Replayable stores only reclaim grants
    // in sweep_now, which can inspect the receipt counts.
    fn advance_to(&self, now: Duration, local_cleanup: usize) -> Result<(), Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Internal)?;
        let tick = now.as_secs() > ledger.now.as_secs();
        ledger.now = now;
        ledger.sweep_grants(local_cleanup, |_| false);
        if tick {
            ledger.prune(64);
        }
        Ok(())
    }

    #[cfg(test)]
    fn refill(&self, seconds: u64) -> Result<(), Error> {
        let now = self.0.lock().map_err(|_| Error::Internal)?.now;
        self.advance_to(now + Duration::from_secs(seconds), 0)
    }

    fn usage(&self, key: &K) -> Result<Usage, Error> {
        Ok(self.0.lock().map_err(|_| Error::Unavailable)?.usage(key))
    }
}

impl<K: Bucket> Buckets<K> {
    fn create_grant(&self, key: K) -> std::result::Result<(), Error> {
        let Policy::Grant {
            create_before_ms, ..
        } = key.policy()
        else {
            return Err(Error::InvalidBucket);
        };
        Capabilities::MEMORY.validate(key.policy())?;
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        if ledger.grants.contains(&key) {
            return Ok(());
        }
        if ledger.closed.contains(&key)
            || ledger.finalizing.contains(&key)
            || ledger.now >= Duration::from_millis(create_before_ms)
        {
            return Err(Error::AllowanceClosed);
        }
        ledger.grants.insert(key);
        Ok(())
    }

    fn close_allowance(&self, key: K) -> std::result::Result<(), Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        match key.policy() {
            Policy::Grant {
                create_before_ms, ..
            } => {
                Capabilities::MEMORY.validate(key.policy())?;
                if ledger.finalizing.contains(&key) {
                    return Ok(());
                }
                if !ledger.grants.remove(&key)
                    && ledger.now >= Duration::from_millis(create_before_ms)
                {
                    return Ok(());
                }
                ledger.grant_cleanup.insert((create_before_ms, key.clone()));
            }
            Policy::Allowance { .. } => {}
            _ => return Err(Error::InvalidBucket),
        }
        ledger.closed.insert(key);
        Ok(())
    }

    fn finalize_grant(&self, key: &K) -> std::result::Result<GrantSettlement, Error> {
        let policy = key.policy();
        if !matches!(policy, Policy::Grant { .. }) {
            return Err(Error::InvalidBucket);
        }
        Capabilities::MEMORY.validate(policy)?;
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        if ledger.grants.remove(key) {
            ledger.finalizing.insert(key.clone());
        } else if !ledger.finalizing.contains(key) {
            return Err(Error::AllowanceClosed);
        }
        let balance = ledger.balance(key, policy);
        Ok(GrantSettlement::new(balance.spent, balance.held))
    }

    fn retire_allowance(&self, key: &K, pending: bool) -> std::result::Result<bool, Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        if let Policy::Grant {
            create_before_ms, ..
        } = key.policy()
        {
            if ledger.grants.contains(key) {
                return Err(Error::InvalidBucket);
            }
            if pending
                || ledger.now < Duration::from_millis(create_before_ms)
                || ledger.balances.get(key).is_some_and(|b| b.held != 0)
            {
                return Ok(false);
            }
            ledger
                .grant_cleanup
                .remove(&(create_before_ms, key.clone()));
            ledger.remove_grant(key);
            return Ok(true);
        }
        if !ledger.closed.contains(key) {
            return Err(Error::InvalidBucket);
        }
        if pending || ledger.balances.get(key).is_some_and(|b| b.held != 0) {
            return Ok(false);
        }
        ledger.balances.remove(key);
        ledger.configs.remove(key);
        Ok(true)
    }

    fn publish(&self, key: K, config: BucketConfig) -> std::result::Result<(), Error> {
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        let default = key.policy();
        if default.grant_deadline() != config.policy.grant_deadline() {
            return Err(Error::InvalidBucket);
        }
        if ledger.blocked(&key, default) {
            return Err(Error::AllowanceClosed);
        }
        if let Some(old) = ledger.configs.get(&key) {
            if *old == config {
                return Ok(());
            }
            if config.revision <= old.revision {
                return Err(Error::RevisionConflict);
            }
        }
        let previous = ledger.policy(&key, default);
        if !previous.compatible(config.policy) {
            return Err(Error::InvalidBucket);
        }
        // Apply the previous rate and remove its cleanup deadline before
        // replacing the configuration. Sliding counters retain their expiry.
        let balance = ledger.balance(&key, previous);
        if let Some(at) = ledger
            .balances
            .remove(&key)
            .and_then(|b| b.cleanup_at(previous))
        {
            ledger.cleanup.remove(&(at, key.clone()));
        }
        ledger.save(&key, config.policy, balance);
        ledger.configs.insert(key, config);
        Ok(())
    }

    #[cfg(test)]
    fn reserve(
        self: &Arc<Self>,
        amounts: &BTreeMap<K, u64>,
    ) -> Result<MemoryHold<K>, ReserveError<K>> {
        self.reserve_configured(Self::prepare(amounts), &BTreeMap::new())
    }

    // Build the hold directly from the request. Only the immutable defaults
    // are safe to resolve before locking the client's accounting state.
    fn prepare(amounts: &BTreeMap<K, u64>) -> Vec<(K, u64, Policy)> {
        amounts
            .iter()
            .map(|(key, &amount)| (key.clone(), amount, key.policy()))
            .collect()
    }

    fn reserve_configured(
        self: &Arc<Self>,
        mut amounts: Vec<(K, u64, Policy)>,
        configs: &BTreeMap<K, BucketConfig>,
    ) -> Result<MemoryHold<K>, ReserveError<K>> {
        let mut ledger = self.0.lock().map_err(|_| Error::Internal)?;
        let mut stale = None;
        for (key, _, policy) in &mut amounts {
            let config = configs.get(key);
            if let Some(plan) = config {
                if policy.grant_deadline() != plan.policy.grant_deadline() {
                    return Err(Error::InvalidBucket.into());
                }
                *policy = plan.policy;
            }
            if ledger.blocked(key, *policy) {
                return Err(ReserveError::denied(key, Recovery::AllowanceClosed));
            }
            // Closure takes precedence over a stale plan on an earlier payer.
            if stale.is_none() && ledger.configs.get(key) != config {
                stale = Some(&*key);
            }
        }
        if let Some(key) = stale {
            return Err(ReserveError::denied(key, Recovery::RefreshPlan));
        }
        // Zero amounts still participate in closure and revision checks.
        amounts.retain(|(_, amount, _)| *amount != 0);
        // An impossible requirement takes precedence over temporary shortages.
        if let Some((key, _, _)) = amounts
            .iter()
            .find(|(_, amount, policy)| *amount > policy.capacity())
        {
            return Err(ReserveError::denied(key, Recovery::ReduceRequest));
        }
        let admitted = ledger.now;
        let second = admitted.as_secs();
        ledger.prune(4);
        // A non-refilling shortage dominates a live hold, which in turn
        // rules out a timed retry. Match the Redis script in any key order.
        let mut timed = None;
        let mut blocked = None;
        for (scope, amount, policy) in &amounts {
            match ledger.shortage(scope, *policy, *amount) {
                None => {}
                Some(Recovery::RetryAfter { seconds }) => {
                    if timed.is_none_or(|(_, longest)| seconds > longest) {
                        timed = Some((scope, seconds));
                    }
                }
                Some(Recovery::WaitForCapacity) => {
                    blocked.get_or_insert(scope);
                }
                Some(other) => return Err(ReserveError::denied(scope, other)),
            }
        }
        if let Some(key) = blocked {
            return Err(ReserveError::denied(key, Recovery::WaitForCapacity));
        }
        if let Some((key, seconds)) = timed {
            return Err(ReserveError::denied(key, Recovery::RetryAfter { seconds }));
        }
        for &(ref scope, amount, policy) in &amounts {
            if let Some(at) = policy.sliding_expiry(admitted) {
                ledger.windows.debit(scope, at, amount);
                continue;
            }
            let b = ledger.balance(scope, policy);
            ledger.save(
                scope,
                policy,
                Balance {
                    tick: second,
                    spent: b.spent,
                    held: b.held + amount,
                },
            );
        }

        Ok(MemoryHold {
            store: self.clone(),
            admitted,
            amounts,
        })
    }
}

/// Outstanding in-memory reservation.
struct MemoryHold<K: Bucket> {
    store: Arc<Buckets<K>>,
    admitted: Duration,
    amounts: Vec<(K, u64, Policy)>,
}

#[cfg(test)]
impl<K: Bucket> MemoryHold<K> {
    fn settle(mut self, usage: impl Fn(&K, u64) -> u64) {
        let _ = self.try_settle(usage);
    }
}

impl<K: Bucket> MemoryHold<K> {
    fn try_settle(&mut self, usage: impl Fn(&K, u64) -> u64) -> Option<usize> {
        // Evaluate application code outside the lock. A panic or invalid usage
        // leaves the original reservation intact for conservative Drop.
        let actual: Vec<_> = self
            .amounts
            .iter()
            .map(|&(ref key, amount, _)| {
                let used = usage(key, amount);
                (used <= amount).then_some(used)
            })
            .collect::<Option<_>>()?;
        self.release(Some(&actual)).ok()
    }

    // Only positive debits are in this hold. Expiry charges all of them in full.
    fn release(&mut self, actual: Option<&[u64]>) -> Result<usize, Error> {
        let mut ledger = self.store.0.lock().map_err(|_| Error::Unavailable)?;
        let clock = ledger.now;
        let now = clock.as_secs();
        let mut refunded = 0;
        let mut credits = Vec::new();
        let mut updates = Vec::with_capacity(self.amounts.len());
        for (i, &(ref key, amount, policy)) in self.amounts.iter().enumerate() {
            let used = actual.map_or(amount, |units| units[i]);
            if let Some(at) = policy.sliding_expiry(self.admitted) {
                if at > clock.as_nanos() {
                    if !ledger.windows.can_release(key, at, amount) {
                        return Err(Error::Unavailable);
                    }
                    // Every slice fits if the total across all live slices fits.
                    if used > amount {
                        ledger
                            .windows
                            .used(key, clock)
                            .checked_add(used - amount)
                            .ok_or(Error::BalanceOverflow)?;
                    }
                    refunded += usize::from(used < amount);
                    credits.push((key, at, amount, used));
                }
                continue;
            }
            if policy.rolled_over(self.admitted.as_secs(), now) {
                continue;
            }
            let charge = if matches!(policy, Policy::Concurrent { .. }) {
                0
            } else {
                refunded += usize::from(used < amount);
                used
            };
            let policy = ledger.policy(key, policy);
            let b = ledger.balance(key, policy);
            let held = b.held.checked_sub(amount).ok_or(Error::Unavailable)?;
            let spent = b.spent.checked_add(charge).ok_or(Error::BalanceOverflow)?;
            // Other leases must still be able to expire at their maxima.
            spent.checked_add(held).ok_or(Error::BalanceOverflow)?;
            updates.push((
                key,
                policy,
                Balance {
                    spent,
                    held,
                    tick: now,
                },
            ));
        }
        for (key, at, amount, used) in credits {
            ledger.windows.release(key, at, amount, used);
        }
        for (key, policy, b) in updates {
            ledger.save(key, policy, b);
            if let Policy::Grant {
                create_before_ms, ..
            } = policy
                && b.held == 0
            {
                ledger.reschedule_grant(key, create_before_ms);
            }
        }
        drop(ledger);
        self.amounts.clear();
        Ok(refunded)
    }
}

impl<K: Bucket> Drop for MemoryHold<K> {
    fn drop(&mut self) {
        if !self.amounts.is_empty() {
            let _ = self.release(None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct Account(String);

    impl Bucket for Account {
        fn policy(&self) -> Policy {
            if self.0 == "session" {
                Policy::Grant {
                    capacity: 10,
                    create_before_ms: 100,
                }
            } else if self.0 == "fixed" {
                Policy::Allowance { capacity: 10 }
            } else {
                Policy::TokenBucket {
                    capacity: 10,
                    refill_per_sec: 2,
                }
            }
        }
    }

    #[test]
    fn closed_grant_releases_its_last_record() {
        let store = Buckets::new();
        let key = Account("session".into());
        store.create_grant(key.clone()).unwrap();
        let hold = store.reserve(&BTreeMap::from([(key.clone(), 2)])).unwrap();
        store.close_allowance(key.clone()).unwrap();
        store.advance_to(Duration::from_millis(100), 1).unwrap();
        assert!(store.0.lock().unwrap().closed.contains(&key));
        drop(hold);
        store.advance_to(Duration::from_millis(101), 1).unwrap();
        let ledger = store.0.lock().unwrap();
        assert!(ledger.grants.is_empty() && ledger.grant_cleanup.is_empty());
        assert!(ledger.closed.is_empty() && ledger.balances.is_empty());
    }

    fn charges(a: u64, b: u64) -> BTreeMap<Account, u64> {
        BTreeMap::from([(Account("a".into()), a), (Account("fixed".into()), b)])
    }

    #[test]
    fn delayed_cleanup_never_loses_a_new_hold_or_delays_refill() {
        let store = Buckets::new();
        let keys = (0..100)
            .map(|id| (Account(format!("{id:02}")), 2))
            .collect();
        drop(store.reserve(&keys).unwrap());
        store.refill(1).unwrap();
        // The last entry is past its refill time but still queued.
        let key = Account("99".into());
        assert!(store.0.lock().unwrap().balances.contains_key(&key));
        assert_eq!(store.usage(&key).unwrap().available(), 10);
        let hold = store.reserve(&BTreeMap::from([(key.clone(), 10)])).unwrap();
        store.refill(1).unwrap();
        assert!(store.0.lock().unwrap().cleanup.is_empty());
        assert_eq!(store.usage(&key).unwrap().available(), 0);
        hold.settle(|_, _| 3);
        assert_eq!(store.usage(&key).unwrap().available(), 7);
        store.refill(1).unwrap();
        assert_eq!(store.usage(&key).unwrap().available(), 9);
        store.refill(1).unwrap();
        assert!(store.0.lock().unwrap().balances.is_empty());
    }

    #[test]
    fn admission_and_refunds_are_atomic() {
        let store = Buckets::new();
        let a = Account("a".into());
        let b = Account("fixed".into());
        let held = store.reserve(&charges(7, 6)).unwrap();
        store.refill(u64::MAX - 1).unwrap();
        assert_eq!(store.usage(&a).unwrap().available(), 3);
        assert!(store.reserve(&charges(3, 5)).is_err());
        assert_eq!(store.usage(&a).unwrap().available(), 3);
        held.settle(|key, max| if *key == a { 2 } else { max });
        assert_eq!(store.usage(&a).unwrap().available(), 8);
        assert_eq!(store.usage(&b).unwrap().available(), 4);
        store.refill(1).unwrap();
        assert_eq!(store.usage(&a).unwrap().available(), 10);
        assert!(store.reserve(&charges(0, 5)).is_err());
        assert_eq!(store.usage(&b).unwrap().available(), 4);
    }

    #[test]
    fn invalid_or_missing_reports_charge_in_full_and_release_capacity() {
        let store = Buckets::new();
        let a = Account("a".into());
        let held = store.reserve(&charges(7, 6)).unwrap();
        held.settle(|key, max| if *key == a { 0 } else { max + 1 });
        assert_eq!(store.usage(&a).unwrap().available(), 3);
        drop(store.reserve(&charges(3, 0)).unwrap());
        assert_eq!(store.usage(&a).unwrap().available(), 0);
        store.refill(5).unwrap();
        assert_eq!(store.usage(&a).unwrap().available(), 10);
    }

    #[test]
    fn unwind_during_settlement_keeps_debit_without_poisoning_store() {
        let store = Buckets::new();
        let held = store.reserve(&charges(4, 0)).unwrap();
        assert!(std::panic::catch_unwind(|| held.settle(|_, _| panic!("missing usage"))).is_err());
        assert_eq!(store.usage(&Account("a".into())).unwrap().available(), 6);
        store.refill(2).unwrap();
        assert_eq!(store.usage(&Account("a".into())).unwrap().available(), 10);
    }

    #[test]
    fn poisoned_store_reports_internal_failure() {
        let store = Buckets::new();
        let held = store.reserve(&charges(1, 0)).unwrap();
        let panic = std::panic::catch_unwind(|| {
            let _guard = store.0.lock().unwrap();
            panic!("simulate failed bookkeeping");
        });
        assert!(panic.is_err());
        drop(held);
        let Err(error) = store.reserve(&charges(1, 0)) else {
            panic!("poisoned store admitted a request");
        };
        assert!(matches!(error, ReserveError::Failed(Error::Internal)));
        assert_eq!(store.refill(1).unwrap_err(), Error::Internal);
    }
}
