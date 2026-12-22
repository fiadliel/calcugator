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
//!
//! The optional `postgres` feature provides `postgres::PostgresStore` for static
//! allowances and concurrency slots through [`QuotaStore`] and [`QuotaReporter`].
#![cfg_attr(doctest, doc = include_str!("../docs/tutorials/first-reservation.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/how-to/renew.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/how-to/reserve.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/reference/quota.md"))]
#![cfg_attr(doctest, doc = include_str!("../docs/how-to/telemetry.md"))]
#![cfg_attr(all(doctest, feature = "postgres"), doc = include_str!("../docs/reference/postgres.md"))]
#![cfg_attr(all(doctest, feature = "postgres"), doc = include_str!("../docs/how-to/overload.md"))]
#![cfg_attr(all(doctest, feature = "redis"), doc = include_str!("../docs/how-to/sweep.md"))]
#![cfg_attr(all(doctest, feature = "shadow"), doc = include_str!("../docs/how-to/shadow.md"))]

#[cfg(feature = "shadow")]
mod shadow;
#[cfg(feature = "shadow")]
pub use shadow::ShadowClient;
#[cfg(feature = "calendar")]
mod calendar;
#[cfg(feature = "calendar")]
pub use calendar::Calendar;
mod client;
mod memory;
mod report;
mod schedule;
mod sliding;
pub use client::{MemoryClient, QuotaClient};
pub use report::{Availability, PayerReport, QuotaReport, QuotaReporter};
pub use schedule::Schedule;
pub use sliding::Precision;
pub mod leases;
pub mod telemetry;
pub use leases::reservation::{Charge, Dispatch, RenewalError, Reservation};
pub use telemetry::Telemetry;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "redis")]
pub mod redis;

#[cfg(any(feature = "redis", feature = "postgres"))]
pub mod load;

mod error;
pub use error::{Error, ReserveError};
use std::time::Duration;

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
    /// Reset at published UTC instants. See [`Schedule`].
    ScheduledWindow {
        /// Units per interval.
        capacity: u64,
        /// Shared schedule ID within this store.
        schedule: u32,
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
            | Self::ScheduledWindow { capacity, .. }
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
                Self::ScheduledWindow { schedule: a, .. },
                Self::ScheduledWindow { schedule: b, .. },
            ) => a == b,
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

    fn window_left(
        self,
        second: u64,
        schedules: &std::collections::BTreeMap<u32, Schedule>,
    ) -> Option<u64> {
        if let Self::ScheduledWindow { schedule, .. } = self {
            return schedules.get(&schedule)?.left(second);
        }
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

    fn rolled_over(
        self,
        start: u64,
        now: u64,
        schedules: &std::collections::BTreeMap<u32, Schedule>,
    ) -> bool {
        match self.window_left(start, schedules) {
            Some(left) => now - start >= left,
            None => matches!(self, Self::ScheduledWindow { .. }),
        }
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
    /// Publish UTC windows independently of payer plans.
    fn publish_schedule(
        &self,
        id: u32,
        schedule: Schedule,
    ) -> impl Future<Output = std::result::Result<(), Error>> + Send;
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
    #[expect(clippy::unused_async_trait_impl, reason = "Publish on first poll")]
    async fn publish_schedule(
        &self,
        id: u32,
        schedule: crate::Schedule,
    ) -> std::result::Result<(), Error> {
        self.publish_schedule(id, schedule)
    }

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
    /// Closed allowance, missing grant or absent schedule coverage.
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
