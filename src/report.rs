//! Live reporting is independent of admission and administration.
use crate::{Bucket, Buckets, Error, Policy, Usage};
use std::collections::BTreeMap;

/// Inspect several payers without acquiring leases or administering plans.
/// All rows reflect the same store time and accounting state.
pub trait QuotaReporter<K>: Send + Sync {
    /// Read one snapshot. Reads don't sweep outstanding leases.
    ///
    /// # Errors
    /// Returns [`Error::InvalidBucket`] for empty or duplicate keys or unsupported
    /// policies. Store and clock failures fail the entire report.
    fn report(&self, keys: &[K]) -> impl Future<Output = Result<QuotaReport<K>, Error>> + Send;
}

/// One point-in-time view. Admission may change immediately after the read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuotaReport<K> {
    /// Store time in milliseconds since its epoch, rounded down.
    pub as_of_ms: u64,
    /// Exactly one entry for each requested payer.
    pub payers: BTreeMap<K, PayerReport>,
}

/// Availability of one more unit under the current plan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Availability {
    /// At least one unit is free.
    Available,
    /// A hold, refill or window boundary could restore capacity.
    Temporary,
    /// No units can return without a plan change or a new budget.
    Exhausted,
    /// Closed allowance or missing grant.
    Closed,
}

/// Current usage and effective plan details. Blocked payers omit plan details.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayerReport {
    /// Current balance. Use [`Usage::available`] for headroom.
    pub usage: Usage,
    /// Published revision, including zero. Static policies have no revision.
    pub revision: Option<u64>,
    /// Token refill per whole second. Zero means refill is disabled.
    pub refill_per_sec: Option<u64>,
    /// Next fixed-window boundary on the store clock.
    pub reset_at_ms: Option<u64>,
    /// Earliest active rolling debit expiry, rounded up to a millisecond.
    pub next_expiry_ms: Option<u64>,
}

impl PayerReport {
    /// Classify the balance without predicting the outcome of an actual request.
    #[must_use]
    pub fn availability(&self) -> Availability {
        match self.usage {
            Usage::Blocked => Availability::Closed,
            _ if self.usage.available() > 0 => Availability::Available,
            Usage::Balance { capacity: 0, .. } => Availability::Exhausted,
            Usage::Balance {
                capacity, spent, ..
            } if spent >= capacity
                && self.refill_per_sec.unwrap_or(0) == 0
                && self.reset_at_ms.is_none()
                && self.next_expiry_ms.is_none() =>
            {
                Availability::Exhausted
            }
            Usage::Balance { .. } => Availability::Temporary,
        }
    }
}

impl<K: Bucket> Buckets<K> {
    pub(super) fn report(&self, keys: &[K]) -> Result<QuotaReport<K>, Error> {
        if keys.is_empty() {
            return Err(Error::InvalidBucket);
        }
        let mut ledger = self.0.lock().map_err(|_| Error::Unavailable)?;
        let second = ledger.now.as_secs();
        let as_of_ms = u64::try_from(ledger.now.as_millis()).map_err(|_| Error::Internal)?;
        let mut payers = BTreeMap::new();
        for key in keys {
            let usage = ledger.usage(key);
            let policy = ledger.policy(key, key.policy());
            let revision = ledger
                .configs
                .get(key)
                .filter(|_| usage != Usage::Blocked)
                .map(|config| config.revision);
            let refill_per_sec = match policy {
                Policy::TokenBucket { refill_per_sec, .. } => Some(refill_per_sec),
                _ => None,
            };
            let reset_at_ms = policy
                .window_left(second)
                .map(|left| {
                    second
                        .checked_add(left)
                        .and_then(|at| at.checked_mul(1000))
                        .ok_or(Error::Internal)
                })
                .transpose()?;
            // usage() has already discarded every expired counter for this key.
            let next_expiry_ms = ledger
                .windows
                .next_expiry(key)
                .map(|ns| u64::try_from(ns.div_ceil(1_000_000)).map_err(|_| Error::Internal))
                .transpose()?;
            let row = PayerReport {
                usage,
                revision,
                refill_per_sec,
                reset_at_ms,
                next_expiry_ms,
            };
            if payers.insert(key.clone(), row).is_some() {
                return Err(Error::InvalidBucket);
            }
        }
        Ok(QuotaReport { as_of_ms, payers })
    }
}
