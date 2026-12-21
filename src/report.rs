//! Live reporting is independent of admission and administration.
use crate::{Error, Usage};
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
    /// Closed allowance, missing grant or absent schedule coverage.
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
    /// Next fixed or scheduled boundary on the store clock.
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
