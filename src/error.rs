use crate::Recovery;
use std::fmt;

/// Admission failed. The payer is private application data. Both Display
/// and Debug omit it, even when the key implements Debug.
#[derive(Clone, Eq, PartialEq)]
pub enum ReserveError<K> {
    /// A specific payer prevented admission. No debit was made.
    Denied {
        /// Original key from the reservation.
        payer: K,
        /// How the caller can respond to the denial.
        recovery: Recovery,
    },
    /// A failure without an attributable payer. A lost reply can hide a debit.
    Failed(Error),
}

impl<K> ReserveError<K> {
    pub(crate) fn denied(payer: &K, recovery: Recovery) -> Self
    where
        K: Clone,
    {
        Self::Denied {
            payer: payer.clone(),
            recovery,
        }
    }

    /// Convert a shared admission path's error for renewal or settlement.
    /// A plan mismatch becomes [`Error::RevisionConflict`]. Other denials
    /// cannot occur in a receipt operation and indicate a backend error.
    pub fn into_receipt_error(self) -> Error {
        match self {
            Self::Failed(error) => error,
            Self::Denied {
                recovery: Recovery::RefreshPlan,
                ..
            } => Error::RevisionConflict,
            Self::Denied { .. } => Error::Backend,
        }
    }

    /// The payer that determined the denial, if known.
    pub fn payer(&self) -> Option<&K> {
        match self {
            Self::Denied { payer, .. } => Some(payer),
            Self::Failed(_) => None,
        }
    }

    /// Recommended recovery, if any. Retry safety also depends on the operation.
    pub fn recovery(&self) -> Option<Recovery> {
        match self {
            Self::Denied { recovery, .. } => Some(*recovery),
            Self::Failed(error) => error.recovery(),
        }
    }
}

impl<K> From<Error> for ReserveError<K> {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

impl<K> fmt::Debug for ReserveError<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Denied { recovery, .. } => f
                .debug_struct("Denied")
                .field("recovery", recovery)
                .finish_non_exhaustive(),
            Self::Failed(error) => f.debug_tuple("Failed").field(error).finish(),
        }
    }
}

impl<K> fmt::Display for ReserveError<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Denied { recovery, .. } => write!(f, "Quota reservation denied ({recovery:?})"),
            Self::Failed(error) => error.fmt(f),
        }
    }
}

impl<K> std::error::Error for ReserveError<K> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Denied { .. } => None,
            Self::Failed(error) => Some(error),
        }
    }
}

/// A transport failure can leave the outcome unknown. Retry with the same ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// The allowance has been permanently closed.
    AllowanceClosed,
    /// Settlement would exceed the backend limit for spent plus held units.
    BalanceOverflow,
    /// A dispatch or usage report exceeded its reserved maximum.
    BudgetExceeded,
    /// A metered debit does not match its resource limit or references a missing meter.
    InvalidMapping,
    /// Attachment is only allowed before the first successful dispatch.
    AlreadyDispatched,
    /// Admission has permanently stopped on this client.
    ClientClosed,
    /// Invalid local accounting or a poisoned lock.
    Internal,
    /// Local execution capacity and queue budget were exhausted before dispatch.
    Overloaded,
    /// Store concurrency limits are invalid or exceed the available pool.
    InvalidLimits,
    /// Backend failure, possibly after committing the change.
    Unavailable,
    /// Backend configuration, script or protocol failure. Do not retry automatically.
    Backend,
    /// An existing lease has already expired or settled.
    Closed,
    /// A replay changed the terms, settlement operation or accepted usage report.
    Conflict,
    /// A renewal or settlement has no matching reservation.
    Unknown,
    /// The lease duration is zero or cannot be represented.
    InvalidDuration,
    /// The ID is from the future or outside the replay window.
    OutsideWindow,
    /// The backend cannot represent a payer or its limits.
    InvalidBucket,
    /// The expected plan differs from the published plan.
    RevisionConflict,
    /// No published UTC interval covers the admission instant.
    ScheduleUnavailable,
    /// Usage omitted a payer, added a payer or exceeded the settlement limits.
    InvalidUsage,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::AllowanceClosed => "Allowance permanently closed",
            Self::BalanceOverflow => "Quota balance exceeds storage limit",
            Self::BudgetExceeded => "Resource allowance exceeded",
            Self::InvalidMapping => "Meter and reservation limits do not match",
            Self::AlreadyDispatched => "Reservation has already dispatched work",
            Self::ClientClosed => "Quota client has shut down",
            Self::Internal => "Quota accounting unavailable",
            Self::Overloaded => "Local quota store capacity exhausted",
            Self::InvalidLimits => "Invalid quota store concurrency limits",
            Self::Unavailable => "Quota store unavailable",
            Self::Backend => "Quota backend rejected the operation",
            Self::Closed => "Quota lease already closed",
            Self::Conflict => "Conflicting reservation replay",
            Self::Unknown => "Unknown reservation ID",
            Self::OutsideWindow => "Reservation outside replay window",
            Self::InvalidBucket => "Invalid quota bucket",
            Self::InvalidDuration => "Invalid lease duration",
            Self::ScheduleUnavailable => "Quota schedule does not cover this instant",
            Self::RevisionConflict => "Quota plan revision conflict",
            Self::InvalidUsage => "Invalid quota usage report",
        })
    }
}

impl std::error::Error for Error {}

impl Error {
    /// Recommended recovery for transport, administration and dispatch failures.
    #[must_use]
    pub fn recovery(self) -> Option<Recovery> {
        match self {
            Self::Overloaded | Self::Unavailable | Self::Closed | Self::OutsideWindow => {
                Some(Recovery::Backoff)
            }
            Self::RevisionConflict => Some(Recovery::RefreshPlan),
            Self::AllowanceClosed => Some(Recovery::AllowanceClosed),
            _ => None,
        }
    }
}
