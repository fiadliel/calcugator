//! Calendar rules belong to the publisher. Stores compare UTC Unix seconds.

use crate::Error;

/// A shared calendar's current window. Publishers agree on the period numbering
/// and timezone, but may use different timezone database releases.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Schedule {
    /// Logical period in increasing order, e.g. 202603 for March 2026.
    pub period_id: u32,
    /// Stable cadence label, e.g. day, week:Monday, month or year.
    pub period: String,
    /// Publisher's IANA zone name, e.g. Europe/Copenhagen.
    pub timezone: String,
    /// Timezone rules used by the winning publisher. Descriptive only.
    pub tzdb_version: String,
    /// Inclusive UTC Unix second. The store adjusts this for offset disagreement.
    pub starts_at: u64,
    /// Exclusive UTC Unix second. Immutable once accepted.
    pub ends_at: u64,
    /// Maximum lead of a successor's proposed start over store time.
    /// Fixed on first publication. Use 7200 for two hours.
    pub tolerance_secs: u32,
}

impl Schedule {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.starts_at >= self.ends_at
            || self.ends_at > 253_402_300_799
            || self.timezone.is_empty()
            || self.tzdb_version.is_empty()
            || self.period.is_empty()
        {
            return Err(Error::InvalidBucket);
        }
        Ok(())
    }

    pub(crate) fn left(&self, second: u64) -> Option<u64> {
        if (self.starts_at..self.ends_at).contains(&second) {
            Some(self.ends_at - second)
        } else {
            None
        }
    }

    // Return false for another publisher's view of the same active period.
    pub(crate) fn activate(&mut self, old: Option<&Self>, now: u64) -> Result<bool, Error> {
        self.validate()?;
        if let Some(old) = old {
            if self.timezone != old.timezone
                || self.period != old.period
                || self.tolerance_secs != old.tolerance_secs
            {
                return Err(Error::InvalidBucket);
            }
            if self.period_id < old.period_id {
                return Err(Error::RevisionConflict);
            }
            if self.period_id == old.period_id {
                return if now < old.ends_at {
                    Ok(false)
                } else {
                    Err(Error::ScheduleUnavailable)
                };
            }
            if now < old.ends_at
                || self.starts_at > now.saturating_add(u64::from(old.tolerance_secs))
            {
                return Err(Error::InvalidBucket);
            }
            // Exclude every old admission, even if the new rules moved midnight back.
            self.starts_at = self.starts_at.clamp(old.ends_at, now);
        }
        if self.left(now).is_none() {
            return Err(Error::InvalidBucket);
        }
        Ok(true)
    }
}
