//! Optional publisher for local calendar quotas.
use crate::{Error, Schedule};
use jiff::{
    Timestamp, ToSpan,
    civil::Date,
    tz::{AmbiguousOffset, TimeZone},
};
use std::time::Duration;

/// Resolve local calendar periods with bundled IANA rules. Register this
/// publisher on the store for on-demand rollover, or use [`Self::window_at`]
/// to generate a proposal for manual publication.
#[derive(Clone, Debug)]
pub struct Calendar {
    zone: TimeZone,
    name: &'static str,
    period: Period,
    tolerance_secs: u32,
}

#[derive(Clone, Copy, Debug)]
enum Period {
    Day,
    Week,
    Month,
    Year,
}

impl Calendar {
    fn new(name: &str, period: Period) -> Result<Self, Error> {
        let (name, data) = jiff_tzdb::get(name).ok_or(Error::InvalidBucket)?;
        Ok(Self {
            name,
            zone: TimeZone::tzif(name, data).map_err(|_| Error::InvalidBucket)?,
            period,
            tolerance_secs: 7200,
        })
    }

    /// Reset at local midnight.
    ///
    /// # Errors
    /// Unknown IANA timezone.
    pub fn daily(zone: &str) -> Result<Self, Error> {
        Self::new(zone, Period::Day)
    }

    /// Reset on Monday at local midnight, using the ISO week-year.
    ///
    /// # Errors
    /// Unknown IANA timezone.
    pub fn weekly(zone: &str) -> Result<Self, Error> {
        Self::new(zone, Period::Week)
    }

    /// Reset at the start of each local calendar month.
    ///
    /// # Errors
    /// Unknown IANA timezone.
    pub fn monthly(zone: &str) -> Result<Self, Error> {
        Self::new(zone, Period::Month)
    }

    /// Reset on January 1 at local midnight.
    ///
    /// # Errors
    /// Unknown IANA timezone.
    pub fn yearly(zone: &str) -> Result<Self, Error> {
        Self::new(zone, Period::Year)
    }

    /// Set how far a successor's local start can lead store time after
    /// the previous period expires. Defaults to two hours.
    ///
    /// # Errors
    /// Requires whole seconds fitting in a `u32`.
    pub fn with_tolerance(mut self, tolerance: Duration) -> Result<Self, Error> {
        if tolerance.subsec_nanos() != 0 {
            return Err(Error::InvalidDuration);
        }
        self.tolerance_secs =
            u32::try_from(tolerance.as_secs()).map_err(|_| Error::InvalidDuration)?;
        Ok(self)
    }

    fn midnight(&self, date: Date) -> Result<u64, Error> {
        let local = self.zone.to_ambiguous_timestamp(date.at(0, 0, 0, 0));
        let gap = matches!(local.offset(), AmbiguousOffset::Gap { .. });
        let earlier = local.earlier().map_err(|_| Error::InvalidBucket)?;
        // A gap can straddle midnight. Use the transition itself, which
        // is the first valid instant, even for an entirely skipped date.
        let instant = if gap {
            self.zone
                .following(earlier)
                .next()
                .ok_or(Error::InvalidBucket)?
                .timestamp()
        } else {
            earlier
        };
        Ok(u64::try_from(instant.as_second()).unwrap_or_default())
    }

    /// Return the period containing a UTC Unix second.
    ///
    /// # Errors
    /// The timestamp or an endpoint lies outside the supported calendar.
    pub fn window_at(&self, second: u64) -> Result<Schedule, Error> {
        let ts = Timestamp::from_second(i64::try_from(second).map_err(|_| Error::InvalidBucket)?)
            .map_err(|_| Error::InvalidBucket)?;
        self.window(self.zone.to_datetime(ts).date())
    }

    fn window(&self, date: Date) -> Result<Schedule, Error> {
        let year = u32::try_from(date.year()).map_err(|_| Error::InvalidBucket)?;
        let month = year * 100 + u32::from(date.month().unsigned_abs());
        let (period, period_id, start, length) = match self.period {
            Period::Day => (
                "day",
                month * 100 + u32::from(date.day().unsigned_abs()),
                date,
                1.day(),
            ),
            Period::Week => {
                let iso = date.iso_week_date();
                let monday = date
                    .checked_sub(date.weekday().to_monday_zero_offset().days())
                    .map_err(|_| Error::InvalidBucket)?;
                (
                    "week",
                    u32::from(iso.year().unsigned_abs()) * 100
                        + u32::from(iso.week().unsigned_abs()),
                    monday,
                    1.week(),
                )
            }
            Period::Month => ("month", month, date.first_of_month(), 1.month()),
            Period::Year => ("year", year, date.first_of_year(), 1.year()),
        };
        let end = start
            .checked_add(length)
            .map_err(|_| Error::InvalidBucket)?;
        let proposal = Schedule {
            period_id,
            period: period.into(),
            timezone: self.name.into(),
            tzdb_version: jiff_tzdb::VERSION.into(),
            starts_at: self.midnight(start)?,
            ends_at: self.midnight(end)?,
            tolerance_secs: self.tolerance_secs,
        };
        proposal.validate()?;
        Ok(proposal)
    }

    pub(crate) fn proposal(&self, now: u64, old: Option<&Schedule>) -> Result<Schedule, Error> {
        let current = self.window_at(now)?;
        // The stored day may already have expired while our rules still
        // show yesterday. Only the store may authorize an early local start.
        if old.is_some_and(|s| s.ends_at <= now && current.period_id == s.period_id) {
            self.window_at(current.ends_at)
        } else {
            Ok(current)
        }
    }
}
