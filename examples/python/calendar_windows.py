"""Resolve a logical calendar period once, before publishing it to the store."""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo


def midnight(day: date, zone: ZoneInfo) -> int:
    """Earliest midnight, or first valid instant if local midnight is skipped."""
    local = datetime.combine(day, time.min, zone)
    first = int(local.timestamp())
    if datetime.fromtimestamp(first, zone).replace(tzinfo=None) == local.replace(
        tzinfo=None
    ):
        return first
    # In a gap, fold=0 maps past the transition and fold=1 maps before it.
    lo, hi = int(local.replace(fold=1).timestamp()), first
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if datetime.fromtimestamp(mid, zone).date() < day:
            lo = mid
        else:
            hi = mid
    return hi


def calendar_window(day: date, period: str, timezone: str) -> tuple[int, int, int]:
    """Return period ID and UTC Unix seconds for the period containing day."""
    zone = ZoneInfo(timezone)
    match period:
        case "day":
            identifier = day.year * 10000 + day.month * 100 + day.day
            start, end = day, day + timedelta(days=1)
        case "week":
            year, week, _ = day.isocalendar()
            identifier = year * 100 + week
            start = day - timedelta(days=day.weekday())
            end = start + timedelta(days=7)
        case "month":
            identifier = day.year * 100 + day.month
            start = day.replace(day=1)
            end = (start + timedelta(days=31)).replace(day=1)
        case "year":
            identifier = day.year
            start, end = date(day.year, 1, 1), date(day.year + 1, 1, 1)
        case _:
            raise ValueError("Expected day, week, month or year")
    left, right = midnight(start, zone), midnight(end, zone)
    if left >= right:
        raise ValueError("Skipped calendar period")
    return identifier, left, right


@dataclass(frozen=True, slots=True)
class Calendar:
    """On-demand publisher using the Python process's timezone data."""

    period: str
    timezone: str
    tzdb_version: str
    tolerance_secs: int = 7200

    def proposal(self, now: int, expired_id: int | None) -> tuple[int, int, int]:
        zone = ZoneInfo(self.timezone)
        day = datetime.fromtimestamp(now, zone).date()
        candidate = calendar_window(day, self.period, self.timezone)
        if candidate[0] == expired_id:
            # The stored end passed while local rules still show the old day.
            day = datetime.fromtimestamp(candidate[2], zone).date()
            return calendar_window(day, self.period, self.timezone)
        return candidate
