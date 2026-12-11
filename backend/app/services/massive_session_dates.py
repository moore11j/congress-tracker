"""Trading dates for Massive stock DAY aggregates, never minute snapshots.

Provider contract from 2026-12-07: day windows open at 21:00 New York
on the preceding calendar evening. Preserve historical callers' conventions.
https://massive.com/docs/rest/stocks/aggregates/custom-bars
"""
from datetime import date, datetime, timedelta, timezone
import math
from zoneinfo import ZoneInfo

NEW_DAILY_CONTRACT = date(2026, 12, 7)
FIRST_OVERNIGHT_OPEN = datetime(2026, 12, 7, 2, tzinfo=timezone.utc)


def daily_bar_available_at(session_date, price_source):
    """Earliest safe completed-bar time; legacy sources retain their own clocks."""
    day = date.fromisoformat(session_date) if isinstance(session_date, str) else session_date
    if not str(price_source or '').startswith('massive') or day < NEW_DAILY_CONTRACT:
        return None
    return datetime(day.year, day.month, day.day, 20, 15,
                    tzinfo=ZoneInfo('America/New_York')).astimezone(timezone.utc)


def daily_session_date(timestamp, *, legacy_timezone="America/New_York"):
    if isinstance(timestamp, bool):
        raise ValueError("Invalid daily aggregate timestamp")
    value = float(timestamp)
    if not math.isfinite(value) or value <= 0 or not value.is_integer():
        raise ValueError("Invalid daily aggregate timestamp")
    instant = datetime.fromtimestamp(value / 1000, timezone.utc)
    if instant < FIRST_OVERNIGHT_OPEN:
        return instant.astimezone(ZoneInfo(legacy_timezone)).date()
    local = instant.astimezone(ZoneInfo("America/New_York"))
    if (local.hour, local.minute, local.second, local.microsecond) != (21, 0, 0, 0):
        raise ValueError("Unexpected Massive stock daily window boundary")
    return local.date() + timedelta(days=1)
