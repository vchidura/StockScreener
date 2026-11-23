"""When a US equity option stops trading on its expiration date (G102 R80, Nov 22 2026).

One rule for every reader that counts the time left to a same-day expiry: the exchange calendar's close of the
expiration session, so an early-close day (13:00 New York: Nov 27 and Dec 24 2026) ends at 13:00 instead of 16:00.
On every regular session the calendar close is 16:00 New York, the instant the readers used before. A date that is not
a session, or a calendar that cannot be read, gives 16:00 New York as before: this never raises.

Cost: one calendar lookup per expiration date per process (cached); the calendar object is the process-wide one the
`exchange_calendars` package keeps. Callers reach this only for a contract expiring on the valuation day.
"""
from __future__ import annotations

from datetime import date, datetime, time as clock_time, timezone
from functools import lru_cache
from zoneinfo import ZoneInfo

UTC = timezone.utc
EXCHANGE_TIME_ZONE = ZoneInfo("America/New_York")


def regular_expiry_close(expiration: date) -> datetime:
    """16:00 New York on the expiration date (the rule before R80, and the fallback)."""
    return datetime.combine(expiration, clock_time(16), EXCHANGE_TIME_ZONE).astimezone(UTC)


@lru_cache(maxsize=512)
def expiry_close(expiration: date) -> datetime:
    """The expiry session's close (exchange calendar; early closes included), else 16:00 New York."""
    try:
        from options.calendar import OptionExchangeCalendar

        return OptionExchangeCalendar().session_close(expiration)
    except Exception:  # noqa: BLE001 - not a session on the calendar, or no calendar: the standard close
        return regular_expiry_close(expiration)


def early_expiry_close(expiration: date) -> datetime | None:
    """The close when the expiration session ends before 16:00 New York, else None."""
    close = expiry_close(expiration)
    return close if close < regular_expiry_close(expiration) else None
