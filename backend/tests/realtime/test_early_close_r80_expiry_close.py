"""G102 R80 (Nov 22): same-day expiry time counts to the exchange calendar's close.

The readers that value a contract on its expiration day (window marks, breadth, exposure, IV summary, O3 alert
valuation, gamma read, the OS expression catalog) counted to 16:00 New York (the gamma read: 21:00 UTC). They now
share `realtime.option_expiry_close`. The requirement: on every regular session nothing changes, to the instant; on
an early-close day the close is 13:00 New York. Proved here against the old expressions for every calendar day of
2026 and 2027.
"""
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from exchange_calendars.exchange_calendar_xnys import XNYSExchangeCalendar

from realtime import option_expiry_close
from realtime.option_expiry_close import early_expiry_close, expiry_close, regular_expiry_close

UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
YEAR_SECONDS = 365.0 * 86400.0
# The dates of 2026-2027 on which the calendar close is before 16:00 New York (all 13:00 New York).
EARLY_CLOSE_DATES = (date(2026, 11, 27), date(2026, 12, 24), date(2027, 11, 26))
DAYS = tuple(date(2026, 1, 1) + timedelta(days=offset) for offset in range(730))
# The default calendar ends one year after the day it is built (today + 1 year), so the days of late 2027 need one
# with an explicit end. The helper is run against this calendar in every test of this file.
XNYS = XNYSExchangeCalendar(start="2025-01-01", end="2027-12-31")
SESSIONS = tuple(day for day in DAYS if XNYS.is_session(str(day)))


@pytest.fixture(autouse=True)
def _calendar_through_2027(monkeypatch):
    import options.calendar

    monkeypatch.setattr(options.calendar.exchange_calendars, "get_calendar", lambda name, *args, **kwargs: XNYS)
    option_expiry_close.expiry_close.cache_clear()
    yield
    option_expiry_close.expiry_close.cache_clear()


def _old_close(expiration):  # advanced_options_projection / option_alert_valuation / os_expression_catalog before R80
    return datetime.combine(expiration, time(16), NEW_YORK)


def _old_gamma_close(expiration):  # options_gamma_read before R80
    return datetime(expiration.year, expiration.month, expiration.day, 21, tzinfo=UTC)


def _old_projection_years(expiration, cutoff):
    days = (expiration - cutoff.date()).days
    if days > 0:
        return days / 365.0
    if days < 0:
        return None
    remaining = (_old_close(expiration) - cutoff).total_seconds()
    return remaining / YEAR_SECONDS if remaining > 0 else None


def _old_valuation_years(expiration, at):
    days = (expiration - at.astimezone(NEW_YORK).date()).days
    if days > 0:
        return days / 365.0
    if days < 0:
        return None
    remaining = (_old_close(expiration) - at).total_seconds()
    return remaining / YEAR_SECONDS if remaining > 0 else None


def _instants(day):
    """Same-day valuation instants across the session and around both closes, plus the days before and after."""
    base = datetime(day.year, day.month, day.day, tzinfo=UTC)
    minutes = (13 * 60 + 30, 14 * 60 + 35, 16 * 60, 16 * 60 + 55, 17 * 60, 17 * 60 + 55, 18 * 60, 18 * 60 + 5,
               19 * 60 + 55, 20 * 60, 20 * 60 + 55, 21 * 60, 21 * 60 + 5)
    return [base + timedelta(minutes=value) for value in minutes] + [base - timedelta(hours=5), base + timedelta(days=1, hours=15)]


def test_the_sessions_of_2026_and_2027_are_all_covered():
    assert len(SESSIONS) == 502 and SESSIONS[0] == date(2026, 1, 2) and SESSIONS[-1] == date(2027, 12, 31)


def test_the_close_differs_from_1600_new_york_only_on_the_early_close_dates():
    differing = [day for day in DAYS if expiry_close(day) != _old_close(day)]
    assert tuple(differing) == EARLY_CLOSE_DATES
    for day in EARLY_CLOSE_DATES:
        assert expiry_close(day) == datetime.combine(day, time(13), NEW_YORK)
        assert early_expiry_close(day) == expiry_close(day)
    for day in DAYS:
        assert regular_expiry_close(day) == _old_close(day)
        if day not in EARLY_CLOSE_DATES:
            assert early_expiry_close(day) is None
            assert expiry_close(day).tzinfo is not None and expiry_close(day) == _old_close(day)


def test_projection_years_are_identical_on_every_other_date():
    from realtime.advanced_options_projection import _time_to_expiration_years

    differing = set()
    for day in DAYS:
        for at in _instants(day):
            new, old = _time_to_expiration_years(day, at), _old_projection_years(day, at)
            if new != old:  # exact: the same float or both None
                differing.add(day)
    assert tuple(sorted(differing)) == EARLY_CLOSE_DATES


def test_alert_valuation_years_are_identical_on_every_other_date():
    from realtime.option_alert_valuation import time_to_expiration_years

    differing = set()
    for day in DAYS:
        for at in _instants(day):
            if time_to_expiration_years(day, at) != _old_valuation_years(day, at):
                differing.add(day)
    assert tuple(sorted(differing)) == EARLY_CLOSE_DATES


def test_the_gamma_read_keeps_its_fixed_2100_utc_on_every_other_date():
    from realtime.options_gamma_read import _expiry_close

    assert tuple(day for day in DAYS if _expiry_close(day) != _old_gamma_close(day)) == EARLY_CLOSE_DATES
    for day in EARLY_CLOSE_DATES:
        assert _expiry_close(day) == datetime(day.year, day.month, day.day, 18, tzinfo=UTC)
    assert _expiry_close(date(2026, 7, 17)) == datetime(2026, 7, 17, 21, tzinfo=UTC)  # daylight time: unchanged


def test_the_expression_catalog_and_the_package_horizon_share_the_rule():
    from realtime import advanced_options_pkg_horizon
    from realtime.advanced_options_os_expression_catalog import _expiry_close

    assert advanced_options_pkg_horizon.expiry_close is expiry_close
    assert tuple(day for day in DAYS if _expiry_close(day) != _old_close(day)) == EARLY_CLOSE_DATES
    assert all(_expiry_close(day) == expiry_close(day) for day in DAYS)


def test_nov_27_minutes_to_expiry():
    from realtime.advanced_options_projection import _time_to_expiration_years
    from realtime.option_alert_valuation import time_to_expiration_years
    from realtime.options_gamma_read import _expiry_close

    day = date(2026, 11, 27)

    def minutes(value):
        return None if value is None else value * YEAR_SECONDS / 60

    for function in (_time_to_expiration_years, time_to_expiration_years):
        assert minutes(function(day, datetime(2026, 11, 27, 15, 0, tzinfo=UTC))) == pytest.approx(180)
        assert minutes(function(day, datetime(2026, 11, 27, 17, 55, tzinfo=UTC))) == pytest.approx(5)
        assert function(day, datetime(2026, 11, 27, 18, 0, tzinfo=UTC)) is None  # 0 minutes left: expired
        assert function(day, datetime(2026, 11, 27, 19, 0, tzinfo=UTC)) is None
        assert function(day, datetime(2026, 11, 25, 20, 0, tzinfo=UTC)) == 2 / 365.0  # whole days: untouched
    assert (_expiry_close(day) - datetime(2026, 11, 27, 17, 55, tzinfo=UTC)).total_seconds() == 300
    assert (_expiry_close(day) - datetime(2026, 11, 27, 18, 0, tzinfo=UTC)).total_seconds() == 0


def test_a_failing_calendar_falls_back_to_1600_new_york(monkeypatch):
    import options.calendar

    class Broken:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("calendar unavailable")

    monkeypatch.setattr(options.calendar, "OptionExchangeCalendar", Broken)
    option_expiry_close.expiry_close.cache_clear()
    try:
        early = date(2026, 11, 27)
        assert expiry_close(early) == _old_close(early)
        assert early_expiry_close(early) is None
        from realtime.advanced_options_projection import _time_to_expiration_years

        at = datetime(2026, 11, 27, 17, 55, tzinfo=UTC)
        assert _time_to_expiration_years(early, at) == _old_projection_years(early, at)
    finally:
        option_expiry_close.expiry_close.cache_clear()


def test_a_date_that_is_not_a_session_keeps_1600_new_york():
    good_friday = date(2026, 4, 3)
    assert not XNYS.is_session(str(good_friday))
    assert expiry_close(good_friday) == _old_close(good_friday)
    assert expiry_close(date(2026, 11, 28)) == _old_close(date(2026, 11, 28))  # a Saturday
