"""Nov 30 2026 live incident: fundamentals coverage written at the Nov 27 early close (18:12 UTC) with a 3-day validity
expired at 18:12 on Monday Nov 30, inside the session; the preparation role refreshes only in idle slots, so 132 ticker
workspaces went unavailable from E:18:15. The earnings calendar had the same 3-day validity. Coverage must now be due
before the open when it would end before the coming close, and a refresh must last through the next session."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from options.calendar import OptionExchangeCalendar
from realtime.earnings_calendar_refresh import EARNINGS_CALENDAR_VALIDITY, earnings_calendar_refresh_due_cursor
from realtime.fed_calendar_refresh import COVERAGE_CLOSE_MARGIN, coming_session_close, coverage_valid_until
from realtime.fundamentals_refresh import FUNDAMENTALS_VALIDITY, fundamentals_refresh_due_cursor

UTC = timezone.utc
CALENDAR = OptionExchangeCalendar("XNYS")
FRIDAY_EARLY_CLOSE = datetime(2026, 11, 27, 18, 0, tzinfo=UTC)
FRIDAY_REFRESH = datetime(2026, 11, 27, 18, 12, tzinfo=UTC)
MONDAY_PRE_OPEN = datetime(2026, 11, 30, 13, 33, tzinfo=UTC)
MONDAY_CLOSE = datetime(2026, 11, 30, 21, 0, tzinfo=UTC)


class Cursor:
    def __init__(self, one=None, many=()):
        self.one, self.many = one, list(many)

    def execute(self, statement, params=None):
        self.statement, self.params = statement, params

    def fetchone(self):
        return self.one

    def fetchall(self):
        return self.many


def test_coming_session_close_is_the_open_session_or_the_next_one():
    assert CALENDAR.session_close(FRIDAY_EARLY_CLOSE.date()) == FRIDAY_EARLY_CLOSE
    assert coming_session_close(MONDAY_PRE_OPEN, CALENDAR) == MONDAY_CLOSE
    assert coming_session_close(datetime(2026, 11, 30, 15, 0, tzinfo=UTC), CALENDAR) == MONDAY_CLOSE
    assert coming_session_close(FRIDAY_REFRESH, CALENDAR) == MONDAY_CLOSE
    assert coming_session_close(datetime(2026, 11, 28, 12, 0, tzinfo=UTC), CALENDAR) == MONDAY_CLOSE
    assert coming_session_close(MONDAY_CLOSE + timedelta(minutes=5), CALENDAR) == datetime(2026, 12, 1, 21, 0, tzinfo=UTC)


def test_a_refresh_lasts_through_the_next_session_even_after_an_early_close_friday():
    assert coverage_valid_until(FRIDAY_REFRESH, CALENDAR, FUNDAMENTALS_VALIDITY) == MONDAY_CLOSE + COVERAGE_CLOSE_MARGIN
    assert coverage_valid_until(FRIDAY_REFRESH, CALENDAR, EARNINGS_CALENDAR_VALIDITY) == MONDAY_CLOSE + COVERAGE_CLOSE_MARGIN
    # An ordinary weekday close keeps its own 3 days (longer than the next session's close).
    thursday = datetime(2026, 11, 5, 21, 5, tzinfo=UTC)
    assert coverage_valid_until(thursday, CALENDAR, FUNDAMENTALS_VALIDITY) == thursday + FUNDAMENTALS_VALIDITY
    # Christmas: Thu Dec 24 early close, Fri Dec 25 holiday -> must last through Mon Dec 28.
    christmas_eve = datetime(2026, 12, 24, 18, 10, tzinfo=UTC)
    assert coverage_valid_until(christmas_eve, CALENDAR, FUNDAMENTALS_VALIDITY) >= datetime(2026, 12, 28, 21, 0, tzinfo=UTC)


def test_fundamentals_due_before_the_open_when_coverage_ends_inside_the_session():
    security = SimpleNamespace(security_id="00000000-0000-0000-0000-000000000001")
    expiring = Cursor(many=[{"security_id": security.security_id, "checked_at": FRIDAY_REFRESH,
                             "valid_until": FRIDAY_REFRESH + FUNDAMENTALS_VALIDITY}])
    assert fundamentals_refresh_due_cursor(expiring, now=MONDAY_PRE_OPEN, calendar=CALENDAR, securities={"AAPL": security})
    lasting = Cursor(many=[{"security_id": security.security_id, "checked_at": FRIDAY_REFRESH,
                            "valid_until": MONDAY_CLOSE + COVERAGE_CLOSE_MARGIN}])
    assert not fundamentals_refresh_due_cursor(lasting, now=MONDAY_PRE_OPEN, calendar=CALENDAR, securities={"AAPL": security})
    # After Monday's close the post-close refresh is still due (its check predates that close).
    assert fundamentals_refresh_due_cursor(lasting, now=MONDAY_CLOSE + timedelta(minutes=10), calendar=CALENDAR,
                                           securities={"AAPL": security})


def test_earnings_due_before_the_open_when_coverage_ends_inside_the_session():
    expiring = Cursor(one=(FRIDAY_REFRESH, FRIDAY_REFRESH + EARNINGS_CALENDAR_VALIDITY))
    assert earnings_calendar_refresh_due_cursor(expiring, now=MONDAY_PRE_OPEN, calendar=CALENDAR)
    lasting = Cursor(one=(FRIDAY_REFRESH, MONDAY_CLOSE + COVERAGE_CLOSE_MARGIN))
    assert not earnings_calendar_refresh_due_cursor(lasting, now=MONDAY_PRE_OPEN, calendar=CALENDAR)
    # A company without coverage through the coming close is due (the per-company query uses the coming close).
    per_company = Cursor(one=(FRIDAY_REFRESH, MONDAY_CLOSE + COVERAGE_CLOSE_MARGIN), many=[("CRWD",)])
    assert earnings_calendar_refresh_due_cursor(per_company, now=MONDAY_PRE_OPEN, calendar=CALENDAR,
                                                companies=("AAPL", "CRWD"))
    assert per_company.params[-1] == MONDAY_CLOSE
