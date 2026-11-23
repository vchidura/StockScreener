"""G102 R80 (Nov 22): the self-heal checks read the session from the exchange calendar.

Nov 27 and Dec 24 2026 close at 13:00 New York (18:00 UTC). With the fixed 09:30-16:00 weekday rule the three hours
after an early close, and a whole holiday, read as "in session": the ended Options stream was reported STREAM_STALE
ERROR ("no heartbeat during the session") and STREAM_LAG instead of the off-hours B14a finding.
"""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from realtime import self_heal

UTC = timezone.utc


def _at(day, hour, minute=0):
    return datetime(2026, 11, day, hour, minute, tzinfo=UTC)


class _Cursor:
    def __init__(self, answers):
        self.answers, self.rows = answers, []
        self.connection = SimpleNamespace(rollback=lambda: None)

    def execute(self, sql, params=None):
        self.rows = next((list(rows) for needle, rows in self.answers.items() if needle in sql), [])

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else (0, None)


def test_a_regular_session_is_open_to_close():
    assert not self_heal.in_session(_at(25, 14, 29))
    assert self_heal.in_session(_at(25, 14, 30))
    assert self_heal.in_session(_at(25, 20, 0))
    assert self_heal.in_session(_at(25, 21, 0))
    assert not self_heal.in_session(_at(25, 21, 1))


def test_an_early_close_ends_the_session_at_1300_new_york():
    assert self_heal.in_session(_at(27, 14, 30))
    assert self_heal.in_session(_at(27, 18, 0))
    assert not self_heal.in_session(_at(27, 18, 1))
    assert not self_heal.in_session(_at(27, 20, 0))
    assert not self_heal.in_session(datetime(2026, 12, 24, 19, 0, tzinfo=UTC))


def test_a_holiday_and_a_weekend_are_not_sessions():
    assert not self_heal.in_session(_at(26, 16, 0))  # Thanksgiving, a Thursday
    assert not self_heal.in_session(_at(28, 16, 0))  # Saturday


def test_without_a_calendar_the_regular_hours_are_kept():
    class Broken:
        def session_on_or_after(self, day):
            raise RuntimeError("calendar unavailable")

    assert self_heal.in_session(_at(25, 16, 0), calendar=Broken())
    assert self_heal.in_session(_at(27, 20, 0), calendar=Broken())  # the old rule: still "in session" on a half day
    assert not self_heal.in_session(_at(28, 16, 0), calendar=Broken())


def test_after_an_early_close_the_ended_stream_is_not_a_session_error():
    """19:00 UTC on Nov 27: the Options stream stopped at the 18:05 stop; its session row stays open until the next
    session's registration ends it (B14a). That is the off-hours DEGRADED finding, never 'during the session'."""
    after_close = _at(27, 19, 0)
    stopped = [("OPTIONS", "b847f3cc-0000", "LIVE", _at(27, 18, 5), _at(27, 18, 5))]
    (finding,) = self_heal.check_streams(_Cursor({"FROM rt.stream_sessions": stopped}), after_close)
    assert finding.kind == "STREAM_STALE" and finding.severity == "DEGRADED" and finding.key == "OPTIONS|previous"
    # a stream that still beats but has no new events after the close is not behind
    beating = [("OPTIONS", "b847f3cc-0000", "LIVE", after_close - timedelta(seconds=5), _at(27, 18, 5))]
    assert self_heal.check_streams(_Cursor({"FROM rt.stream_sessions": beating}), after_close) == []
    # during the short session the same silence is still an error
    in_session = _at(27, 17, 0)
    silent = [("OPTIONS", "x-0000", "LIVE", in_session - timedelta(minutes=10), in_session - timedelta(minutes=10))]
    (finding,) = self_heal.check_streams(_Cursor({"FROM rt.stream_sessions": silent}), in_session)
    assert finding.severity == "ERROR"


def test_after_an_early_close_parked_preparation_and_stale_breadth_are_not_checked():
    after_close = _at(27, 19, 0)
    parked = {"advanced_options_preparation_work": [("SPY", "CATALOG_QUOTE", "PENDING", after_close + timedelta(hours=5), 3, "")]}
    assert self_heal.check_preparation_parked(_Cursor(parked), after_close) == []

    def breadth(now):
        return {"FROM rt.option_breadth_captures": [("SPY", now - timedelta(minutes=50), now - timedelta(minutes=1))]}

    assert self_heal.check_breadth_stale(_Cursor(breadth(after_close)), after_close) == []
    in_session = _at(27, 17, 0)  # the same rows inside the short session are still reported
    (finding,) = self_heal.check_breadth_stale(_Cursor(breadth(in_session)), in_session)
    assert finding.kind == "BREADTH_STALE"
