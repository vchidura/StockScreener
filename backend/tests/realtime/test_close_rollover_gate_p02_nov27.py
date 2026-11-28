"""Nov 27 (fix session Nov 28, item P0-2): the early close's E:18:00-retry2 ran at 18:17:44, before the week's 1WK
rollover finished (18:19:49); 130 of 147 ticker workspaces failed - 129 with exchange_calendars' "Parameter `date`
receieved as '1973-01-02' ... cannot be earlier than the first session of calendar 'XNYS'" (their listing dates), COIN
with "Ticker native adjusted weekly history drift". REALTIME_V2_CLOSE_ROLLOVER_GATE: OFF unless set."""
from contextlib import contextmanager
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

import realtime.stage_runners_equity as runners
from options.calendar import OptionExchangeCalendar
from realtime import close_rollover_gate as gate
from realtime.equity_history import listed_history_matches, listing_gap_period

SWITCH = gate.CLOSE_ROLLOVER_GATE_SWITCH
CALENDAR = OptionExchangeCalendar("XNYS")
WEEKS = (date(2026, 11, 6), date(2026, 11, 13), date(2026, 11, 20), date(2026, 11, 27))
COP = date(1973, 1, 2)                     # the listing date in the live error


def test_mode_defaults_off_and_refuses_other_values():
    assert gate.close_rollover_gate_mode({}) == "OFF"
    assert gate.close_rollover_gate_mode({SWITCH: " record "}) == "RECORD"
    with pytest.raises(ValueError, match=SWITCH):
        gate.close_rollover_gate_mode({SWITCH: "YES"})


@pytest.mark.parametrize(("session", "intervals"), (
    (date(2026, 11, 27), ("1wk",)),         # Friday early close (Thanksgiving week)
    (date(2026, 11, 25), ()),               # Wednesday: the 27th follows in the same week
    (date(2026, 11, 30), ("1mo",)),         # Monday, month end
    (date(2026, 12, 31), ("1wk", "1mo")),   # Thursday: next session Jan 4
))
def test_closing_period_intervals(session, intervals):
    assert gate.closing_period_intervals(session) == intervals


def test_off_reproduces_the_live_error(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    with pytest.raises(ValueError, match="cannot be earlier than the first session of calendar 'XNYS'"):
        listed_history_matches(CALENDAR, "1wk", WEEKS, WEEKS[:-1], COP)


def test_on_a_pre_calendar_listing_is_listed_before_the_depth(monkeypatch):
    monkeypatch.setenv(SWITCH, "ON")
    assert listing_gap_period(CALENDAR, "1wk", WEEKS[0], COP) is False
    # the week's row is still missing: incomplete, but a clean answer instead of an exception
    assert listed_history_matches(CALENDAR, "1wk", WEEKS, WEEKS[:-1], COP) is False
    assert listed_history_matches(CALENDAR, "1wk", WEEKS, WEEKS, COP) is True
    # a listing inside the calendar keeps its first-trade gap rule (SNDK when-issued weeks)
    sndk = date(2025, 2, 13)
    assert listing_gap_period(CALENDAR, "1wk", date(2025, 2, 14), sndk) is True
    assert listing_gap_period(CALENDAR, "1wk", date(2025, 6, 13), sndk) is False


class _Database:
    def __init__(self, rows):
        self.rows, self.statements = rows, []

    @contextmanager
    def transaction(self, **_kwargs):
        cursor = SimpleNamespace(
            execute=lambda statement, values: self.statements.append((statement, values)),
            fetchall=lambda: self.rows,
        )
        yield cursor


def _context(session):
    close = datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)
    return SimpleNamespace(plan=SimpleNamespace(session_date=session, cohort_id="59a71687"),
                           window=SimpleNamespace(cutoff=close))


def test_missing_period_rows_are_counted_per_interval(monkeypatch):
    monkeypatch.setattr(runners, "_cohort_equity_instrument_ids", lambda _cursor, _cohort: tuple(range(147)))
    database = _Database([{"interval": "1wk", "visible": 17}])          # 18:17:44: 17 rows written
    assert runners.closing_period_inputs_missing(database, _context(date(2026, 11, 27)),
                                                 known_by=datetime(2026, 11, 27, 18, 17, 44, tzinfo=timezone.utc)) \
        == {"1wk": 130}
    statement, values = database.statements[0]
    assert "interval=ANY(%s)" in statement and "adjustment_basis='ADJUSTED'" in statement and values[2] == ["1wk"]
    database = _Database([{"interval": "1wk", "visible": 147}])
    assert runners.closing_period_inputs_missing(database, _context(date(2026, 11, 27)), known_by=None) == {}
    database = _Database([])
    assert runners.closing_period_inputs_missing(database, _context(date(2026, 11, 25)), known_by=None) == {}
    assert database.statements == []                                       # no read on other sessions
