"""r209 item 10: fundamentals coverage across weekends and holidays.

r201 (Nov 30) made coverage due when it ends before the coming close and stamped it through that close + 1 h, but the
refresh still ran only in the preparation role's maintenance slot, which needs an IDLE pass (not LIVE_PRIORITY once the
stocks stream connects, not PROGRESSED while members are prepared, not while the rollover progresses) and backs off an
hour after a failed fetch. After the VM is deallocated over a weekend / holiday, the coverage written at the last close
(3 days) expires before the Monday open (Dec 4 close: valid to Sun Dec 6 21:1x), so the session depended on that one
pre-open idle pass. The pre-open coverage check now runs before every open whatever the role is doing, renews only
coverage that would end before the coming close, and retries a failed fetch after 5 minutes. Fakes only (no database,
no provider)."""
from __future__ import annotations

import inspect
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

from options.calendar import OptionExchangeCalendar
from realtime import earnings_calendar_refresh as ecr
from realtime import fed_calendar_refresh as fcr
from realtime import fundamentals_refresh as fr
from realtime.fed_calendar_refresh import COVERAGE_CLOSE_MARGIN, before_session_open
from realtime.reference_facts import ReferenceFactRelation

UTC = timezone.utc
CALENDAR = OptionExchangeCalendar("XNYS")
SECURITY_ID = UUID(int=7)
# Dec 4 2026 close state: the last coverage was written Thu Dec 3 after the close; the VM was deallocated Friday night.
THURSDAY_REFRESH = datetime(2026, 12, 3, 21, 12, tzinfo=UTC)
MONDAY_BOOT = datetime(2026, 12, 7, 13, 25, tzinfo=UTC)
MONDAY_CLOSE = datetime(2026, 12, 7, 21, 0, tzinfo=UTC)


class Cursor:
    def __init__(self, rows):
        self.rows = rows
        self.statements = []

    def execute(self, statement, params=None):
        self.statements.append((statement, params))

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None


class Provider:
    def __init__(self, rows):
        self.cursor = Cursor(rows)

    @contextmanager
    def transaction(self, role, read_only=False, **_kwargs):
        yield SimpleNamespace(cursor=self.cursor)


class Transport:
    def __init__(self, fail=False):
        self.fail = fail
        self.calls = 0

    def _fetch(self, tickers, as_of):
        self.calls += 1
        if self.fail:
            raise ConnectionError("provider down")
        return ()

    fetch_income_statements = fetch_balance_sheets = fetch_cash_flow_statements = fetch_filing_index = _fetch


@pytest.fixture
def fundamentals(monkeypatch):
    """refresh_fundamentals wired to fakes: one company, stored coverage rows as given, persisted facts captured."""
    written = []
    monkeypatch.setattr(fr, "_last_attempt", {})
    monkeypatch.setattr(fr, "desired_equity_members_cursor", lambda cursor: ())
    monkeypatch.setattr(fr, "_universe", lambda members: (SimpleNamespace(equity_tickers=("AAPL", "SPY")), {"SPY"}))
    monkeypatch.setattr(
        fr, "stored_security_revisions_cursor",
        lambda cursor, tickers: {ticker: SimpleNamespace(security_id=SECURITY_ID) for ticker in tickers},
    )
    monkeypatch.setattr(fr, "collect_fundamental_facts", _collect)
    monkeypatch.setattr(fr, "persist_reference_facts_cursor", lambda cursor, facts: written.extend(facts))

    def run(now, *, checked_at, valid_until, transport=None, coverage_only=False):
        provider = Provider([{"security_id": str(SECURITY_ID), "checked_at": checked_at, "valid_until": valid_until}])
        result = fr.refresh_fundamentals(
            provider, clock=lambda: now, transport=transport or Transport(), calendar=CALENDAR,
            coverage_only=coverage_only,
        )
        return result, list(written)

    return run


def _collect(securities, *, fetch_income_statements, created_at, valid_until, **_fetches):
    fetch_income_statements(tuple(securities), created_at.date())
    return [SimpleNamespace(relation=ReferenceFactRelation.FUNDAMENTAL_COVERAGE, valid_until=valid_until)], {"AAPL": 0}


def test_before_session_open_is_only_the_pre_open_of_a_session_day():
    assert before_session_open(MONDAY_BOOT, CALENDAR)
    assert not before_session_open(datetime(2026, 12, 7, 15, 0, tzinfo=UTC), CALENDAR)  # market hours
    assert not before_session_open(datetime(2026, 12, 7, 21, 30, tzinfo=UTC), CALENDAR)  # after the close
    assert not before_session_open(datetime(2026, 12, 6, 13, 0, tzinfo=UTC), CALENDAR)  # Sunday
    assert not before_session_open(datetime(2026, 12, 25, 13, 0, tzinfo=UTC), CALENDAR)  # Christmas
    assert before_session_open(datetime(2026, 12, 28, 13, 30, tzinfo=UTC), CALENDAR)  # Monday after Christmas


def test_friday_to_monday_pre_open_renews_coverage_that_expired_over_the_weekend(fundamentals):
    result, written = fundamentals(
        MONDAY_BOOT, checked_at=THURSDAY_REFRESH, valid_until=THURSDAY_REFRESH + fr.FUNDAMENTALS_VALIDITY,
        coverage_only=True,
    )
    assert result["fundamentals"] == "REFRESHED" and result["coverage_expiring"] is True
    # Its own 3 days from the pre-open refresh, so through Monday's close (and Tuesday's).
    assert [fact.valid_until for fact in written] == [MONDAY_BOOT + fr.FUNDAMENTALS_VALIDITY]
    assert written[0].valid_until > MONDAY_CLOSE + COVERAGE_CLOSE_MARGIN


def test_pre_open_check_renews_coverage_ending_inside_the_session(fundamentals):
    # Written Fri Nov 27 18:12 after the early close: valid to Mon 18:12, i.e. ends inside Monday's session.
    friday = datetime(2026, 11, 27, 18, 12, tzinfo=UTC)
    result, written = fundamentals(
        datetime(2026, 11, 30, 13, 30, tzinfo=UTC), checked_at=friday,
        valid_until=friday + fr.FUNDAMENTALS_VALIDITY, coverage_only=True,
    )
    assert result["fundamentals"] == "REFRESHED"
    assert written[0].valid_until > datetime(2026, 11, 30, 21, 0, tzinfo=UTC) + COVERAGE_CLOSE_MARGIN


def test_holiday_pre_open_renews_coverage_written_before_the_holiday(fundamentals):
    # Wed Dec 23 close refresh, VM off over Thu Dec 24 (early close) and Fri Dec 25: Mon Dec 28 pre-open renews it.
    wednesday = datetime(2026, 12, 23, 21, 10, tzinfo=UTC)
    monday = datetime(2026, 12, 28, 13, 30, tzinfo=UTC)
    result, written = fundamentals(
        monday, checked_at=wednesday, valid_until=wednesday + fr.FUNDAMENTALS_VALIDITY, coverage_only=True,
    )
    assert result["fundamentals"] == "REFRESHED"
    assert written[0].valid_until > datetime(2026, 12, 28, 21, 0, tzinfo=UTC) + COVERAGE_CLOSE_MARGIN


def test_early_close_day_pre_open_uses_the_early_close(fundamentals):
    # Thu Dec 24 2026 closes 18:00: coverage valid to 19:00 that day is enough; valid to 17:00 is not.
    thursday = datetime(2026, 12, 24, 13, 30, tzinfo=UTC)
    early_close = CALENDAR.session_close(thursday.date())
    assert early_close == datetime(2026, 12, 24, 18, 0, tzinfo=UTC)
    checked = datetime(2026, 12, 23, 21, 10, tzinfo=UTC)
    result, _ = fundamentals(thursday, checked_at=checked, valid_until=early_close + timedelta(hours=1),
                             coverage_only=True)
    assert result == {"fundamentals": "CURRENT"}
    result, written = fundamentals(thursday, checked_at=checked, valid_until=early_close - timedelta(hours=1),
                                   coverage_only=True)
    assert result["fundamentals"] == "REFRESHED"
    # 3 days from Thu 13:30 ends Sun; still past the early close (the next pre-open, Mon Dec 28, renews again).
    assert written[0].valid_until == thursday + fr.FUNDAMENTALS_VALIDITY > early_close


def test_coverage_only_leaves_the_post_close_freshness_refresh_to_the_idle_slot(fundamentals):
    # Checked before the last close but valid through Monday's close: the pre-open check does not fetch,
    # the ordinary slot still would.
    friday = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)
    lasting = MONDAY_CLOSE + timedelta(hours=2)
    transport = Transport()
    result, written = fundamentals(MONDAY_BOOT, checked_at=friday, valid_until=lasting, transport=transport,
                                   coverage_only=True)
    assert result == {"fundamentals": "CURRENT"} and transport.calls == 0 and written == []
    result, _ = fundamentals(MONDAY_BOOT, checked_at=friday, valid_until=lasting, transport=transport)
    assert result["fundamentals"] == "REFRESHED" and result["coverage_expiring"] is False


def test_failed_fetch_with_expiring_coverage_retries_after_five_minutes_not_an_hour(fundamentals):
    expired = THURSDAY_REFRESH + fr.FUNDAMENTALS_VALIDITY
    failing = Transport(fail=True)
    with pytest.raises(ConnectionError):
        fundamentals(MONDAY_BOOT, checked_at=THURSDAY_REFRESH, valid_until=expired, transport=failing,
                     coverage_only=True)
    result, _ = fundamentals(MONDAY_BOOT + timedelta(minutes=2), checked_at=THURSDAY_REFRESH, valid_until=expired,
                             coverage_only=True)
    assert result == {"fundamentals": "BACKOFF"}
    result, written = fundamentals(MONDAY_BOOT + fr.FUNDAMENTALS_COVERAGE_RETRY_BACKOFF, checked_at=THURSDAY_REFRESH,
                                   valid_until=expired, coverage_only=True)
    assert result["fundamentals"] == "REFRESHED" and written


def test_failed_freshness_refresh_keeps_the_hour_backoff(fundamentals):
    friday = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)
    lasting = MONDAY_CLOSE + timedelta(hours=2)
    with pytest.raises(ConnectionError):
        fundamentals(MONDAY_BOOT, checked_at=friday, valid_until=lasting, transport=Transport(fail=True))
    result, _ = fundamentals(MONDAY_BOOT + timedelta(minutes=10), checked_at=friday, valid_until=lasting)
    assert result == {"fundamentals": "BACKOFF"}


def test_pre_open_check_runs_all_three_coverages_only_before_the_open():
    calls = []

    def entry(name, payload):
        return lambda: calls.append(name) or payload

    kwargs = dict(
        calendar=CALENDAR,
        fundamentals=entry("fundamentals", {"fundamentals": "REFRESHED"}),
        fed_calendar=entry("fed", {"fed_calendar": "CURRENT"}),
        earnings_calendar=entry("earnings", {"earnings_calendar": "CURRENT"}),
    )
    result = fr.run_pre_open_coverage_refresh(object(), clock=lambda: MONDAY_BOOT, **kwargs)
    assert result == {"pre_open_coverage": "CHECKED", "fundamentals": "REFRESHED", "fed_calendar": "CURRENT",
                      "earnings_calendar": "CURRENT"}
    assert calls == ["fundamentals", "fed", "earnings"]
    for not_pre_open in (datetime(2026, 12, 7, 15, 0, tzinfo=UTC), datetime(2026, 12, 6, 13, 0, tzinfo=UTC)):
        calls.clear()
        assert fr.run_pre_open_coverage_refresh(object(), clock=lambda: not_pre_open, **kwargs) == {
            "pre_open_coverage": "NOT_PRE_OPEN"}
        assert calls == []


def test_pre_open_check_never_raises():
    def broken():
        raise RuntimeError("boom")

    result = fr.run_pre_open_coverage_refresh(
        object(), clock=lambda: MONDAY_BOOT, calendar=CALENDAR, fundamentals=broken,
        fed_calendar=lambda: {}, earnings_calendar=lambda: {},
    )
    assert result == {"pre_open_coverage": "FAILED", "error_type": "RuntimeError"}


def test_pre_open_check_passes_coverage_only_to_the_real_entries(monkeypatch):
    seen = {}
    monkeypatch.setattr(fr, "run_fundamentals_refresh",
                        lambda provider, **kw: seen.setdefault("fundamentals", kw) and {"fundamentals": "CURRENT"})
    monkeypatch.setattr(fcr, "run_fed_calendar_refresh",
                        lambda provider, **kw: seen.setdefault("fed", kw) and {"fed_calendar": "CURRENT"})
    monkeypatch.setattr(ecr, "run_earnings_calendar_refresh",
                        lambda provider, **kw: seen.setdefault("earnings", kw) and {"earnings_calendar": "CURRENT"})
    fr.run_pre_open_coverage_refresh(object(), clock=lambda: MONDAY_BOOT, api_key="k", earnings_v2="ON",
                                     calendar=CALENDAR)
    assert all(kw["coverage_only"] is True for kw in seen.values()) and set(seen) == {"fundamentals", "fed", "earnings"}
    assert seen["earnings"]["v2_mode"] == "ON" and seen["fundamentals"]["api_key"] == "k"


def test_fed_calendar_due_when_it_ends_before_the_coming_close():
    # Valid now (13:25) but ends at 18:00, inside Monday's session: due (r208 tested only valid_until <= now).
    ending = Cursor([(THURSDAY_REFRESH, datetime(2026, 12, 7, 18, 0, tzinfo=UTC))])
    assert fcr.fed_calendar_refresh_due_cursor(ending, now=MONDAY_BOOT, calendar=CALENDAR, coverage_only=True)
    lasting = Cursor([(datetime(2026, 12, 4, 15, 0, tzinfo=UTC), MONDAY_CLOSE + timedelta(days=3))])
    assert not fcr.fed_calendar_refresh_due_cursor(lasting, now=MONDAY_BOOT, calendar=CALENDAR, coverage_only=True)
    # The ordinary slot still refreshes once per close.
    assert fcr.fed_calendar_refresh_due_cursor(lasting, now=MONDAY_BOOT, calendar=CALENDAR)
    assert fcr.coverage_valid_until(datetime(2026, 12, 24, 18, 10, tzinfo=UTC), CALENDAR,
                                    fcr.FED_CALENDAR_VALIDITY) >= datetime(2026, 12, 28, 22, 0, tzinfo=UTC)


def test_earnings_coverage_only_skips_the_freshness_rule():
    friday = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)
    lasting = Cursor([(friday, MONDAY_CLOSE + timedelta(hours=2))])
    assert not ecr.earnings_calendar_refresh_due_cursor(lasting, now=MONDAY_BOOT, calendar=CALENDAR,
                                                        coverage_only=True)
    assert ecr.earnings_calendar_refresh_due_cursor(lasting, now=MONDAY_BOOT, calendar=CALENDAR)
    expired = Cursor([(THURSDAY_REFRESH, THURSDAY_REFRESH + ecr.EARNINGS_CALENDAR_VALIDITY)])
    assert ecr.earnings_calendar_refresh_due_cursor(expired, now=MONDAY_BOOT, calendar=CALENDAR, coverage_only=True)


def test_preparation_loop_runs_the_pre_open_check_outside_the_idle_gate():
    from scripts import run_realtime_v2_advanced_equity_preparation as preparation

    source = inspect.getsource(preparation.main)
    idle_slot = source.index('if result.status == "IDLE" and _now() >= next_fed_calendar_at')
    check = source.index("if _now() >= next_pre_open_coverage_at:")
    assert idle_slot < check < source.index("stop.wait(wait_seconds)", check)
    # Same indentation as the idle slot: not nested inside it.
    line_start = source.rfind("\n", 0, check) + 1
    idle_line_start = source.rfind("\n", 0, idle_slot) + 1
    assert check - line_start == idle_slot - idle_line_start
    assert "run_pre_open_coverage_refresh(" in source
