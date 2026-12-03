"""r206 maint (row 9): earnings calendar v2 (REALTIME_V2_EARNINGS_CALENDAR_V2), the completeness check, the back-fill.

The provider is never called: every fetch here is a fake over recorded-shape rows.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from realtime import earnings_calendar_refresh as refresh_module
from realtime.earnings_calendar_refresh import (
    EARNINGS_CALENDAR_V2_SETTING,
    EARNINGS_MAXIMUM_REQUESTS,
    _security_uuid,
    earnings_calendar_v2_mode,
    earnings_lookahead_for,
    earnings_requests_per_company,
    refresh_earnings_calendar,
)
from realtime.earnings_completeness import (
    GAP_LAST_STILL_SCHEDULED,
    GAP_NO_LAST_REPORTED,
    GAP_NO_VALID_COVERAGE,
    GAP_SHORT_LOOKAHEAD,
    WARN_NO_DATE_IN_FULL_WINDOW,
    assess_earnings_completeness_cursor,
    classify_member,
)

UTC = timezone.utc
NOW = datetime(2026, 12, 2, 21, 20, tzinfo=UTC)  # after the Dec 2 close
TODAY = NOW.date()
MEMBERS = (("AAPL", "EQUITY"), ("JPM", "EQUITY"), ("NVDA", "EQUITY"), ("SPY", "EQUITY"), ("XLK", "SECTOR_ETF"))


def _row(symbol, day, year=2027, quarter=1, hour="amc"):
    return {"symbol": symbol, "date": day.isoformat(), "hour": hour, "quarter": quarter, "year": year,
            "epsActual": None, "epsEstimate": 1.0, "revenueActual": None, "revenueEstimate": 100}


# AAPL reports on day 60 (outside the 47-day window, inside the 100-day one); JPM on day 43 (inside both).
PROVIDER_ROWS = (_row("AAPL", TODAY + timedelta(days=60)), _row("JPM", TODAY + timedelta(days=43), quarter=4,
                                                                 year=2026, hour="bmo"))


class Fetch:
    def __init__(self, rows=PROVIDER_ROWS):
        self.rows = rows
        self.calls = []

    def __call__(self, start, end, symbol=None):
        self.calls.append((start, end, symbol))
        return tuple(row for row in self.rows if row["symbol"] == symbol
                     and start <= date.fromisoformat(row["date"]) <= end)


class Cursor:
    def __init__(self, stored_past=(), stored_payloads=()):
        self.stored_past = stored_past
        self.stored_payloads = stored_payloads
        self.statements = []
        self._last = ""

    def execute(self, statement, values=None):
        self._last = statement
        self._values = values
        self.statements.append((statement, values))

    def fetchone(self):
        if "MAX(checked_at)" in self._last:
            return (None, None)
        return None

    def fetchall(self):
        if "realtime_desired_member_intents" in self._last:
            return list(MEMBERS)
        if "event.event_date BETWEEN" in self._last:
            first, last = self._values[2], self._values[3]
            return [row for row in self.stored_past if first <= row[3] <= last]
        if "SELECT DISTINCT ON (source,event_key) event_key,payload_sha256" in self._last:
            return list(self.stored_payloads)
        return []


class Provider:
    def __init__(self, cursor=None):
        self.cursor = cursor or Cursor()

    @contextmanager
    def transaction(self, _role, *, read_only=False):
        yield SimpleNamespace(cursor=self.cursor)


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.delenv(EARNINGS_CALENDAR_V2_SETTING, raising=False)
    refresh_module._last_attempt.clear()
    yield
    refresh_module._last_attempt.clear()


def _inserts(provider, table):
    return [values for statement, values in provider.cursor.statements if f"INSERT INTO {table}" in statement]


def _events(provider):
    # (revision_id, security_id, event_key, event_type, event_date, ..., status 8, ..., valid_until 12, payload 13,
    # supersedes 14)
    return _inserts(provider, "ref.market_event_revisions")


# --- the setting and the request budget ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw, mode", [(None, "OFF"), ("", "OFF"), ("off", "OFF"), (" on ", "ON")])
def test_mode_values(raw, mode):
    assert earnings_calendar_v2_mode({} if raw is None else {EARNINGS_CALENDAR_V2_SETTING: raw}) == mode


def test_unknown_mode_is_refused():
    with pytest.raises(ValueError, match=EARNINGS_CALENDAR_V2_SETTING):
        earnings_calendar_v2_mode({EARNINGS_CALENDAR_V2_SETTING: "RECORD"})


def test_window_sizing_against_the_request_cap():
    assert earnings_requests_per_company(45) == 2  # the base: two 30-day requests over 47 days
    assert earnings_requests_per_company(98) == 4  # v2: 100 days
    assert EARNINGS_MAXIMUM_REQUESTS == 1024
    assert 154 * 4 == 616 <= EARNINGS_MAXIMUM_REQUESTS  # Dec 3: 172 members - 18 ETFs
    assert earnings_lookahead_for(154, "ON") == (98, None)
    assert earnings_lookahead_for(256, "ON") == (98, None)
    assert earnings_lookahead_for(257, "ON") == (45, "V2_WINDOW_OVER_REQUEST_CAP")
    assert earnings_lookahead_for(400, "OFF") == (45, None)


# --- OFF: the base refresh ------------------------------------------------------------------------------------------

def test_off_asks_the_47_day_window_and_misses_day_60():
    provider, fetch = Provider(), Fetch()
    result = refresh_earnings_calendar(provider, clock=lambda: NOW, fetch=fetch, v2_mode="OFF")
    assert {(start, end) for start, end, _ in fetch.calls} == {(TODAY - timedelta(days=1),
                                                                TODAY + timedelta(days=45))}
    assert "calendar_v2" not in result
    keys = [values[2] for values in _events(provider)]
    assert keys == ["finnhub:earnings:JPM:2026:q4"]
    assert not any("event.event_date BETWEEN" in statement for statement, _ in provider.cursor.statements)


# --- ON ----------------------------------------------------------------------------------------------------------

def test_on_gives_the_day_60_report_a_date():
    provider, fetch = Provider(), Fetch()
    result = refresh_earnings_calendar(provider, clock=lambda: NOW, fetch=fetch, v2_mode="ON")
    assert {(start, end) for start, end, _ in fetch.calls} == {(TODAY - timedelta(days=1),
                                                                TODAY + timedelta(days=98))}
    assert sorted(values[2] for values in _events(provider)) == [
        "finnhub:earnings:AAPL:2027:q1", "finnhub:earnings:JPM:2026:q4"]
    coverage = {values[1]: (values[3], values[4], values[6]) for values in _inserts(provider,
                                                                                     "ref.market_event_coverage")}
    assert coverage[_security_uuid("AAPL")] == (TODAY - timedelta(days=1), TODAY + timedelta(days=98), "COVERED")
    assert coverage[_security_uuid("NVDA")][2] == "KNOWN_NO_EVENT"
    assert coverage[_security_uuid("SPY")][1:] == (TODAY + timedelta(days=98), "NOT_APPLICABLE")
    assert result["calendar_v2"]["lookahead_days"] == 98
    assert result["calendar_v2"]["requests"] == 3 * 4  # AAPL, JPM, NVDA (SPY / XLK are ETFs)


def _stored(ticker, day, status, observed, event_key=None):
    return (uuid4(), _security_uuid(ticker), event_key or f"finnhub:earnings:{ticker}:2027:q3", day,
            "America/New_York", "ESTIMATED", status, observed)


def test_on_carries_the_last_confirmed_report_as_completed():
    nvda = _stored("NVDA", date(2026, 11, 17), "COMPLETED", datetime(2026, 11, 18, 21, 30, tzinfo=UTC))
    # AAPL's stored date is an estimate made weeks before: not carried (left to the back-fill).
    aapl = _stored("AAPL", date(2026, 11, 2), "SCHEDULED", datetime(2026, 10, 10, 21, 0, tzinfo=UTC))
    # JPM was last seen SCHEDULED the evening before its day: a confirmed date, carried as COMPLETED.
    jpm = _stored("JPM", date(2026, 10, 14), "SCHEDULED", datetime(2026, 10, 13, 21, 0, tzinfo=UTC),
                  "finnhub:earnings:JPM:2026:q3")
    provider = Provider(Cursor(stored_past=(nvda, aapl, jpm)))
    result = refresh_earnings_calendar(provider, clock=lambda: NOW, fetch=Fetch(), v2_mode="ON")
    carried = {values[2]: values for values in _events(provider) if values[14] is not None}
    assert set(carried) == {"finnhub:earnings:NVDA:2027:q3", "finnhub:earnings:JPM:2026:q3"}
    assert carried["finnhub:earnings:NVDA:2027:q3"][8] == "COMPLETED"
    assert carried["finnhub:earnings:NVDA:2027:q3"][14] == nvda[0]
    assert carried["finnhub:earnings:JPM:2026:q3"][8] == "COMPLETED"
    assert result["calendar_v2"]["last_reported_carried"] == 2
    query = next(values for statement, values in provider.cursor.statements if "event.event_date BETWEEN" in statement)
    assert query[2:4] == (TODAY - timedelta(days=120), TODAY - timedelta(days=2))  # never the gate's day


def test_on_never_carries_a_key_the_generation_has():
    # JPM's stored past revision has the key the provider now returns with a future date: only the provider row.
    jpm = _stored("JPM", date(2026, 10, 14), "COMPLETED", datetime(2026, 10, 15, tzinfo=UTC),
                  "finnhub:earnings:JPM:2026:q4")
    provider = Provider(Cursor(stored_past=(jpm,)))
    refresh_earnings_calendar(provider, clock=lambda: NOW, fetch=Fetch(), v2_mode="ON")
    assert not [values for values in _events(provider) if values[14] is not None]


def test_on_newest_stored_event_wins_per_company():
    older = _stored("NVDA", date(2026, 8, 26), "COMPLETED", datetime(2026, 8, 27, tzinfo=UTC),
                    "finnhub:earnings:NVDA:2027:q2")
    newer = _stored("NVDA", date(2026, 11, 17), "COMPLETED", datetime(2026, 11, 18, tzinfo=UTC))
    provider = Provider(Cursor(stored_past=(older, newer)))
    refresh_earnings_calendar(provider, clock=lambda: NOW, fetch=Fetch(), v2_mode="ON")
    carried = [values for values in _events(provider) if values[14] is not None]
    assert [values[4] for values in carried] == [date(2026, 11, 17)]


def test_a_report_earlier_today_is_completed_and_yesterday_is_never_carried():
    # The provider window still starts 24 h back: this morning's report comes back COMPLETED (base behaviour). The
    # stored SCHEDULED revision of yesterday's report is not carried (the carry stops at the day before yesterday).
    yesterday = TODAY - timedelta(days=1)
    provider = Provider(Cursor(stored_past=(_stored("NVDA", yesterday, "SCHEDULED", NOW - timedelta(days=1)),)))
    fetch = Fetch(rows=(_row("NVDA", TODAY, year=2027, quarter=3, hour="bmo"),))
    refresh_earnings_calendar(provider, clock=lambda: NOW, fetch=fetch, v2_mode="ON")
    events = _events(provider)
    assert [(values[4], values[8], values[14]) for values in events] == [(TODAY, "COMPLETED", None)]


def test_on_skips_a_revision_identical_to_a_stored_one_valid_as_long():
    first = Provider()
    refresh_earnings_calendar(first, clock=lambda: NOW, fetch=Fetch(), v2_mode="ON")
    jpm = next(values for values in _events(first) if "JPM" in values[2])
    refresh_module._last_attempt.clear()
    stored = (("finnhub:earnings:JPM:2026:q4", jpm[13], jpm[12]),)
    again = Provider(Cursor(stored_payloads=stored))
    result = refresh_earnings_calendar(again, clock=lambda: NOW, fetch=Fetch(), v2_mode="ON")
    assert [values[2] for values in _events(again)] == ["finnhub:earnings:AAPL:2027:q1"]
    assert result["calendar_v2"]["identical_revisions_skipped"] == 1
    # an identical payload whose stored validity ends earlier is the keep-alive: written
    refresh_module._last_attempt.clear()
    later = Provider(Cursor(stored_payloads=(("finnhub:earnings:JPM:2026:q4", jpm[13], jpm[12] - timedelta(days=1)),)))
    refresh_earnings_calendar(later, clock=lambda: NOW, fetch=Fetch(), v2_mode="ON")
    assert len(_events(later)) == 2


def test_on_over_the_cap_keeps_the_base_window(monkeypatch):
    monkeypatch.setattr(refresh_module, "EARNINGS_MAXIMUM_REQUESTS", 8)  # 3 companies x 4 = 12 > 8
    provider, fetch = Provider(), Fetch()
    result = refresh_earnings_calendar(provider, clock=lambda: NOW, fetch=fetch, v2_mode="ON")
    assert {end for _, end, _ in fetch.calls} == {TODAY + timedelta(days=45)}
    assert result["calendar_v2"]["fallback"] == "V2_WINDOW_OVER_REQUEST_CAP"


def test_environment_selects_the_mode(monkeypatch):
    monkeypatch.setenv(EARNINGS_CALENDAR_V2_SETTING, "ON")
    fetch = Fetch()
    refresh_earnings_calendar(Provider(), clock=lambda: NOW, fetch=fetch)
    assert {end for _, end, _ in fetch.calls} == {TODAY + timedelta(days=98)}


# --- completeness ---------------------------------------------------------------------------------------------------

def _classify(**kwargs):
    defaults = dict(coverage=None, events=(), last_in_history=None, today=TODAY)
    defaults.update(kwargs)
    return classify_member(defaults.pop("ticker", "AAPL"), defaults.pop("kind", "EQUITY"), **defaults)


def test_completeness_classification():
    short = {"verdict": "KNOWN_NO_EVENT", "window_end": TODAY + timedelta(days=45)}
    full = {"verdict": "KNOWN_NO_EVENT", "window_end": TODAY + timedelta(days=98)}
    past = {"event_date": TODAY - timedelta(days=30), "status": "COMPLETED"}
    member = _classify(coverage=short)
    assert member.gaps == (GAP_SHORT_LOOKAHEAD, GAP_NO_LAST_REPORTED) and member.none_before == short["window_end"]
    member = _classify(coverage=full, events=(past,))
    assert member.gaps == () and member.warnings == (WARN_NO_DATE_IN_FULL_WINDOW,)
    member = _classify(coverage=full, events=(past, {"event_date": TODAY + timedelta(days=60), "status": "SCHEDULED"}))
    assert member.gaps == () and member.next_date == TODAY + timedelta(days=60)
    assert _classify().gaps == (GAP_NO_VALID_COVERAGE, GAP_NO_LAST_REPORTED)
    stale = {"event_date": TODAY - timedelta(days=1), "status": "SCHEDULED"}
    assert GAP_LAST_STILL_SCHEDULED in _classify(coverage=full, events=(stale,)).gaps
    canceled = {"event_date": TODAY + timedelta(days=5), "status": "CANCELED"}
    assert _classify(coverage=short, events=(canceled, past)).next_date is None
    etf = _classify(ticker="XLK", kind="SECTOR_ETF", coverage={"verdict": "NOT_APPLICABLE", "window_end": None})
    assert not etf.applicable and etf.gaps == ()
    assert _classify(ticker="SPY", coverage=None).gaps == (GAP_NO_VALID_COVERAGE,)  # an ETF still needs coverage


class CompletenessCursor:
    def __init__(self):
        self.ids = {ticker: _security_uuid(ticker) for ticker, _ in MEMBERS}
        self._last = ""

    def execute(self, statement, values=None):
        self._last = statement

    def fetchall(self):
        ids = self.ids
        if "realtime_desired_member_intents" in self._last:
            return [(ticker, kind, ids[ticker]) for ticker, kind in MEMBERS]
        if "FROM ref.market_event_coverage" in self._last:
            end = TODAY + timedelta(days=45)
            return [(ids["AAPL"], "KNOWN_NO_EVENT", TODAY, end, NOW, NOW), (ids["JPM"], "COVERED", TODAY, end, NOW, NOW),
                    (ids["SPY"], "NOT_APPLICABLE", TODAY, end, NOW, NOW),
                    (ids["XLK"], "NOT_APPLICABLE", TODAY, end, NOW, NOW)]
        if "NOT EXISTS" in self._last:
            return [(ids["JPM"], "k1", TODAY + timedelta(days=43), "SCHEDULED"),
                    (ids["JPM"], "k0", TODAY - timedelta(days=50), "COMPLETED")]
        if "event.event_date <" in self._last:
            return [(ids["AAPL"], date(2026, 11, 2), "SCHEDULED")]
        return []


def test_completeness_line_counts_and_names():
    report = assess_earnings_completeness_cursor(CompletenessCursor(), now=NOW)
    assert report.state == "GAPS"
    counts = report.counts
    assert (counts["members"], counts["companies"], counts["not_applicable"]) == (5, 3, 2)
    assert (counts["next_date"], counts["none_before"], counts[GAP_NO_VALID_COVERAGE]) == (1, 1, 1)
    assert (counts[GAP_NO_LAST_REPORTED], counts["last_expired_in_history"], counts["last_reported"]) == (2, 1, 1)
    line = report.line()
    assert line.startswith("earnings_completeness GAPS at=2026-12-02T21:20:00+00:00 members=5 companies=3")
    assert "AAPL[SHORT_LOOKAHEAD,NO_LAST_REPORTED]" in line and "NVDA[NO_VALID_COVERAGE,NO_LAST_REPORTED]" in line
    assert "JPM" not in line.split("|", 1)[1]
    assert report.as_dict()["database_writes"] == 0


def test_completeness_needs_an_aware_time():
    with pytest.raises(ValueError):
        assess_earnings_completeness_cursor(CompletenessCursor(), now=NOW.replace(tzinfo=None))


# --- the one-time back-fill (scripts/backfill_earnings_history.py) -------------------------------------------------

def test_backfill_pieces_and_history_facts():
    from scripts import backfill_earnings_history as backfill

    pieces = backfill.pieces(TODAY, 120)
    assert pieces[0] == (TODAY - timedelta(days=31), TODAY - timedelta(days=2))
    assert pieces[-1][0] == TODAY - timedelta(days=120) and len(pieces) == 4
    rows = (_row("AAPL", date(2026, 10, 29), year=2026, quarter=4), _row("AMD", date(2026, 11, 4), quarter=3,
                                                                          year=2026))
    calls = []

    def fetch(start, end, symbol=None):
        calls.append((start, end, symbol))
        if symbol == "AMD" and start < TODAY - timedelta(days=60):
            raise PermissionError("history beyond the plan")
        return tuple(row for row in rows if row["symbol"] == symbol and start <= date.fromisoformat(row["date"]) <= end)

    found, answered, failed = backfill.fetch_history(fetch, ("AAPL", "AMD"), today=TODAY, lookback_days=120)
    assert len(calls) == 8 and answered == {"AAPL", "AMD"} and len(failed["AMD"]) == 3
    facts = backfill.history_facts(found, answered, now=NOW, valid_until=NOW + timedelta(days=3), lookback_days=120)
    statuses = {fact.member_key: dict(fact.values)["status"] for fact in facts}
    assert statuses == {"AAPL": "COMPLETED", "AMD": "COMPLETED"}
    assert {fact.relation.value for fact in facts} == {facts[0].relation.value}  # events only, never coverage


class BackfillConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.autocommit = True
        self.commits = 0

    def cursor(self):
        cursor = self._cursor

        class _Context:
            def __enter__(self_inner):
                return cursor

            def __exit__(self_inner, *exc):
                return False

        return _Context()

    def rollback(self):
        pass

    def commit(self):
        self.commits += 1

    def close(self):
        pass


class BackfillCursor(CompletenessCursor):
    def __init__(self):
        super().__init__()
        self.statements = []

    def execute(self, statement, values=None):
        super().execute(statement, values)
        self.statements.append(statement)


def _backfill_args(tmp_path, *extra):
    from scripts import backfill_earnings_history as backfill

    dsn = tmp_path / "dsn"
    dsn.write_text("dbname=fake", encoding="utf-8")
    return backfill, backfill.parse_args(["--dsn-file", str(dsn), *extra])


def test_backfill_plan_makes_no_request_and_no_write(tmp_path):
    backfill, args = _backfill_args(tmp_path)
    cursor = BackfillCursor()
    connection = BackfillConnection(cursor)

    def no_fetch(*_args, **_kwargs):
        raise AssertionError("PLAN must not call the provider")

    summary = backfill.run(args, connect=lambda *a, **k: connection, fetch=no_fetch, clock=lambda: NOW)
    assert summary["mode"] == "PLAN" and summary["companies"] == ["AAPL", "NVDA"]
    assert summary["provider_requests_planned"] == 8 and summary["provider_requests"] == 0
    assert connection.commits == 0 and not any("INSERT" in statement for statement in cursor.statements)


def test_backfill_execute_writes_events_only(tmp_path):
    backfill, args = _backfill_args(tmp_path, "--execute")
    cursor = BackfillCursor()
    connection = BackfillConnection(cursor)
    rows = (_row("AAPL", date(2026, 10, 29), year=2026, quarter=4),)
    summary = backfill.run(
        args, connect=lambda *a, **k: connection, clock=lambda: NOW,
        fetch=lambda start, end, symbol=None: tuple(
            row for row in rows if row["symbol"] == symbol and start <= date.fromisoformat(row["date"]) <= end))
    assert summary["last_reported"] == {"AAPL": "2026-10-29"} and summary["still_without"] == ["NVDA"]
    assert summary["database_writes"] == 1 and connection.commits == 1
    inserts = [statement for statement in cursor.statements if "INSERT" in statement]
    assert len(inserts) == 1 and "ref.market_event_revisions" in inserts[0]


def test_backfill_refuses_over_the_cap(tmp_path, monkeypatch):
    backfill, args = _backfill_args(tmp_path, "--fetch")
    monkeypatch.setattr(backfill, "EARNINGS_MAXIMUM_REQUESTS", 4)
    summary = backfill.run(args, connect=lambda *a, **k: BackfillConnection(BackfillCursor()),
                           fetch=lambda *a, **k: (), clock=lambda: NOW)
    assert "refused" in summary and summary["provider_requests"] == 0
