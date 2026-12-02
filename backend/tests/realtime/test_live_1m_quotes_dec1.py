"""Dec 1 2026 (r202 read): REALTIME_V2_API_LIVE_1M_QUOTES - the running session from its final 1-minute bars.

OFF (unset) answers every quote and closing-session list exactly as before and never reads a 1m bar. ON serves, while an
XNYS session is open, the newer of today's quote answer and the newest final RTH 1m bar (`source="1m_live"`, with the
day's bar so far), the same in the per-ticker and the set-based batch read, and names `running_session` in the summary
session lists."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

import realtime.ticker_repository as ticker_repository
from realtime.ticker_forming_bar import FormingBucket, aggregate_forming_bar
from realtime.ticker_repository import (
    LIVE_1M_QUOTES_SWITCH, LIVE_1M_SQL, RealtimeTickerWorkspaceRepository, _live_1m_quote_value, _session_bounds,
    live_1m_quotes_enabled,
)

UTC = timezone.utc
SESSION = "2026-11-27"  # early close 18:00 UTC
OPEN = datetime(2026, 11, 27, 14, 30, tzinfo=UTC)
CLOSE = datetime(2026, 11, 27, 18, 0, tzinfo=UTC)
BOUNDS = (OPEN, CLOSE)
LAST_CLOSE = {"ticker": "AAPL", "price": 276.97, "previous_close": 277.55, "change": -0.58, "change_percent": -0.21,
              "as_of": "2026-11-25T21:00:00+00:00", "trade_date": "2026-11-25", "source": "5m"}
IN_SESSION = {"ticker": "AAPL", "price": 277.4, "previous_close": 276.97, "change": 0.43, "change_percent": 0.16,
              "as_of": "2026-11-27T14:35:00+00:00", "trade_date": SESSION, "source": "5m"}


def _minutes(count, first=OPEN):
    rows = []
    for index in range(count):
        start = first + timedelta(minutes=index)
        rows.append(dict(bar_start=start, bar_end=start + timedelta(minutes=1),
                         open_price=Decimal("277.00") + index, high_price=Decimal("277.50") + index,
                         low_price=Decimal("276.75") + index, close_price=Decimal("277.25") + index,
                         volume=Decimal("1000.5") + index))
    return rows


def _aggregate(rows):
    """LIVE_1M_SQL's row for `rows` (ordered by bar start)."""
    return dict(position=1, minute_bars=len(rows), open_price=rows[0]["open_price"],
                high_price=max(row["high_price"] for row in rows), low_price=min(row["low_price"] for row in rows),
                close_price=rows[-1]["close_price"], volume=sum(row["volume"] for row in rows),
                first_bar_start=rows[0]["bar_start"], bar_end=rows[-1]["bar_end"])


def test_the_switch_reads_off_on_and_refuses_anything_else():
    assert live_1m_quotes_enabled({}) is False
    assert live_1m_quotes_enabled({LIVE_1M_QUOTES_SWITCH: " off "}) is False
    assert live_1m_quotes_enabled({LIVE_1M_QUOTES_SWITCH: "on"}) is True
    with pytest.raises(ValueError, match=LIVE_1M_QUOTES_SWITCH):
        live_1m_quotes_enabled({LIVE_1M_QUOTES_SWITCH: "RECORD"})


def test_the_statement_reads_final_rth_raw_advanced_1m_bars_of_the_session_by_the_clock():
    for kept in ("FROM rt.bar_head AS head", "head.interval='1m'", "head.session_scope='RTH'",
                 "head.adjustment_basis='RAW_UNADJUSTED'", "head.provider_tier='MASSIVE_ADVANCED'", "head.is_final",
                 "head.session_date=%s", "head.bar_start>=%s", "head.bar_end<=%s", "head.observed_at<=%s",
                 "unnest(%s::bigint[]) WITH ORDINALITY"):
        assert kept in LIVE_1M_SQL
    assert LIVE_1M_SQL.count("%s") == 5
    assert _session_bounds(SESSION) == BOUNDS  # the calendar's early close


def test_before_the_first_window_the_last_close_gives_way_to_the_newest_minute():
    rows = _minutes(2)
    value = _live_1m_quote_value(LAST_CLOSE, _aggregate(rows), SESSION, BOUNDS)
    assert value["source"] == "1m_live"
    assert (value["price"], value["as_of"], value["trade_date"]) == (278.25, "2026-11-27T14:32:00+00:00", SESSION)
    # Measured from the last close, as the 5m store answer is.
    assert (value["previous_close"], value["change"], value["change_percent"]) == (276.97, 1.28, 0.46)
    assert value["ticker"] == "AAPL"
    # The day's bar so far is the forming daily bar of the same minutes.
    expected = aggregate_forming_bar(FormingBucket("1d", OPEN, CLOSE, OPEN, CLOSE, OPEN), rows)
    assert value["session_bar"] == expected
    assert value["session_bar"]["minute_bars"] == 2 and value["session_bar"]["volume"] == 2002


def test_during_the_session_the_minute_is_measured_from_the_published_previous_close():
    rows = _minutes(7)  # through 14:37, newer than the 14:35 window quote
    value = _live_1m_quote_value(IN_SESSION, _aggregate(rows), SESSION, BOUNDS)
    assert (value["price"], value["previous_close"], value["as_of"]) == (283.25, 276.97, "2026-11-27T14:37:00+00:00")
    assert value["change"] == round(283.25 - 276.97, 4)
    stored = dict(IN_SESSION, source="5m_store", as_of="2026-11-27T14:40:00+00:00")
    assert _live_1m_quote_value(stored, _aggregate(rows), SESSION, BOUNDS) is None, "an older minute keeps the answer"


@pytest.mark.parametrize("answer,rows,why", [
    (IN_SESSION, _minutes(5), "the minute is not newer (14:35 = 14:35)"),
    (dict(LAST_CLOSE, trade_date="2026-11-30"), _minutes(2), "a quote of a later session"),
    (dict(IN_SESSION, as_of="2026-11-27T18:00:00+00:00"), _minutes(2), "the running session's close"),
    (dict(IN_SESSION, previous_close=None), _minutes(7), "no previous close to measure from"),
    (dict(LAST_CLOSE, price=0), _minutes(2), "no positive base"),
    (LAST_CLOSE, _minutes(2, first=OPEN - timedelta(minutes=5)), "a bar before the open"),
    (LAST_CLOSE, _minutes(2, first=CLOSE), "a bar after the close"),
])
def test_odd_or_older_inputs_keep_the_answer(answer, rows, why):
    assert _live_1m_quote_value(answer, _aggregate(rows), SESSION, BOUNDS) is None, why


def test_no_row_keeps_the_answer():
    assert _live_1m_quote_value(LAST_CLOSE, None, SESSION, BOUNDS) is None


# ---- the per-ticker read

class _Cursor:
    def __init__(self, store_row=None, minute_row=None, fail=False):
        self.store_row, self.minute_row, self.fail = store_row, minute_row, fail
        self.executed, self._next = [], None

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if sql == LIVE_1M_SQL:
            if self.fail:
                raise RuntimeError("statement timeout")
            self._next = self.minute_row
        else:
            self._next = self.store_row

    def fetchone(self):
        return self._next


def _repository(monkeypatch, value, cursor, quote=LAST_CLOSE, tier="MASSIVE_ADVANCED"):
    monkeypatch.delenv(LIVE_1M_QUOTES_SWITCH, raising=False)
    if value is not None:
        monkeypatch.setenv(LIVE_1M_QUOTES_SWITCH, value)

    @contextmanager
    def factory(*_a, **_k):
        yield cursor

    repository = RealtimeTickerWorkspaceRepository(factory, transaction_configured=True)
    payload = {"ticker": "AAPL", "quote": dict(quote),
               "_chart_source": {"provider_tier": tier, "instrument_id": 4242}}
    monkeypatch.setattr(repository, "_snapshot", lambda *a, **k: payload)
    monkeypatch.setattr(ticker_repository, "_read_availability", lambda *a, **k: {"status": "READY"})
    return repository


def _read(repository, at, **kwargs):
    return repository.read("AAPL", "quote", available_by=at, cohort_id="c0ffee00-0000-5000-8000-000000000000",
                           **kwargs)


AT = datetime(2026, 11, 27, 14, 31, 30, tzinfo=UTC)


def test_off_answers_as_before_and_never_reads_a_minute(monkeypatch):
    cursor = _Cursor(minute_row=_aggregate(_minutes(1)))
    repository = _repository(monkeypatch, None, cursor)
    assert _read(repository, AT) == LAST_CLOSE
    assert all(sql != LIVE_1M_SQL for sql, _params in cursor.executed)
    cursor = _Cursor(store_row={"close_price": 278.0, "bar_end": datetime(2026, 11, 27, 14, 35, tzinfo=UTC)})
    assert _read(_repository(monkeypatch, "OFF", cursor), AT)["source"] == "5m_store"


def test_on_serves_the_minute_from_the_open(monkeypatch):
    cursor = _Cursor(minute_row=_aggregate(_minutes(1)))
    value = _read(_repository(monkeypatch, "ON", cursor), AT)
    assert (value["source"], value["price"], value["as_of"]) == ("1m_live", 277.25, "2026-11-27T14:31:00+00:00")
    sql, params = cursor.executed[-1]
    assert sql == LIVE_1M_SQL and params == ([4242], SESSION, OPEN, AT, AT)


def test_on_keeps_a_newer_5m_answer_and_takes_a_newer_minute_over_it(monkeypatch):
    five = {"close_price": 278.0, "bar_end": datetime(2026, 11, 27, 14, 35, tzinfo=UTC)}
    at = datetime(2026, 11, 27, 14, 36, 30, tzinfo=UTC)
    older = _Cursor(store_row=five, minute_row=_aggregate(_minutes(5)))
    assert _read(_repository(monkeypatch, "ON", older), at)["source"] == "5m_store"
    newer = _Cursor(store_row=five, minute_row=_aggregate(_minutes(6)))
    value = _read(_repository(monkeypatch, "ON", newer), at)
    assert (value["source"], value["as_of"], value["previous_close"]) == ("1m_live", "2026-11-27T14:36:00+00:00", 276.97)


def test_on_falls_back_on_a_failing_statement_and_reads_nothing_outside_a_session(monkeypatch):
    failing = _Cursor(minute_row=_aggregate(_minutes(1)), fail=True)
    assert _read(_repository(monkeypatch, "ON", failing), AT) == LAST_CLOSE
    after = _Cursor(minute_row=_aggregate(_minutes(1)))
    assert _read(_repository(monkeypatch, "ON", after), datetime(2026, 11, 27, 18, 30, tzinfo=UTC)) == LAST_CLOSE
    assert after.executed == []


def test_on_never_lifts_a_delayed_publication(monkeypatch):
    cursor = _Cursor(minute_row=_aggregate(_minutes(1)))
    assert _read(_repository(monkeypatch, "ON", cursor, tier="MASSIVE_DEVELOPER"), AT) == LAST_CLOSE
    assert all(sql != LIVE_1M_SQL for sql, _params in cursor.executed)


# ---- the set-based batch read equals the per-member reads with the switch ON

def test_batch_read_equals_the_per_member_reads_with_the_switch_on(monkeypatch):
    from tests.realtime import test_api_batch_set_reads_nov28 as batch_tests

    clock = datetime(2026, 10, 5, 14, 33, 30, tzinfo=UTC)  # Monday: the fixture's next session, open

    class MinuteStore(batch_tests.SetStore):
        def execute(self, sql, params=()):
            if sql == LIVE_1M_SQL:
                self.outer.append(sql)
                self.statements.append(sql)
                open_ = datetime(2026, 10, 5, 13, 30, tzinfo=UTC)
                assert params[1:] == ("2026-10-05", open_, clock, clock)
                self.result = []
                for position, instrument in enumerate(params[0], start=1):
                    if instrument % 3 == 0:
                        continue  # no minute yet for this member: it keeps its answer
                    row = _aggregate(_minutes(3, first=open_))
                    row.update(position=position, close_price=Decimal(100 + instrument))
                    self.result.append(row)
                return
            super().execute(sql, params)

    monkeypatch.setattr(batch_tests, "SetStore", MinuteStore)
    monkeypatch.setenv(LIVE_1M_QUOTES_SWITCH, "ON")
    # The fixture publishes Developer-tier workspaces, which the 1m layer never lifts; read them as Advanced ones.
    load = RealtimeTickerWorkspaceRepository._load_snapshot

    def advanced(self, *args, **kwargs):
        payload = load(self, *args, **kwargs)
        payload["_chart_source"]["provider_tier"] = "MASSIVE_ADVANCED"
        return payload

    monkeypatch.setattr(RealtimeTickerWorkspaceRepository, "_load_snapshot", advanced)
    for read_mode in ("retained", "current"):
        _, _, off = batch_tests._app()
        _, store, on = batch_tests._app()
        expected = {}
        for ticker in batch_tests.MEMBERS:
            try:
                expected[ticker] = off.read(ticker, "quote", available_by=clock, cohort_id=batch_tests.COHORT_ID,
                                            read_mode=read_mode)
            except Exception as error:  # noqa: BLE001
                expected[ticker] = type(error).__name__
        values, failed = on.read_batch(batch_tests.MEMBERS, "quote", available_by=clock,
                                       cohort_id=batch_tests.COHORT_ID, read_mode=read_mode)
        assert {**values, **failed} == expected
        assert sum(1 for sql in store.outer if sql == LIVE_1M_SQL) == 1, "one statement for every member"
        assert any(value["source"] == "1m_live" for value in values.values())


# ---- the summary session lists name the running session (additively)

@pytest.mark.parametrize("value", [None, "OFF", "ON"])
def test_summary_sessions_name_the_running_session_only_with_the_switch_on_and_inside_a_session(monkeypatch, value):
    from fastapi.testclient import TestClient

    from tests.realtime import test_api_batch_set_reads_nov28 as batch_tests

    monkeypatch.delenv(LIVE_1M_QUOTES_SWITCH, raising=False)
    if value is not None:
        monkeypatch.setenv(LIVE_1M_QUOTES_SWITCH, value)
    for clock, running in ((datetime(2026, 10, 5, 13, 29, 59, tzinfo=UTC), None),
                           (datetime(2026, 10, 5, 14, 33, 30, tzinfo=UTC), "2026-10-05"),
                           (datetime(2026, 10, 5, 20, 0, tzinfo=UTC), None)):
        app, _store, reader = batch_tests._app(clock=lambda clock=clock: clock)
        answer = TestClient(app).get(f"/api/tickers/sessions?cohort_id={batch_tests.COHORT_ID}").json()
        direct = reader.workspace_closing_sessions(available_by=clock, cohort_id=batch_tests.COHORT_ID)
        expected = running if value == "ON" else None
        assert answer.get("running_session") == direct.get("running_session") == expected
        assert ("running_session" in answer) is (expected is not None), "absent, not null, when not named"
        # The date pickers' fields are unchanged: the last publication's session, not today.
        assert (answer["current_session"], answer["current_is_session_close"]) == ("2026-10-02", False)
