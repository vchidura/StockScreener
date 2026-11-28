"""Nov 28 2026 (fix session, P1-2 backend): the Market Board keeps the members its summary lacks, from the newest
earlier publication (REALTIME_V2_API_MARKET_BOARD_MEMBER_FALLBACK). Nov 27 E:18:00: 17 of 147 members, no SPY / QQQ."""
import json
import logging
from datetime import datetime, timezone
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

import realtime.market_board as market_board
from realtime.market_board import MarketBoardReader, build_market_board
from realtime.portal_api import RealtimePortalRepositories, create_realtime_portal_app
from tests.realtime.test_market_board import daily, growth, monthly, row, summary

SWITCH = market_board.MEMBER_FALLBACK_SWITCH
COHORT = UUID(int=11)
NOW = datetime(2026, 11, 20, 22, tzinfo=timezone.utc)


def fallback(*tickers, missing=()):
    return {"rows": {ticker: dict(row=row(ticker, "ETF" if ticker in ("SPY", "QQQ", "IWM") else "Financials", 100.0, 0.4),
                                  reason="NOT_IN_PUBLICATION", as_of="2026-11-20T20:55:00+00:00",
                                  summary_snapshot_id="summary-0", workspace_snapshot_id=f"ws-{ticker}")
                     for ticker in tickers},
            "missing": list(missing)}


def bars():
    return {name: daily(growth(rate)) for name, rate in (("SPY", 0.001), ("QQQ", 0.002), ("JPM", 0.003), ("GS", -0.001))}


def test_without_a_fallback_the_board_is_byte_for_byte_today():
    rows = [row("JPM", "Financials", growth(0.003)[-1], 0.3)]
    today = build_market_board(summary(rows), bars(), {})
    assert json.dumps(build_market_board(summary(rows), bars(), {}, fallback=None)) == json.dumps(today)
    assert "fallback_members" not in today and today["benchmarks"] == []


def test_the_fallback_members_join_the_board_flagged_and_benchmarks_return():
    rows = [row("JPM", "Financials", growth(0.003)[-1], 0.3)]
    board = build_market_board(summary(rows), bars(), {"SPY": monthly(growth(0.01, 40))},
                               fallback=fallback("SPY", "QQQ", "GS", missing=("ZZZ",)))
    tickers = [item["ticker"] for item in board["instruments"] if item["ticker"]]
    assert tickers == ["GS", "JPM", "QQQ", "SPY"]  # one ordered member list
    assert board["benchmarks"] == ["SPY", "QQQ"] and board["fallback_members"] == ["GS", "QQQ", "SPY"]
    spy = next(item for item in board["instruments"] if item["ticker"] == "SPY")
    assert spy["fallback"] == {"reason": "NOT_IN_PUBLICATION", "as_of": "2026-11-20T20:55:00+00:00",
                               "summary_snapshot_id": "summary-0", "workspace_snapshot_id": "ws-SPY"}
    assert "fallback" not in next(item for item in board["instruments"] if item["ticker"] == "JPM")
    assert board["unavailable"] == {"ZZZ": "NOT_IN_PUBLICATION"}
    sector = next(item for item in board["instruments"] if item["kind"] == "SECTOR")
    assert sector["members"] == ["GS", "JPM"]


def test_a_summary_member_is_never_replaced_by_its_fallback():
    rows = [row("SPY", "ETF", 123.0, 0.1)]
    board = build_market_board(summary(rows), bars(), {}, fallback=fallback("SPY"))
    assert next(item for item in board["instruments"] if item["ticker"] == "SPY")["close"] == 123.0
    assert "fallback_members" not in board


def test_the_reader_loads_the_fallback_members_bars_and_keeps_one_board_per_fallback():
    loads = []

    def load_series():
        loads.append(1)
        return {"1d": bars(), "1mo": {}}

    reader = MarketBoardReader()
    rows = summary([row("JPM", "Financials", 100.0)])
    plain = reader.read(rows, load_series)
    with_spy = reader.read(rows, load_series, fallback("SPY"))
    assert "fallback_members" not in plain and with_spy["fallback_members"] == ["SPY"] and len(loads) == 2
    assert reader.read(rows, load_series, fallback("SPY")) is with_spy and len(loads) == 2


def test_switch_values():
    assert market_board.member_fallback_mode({}) == "OFF"
    assert market_board.member_fallback_mode({SWITCH: "record"}) == "RECORD"
    assert market_board.member_fallback_mode({SWITCH: "ON"}) == "ON"
    with pytest.raises(ValueError):
        market_board.member_fallback_mode({SWITCH: "1"})


class _Workspace:
    """The two reads the board route makes, and the fallback lookup."""

    def __init__(self):
        self.lookups, self.series = [], []

    def workspace_publication(self, *, available_by, cohort_id=None, read_mode="current", **_):
        board = summary([row("JPM", "Financials", growth(0.003)[-1], 0.3)])
        board["publication"]["cohort_id"] = str(COHORT)
        return dict(board, workspaces=[{"ticker": "JPM", "snapshot_id": "ws-JPM"}])

    def summary_member_fallback(self, *, available_by, cohort_id, summary):
        self.lookups.append(summary["publication"]["snapshot_id"])
        return fallback("SPY", "QQQ")

    def cohort_chart_series(self, *, available_by, cohort_id, snapshot_ids, lookbacks):
        self.series.append(sorted(snapshot_ids))
        return {"1d": bars(), "1mo": {}}


def _get(workspace):
    app = create_realtime_portal_app(RealtimePortalRepositories(None, None, None, ticker_workspace=workspace),
                                     clock=lambda: NOW)
    with TestClient(app, raise_server_exceptions=False) as client:
        return [client.get("/api/stocks/market-board", params={"cohort_id": str(COHORT)}) for _ in range(2)]


def test_route_off_reads_nothing_more_record_logs_once_on_serves_the_fallback(monkeypatch, caplog):
    monkeypatch.delenv(SWITCH, raising=False)
    off = _Workspace()
    off_body = _get(off)[0].content
    assert off.lookups == [] and off.series == [["ws-JPM"]]

    monkeypatch.setenv(SWITCH, "RECORD")
    record = _Workspace()
    with caplog.at_level(logging.WARNING):
        answers = _get(record)
    assert [answer.content for answer in answers] == [off_body, off_body] and record.lookups == ["snapshot-1"]
    lines = [r.getMessage() for r in caplog.records if "MARKET_BOARD_MEMBER_FALLBACK_RECORD" in r.getMessage()]
    assert len(lines) == 1 and "would_add=2" in lines[0] and "['QQQ', 'SPY']" in lines[0]

    monkeypatch.setenv(SWITCH, "ON")
    on = _Workspace()
    answers = _get(on)
    board = answers[0].json()
    assert answers[0].status_code == 200 and answers[1].content == answers[0].content
    assert board["benchmarks"] == ["SPY", "QQQ"] and board["fallback_members"] == ["QQQ", "SPY"]
    assert on.lookups == ["snapshot-1"] and on.series == [["ws-JPM", "ws-QQQ", "ws-SPY"]]


def test_route_failed_lookup_answers_the_board_as_today_and_a_bad_switch_is_503(monkeypatch):
    class Failing(_Workspace):
        def summary_member_fallback(self, **_):
            raise RuntimeError("gone")

    monkeypatch.delenv(SWITCH, raising=False)
    today = _get(_Workspace())[0].content
    monkeypatch.setenv(SWITCH, "ON")
    assert _get(Failing())[0].content == today
    monkeypatch.setenv(SWITCH, "maybe")
    assert _get(_Workspace())[0].status_code == 503
