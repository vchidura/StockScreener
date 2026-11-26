"""Stocks Research (Nov 26): the strategy facts reduction, their store, and the page's read-time calculation."""
import math
import random
from datetime import date, datetime, timedelta, timezone

import pytest

from realtime import strategy_session_facts as facts_module
from realtime.stock_research import BOARD_CONTRACT, CONTRACT, StockResearchReader, Universe, indicators, live_board, rolling_mean, rolling_std
from realtime.strategy_session_facts import (
    RULE_VERSION, STORED, facts_from_scanners, load_facts_cursor, reconstruct_facts, record_facts_cursor, reduce_strategy,
)

SESSION = date(2026, 11, 20)


def sessions(count, last=SESSION):
    days, day = [], last
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day -= timedelta(days=1)
    return days[::-1]


def points(closes, last=SESSION, spread=0.01):
    return [dict(time=int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()), open=close,
                 high=close * (1 + spread), low=close * (1 - spread), close=close, volume=1000)
            for day, close in zip(sessions(len(closes), last), closes)]


def path(count, rate, start=100.0, wobble=0.0, seed=1):
    random.seed(seed)
    level, out = start, []
    for _ in range(count):
        level *= 1 + rate + random.uniform(-wobble, wobble)
        out.append(round(level, 4))
    return out


def summary(rows):
    return dict(overview=[dict(ticker=ticker, sector=sector) for ticker, sector in rows],
                publication=dict(cohort_id="c1", session=str(SESSION), snapshot_id="s1", status="READY"))


def no_facts():
    return dict(latest=None, lanes={}, details={}, reconstructed=False)


# ---- the reduction
def test_a_gap_is_a_setup_while_open_and_context_once_filled():
    open_gap = dict(gap_type="At Support (Unfilled Gap Up)", gap_lifecycle="OPEN", gap_low=10.0, gap_high=11.0, gap_direction="UP")
    filled = dict(gap_type="At Resistance (Filled Gap Down)", gap_lifecycle="FILLED", gap_low=12.0, gap_high=13.0, gap_direction="DOWN")
    direction, strength, state, detail = reduce_strategy("gaps", [filled, open_gap])
    assert (direction, strength, state) == (1, 2, "At Support (Unfilled Gap Up)")
    assert [zone["gap_low"] for zone in detail["zones"]] == [10.0]
    assert reduce_strategy("gaps", [filled])[:3] == (-1, 1, "At Resistance (Filled Gap Down)")
    assert reduce_strategy("gaps", [])[:2] == (0, 0)
    assert reduce_strategy("gaps", [dict(gap_type="New Gap Down", gap_lifecycle="FAILED")])[:2] == (-1, 2)


def test_a_fair_value_gap_counts_only_when_open_and_near_price():
    zone = lambda kind, status, proximity, low: dict(fvg_type=kind, status=status, proximity=proximity, fvg_low=low, fvg_high=low + 1, last_close=100.0)  # noqa: E731
    assert reduce_strategy("fvg", [zone("Bullish FVG", "Mitigated", "Inside", 99.5)])[:2] == (0, 0)
    direction, strength, state, detail = reduce_strategy("fvg", [zone("Bullish FVG", "Unmitigated", "Away", 80.0)])
    assert (direction, strength) == (0, 0) and detail["zones"][0]["fvg_low"] == 80.0  # kept as a level, not a setup
    assert reduce_strategy("fvg", [zone("Bearish FVG", "Partially Mitigated", "Near", 101.0)])[:3] == (-1, 2, "Near partially mitigated bearish zone")
    both = [zone("Bearish FVG", "Unmitigated", "Near", 101.0), zone("Bullish FVG", "Unmitigated", "Inside", 99.5)]
    assert reduce_strategy("fvg", both)[:3] == (0, 1, "Open zones on both sides")


def test_the_single_row_strategies():
    assert reduce_strategy("ma", [dict(signal="Above MA")])[:3] == (1, 1, "Above MA")
    assert reduce_strategy("ma", [dict(signal="Recent Bearish")])[:2] == (-1, 2)
    assert reduce_strategy("ma", [dict(signal="Bullish Crossover")])[:2] == (1, 2)
    assert reduce_strategy("momentum", [dict(grade="B+", score=71.4)])[:3] == (1, 2, "Grade B+ · score 71")
    assert reduce_strategy("bearish", [dict(grade="C", score=52.0)])[:2] == (-1, 2)
    assert reduce_strategy("momentum", [])[:3] == (0, 0, "Not qualified")
    near = dict(signal="Near Fib 61.8%", trend_direction="uptrend_retracement", fib_618=50.0)
    assert reduce_strategy("fibonacci", [near])[:3] == (1, 2, "Near Fib 61.8% (support)")
    assert reduce_strategy("fibonacci", [dict(near, trend_direction="downtrend_retracement")])[:2] == (-1, 2)
    assert reduce_strategy("fibonacci", [dict(signal="Below All Levels", trend_direction="uptrend_retracement")])[:2] == (-1, 1)
    assert reduce_strategy("fibonacci", [dict(signal="Between Levels", trend_direction="uptrend_retracement")])[:2] == (0, 0)
    with pytest.raises(ValueError):
        reduce_strategy("other", [])


def test_a_ticker_the_scanner_could_not_evaluate_has_no_row():
    scanners = {contract: {"results": []} for _key, _label, contract in facts_module.STRATEGIES}
    scanners["SCAN_MOMENTUM_1D"]["results"] = [dict(ticker="AAA", grade="A", score=85.0)]
    analysis = {contract: {"members": [dict(ticker="AAA", status="COMPLETE_EMPTY"), dict(ticker="BBB", status="INSUFFICIENT_HISTORY")]}
                for _key, _label, contract in facts_module.STRATEGIES}
    rows = facts_from_scanners("2026-11-20", scanners, analysis)
    assert {row["ticker"] for row in rows} == {"AAA"} and len(rows) == 6
    momentum = next(row for row in rows if row["strategy"] == "momentum")
    assert (momentum["direction"], momentum["strength"], momentum["session_date"]) == (1, 2, "2026-11-20")
    assert all(row["strength"] > 0 or row["direction"] == 0 for row in rows)
    assert facts_module.facts_from_payload(dict(interval="1h", session="2026-11-20", scanners=scanners, analysis=analysis)) == []


# ---- the store
class Cursor:
    def __init__(self, answers=()):
        self.statements, self.answers, self.rowcount, self.rows = [], list(answers), 1, []

    def execute(self, sql, params=()):
        self.statements.append((sql, params))
        self.rows = self.answers.pop(0) if self.answers else []

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


def test_rows_are_appended_once_under_the_rule_version():
    cursor = Cursor()
    rows = [dict(session_date="2026-11-20", ticker="AAA", strategy="ma", direction=1, strength=1, state="Above MA", detail={"primary": {"signal": "Above MA"}}),
            dict(session_date="2026-11-20", ticker="AAA", strategy="gaps", direction=0, strength=0, state="No gap in play", detail=None)]
    assert record_facts_cursor(cursor, rows, provenance=STORED, source_reference="snapshot:1", recorded_at=datetime(2026, 11, 20, 21, tzinfo=timezone.utc)) == 2
    sql, params = cursor.statements[0]
    assert "ON CONFLICT (bar_interval, rule_version, session_date, ticker, strategy) DO NOTHING" in sql
    assert params[:8] == ("2026-11-20", "1d", RULE_VERSION, "AAA", "ma", 1, 1, "Above MA") and params[8] == '{"primary":{"signal":"Above MA"}}'
    assert cursor.statements[1][1][8] is None
    with pytest.raises(ValueError):
        record_facts_cursor(cursor, rows, provenance="GUESSED", source_reference="x", recorded_at=datetime.now(timezone.utc))


def test_the_read_returns_lanes_by_session_and_the_newest_detail():
    days = [date(2026, 11, 19), date(2026, 11, 20)]
    cursor = Cursor([
        [(days[-1],)],
        [("AAA", "ma", days, [1, -1], [1, 2], ["Above MA", "Recent Bearish"], True)],
        [("AAA", "ma", days[-1], '{"primary": {"signal": "Recent Bearish"}}')],
    ])
    read = load_facts_cursor(cursor, first=date(2025, 11, 1), last=date(2026, 11, 20))
    assert read["latest"] == days[-1] and read["reconstructed"] is True
    assert read["lanes"]["AAA"]["ma"] == {"2026-11-19": (1, 1, "Above MA"), "2026-11-20": (-1, 2, "Recent Bearish")}
    assert read["details"]["AAA"]["ma"]["primary"]["signal"] == "Recent Bearish"
    assert cursor.statements[1][1] == ("1d", RULE_VERSION, date(2025, 11, 1), days[-1])
    assert load_facts_cursor(Cursor([[]]), first=days[0], last=days[1]) == dict(latest=None, lanes={}, details={}, reconstructed=False)


def test_reconstruction_runs_the_real_scanners_on_bars_up_to_each_session():
    import pandas as pd

    days = sessions(280)
    frames = {}
    for seed, ticker in enumerate(("SPY", "QQQ", "AAA")):
        closes = path(280, 0.001, wobble=0.02, seed=seed)
        frames[ticker] = pd.DataFrame(dict(open=closes, high=[c * 1.01 for c in closes], low=[c * 0.99 for c in closes], close=closes, volume=1e6),
                                      index=pd.DatetimeIndex([str(day) for day in days])).astype(float)
    frames["NEW"] = frames["AAA"].iloc[-30:]
    wanted = [str(days[-1]), str(days[-2])]
    rows = reconstruct_facts(frames, wanted, observed_at=datetime(2026, 11, 20, 21, tzinfo=timezone.utc))
    assert {row["session_date"] for row in rows} == set(wanted)
    by = {(row["session_date"], row["ticker"], row["strategy"]) for row in rows}
    assert (wanted[0], "AAA", "momentum") in by and (wanted[0], "AAA", "ma") in by
    assert (wanted[0], "NEW", "ma") in by and (wanted[0], "NEW", "momentum") not in by  # 30 bars: too few for the 210-bar scan
    assert all(row["strategy"] in facts_module.STRATEGY_KEYS and row["state"] for row in rows)


# ---- the calculation
def test_rolling_helpers_match_plain_arithmetic():
    import numpy as np

    values = np.array([1.0, 2.0, 4.0, 8.0, 16.0])
    assert math.isnan(rolling_mean(values, 3)[1]) and rolling_mean(values, 3)[-1] == pytest.approx(28 / 3)
    assert rolling_std(values, 3)[-1] == pytest.approx(np.std([4.0, 8.0, 16.0], ddof=1))
    assert math.isnan(rolling_std(np.array([np.nan, 1.0, 2.0, 3.0]), 3)[2])


def test_the_trend_is_unknown_until_a_200_day_average_exists():
    import numpy as np

    closes = np.array(path(260, 0.004))
    out = indicators(dict(close=closes, high=closes * 1.01, low=closes * 0.99))
    assert math.isnan(out["trend"][198]) and out["trend"][-1] == 2
    falling = np.array(path(260, -0.004))
    assert indicators(dict(close=falling, high=falling * 1.01, low=falling * 0.99))["trend"][-1] == -2
    assert 0 <= out["rsi"][-1] <= 100 and out["hv20"][-1] >= 0 and out["atr_pct"][-1] == pytest.approx(0.02, rel=0.3)


@pytest.fixture(scope="module")
def universe():
    days = [str(day) for day in sessions(300)]
    daily = {"SPY": points(path(300, 0.0005, wobble=0.004, seed=1)), "QQQ": points(path(300, 0.0008, wobble=0.006, seed=2)),
             "XLF": points(path(300, 0.0003, wobble=0.005, seed=3)), "JPM": points(path(300, 0.003, wobble=0.004, seed=4)),
             "GS": points(path(300, -0.003, wobble=0.004, seed=5)), "NEW": points(path(40, 0.001, wobble=0.004, seed=6))}
    lane = {day: (0, 0, "Not qualified") for day in days}
    for index in (100, 101, 102, 200, 290):  # three setups: sessions 100-102, 200 and 290
        lane[days[index]] = (1, 2, "Grade B · score 65")
    del lane[days[150]]  # one session was not evaluated
    facts = dict(latest=SESSION, reconstructed=True,
                 lanes={"JPM": {"momentum": lane, "ma": {day: (1, 1, "Above MA") for day in days}}},
                 details={"JPM": {"momentum": {"primary": {"grade": "B", "score": 65.0}},
                                  "gaps": {"primary": None, "zones": [dict(gap_low=1.0, gap_high=2.0, gap_direction="UP", gap_date="2026-01-05", fill_pct=20.0)]},
                                  "fibonacci": {"primary": dict(fib_500=float(daily["JPM"][-1]["close"]) * 0.95, swing_high_date="2026-11-01")}}})
    rows = [("SPY", "ETF"), ("QQQ", "ETF"), ("XLF", "ETF"), ("JPM", "Financials"), ("GS", "Financials"), ("NEW", "Financials"), ("GONE", "Energy")]
    return Universe(summary(rows), daily, {"JPM": []}, facts)


def test_the_stock_read_names_trend_direction_volatility_and_strength(universe):
    stock = universe.stock("JPM")
    assert stock["contract"] == CONTRACT and stock["session"] == str(SESSION) and len(stock["sessions"]) == 250
    assert stock["reads"]["trend"]["state"] == 2 and stock["reads"]["trend"]["label"] == "Uptrend"
    assert stock["reads"]["direction"]["net"] > 0 and stock["reads"]["direction"]["label"] in ("Long bias", "Leaning long")
    assert [item["benchmark"] for item in stock["reads"]["relative"]["benchmarks"]] == ["SPY", "QQQ", "XLF"]
    spy = stock["reads"]["relative"]["benchmarks"][0]
    assert spy["relative"]["20"] > 0 and spy["ratio_trend"] == "RISING" and len(spy["closes"]) == 250
    assert 0 < stock["reads"]["volatility"]["hv20"] < 1 and stock["reads"]["volatility"]["state"] in ("Compressed", "Normal", "Expanded")
    assert universe.stock("GS")["reads"]["trend"]["state"] == -2 and universe.stock("GS")["reads"]["direction"]["net"] < 0
    assert stock["trend"][0] is None and stock["trend"][-1] == 2  # 300 bars: the first charted sessions have no 200-day average
    assert stock["seasonality"] is None


def test_strategy_lanes_cards_and_outcomes_follow_the_recorded_states(universe):
    stock = universe.stock("JPM")
    momentum = next(lane for lane in stock["lanes"] if lane["key"] == "momentum")
    assert momentum["cells"][-10] == [1, 2] and momentum["evaluated"].count(False) == 1 and "Not evaluated" in momentum["states"]
    gaps = next(lane for lane in stock["lanes"] if lane["key"] == "gaps")
    assert not any(gaps["evaluated"])
    cards = {card["key"]: card for card in stock["strategies"]}
    assert cards["gaps"]["evaluated"] is False and cards["gaps"]["state"] == "Not evaluated"
    assert cards["ma"]["strength"] == 1 and cards["ma"]["run"] == 250
    assert cards["momentum"]["state"] == "Not qualified" and cards["momentum"]["previous"] == "Grade B · score 65"
    outcome = next(row for row in stock["outcomes"] if row["key"] == "momentum")
    assert (outcome["long_entries"], outcome["short_entries"]) == (3, 0)
    assert outcome["stock"]["5"]["n"] == 3 and outcome["stock"]["10"]["n"] == 2 and outcome["stock"]["20"]["n"] == 2  # the last setup is 9 sessions old
    assert outcome["stock"]["5"]["hit"] == 1.0 and outcome["all"]["5"]["n"] == 3
    assert next(row for row in stock["outcomes"] if row["key"] == "ma")["stock"]["5"]["n"] == 0  # context is never an entry
    assert stock["facts"]["available"] and stock["facts"]["current"] and stock["facts"]["reconstructed"] and stock["facts"]["sessions"] == 250


def test_levels_are_within_reach_of_the_last_close_and_sorted_downwards(universe):
    levels = universe.stock("JPM")["levels"]
    prices = [level["top"] or level["price"] for level in levels]
    assert prices == sorted(prices, reverse=True) and all(abs(level["distance"]) <= 0.2 for level in levels)
    labels = [level["label"] for level in levels]
    assert "Fibonacci 50%" in labels and "20-day average" in labels and "52-week high" in labels
    assert not any(label.startswith("Open gap") for label in labels)  # the stored gap is far below the price


def test_a_short_history_and_a_missing_one_are_named_not_guessed(universe):
    short = universe.stock("NEW")
    assert short["reads"]["trend"]["state"] is None and short["reads"]["trend"]["label"] == "Not enough history"
    assert short["facts"]["available"] is False and all(card["evaluated"] is False for card in short["strategies"])
    assert short["reads"]["relative"]["benchmarks"][0]["relative"]["60"] is None
    assert universe.board["unavailable"] == ["GONE"] and "GONE" not in universe.bars


def test_the_board_has_a_row_per_ticker_with_bars(universe):
    board = universe.board
    assert board["contract"] == BOARD_CONTRACT and board["session"] == str(SESSION) and len(board["sessions"]) == 10
    rows = {row["ticker"]: row for row in board["rows"]}
    assert set(rows) == {"SPY", "QQQ", "XLF", "JPM", "GS", "NEW"}
    assert rows["JPM"]["kind"] == "STOCK" and rows["XLF"]["kind"] == "ETF" and rows["JPM"]["sector_etf"] == "XLF"
    assert rows["JPM"]["lanes"]["momentum"][0] == [1, 2] and rows["JPM"]["lanes"]["gaps"] == [[0, 0]] * 10
    assert rows["JPM"]["rank_60"] == 1.0 and rows["GS"]["rank_60"] == 0.0 and rows["SPY"]["rank_60"] is None
    assert rows["JPM"]["active_long"] == 0 and rows["JPM"]["new_today"] == []
    # the fields the All Tickers table scans on
    jpm = rows["JPM"]
    assert jpm["relative_volume"] == 1.0 and len(jpm["spark"]) == 21 and jpm["spark"][-1] == jpm["close"]
    assert jpm["returns"]["20"] > 0 and jpm["distance"]["200"] > 0 and jpm["from_high"] <= 0 <= jpm["from_low"]
    assert set(jpm["strength"]) == {"SPY", "QQQ", "XLF"} and jpm["strength"]["SPY"]["20"] == jpm["relative"]["SPY"]
    assert 0 <= jpm["rsi"] <= 100 and jpm["macd"]["lean"] in (-1, 0, 1) and jpm["beta"] is not None
    assert rows["NEW"]["returns"]["60"] is None and rows["NEW"]["distance"]["200"] is None
    assert board["facts"] == dict(available=True, latest=str(SESSION), reconstructed=True, rule_version=RULE_VERSION, reason=None)


def test_the_live_board_follows_todays_price_and_leaves_daily_results_alone(universe):
    closes = {ticker: float(universe.ind[ticker]["close"][-1]) for ticker in universe.bars}
    today = "2026-11-23"
    overview = [dict(ticker="SPY", sector="ETF", date=today, close=closes["SPY"], chg_pct=0.0),
                dict(ticker="XLF", sector="ETF", date=today, close=closes["XLF"], chg_pct=0.0),
                dict(ticker="JPM", sector="Financials", date=today, close=closes["JPM"] * 0.2, chg_pct=-80.0, wsma_50=closes["JPM"], wsma_200=None),
                dict(ticker="GS", sector="Financials", date=str(SESSION), close=closes["GS"], chg_pct=0.4, wsma_50=closes["GS"] / 2, wsma_200=closes["GS"])]
    live = live_board(universe, dict(overview=overview, publication=dict(cohort_id="c1", session=today, snapshot_id="s2", status="READY", market_time="2026-11-23T15:35:00+00:00")))
    assert live["live"] == dict(session=today, tickers=3, as_of="2026-11-23T15:35:00+00:00")
    rows, base = {row["ticker"]: row for row in live["rows"]}, {row["ticker"]: row for row in universe.board["rows"]}
    jpm = rows["JPM"]
    assert jpm["live"] and jpm["session"] == today and jpm["close"] == round(closes["JPM"] * 0.2, 2) and jpm["change"] == -0.8
    assert jpm["trend"] == 0 and jpm["trend_sessions"] == 1 and jpm["distance"]["20"] < -0.4 and jpm["from_low"] == 0.0 and jpm["range_position"] == 0.0
    assert jpm["strength"]["SPY"]["20"] < -0.4 and jpm["relative"]["SPY"] == jpm["strength"]["SPY"]["20"] and jpm["spark"][-1] == jpm["close"] and len(jpm["spark"]) == 21
    assert jpm["rank_60"] == 0.0 and rows["GS"]["rank_60"] == 1.0  # the collapsed price drops it below the falling stock
    assert jpm["weekly"] == {"50": -0.8, "200": None} and rows["GS"]["weekly"] == {"50": 1.0, "200": 0.0}
    # daily results are those of the last close
    for field in ("net", "direction", "hv20", "volatility_state", "lanes", "active_long", "active_short", "new_today", "rsi", "macd", "volume", "relative_volume", "adx"):
        assert jpm[field] == base["JPM"][field], field
    assert rows["GS"]["live"] is False and rows["GS"]["close"] == base["GS"]["close"] and rows["GS"]["trend"] == base["GS"]["trend"]
    assert rows["NEW"]["live"] is False and rows["NEW"]["weekly"] == {"50": None, "200": None}
    # after the close the summary is dated like the last bar: nothing is live
    closed = live_board(universe, dict(overview=[dict(row, date=str(SESSION)) for row in overview], publication=dict(snapshot_id="s3")))
    assert closed["live"] is None and all(row["live"] is False for row in closed["rows"])
    assert universe.board["rows"][0].get("live") is None  # the stored board is not changed


def test_no_strategy_history_still_gives_the_price_reads():
    daily = {"SPY": points(path(260, 0.0005, wobble=0.004)), "JPM": points(path(260, 0.002, wobble=0.004, seed=3))}
    built = Universe(summary([("SPY", "ETF"), ("JPM", "Financials")]), daily, {}, dict(no_facts(), reason="UndefinedTable"))
    stock = built.stock("JPM")
    assert stock["reads"]["trend"]["state"] == 2 and stock["facts"]["available"] is False
    assert all(row["stock"]["5"]["n"] == 0 for row in stock["outcomes"])
    assert built.board["facts"]["available"] is False and built.board["facts"]["reason"] == "UndefinedTable"


def test_the_reader_builds_once_and_again_only_for_a_new_session_or_newer_history():
    now = [0.0]
    reader = StockResearchReader(clock=lambda: now[0], recheck=300)
    daily = {"SPY": points(path(260, 0.0005, wobble=0.004)), "JPM": points(path(260, 0.002, wobble=0.004, seed=3))}
    first = summary([("SPY", "ETF"), ("JPM", "Financials")])
    loads, newest = [], [None]

    def load():
        loads.append(1)
        return dict(series={"1d": daily, "1mo": {}}, facts=dict(no_facts(), latest=newest[0]))

    latest = lambda: newest[0]  # noqa: E731
    board = reader.board(first, load, latest)
    assert board["live"] is None and all(row["live"] is False and "weekly" in row for row in board["rows"])
    assert reader.stock(first, load, latest, "JPM")["ticker"] == "JPM" and reader.stock(first, load, latest, "JPM") is reader.stock(first, load, latest, "JPM")
    assert reader.stock(first, load, latest, "NOPE") is None and reader.board(first, load, latest) is board and len(loads) == 1
    newest[0] = SESSION
    assert reader.board(first, load, latest) is board  # not looked up again inside the recheck interval
    now[0] = 301.0
    assert reader.board(first, load, latest)["facts"]["latest"] == str(SESSION) and len(loads) == 2
    later = summary([("SPY", "ETF"), ("JPM", "Financials")])
    later["publication"]["session"] = "2026-11-23"
    reader.board(later, load, latest)
    assert len(loads) == 3


def test_stock_research_routes_read_the_universe_once_and_survive_a_missing_table():
    from fastapi.testclient import TestClient

    from tests.realtime.test_ticker_vertical_slice import COHORT_ID, _numeric, stored_bars, ticker_app, ticker_fixture

    app, store = ticker_app()
    instruments = {int(member["instrument_id"]): member["ticker"] for member in ticker_fixture().members}
    plain, bulk, facts_reads = store.execute, [], []

    def execute(sql, params=()):
        if "rt.strategy_session_facts" in sql:
            facts_reads.append(sql)
            raise RuntimeError('relation "rt.strategy_session_facts" does not exist')
        if sql.startswith("SELECT snapshot.snapshot_key AS ticker, snapshot.source_manifest->'reference' AS reference"):
            store.statements.append(sql)
            store.result = [
                dict(ticker=found["snapshot_key"], reference=found["source_manifest"]["reference"])
                for snapshot_id in params[2]
                if (found := store.snapshots.get(str(snapshot_id))) and found["cohort_id"] == params[0]
            ]
        elif isinstance(params, dict) and "ids" in params:
            bulk.append((params["interval"], params["basis"], len(params["ids"])))
            store.statements.append(sql)
            store.result = [
                dict(key_text=str(instrument), instrument_id=instrument, interval=params["interval"],
                     adjustment_basis=params["basis"], bar_revision_id=bar["bar_revision_id"], bar_start=bar["bar_start"],
                     bar_end=bar["bar_end"], session_date=bar["bar_start"].date(), observed_at=bar["bar_end"],
                     source_kind="NATIVE_REST", provider_tier="MASSIVE_ADVANCED", open_price=_numeric(bar["open"]),
                     high_price=_numeric(bar["high"]), low_price=_numeric(bar["low"]), close_price=_numeric(bar["close"]),
                     volume=_numeric(bar["volume"]), vwap=None, transaction_count=None, payload_sha256=bar["payload_sha256"])
                for instrument in params["ids"]
                for bar in stored_bars().get((instruments[instrument], params["interval"], params["basis"]), [])
                if params["start"] <= bar["bar_start"] and bar["bar_end"] <= params["end"]
            ]
        else:
            plain(sql, params)

    store.execute = execute
    with TestClient(app) as client:
        board = client.get("/api/stocks/research/board", params={"cohort_id": str(COHORT_ID)})
        assert board.status_code == 200, board.text
        ticker = board.json()["rows"][0]["ticker"]
        stock = client.get("/api/stocks/research", params={"cohort_id": str(COHORT_ID), "ticker": ticker.lower()})
        again = client.get("/api/stocks/research", params={"cohort_id": str(COHORT_ID), "ticker": ticker})
        missing = client.get("/api/stocks/research", params={"cohort_id": str(COHORT_ID), "ticker": "ZZZZ"})
    assert stock.status_code == again.status_code == 200 and missing.status_code == 404
    assert board.json()["contract"] == BOARD_CONTRACT and board.json()["facts"]["available"] is False
    assert stock.json()["contract"] == CONTRACT and stock.json()["ticker"] == ticker and stock.json()["provider_fetch_performed"] is False
    assert sorted(bulk) == sorted([("1d", "ADJUSTED", len(instruments)), ("1mo", "ADJUSTED", len(instruments))])  # one bulk read for three requests
    assert len(facts_reads) == 1


def test_the_daily_job_records_facts_and_never_fails_on_them(monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace

    from realtime import daily_products

    scanners = {contract: {"results": []} for _key, _label, contract in facts_module.STRATEGIES}
    analysis = {contract: {"members": [dict(ticker="AAA", status="COMPLETE_EMPTY")]} for _key, _label, contract in facts_module.STRATEGIES}
    snapshot = SimpleNamespace(snapshot_id="snap-1", payload=dict(session="2026-11-20", scanners=scanners, analysis=analysis))
    cursor = Cursor()

    class Database:
        @contextmanager
        def transaction(self, **_options):
            yield cursor

    assert daily_products.record_strategy_session_facts(Database(), snapshot) == 6
    assert cursor.statements[0][1][10] == "snapshot:snap-1" and cursor.statements[0][1][9] == STORED

    class Broken:
        def transaction(self, **_options):
            raise RuntimeError("relation does not exist")

    assert daily_products.record_strategy_session_facts(Broken(), snapshot) == "NOT_RECORDED:RuntimeError"
