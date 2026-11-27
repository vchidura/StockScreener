"""Strategy pages (Nov 26): the in-memory strategy read path and the scanner rule changes made with it."""
import numpy as np
import pandas as pd
import pytest

from equity.portal_scanners import HOURLY_SCANNER_CONTRACTS
from realtime.dashboard_projection import DAILY_SCANNER_CONTRACTS
from realtime.strategy_board import PAGES, StrategyBoardReader, StrategyBoardUnavailable, _run, page_slices
from screeners import _classify_gap, check_gap_status, scan_fibonacci, scan_moving_average_crossover


def release(snapshot_id="s1", interval="1d", tickers=("AAA", "BBB", "CCC")):
    scanners, analysis = {}, {}
    for name, daily in DAILY_SCANNER_CONTRACTS.items():
        key = daily if interval == "1d" else HOURLY_SCANNER_CONTRACTS[daily]
        rows = [{"ticker": tickers[0], "name": name}]
        scanners[key] = {"interval": interval, "scan_datetime": "2026-11-25T21:10:00+00:00", "total_scanned": len(tickers),
                         "total_signals": len(rows), "results": rows, "results_by_type": {"ignored": rows}}
        analysis[key] = {"status": "PARTIAL", "total_evaluated": 2, "total_unavailable": 1, "members": [
            {"ticker": tickers[0], "status": "COMPLETE", "available_bars": 283, "required_bars": 210, "reason": None},
            {"ticker": tickers[1], "status": "COMPLETE_EMPTY", "available_bars": 283, "required_bars": 210, "reason": None},
            {"ticker": tickers[2], "status": "INSUFFICIENT_HISTORY", "available_bars": 90, "required_bars": 210, "reason": None}]}
    return {"publication": {"snapshot_id": snapshot_id, "session": "2026-11-25", "market_time": "2026-11-25T21:00:00+00:00",
                            "generated_at": "2026-11-25T21:10:00+00:00", "status": "READY", "cohort_id": "c1"},
            "members": list(tickers), "scanner_basis": {"price": "adjusted"}, "scanners": scanners, "analysis": analysis}


BOARD = {"sessions": ["2026-11-24", "2026-11-25"], "facts": {"available": True}, "live": None,
         "outcomes": {"gaps": {"5": {"n": 12}}, "fvg": {"5": {"n": 30}}, "ma": {"5": {"n": 7}}},
         "rows": [{"ticker": "AAA", "sector": "Technology", "kind": "STOCK", "close": 10.0, "change": 0.01, "trend": 2,
                   "trend_label": "Uptrend", "net": 3, "direction": "Bullish", "rank_60": 0.9, "relative": {"SPY": 0.04},
                   "lanes": {"gaps": [[1, 1], [1, 2], [1, 2]], "fvg": [[0, 0], [-1, 2]], "ma": [[1, 2], [-1, 2]]}},
                  {"ticker": "ZZZ", "sector": "Energy", "lanes": {}}]}


def reader_with(releases, clock):
    calls = {"latest": 0, "load": 0}

    def latest(interval):
        calls["latest"] += 1
        return releases.get(interval, {}).get("publication", {}).get("snapshot_id")

    def load(interval, snapshot_id):
        calls["load"] += 1
        assert releases[interval]["publication"]["snapshot_id"] == snapshot_id
        return releases[interval]

    return StrategyBoardReader(clock=lambda: clock[0], recheck=30), latest, load, calls


def test_a_page_gets_only_its_scanners_with_coverage_and_research_context():
    reader, latest, load, _calls = reader_with({"1d": release()}, [0.0])
    page = reader.read("gaps", "1d", "c1", latest, load, BOARD)
    assert set(page["scanners"]) == {"gaps", "fvg"} and page["contract"] == "strategy-board-v1"
    assert page["scanners"]["gaps"]["results"] == [{"ticker": "AAA", "name": "gaps"}]
    assert "results_by_type" not in page["scanners"]["gaps"]
    assert page["session"] == "2026-11-25" and page["members"] == 3 and page["snapshot_id"] == "s1"
    assert page["coverage"]["gaps"] == {"status": "PARTIAL", "evaluated": 2, "unavailable": 1, "not_evaluated": [
        {"ticker": "CCC", "status": "INSUFFICIENT_HISTORY", "reason": None, "available_bars": 90, "required_bars": 210}]}
    context = page["context"]
    assert set(context) == {"AAA"}, "only tickers with a row on this page"
    assert context["AAA"]["sector"] == "Technology" and context["AAA"]["relative_spy"] == 0.04
    assert context["AAA"]["run"] == {"gaps": 2, "fvg": 1} and set(context["AAA"]["lanes"]) == {"gaps", "fvg"}
    assert page["outcomes"] == {"gaps": {"5": {"n": 12}}, "fvg": {"5": {"n": 30}}} and page["sessions"] == BOARD["sessions"]
    assert set(reader.read("ma-crossover", "1d", "c1", latest, load, BOARD)["scanners"]) == {"ma"}
    assert set(PAGES) == {"gaps", "ma-crossover", "momentum-pullback", "bearish-bounce", "fibonacci"}


def test_the_release_is_read_once_and_again_only_when_a_newer_one_is_current():
    clock, releases = [0.0], {"1d": release("s1")}
    reader, latest, load, calls = reader_with(releases, clock)
    first = reader.read("gaps", "1d", "c1", latest, load, BOARD)
    for page in PAGES:
        reader.read(page, "1d", "c1", latest, load, BOARD)
    assert calls == {"latest": 1, "load": 1}, "five pages, one release read, one lookup inside the recheck window"
    assert reader.read("gaps", "1d", "c1", latest, load, BOARD) is first, "the joined answer is reused"
    clock[0] = 31.0
    reader.read("gaps", "1d", "c1", latest, load, BOARD)
    assert calls == {"latest": 2, "load": 1}, "a lookup after the window, no read while the release is the same"
    releases["1d"] = release("s2")
    clock[0] = 62.0
    assert reader.read("gaps", "1d", "c1", latest, load, BOARD)["snapshot_id"] == "s2" and calls["load"] == 2


def test_hourly_is_read_only_when_asked_and_carries_no_daily_history():
    clock, releases = [0.0], {"1d": release("s1")}
    reader, latest, load, calls = reader_with(releases, clock)
    reader.read("fibonacci", "1d", "c1", latest, load, BOARD)
    assert calls["load"] == 1
    with pytest.raises(StrategyBoardUnavailable):
        reader.read("fibonacci", "1h", "c1", latest, load, BOARD)
    assert calls["load"] == 1, "no hourly release: nothing read"
    releases["1h"] = release("h1", interval="1h")
    hourly = reader.read("fibonacci", "1h", "c1", latest, load, BOARD)
    assert hourly["interval"] == "1h" and hourly["snapshot_id"] == "h1" and calls["load"] == 2
    assert hourly["outcomes"] == {} and hourly["sessions"] == [] and "lanes" not in hourly["context"]["AAA"]
    assert hourly["context"]["AAA"]["trend_label"] == "Uptrend"
    # and a page works without the research board at all
    bare = StrategyBoardReader(clock=lambda: 0.0).read("gaps", "1d", "c1", latest, load, None)
    assert bare["context"] == {} and bare["scanners"]["gaps"]["results"]


def test_rows_leave_out_what_no_page_shows_and_the_research_context_is_reused():
    data = release()
    data["scanners"]["SCAN_FIBONACCI_1D_5"]["results"] = [{
        "ticker": "AAA", "signal": "Near Fib 50.0%", "confirmed_legs": [{"big": 1}], "support_fibs": [1], "support_targets": [{"price": 9}],
        "active_leg": {"status": "provisional", "confirmation": {"price": 11.5, "condition": "at_or_above"}, "start": {"price": 9.0, "date": "x"}, "scenarios": [1, 2]}}]
    data["scanners"]["SCAN_FVG_1D_50"]["results"] = [{"ticker": "AAA", "fvg_type": "Bullish FVG", "fvg_low": 1.0, "fvg_high": 2.0, "current_open": 3.0, "total_fvgs": 9}]
    pages = page_slices(data, "1d")
    assert pages["fibonacci"]["scanners"]["fibonacci"]["results"] == [{
        "ticker": "AAA", "signal": "Near Fib 50.0%", "support_targets": [{"price": 9}],
        "active_leg": {"status": "provisional", "confirmation": {"price": 11.5}, "start": {"price": 9.0}}}]
    assert pages["gaps"]["scanners"]["fvg"]["results"] == [{"ticker": "AAA", "fvg_type": "Bullish FVG", "fvg_low": 1.0, "fvg_high": 2.0}]
    assert data["scanners"]["SCAN_FIBONACCI_1D_5"]["results"][0]["confirmed_legs"], "the release itself is not edited"

    clock, asked = [0.0], []
    reader = StrategyBoardReader(clock=lambda: clock[0])
    load_board = lambda: asked.append(1) or BOARD  # noqa: E731
    assert reader.context("c1", load_board) is BOARD and reader.context("c1", load_board) is BOARD and len(asked) == 1
    clock[0] = 31.0
    reader.context("c1", load_board)
    assert len(asked) == 2
    assert reader.context("c2", lambda: None) is None and reader.context("c2", load_board) is BOARD, "a failed read is not held"


def test_run_counts_trailing_active_sessions_on_one_side():
    assert _run([[1, 2], [1, 2], [1, 2]]) == 3 and _run([[1, 2], [-1, 2]]) == 1
    assert _run([[1, 2], [1, 1]]) == 0 and _run([]) == 0
    assert set(page_slices(release(), "1d")) == set(PAGES)


# ---- rule changes

def frame(closes, *, highs=None, lows=None, opens=None, volume=None):
    closes = np.asarray(closes, dtype=float)
    index = pd.bdate_range("2025-01-02", periods=len(closes))
    return pd.DataFrame({"open": closes if opens is None else opens, "high": closes * 1.005 if highs is None else highs,
                         "low": closes * 0.995 if lows is None else lows, "close": closes,
                         "volume": np.full(len(closes), 1e6) if volume is None else volume}, index=index)


def test_a_close_below_a_gap_up_zone_is_no_longer_a_support_test():
    df = frame([100.0] * 30)
    gap = {"index": 10, "date": df.index[10], "prev_high": 100.5, "previous_close": 100.0, "gap_open": 103.0,
           "gap_low": 102.5, "gap_pct": 2.49, "range_gap_survived": True}
    # the zone is 100.5-102.5; a last close of 101.0 is inside it, 100.0 is below it (support broken)
    df.iloc[-1, df.columns.get_loc("close")] = 100.0
    assert check_gap_status(df, [gap], []) == []
    df.iloc[10:, df.columns.get_loc("close")] = 103.0
    df.loc[:, "low"] = 103.0
    assert [row["gap_type"] for row in check_gap_status(df, [gap], [])] == ["At Support (Unfilled Gap Up)"]
    # crossed means a close beyond the far edge: a wick through the zone that closes back above it does not cross it
    df.iloc[15, df.columns.get_loc("low")] = 99.0
    assert [row["gap_type"] for row in check_gap_status(df, [gap], [])] == ["At Support (Unfilled Gap Up)"]
    df.iloc[15, df.columns.get_loc("close")] = 100.0
    assert [row["gap_type"] for row in check_gap_status(df, [gap], [])] == ["At Support (Filled Gap Up)"]
    # Nov 27 (SMH): with the bars' ATR, a close under the edge by less than 0.1 ATR is not a close through
    atr = np.full(len(df), 6.0)
    assert [row["gap_type"] for row in check_gap_status(df, [gap], [], atr=atr)] == ["At Support (Unfilled Gap Up)"]
    df.iloc[15, df.columns.get_loc("close")] = 99.8
    assert [row["gap_type"] for row in check_gap_status(df, [gap], [], atr=atr)] == ["At Support (Filled Gap Up)"]


def test_gap_class_names_unconfirmed_breaks_and_counter_trend_gaps():
    closes = np.full(40, 100.0)
    df = frame(closes)
    atr = np.full(40, 1.0)
    breaking = {"index": 30, "gap_open": 104.0}
    result = _classify_gap(df, breaking, "UP", atr)
    assert result["gap_classification"] == "BREAKAWAY" and result["classification_confidence"] == "LIMITED"
    assert "VOLUME_NOT_CONFIRMED" in result["classification_reason_codes"]
    falling = frame(np.linspace(120, 100, 40))
    inside = {"index": 30, "gap_open": float(falling["close"].iloc[29]) * 1.011}
    assert _classify_gap(falling, inside, "UP", atr)["gap_classification"] == "COMMON"


def test_ma_markers_say_what_they_test_and_cross_quality_is_reported():
    # a long rise, then a fall below the 200-day while the 50-day is still above it
    closes = np.concatenate([np.linspace(50, 150, 260), np.linspace(150, 95, 40)])
    row = scan_moving_average_crossover("T", frame(closes))
    assert "50 SMA above 200 SMA" in row["markers"] and "Below 200 SMA" in row["markers"]
    assert "Above 200 SMA" not in row["markers"] and row["price_vs_sma200_pct"] < 0
    assert row["cross_count_60"] >= 1 and isinstance(row["spread_change_5"], float)


def test_fibonacci_near_band_scales_with_the_swing():
    closes = np.concatenate([np.linspace(100, 110, 30), np.linspace(110, 100, 30), np.linspace(100, 112, 40),
                             np.linspace(112, 107.0, 12)])
    row = scan_fibonacci("T", frame(closes, highs=closes, lows=closes))
    assert row is not None
    assert row["near_band_pct"] <= 1.5 and row["signal_level"] in {"23.6%", "38.2%", "50.0%", "61.8%", "78.6%"}
    near = abs(row["last_close"] - row["signal_level_price"]) <= row["swing_high"] * 0 + min(
        row["signal_level_price"] * 0.015, (row["swing_high"] - row["swing_low"]) * 0.03)
    assert row["signal"].startswith("Near Fib") == near


def test_fair_value_gaps_more_than_ten_percent_from_price_are_not_sent():
    from realtime.strategy_board import _kept
    zone = {"fvg_low": 100.0, "fvg_high": 104.0, "last_close": 113.0}
    assert _kept("fvg", zone)                                   # 8% above the zone
    assert not _kept("fvg", {**zone, "last_close": 116.0})      # 10.3% above
    assert _kept("fvg", {**zone, "last_close": 102.0})          # inside
    assert not _kept("fvg", {**zone, "last_close": 88.0})       # 13.6% below
    assert _kept("gaps", {"last_close": 500.0, "gap_low": 100.0, "gap_high": 104.0})
