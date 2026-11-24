"""Nov 24: period returns in the workspace summary rows (REALTIME_V2_SUMMARY_PERIOD_RETURNS) and their use by the
retained Sector Intelligence / Market Conditions views. Unset, and for a summary without the key, everything is as
it was."""
import copy

import pytest

from realtime import retained_market_context as context
from realtime import ticker_projection as projection
from realtime.ticker_projection import (
    SUMMARY_PERIOD_RETURN_SESSIONS, SUMMARY_PERIOD_RETURNS_SWITCH, summary_period_returns,
    summary_period_returns_enabled,
)


def _chart(closes):
    return [{"close": close, "open": close, "high": close, "low": close, "volume": 1} for close in closes]


# ---- the switch and the math

def test_switch_unset_blank_or_off_is_off_and_other_values_refuse():
    assert not summary_period_returns_enabled({}) and not summary_period_returns_enabled({SUMMARY_PERIOD_RETURNS_SWITCH: " "})
    assert not summary_period_returns_enabled({SUMMARY_PERIOD_RETURNS_SWITCH: "off"})
    assert summary_period_returns_enabled({SUMMARY_PERIOD_RETURNS_SWITCH: "ON"})
    with pytest.raises(ValueError, match=SUMMARY_PERIOD_RETURNS_SWITCH):
        summary_period_returns_enabled({SUMMARY_PERIOD_RETURNS_SWITCH: "RECORD"})


def test_return_is_the_last_close_over_the_close_n_sessions_before_it():
    closes = [100.0 + index for index in range(70)]          # last close 169
    returns = summary_period_returns(_chart(closes))
    assert list(returns) == [str(n) for n in SUMMARY_PERIOD_RETURN_SESSIONS] == ["2", "3", "5", "10", "20", "21", "63"]
    for sessions in SUMMARY_PERIOD_RETURN_SESSIONS:
        assert returns[str(sessions)] == round((169.0 / (169.0 - sessions) - 1) * 100, 4)
    assert returns["5"] == round((169 / 164 - 1) * 100, 4) == 3.0488


def test_short_history_gives_none_for_the_horizons_it_cannot_reach():
    returns = summary_period_returns(_chart([10.0, 11.0, 12.0, 13.0, 14.0, 15.0]))     # 5 earlier sessions
    assert (returns["2"], returns["3"], returns["5"]) == (round((15 / 13 - 1) * 100, 4), 25.0, 50.0)
    assert returns["10"] is None and returns["20"] is None and returns["21"] is None and returns["63"] is None
    assert summary_period_returns(_chart([15.0])) == {str(n): None for n in SUMMARY_PERIOD_RETURN_SESSIONS}


def test_a_flat_or_falling_price_never_stores_negative_zero_and_a_zero_base_is_none():
    flat = summary_period_returns(_chart([20.0] * 70))
    assert all(value == 0.0 and str(value) == "0.0" for value in flat.values())
    assert summary_period_returns(_chart([0.0, 0.0, 5.0]))["2"] is None


def test_the_summary_producer_adds_the_key_only_when_on(monkeypatch):
    import inspect

    source = inspect.getsource(projection.produce_realtime_ticker_workspace_summary)
    assert "period_returns = summary_period_returns_enabled()" in source
    assert source.count("if period_returns:") == 1
    assert source.count('overview[-1]["period_returns"] = summary_period_returns(') == 1
    assert source.count("period_returns") == 5       # the flag and its reader, its test, the key and the call: nothing else


def test_while_the_session_runs_the_live_move_is_chained_onto_the_completed_sessions():
    closes = [100.0 + index for index in range(70)]          # the chart ends with yesterday's close, 169
    running = summary_period_returns(_chart(closes), running=True, change_percent=2.0)   # today is +2 %: 172.38
    for sessions in SUMMARY_PERIOD_RETURN_SESSIONS:
        expected = (172.38 / closes[-sessions] - 1) * 100       # today plus sessions - 1 completed sessions
        assert running[str(sessions)] == pytest.approx(expected, abs=1e-4)
    # at the close the same day is the chart's last point: both forms give the same number
    at_close = summary_period_returns(_chart(closes + [172.38]))
    assert at_close == {key: pytest.approx(value, abs=1e-4) for key, value in running.items()}
    assert summary_period_returns(_chart(closes), running=True, change_percent=None) == {
        str(n): None for n in SUMMARY_PERIOD_RETURN_SESSIONS}
    short = summary_period_returns(_chart([10.0, 11.0, 12.0]), running=True, change_percent=0.0)   # 3 completed sessions
    assert (short["2"], short["3"]) == (round((12 / 11 - 1) * 100, 4), 20.0) and short["5"] is None


# ---- the retained views

PUBLICATION = {"generated_at": "2026-11-23T21:00:05+00:00", "market_time": "2026-11-23T21:00:00+00:00",
               "session": "2026-11-23", "snapshot_id": "s", "status": "READY", "price_basis": "ADJUSTED",
               "expected_market_time": "2026-11-23T21:00:00+00:00", "read_at": "2026-11-23T21:01:00+00:00",
               "payload_sha256": "a" * 64}


def _row(ticker, sector, chg, periods=None):
    row = {"ticker": ticker, "sector": sector, "chg_pct": chg, "close": 100.0, "sma_50": 90.0, "volume": 1,
           "low_52w": 50.0, "high_52w": 120.0}
    if periods is not None:
        row["period_returns"] = {str(n): periods.get(n) for n in SUMMARY_PERIOD_RETURN_SESSIONS}
    return row


def _summary(with_periods):
    def periods(values):
        return values if with_periods else None
    return {"publication": PUBLICATION, "overview": [
        _row("SPY", "ETF", 0.5, periods({5: 1.0, 20: 2.0, 63: 5.0})),
        _row("AAA", "Tech", 2.0, periods({2: 3.0, 3: 4.0, 5: -1.0, 10: 6.0, 20: 7.0, 21: 8.0, 63: -10.0})),
        _row("BBB", "Tech", 1.0, periods({2: 1.0, 3: 1.5, 5: -3.0, 10: 2.0, 20: 3.0, 21: 4.0, 63: -20.0})),
        _row("CCC", "Energy", -1.0, periods({2: -2.0, 3: -1.0, 5: 4.0, 10: 1.0, 20: 5.0, 21: 2.0, 63: 30.0})),
        _row("DDD", "Energy", -3.0, periods({2: 0.5, 5: 2.0})),                    # a recent listing: short history
    ]}


TODAY_KEYS = {"sector", "rotation", "rotation_delta", "discovery_mix", "discovery_universe", "cross_sectional_skew",
              "leaders", "laggards"}


def test_without_the_key_sector_intelligence_is_exactly_what_it_was():
    result = context.retained_sector_intelligence(_summary(False))
    assert [row["sector"] for row in result["results"]] == ["Tech", "Energy"]
    for row in result["results"]:
        assert set(row) == TODAY_KEYS and row["rotation_delta"] is None
        assert {key: row["rotation"][key] for key in ("5", "10", "21", "63")} == {"5": None, "10": None, "21": None, "63": None}
        assert set(row["leaders"]) == {"1"} and set(row["laggards"]) == {"1"}
    tech = result["results"][0]
    assert tech["rotation"]["1"] == {"average_return": 0.015, "positive_breadth": 1.0, "tickers": 2, "rank": 1}
    assert tech["leaders"]["1"] == [{"ticker": "AAA", "return_pct": 0.02}, {"ticker": "BBB", "return_pct": 0.01}]
    conditions = context.retained_market_conditions(_summary(False))
    assert all(stock["context"]["value"]["return5"] is None and stock["context"]["value"]["return20"] is None
               for stock in conditions["stocks"])


def test_the_one_session_column_does_not_change_when_the_key_is_present():
    before = context.retained_sector_intelligence(_summary(False))
    after = context.retained_sector_intelligence(_summary(True))
    for old, new in zip(before["results"], after["results"]):
        assert old["sector"] == new["sector"] and old["rotation"]["1"] == new["rotation"]["1"]
        assert old["leaders"]["1"] == new["leaders"]["1"] and old["laggards"]["1"] == new["laggards"]["1"]
        assert old["discovery_universe"] == new["discovery_universe"]
    rest = lambda view: {key: value for key, value in view.items() if key != "results"}  # noqa: E731
    assert rest(before) == rest(after)


def test_horizons_rank_breadth_and_rotation_delta_follow_the_canonical_definition():
    result = {row["sector"]: row for row in context.retained_sector_intelligence(_summary(True))["results"]}
    tech, energy = result["Tech"], result["Energy"]
    assert tech["rotation"]["5"] == {"average_return": pytest.approx(-0.02), "positive_breadth": 0.0, "tickers": 2, "rank": 2}
    assert energy["rotation"]["5"] == {"average_return": pytest.approx(0.03), "positive_breadth": 1.0, "tickers": 2, "rank": 1}
    assert tech["rotation"]["63"]["average_return"] == pytest.approx(-0.15) and tech["rotation"]["63"]["rank"] == 2
    assert energy["rotation"]["63"] == {"average_return": pytest.approx(0.30), "positive_breadth": 1.0, "tickers": 1, "rank": 1}
    # one-session rank: Tech 1, Energy 2; 63-session rank: Energy 1, Tech 2 -> slow minus fast
    assert (tech["rotation_delta"], energy["rotation_delta"]) == (1, -1)
    assert energy["rotation"]["10"]["tickers"] == 1 and energy["rotation"]["21"]["tickers"] == 1   # DDD has no 10 / 21


def test_leaders_and_laggards_per_horizon_skip_members_without_that_history():
    result = {row["sector"]: row for row in context.retained_sector_intelligence(_summary(True), leader_limit=1)["results"]}
    energy = result["Energy"]
    assert set(energy["leaders"]) == {"1", "2", "3", "5", "10", "21", "63"} == set(energy["laggards"])
    assert energy["leaders"]["2"] == [{"ticker": "DDD", "return_pct": pytest.approx(0.005)}]
    assert energy["laggards"]["2"] == [{"ticker": "CCC", "return_pct": pytest.approx(-0.02)}]
    assert energy["leaders"]["3"] == energy["laggards"]["3"] == [{"ticker": "CCC", "return_pct": pytest.approx(-0.01)}]
    assert result["Tech"]["leaders"]["63"] == [{"ticker": "AAA", "return_pct": pytest.approx(-0.10)}]
    assert result["Tech"]["laggards"]["63"] == [{"ticker": "BBB", "return_pct": pytest.approx(-0.20)}]


def test_market_conditions_fills_the_five_and_twenty_session_returns_only():
    before = context.retained_market_conditions(_summary(False))
    after = context.retained_market_conditions(_summary(True))
    stocks = {stock["ticker"]: stock["context"]["value"] for stock in after["stocks"]}
    assert (stocks["AAA"]["return5"], stocks["AAA"]["return20"]) == (pytest.approx(-0.01), pytest.approx(0.07))
    assert (stocks["DDD"]["return5"], stocks["DDD"]["return20"]) == (pytest.approx(0.02), None)
    assert after["benchmarks"]["SPY"]["value"]["return5"] == pytest.approx(0.01)

    def blank(view):
        view = copy.deepcopy(view)
        facts = [stock["context"]["value"] for stock in view["stocks"]] + [row["context"]["value"] for row in view["sectors"]]
        facts += [fact["value"] for fact in view["benchmarks"].values()]
        for value in facts:
            value["return5"] = value["return20"] = None
        return view
    assert blank(after) == blank(before)            # nothing else in the view moved


def test_a_sector_with_no_period_data_keeps_none_while_another_fills():
    summary = _summary(True)
    for row in summary["overview"]:
        if row["sector"] == "Tech":
            row.pop("period_returns")
    result = {row["sector"]: row for row in context.retained_sector_intelligence(summary)["results"]}
    assert result["Tech"]["rotation"]["5"] is None and result["Tech"]["rotation_delta"] is None
    assert set(result["Tech"]["leaders"]) == {"1"}
    assert result["Energy"]["rotation"]["63"]["rank"] == 1 and result["Energy"]["rotation_delta"] == -1
