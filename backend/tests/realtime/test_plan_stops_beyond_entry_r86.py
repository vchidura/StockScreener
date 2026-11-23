"""G102 R86 (Nov 22): a plan whose entry is a zone away from the close keeps its stops beyond that zone.
The user's case (Nov 16, SPY 1h): a short with a supply-zone entry $749.82-$752.44 above the close $744.08 listed
stops $744.30 / $747.88 / $748.20, all below its own entry."""
from __future__ import annotations

import sys
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

BACKEND_DIR = Path(__file__).resolve().parents[2]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from equity.plan_switches import (  # noqa: E402
    PLAN_STOPS_BEYOND_ENTRY_SWITCH, plan_stops_beyond_entry, validate_plan_switches,
)
from equity.setup_composition import (  # noqa: E402
    ENTRY_ZONE_MAX_ATR, DirectionComposition, _stops_beyond_entry, compose_trade_levels,
)
from equity.technicals import compute_trade_setup_technicals  # noqa: E402


def _technicals(start=100.0, end=130.0):
    close = np.linspace(start, end, 250)
    frame = pd.DataFrame({"high": close + 1, "low": close - 1, "close": close,
                          "volume": np.linspace(1_000_000.0, 1_200_000.0, len(close))})
    return compute_trade_setup_technicals(frame, "1h")


def _direction(name, **gaps):
    return DirectionComposition(
        direction=name, conviction="High", bull_signals=3 if name == "Bullish" else 1,
        bear_signals=1 if name == "Bullish" else 3, signal_reasons=(), support_gaps=(), resistance_gaps=(),
        bull_fvgs=(), bear_fvgs=(), zones=(), **gaps)


def _levels(direction, technicals, **kwargs):
    return compose_trade_levels(
        interval="1h", technicals=technicals, direction=direction, primary_retests=(), momentum_pullback=None,
        bearish_bounce=None, fibonacci=None, directional_brackets=True, **kwargs)


def test_the_reported_short_keeps_no_stop_below_its_entry_zone():
    stops = [{"level": "8 EMA", "price": 744.30, "source": "EMA"}, {"level": "Swing High", "price": 747.88, "source": "Price Action"},
             {"level": "ATR Stop (1R)", "price": 748.20, "source": "ATR"}, {"level": "Prior High", "price": 755.10, "source": "Price Action"}]
    entries = [{"strategy": "Supply zone", "zone_low": 749.82, "zone_high": 752.44}]
    moved = _stops_beyond_entry("Bearish", entries, stops, 744.08, 4.12)
    assert [stop["price"] for stop in moved] == [755.10, 756.56]
    assert all(stop["price"] > 752.44 for stop in moved)
    atr_stop = next(stop for stop in moved if stop["source"] == "ATR")
    assert atr_stop["basis"] == "ENTRY_ZONE" and atr_stop["entry_edge"] == 752.44


def test_the_long_mirror_uses_the_nearest_demand_zone():
    stops = [{"level": "21 EMA", "price": 99.4, "source": "EMA"}, {"level": "ATR Stop (1R)", "price": 98.0, "source": "ATR"},
             {"level": "Swing Low", "price": 95.2, "source": "Price Action"}]
    # Two zones below the close: the nearer one (98.6-99.0) sets the edge, not the deeper one.
    entries = [{"strategy": "Demand zone", "zone_low": 94.0, "zone_high": 95.0}, {"strategy": "Gap Support", "zone_low": 98.6, "zone_high": 99.0}]
    moved = _stops_beyond_entry("Bullish", entries, stops, 100.0, 2.0)
    assert [stop["price"] for stop in moved] == [96.6, 95.2]
    assert all(stop["price"] < 98.6 for stop in moved)
    assert next(stop for stop in moved if stop["source"] == "ATR")["entry_edge"] == 98.6


def test_a_distant_entry_zone_leaves_the_stops_alone():
    stops = [{"level": "ATR Stop (1R)", "price": 102.0, "source": "ATR"}, {"level": "Swing High", "price": 103.0, "source": "Price Action"}]
    far = [{"strategy": "FVG Supply Zone", "zone_low": 105.0, "zone_high": 106.01}]
    assert ENTRY_ZONE_MAX_ATR == 3.0
    assert _stops_beyond_entry("Bearish", far, stops, 100.0, 2.0) == stops
    near = [{"strategy": "FVG Supply Zone", "zone_low": 105.0, "zone_high": 106.0}]
    assert [stop["price"] for stop in _stops_beyond_entry("Bearish", near, stops, 100.0, 2.0)] == [108.0]
    assert _stops_beyond_entry("Bearish", near, stops, 100.0, 0.0) == stops


def test_an_entry_at_or_through_the_close_changes_nothing():
    stops = [{"level": "ATR Stop (1R)", "price": 102.0, "source": "ATR"}, {"level": "Swing High", "price": 103.0, "source": "Price Action"}]
    # A short's entry at or below the close is not away from it on the adverse side; neither is a missing zone.
    for entries in ([], [{"zone_low": 99.0, "zone_high": 100.0}], [{"zone_low": None, "zone_high": None}], [{"strategy": "x"}]):
        assert _stops_beyond_entry("Bearish", entries, stops, 100.0, 2.0) == stops
    assert _stops_beyond_entry("Neutral", [{"zone_low": 101.0, "zone_high": 105.0}], stops, 100.0, 2.0) == stops


def test_off_is_the_same_plan_and_on_only_changes_stops():
    technicals = _technicals()
    close = round(float(technicals.close[-1]), 2)
    gap = {"gap_low": close + 2.0, "gap_high": close + 4.0, "last_close": close}
    direction = _direction("Bearish")
    direction = replace(direction, resistance_gaps=(gap,))
    off = _levels(direction, technicals)
    assert off == _levels(direction, technicals, stops_beyond_entry=False)
    on = _levels(direction, technicals, stops_beyond_entry=True)
    assert on.entries == off.entries and on.targets == off.targets
    zone_highs = [entry["zone_high"] for entry in on.entries if entry.get("zone_high") and entry["zone_high"] > close]
    if zone_highs:
        assert on.stops and all(stop["price"] > max(zone_highs) for stop in on.stops)
        assert any(stop["price"] <= max(zone_highs) for stop in off.stops)
    else:
        assert on.stops == off.stops


def test_without_brackets_the_flag_does_nothing():
    technicals = _technicals()
    direction = _direction("Bearish")
    plain = compose_trade_levels(interval="1h", technicals=technicals, direction=direction, primary_retests=(),
                                 momentum_pullback=None, bearish_bounce=None, fibonacci=None)
    flagged = compose_trade_levels(interval="1h", technicals=technicals, direction=direction, primary_retests=(),
                                   momentum_pullback=None, bearish_bounce=None, fibonacci=None, stops_beyond_entry=True)
    assert plain == flagged


def test_the_switch_is_off_unless_on_and_refuses_anything_else():
    assert plan_stops_beyond_entry({}) is False
    assert plan_stops_beyond_entry({PLAN_STOPS_BEYOND_ENTRY_SWITCH: "off"}) is False
    assert plan_stops_beyond_entry({PLAN_STOPS_BEYOND_ENTRY_SWITCH: " ON "}) is True
    assert validate_plan_switches({PLAN_STOPS_BEYOND_ENTRY_SWITCH: "ON"}) == {PLAN_STOPS_BEYOND_ENTRY_SWITCH: "ON"}
    for bad in ("RECORD", "1", "true"):
        with pytest.raises(ValueError, match=PLAN_STOPS_BEYOND_ENTRY_SWITCH):
            plan_stops_beyond_entry({PLAN_STOPS_BEYOND_ENTRY_SWITCH: bad})


def test_only_the_page_plan_reads_the_switch_not_the_forced_levels():
    # The forced per-direction levels feed the Options package context and O3: they must keep bracketing the close.
    source = (BACKEND_DIR / "equity" / "materialization.py").read_text(encoding="utf-8")
    assert source.count("stops_beyond_entry=plan_stops_beyond_entry()") == 1
    forced = source[source.index("for requested in level_directions:"):source.index("directional_levels[requested] = {")]
    assert "stops_beyond_entry" not in forced


def test_the_scheduler_checks_the_switch_before_anything_else():
    source = (BACKEND_DIR / "scripts" / "run_realtime_v2_advanced_equity_scheduler.py").read_text(encoding="utf-8")
    start = source.index("    args = parse_args(argv)", source.index("def main("))
    assert source.index("validate_plan_switches()", start) < source.index("RealtimeV2PipelineConfig.from_mapping(", start)
