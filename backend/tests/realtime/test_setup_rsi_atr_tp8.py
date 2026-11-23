"""G102 TP8 (Nov 22): the setup RSI and ATR behind one switch each.
OFF (default) keeps the simple 14-bar averages exactly; WILDER is Wilder's smoothing, the one charting tools show
(Nov 20 close: the simple RSI sat up to 30 points from it, the simple ATR up to 24%)."""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

BACKEND_DIR = Path(__file__).resolve().parents[2]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from equity.plan_switches import (  # noqa: E402
    PLAN_STOPS_BEYOND_ENTRY_SWITCH, SETUP_ATR_SWITCH, SETUP_GRADE_SWITCH, SETUP_RSI_SWITCH, setup_atr_method,
    setup_rsi_method, validate_plan_switches,
)
from equity.technicals import TradeSetupTechnicals, compute_trade_setup_technicals  # noqa: E402

METHOD_KEYS = ("rsi_method", "atr_method")


def _random_frame(seed, bars, start=100.0, scale=1.0):
    rng = np.random.default_rng(seed)
    close = np.maximum(start + np.cumsum(rng.normal(0, scale, bars)), 1.0)
    spread = np.abs(rng.normal(0, scale, bars)) + 0.01
    high = close + spread * rng.uniform(0.2, 1.0, bars)
    low = np.maximum(close - spread * rng.uniform(0.2, 1.0, bars), 0.5)
    return pd.DataFrame({"high": high, "low": low, "close": close, "volume": rng.uniform(1e5, 5e6, bars)})


def _session_frame(seed, sessions=40):
    """30-minute bars with real timestamps, a gap between sessions and a heavy first and last bar."""
    rng = np.random.default_rng(seed)
    times, rows, price = [], [], 250.0
    for day in pd.bdate_range("2026-09-01", periods=sessions):
        price *= 1 + rng.normal(0, 0.012)
        for slot in range(13):
            move = rng.normal(0, 0.9 if slot in (0, 12) else 0.4)
            open_, price = price, max(price + move, 1.0)
            rows.append({"high": max(open_, price) + abs(rng.normal(0, 0.2)), "low": min(open_, price) - abs(rng.normal(0, 0.2)),
                         "close": price, "volume": float(rng.integers(2e5, 9e6))})
            times.append(day.tz_localize("America/New_York") + pd.Timedelta(hours=9, minutes=30 + 30 * slot))
    return pd.DataFrame(rows, index=pd.DatetimeIndex(times).tz_convert("UTC"))


FRAMES = (
    [("random-%d-%d" % (seed, bars), _random_frame(seed, bars), "1d")
     for seed, bars in ((1, 500), (2, 283), (3, 261), (4, 60), (5, 40), (6, 30))]
    + [("sessions-%d" % seed, _session_frame(seed), "30m") for seed in (11, 12)]
    + [("flat-rise", pd.DataFrame({"high": np.linspace(101, 131, 250), "low": np.linspace(99, 129, 250),
                                   "close": np.linspace(100, 130, 250), "volume": np.full(250, 1e6)}), "1h")]
)


# The formulas as they stood before TP8 (equity/technicals.py at c9b60e9), kept here as the OFF reference.
def _previous_rsi(close):
    delta = np.diff(close)
    gain = np.where(delta > 0, delta, 0.0)
    loss = np.where(delta < 0, -delta, 0.0)
    average_gain = np.mean(gain[-14:])
    average_loss = np.mean(loss[-14:])
    return round(100 - 100 / (1 + average_gain / average_loss), 1) if average_loss > 0 else 100.0


def _true_range(high, low, close):
    return np.maximum(high[1:] - low[1:], np.maximum(np.abs(high[1:] - close[:-1]), np.abs(low[1:] - close[:-1])))


def _previous_atr(high, low, close):
    true_range = _true_range(high, low, close)
    return float(np.mean(true_range[-14:])) if len(true_range) >= 14 else float(np.mean(true_range))


# An independent Wilder reference: plain Python floats, written from the definition.
def _reference_wilder(values, period=14):
    values = [float(value) for value in values]
    average = sum(values[:period]) / period
    for value in values[period:]:
        average = (average * (period - 1) + value) / period
    return average


def _reference_wilder_rsi(close):
    changes = [float(b) - float(a) for a, b in zip(close[:-1], close[1:])]
    gain = _reference_wilder([max(change, 0.0) for change in changes])
    loss = _reference_wilder([max(-change, 0.0) for change in changes])
    return 100.0 if loss == 0 else round(100 - 100 / (1 + gain / loss), 1)


def _arrays(frame):
    return tuple(frame[name].values.astype(float) for name in ("high", "low", "close"))


def _same(left, right):
    if isinstance(left, np.ndarray):
        return np.array_equal(left, right, equal_nan=True)
    if isinstance(left, float) and isinstance(right, float) and np.isnan(left) and np.isnan(right):
        return True
    return left == right


def _fields(technicals):
    return {name: getattr(technicals, name) for name in TradeSetupTechnicals.__dataclass_fields__}


@pytest.mark.parametrize("name,frame,interval", FRAMES, ids=[row[0] for row in FRAMES])
def test_off_is_the_previous_rsi_and_atr_exactly(name, frame, interval):
    high, low, close = _arrays(frame)
    default = compute_trade_setup_technicals(frame, interval, input_includes_forming_bar=False)
    explicit = compute_trade_setup_technicals(frame, interval, input_includes_forming_bar=False,
                                              rsi_method="OFF", atr_method="OFF")
    for technicals in (default, explicit):
        assert technicals.rsi == _previous_rsi(close)
        assert technicals.atr14 == _previous_atr(high, low, close)
        assert technicals.atr_pct == round(_previous_atr(high, low, close) / close[-1] * 100, 2)
        assert not set(METHOD_KEYS) & set(technicals.payload())
    assert all(_same(value, getattr(explicit, key)) for key, value in _fields(default).items())
    assert list(default.payload()) == list(explicit.payload())
    assert list(default.payload())[:5] == ["rsi", "rsi_state", "stoch_k", "atr", "atr_pct"]
    assert len(default.payload()) == 41


@pytest.mark.parametrize("name,frame,interval", FRAMES, ids=[row[0] for row in FRAMES])
def test_wilder_matches_an_independent_reference(name, frame, interval):
    high, low, close = _arrays(frame)
    technicals = compute_trade_setup_technicals(frame, interval, input_includes_forming_bar=False,
                                                rsi_method="WILDER", atr_method="WILDER")
    assert technicals.rsi == _reference_wilder_rsi(close)
    assert technicals.atr14 == pytest.approx(_reference_wilder(_true_range(high, low, close)), rel=1e-12)
    assert technicals.atr_pct == round(technicals.atr14 / close[-1] * 100, 2)
    payload = technicals.payload()
    assert payload["rsi_method"] == "WILDER" and payload["atr_method"] == "WILDER"
    assert payload["atr"] == round(technicals.atr14, 2)


def test_wilder_differs_from_the_simple_average_on_a_long_series():
    frame = _random_frame(1, 500)
    simple = compute_trade_setup_technicals(frame, "1d", input_includes_forming_bar=False)
    wilder = compute_trade_setup_technicals(frame, "1d", input_includes_forming_bar=False,
                                            rsi_method="WILDER", atr_method="WILDER")
    assert wilder.rsi != simple.rsi
    assert wilder.atr14 != simple.atr14


def test_rsi_state_follows_the_wilder_value():
    def state(rsi):
        return "Oversold" if rsi < 30 else "Overbought" if rsi > 70 else "Weak" if rsi < 40 else "Strong" if rsi > 60 else "Neutral"
    for _, frame, interval in FRAMES:
        technicals = compute_trade_setup_technicals(frame, interval, input_includes_forming_bar=False, rsi_method="WILDER")
        assert technicals.rsi_state == state(technicals.rsi)
        assert technicals.payload()["rsi_state"] == technicals.rsi_state


@pytest.mark.parametrize("name,frame,interval", FRAMES, ids=[row[0] for row in FRAMES])
def test_each_switch_moves_only_its_own_fields(name, frame, interval):
    def run(**methods):
        return compute_trade_setup_technicals(frame, interval, input_includes_forming_bar=False, **methods)
    off, rsi_only, atr_only, both = run(), run(rsi_method="WILDER"), run(atr_method="WILDER"), run(
        rsi_method="WILDER", atr_method="WILDER")
    rsi_fields, atr_fields = {"rsi", "rsi_state", "rsi_method"}, {"atr14", "atr_pct", "atr_method"}
    for changed, allowed in ((rsi_only, rsi_fields), (atr_only, atr_fields), (both, rsi_fields | atr_fields)):
        moved = {key for key, value in _fields(off).items() if not _same(value, getattr(changed, key))}
        assert moved <= allowed
    assert (rsi_only.rsi, rsi_only.atr14) == (both.rsi, off.atr14)
    assert (atr_only.rsi, atr_only.atr14) == (off.rsi, both.atr14)
    assert "atr_method" not in rsi_only.payload() and rsi_only.payload()["rsi_method"] == "WILDER"
    assert "rsi_method" not in atr_only.payload() and atr_only.payload()["atr_method"] == "WILDER"
    without = lambda payload: {key: value for key, value in payload.items() if key not in METHOD_KEYS}  # noqa: E731
    assert {key for key, value in without(rsi_only.payload()).items() if value != off.payload()[key]} <= {"rsi", "rsi_state"}
    assert {key for key, value in without(atr_only.payload()).items() if value != off.payload()[key]} <= {"atr", "atr_pct"}


@pytest.mark.parametrize("bars", [2, 3, 8, 14])
def test_fewer_than_fifteen_bars_has_no_wilder_seed_and_equals_off(bars):
    """Fewer than 14 changes: no seed exists, the value is the mean of what there is, under either method."""
    frame = _random_frame(21, bars)
    off = compute_trade_setup_technicals(frame, "1d", input_includes_forming_bar=False)
    wilder = compute_trade_setup_technicals(frame, "1d", input_includes_forming_bar=False,
                                            rsi_method="WILDER", atr_method="WILDER")
    assert (wilder.rsi, wilder.rsi_state, wilder.atr14, wilder.atr_pct) == (off.rsi, off.rsi_state, off.atr14, off.atr_pct)
    assert np.isfinite(wilder.rsi) and np.isfinite(wilder.atr14)
    assert wilder.payload()["rsi_method"] == "WILDER" and wilder.payload()["atr_method"] == "WILDER"


def test_fifteen_bars_is_the_seed_and_sixteen_takes_the_first_recursive_step():
    frame = _random_frame(22, 16)
    high, low, close = _arrays(frame)
    seed = compute_trade_setup_technicals(frame.iloc[:15], "1d", input_includes_forming_bar=False,
                                          rsi_method="WILDER", atr_method="WILDER")
    simple = compute_trade_setup_technicals(frame.iloc[:15], "1d", input_includes_forming_bar=False)
    assert (seed.rsi, seed.atr14) == (simple.rsi, pytest.approx(simple.atr14, rel=1e-12))  # 14 changes: the seed is the simple mean
    step = compute_trade_setup_technicals(frame, "1d", input_includes_forming_bar=False,
                                          rsi_method="WILDER", atr_method="WILDER")
    true_range = _true_range(high, low, close)
    assert step.atr14 == pytest.approx((float(np.mean(true_range[:14])) * 13 + true_range[14]) / 14, rel=1e-12)
    assert step.rsi == _reference_wilder_rsi(close)


def test_wilder_rsi_without_losses_is_one_hundred_and_without_gains_zero():
    rising = pd.DataFrame({"high": np.arange(101.0, 141.0), "low": np.arange(99.0, 139.0), "close": np.arange(100.0, 140.0)})
    falling = pd.DataFrame({"high": np.arange(141.0, 101.0, -1), "low": np.arange(139.0, 99.0, -1), "close": np.arange(140.0, 100.0, -1)})
    for method in ("OFF", "WILDER"):
        assert compute_trade_setup_technicals(rising, "1d", rsi_method=method).rsi == 100.0
        assert compute_trade_setup_technicals(falling, "1d", rsi_method=method).rsi == 0.0


def test_an_unknown_method_is_refused():
    frame = _random_frame(3, 60)
    for bad in ("ON", "wilder", "", "SIMPLE", None):
        with pytest.raises(ValueError, match="rsi_method"):
            compute_trade_setup_technicals(frame, "1d", rsi_method=bad)
        with pytest.raises(ValueError, match="atr_method"):
            compute_trade_setup_technicals(frame, "1d", atr_method=bad)


@pytest.mark.parametrize("switch,read", [(SETUP_RSI_SWITCH, setup_rsi_method), (SETUP_ATR_SWITCH, setup_atr_method)])
def test_switch_values(switch, read, monkeypatch):
    assert read({}) == "OFF"
    assert read({switch: ""}) == "OFF"
    assert read({switch: " off "}) == "OFF"
    assert read({switch: " wilder "}) == "WILDER"
    for bad in ("ON", "1", "true", "V2", "WILDERS"):
        with pytest.raises(ValueError, match=switch):
            read({switch: bad})
    monkeypatch.delenv(switch, raising=False)
    assert read() == "OFF"
    monkeypatch.setenv(switch, "WILDER")
    assert read() == "WILDER"


def test_the_two_switches_are_read_independently():
    assert (setup_rsi_method({SETUP_RSI_SWITCH: "WILDER"}), setup_atr_method({SETUP_RSI_SWITCH: "WILDER"})) == ("WILDER", "OFF")
    assert (setup_rsi_method({SETUP_ATR_SWITCH: "WILDER"}), setup_atr_method({SETUP_ATR_SWITCH: "WILDER"})) == ("OFF", "WILDER")
    assert setup_rsi_method({SETUP_ATR_SWITCH: "nonsense"}) == "OFF"  # the other switch is not this reader's concern


def test_start_validation_covers_both_switches():
    off = {PLAN_STOPS_BEYOND_ENTRY_SWITCH: "OFF"}
    assert validate_plan_switches({}) == off
    assert validate_plan_switches({SETUP_RSI_SWITCH: "OFF", SETUP_ATR_SWITCH: ""}) == off
    assert validate_plan_switches({SETUP_RSI_SWITCH: "WILDER"}) == {**off, SETUP_RSI_SWITCH: "WILDER"}
    assert validate_plan_switches({SETUP_ATR_SWITCH: "wilder"}) == {**off, SETUP_ATR_SWITCH: "WILDER"}
    assert validate_plan_switches({SETUP_RSI_SWITCH: "WILDER", SETUP_ATR_SWITCH: "WILDER", SETUP_GRADE_SWITCH: "V2"}) == {
        **off, SETUP_GRADE_SWITCH: "V2", SETUP_RSI_SWITCH: "WILDER", SETUP_ATR_SWITCH: "WILDER"}
    for switch in (SETUP_RSI_SWITCH, SETUP_ATR_SWITCH):
        with pytest.raises(ValueError, match=switch):
            validate_plan_switches({switch: "ON"})


def test_only_the_projection_passes_the_switches():
    """The projection reads the switches once; the function itself (and so the legacy route, which calls it without
    the two arguments) never reads the environment."""
    materialization = (BACKEND_DIR / "equity" / "materialization.py").read_text(encoding="utf-8")
    assert materialization.count("rsi_method=setup_rsi_method()") == 1
    assert materialization.count("atr_method=setup_atr_method()") == 1
    assert materialization.count("compute_trade_setup_technicals(") == 1
    technicals = (BACKEND_DIR / "equity" / "technicals.py").read_text(encoding="utf-8")
    assert "os.environ" not in technicals and "import os" not in technicals
    assert "from .plan_switches" not in technicals and "from equity.plan_switches" not in technicals


def test_the_function_ignores_the_environment(monkeypatch):
    frame = _random_frame(7, 120)
    before = compute_trade_setup_technicals(frame, "1d", input_includes_forming_bar=False)
    monkeypatch.setenv(SETUP_RSI_SWITCH, "WILDER")
    monkeypatch.setenv(SETUP_ATR_SWITCH, "WILDER")
    after = compute_trade_setup_technicals(frame, "1d", input_includes_forming_bar=False)
    assert (after.rsi, after.atr14, after.payload()) == (before.rsi, before.atr14, before.payload())


def test_the_setup_version_does_not_depend_on_the_switches(monkeypatch):
    """SETUP_VERSION is an identity other processes compare (Options structural policy hash, stored-evidence filter);
    the method travels in the payload instead."""
    import importlib

    import equity.materialization as materialization
    assert materialization.SETUP_VERSION == "equity_setup_v13"
    monkeypatch.setenv(SETUP_RSI_SWITCH, "WILDER")
    monkeypatch.setenv(SETUP_ATR_SWITCH, "WILDER")
    try:
        assert importlib.reload(materialization).SETUP_VERSION == "equity_setup_v13"
    finally:
        monkeypatch.undo()
        importlib.reload(materialization)
