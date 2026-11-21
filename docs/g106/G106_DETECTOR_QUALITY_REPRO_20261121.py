"""Offline review reproducers; assertions describe the reviewed behavior, not desired behavior.

Run from the repository root:
  backend/.venv/Scripts/python.exe docs/g106/G106_DETECTOR_QUALITY_REPRO_20261121.py
Uses existing synthetic test fixtures. No provider, database, or service access.
"""
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "backend"), str(ROOT / "backend/tests/realtime")]

from test_os_participation import OPEN, _bars, _live
from options.dual_origin import ActivityLiquidityFloorPolicy
from realtime.advanced_options_os_participation import (
    OSParticipationPrint, OSRefillMode, contract_participation,
    evaluate_os_participation, os_participation_policy_from, signal_view,
)
from realtime.advanced_options_os_stock_arm import StockArmContract, select_stock_expression


def invalidated_setup():
    cutoff = OPEN + timedelta(minutes=15)
    bars = _bars(100, 101.1, 99)
    signal, first = next((signal, first) for signal, first in
                         _live(bars, cutoff, cutoff + timedelta(seconds=40))
                         if signal.detector_id == "OS1" and int(signal.direction) == 1)
    assert signal.stop == Decimal("100")
    assert bars[-1][0].close_price < signal.stop
    ticker = "O:NVDA261127C00101000"
    prints = [OSParticipationPrint(
        contract_ticker=ticker, underlyer="NVDA", call_put="C", event_time=cutoff,
        size=100, premium=Decimal("10000"), side_class="AT_OR_ABOVE_ASK",
        multi_leg=False, day_volume=600, open_interest=100)]
    outcome = evaluate_os_participation(
        signal_view(signal, first), contract_participation(prints, cutoff), cutoff=cutoff,
        policy=os_participation_policy_from({"REALTIME_V3_OS_ZERO_DTE_GATE": "ON"}),
        packageable=lambda _: True, refill=OSRefillMode.ON)
    assert outcome.confirmed and outcome.packageable
    return {"signal": "OS1 bullish", "stop": str(signal.stop), "latest_close": "99",
            "first_window": first, "confirmed": outcome.confirmed,
            "packageable_predicate_passed": outcome.packageable,
            "scope": "pure selection path; packageability is stubbed, no live fill claimed"}


def delta_before_cost():
    def row(ticker, strike, bid, ask):
        return StockArmContract(ticker, "NVDA", "C", date(2026, 11, 27), Decimal(str(strike)),
                                11, Decimal(bid), Decimal(ask), 1000, 1000)
    wide = row("O:NVDA261127C00101000", 101, "1.90", "2.10")
    tight = row("O:NVDA261127C00100000", 100, "1.99", "2.01")
    deltas = {wide.contract_ticker: 0.4500, tight.contract_ticker: 0.4510}
    result = select_stock_expression(
        1, [tight, wide], floor=ActivityLiquidityFloorPolicy(
            minimum_prior_open_interest=100, minimum_day_volume=500),
        delta_of=lambda item: deltas[item.contract_ticker], packageable=lambda _: True)
    assert result["contract"] == wide.contract_ticker
    return {"chosen_delta": deltas[wide.contract_ticker], "chosen_spread_pct": wide.spread_pct,
            "alternative_delta": deltas[tight.contract_ticker], "alternative_spread_pct": tight.spread_pct,
            "scope": "synthetic supplied deltas isolate the rank rule; not model-derived market quotes"}


if __name__ == "__main__":
    print(json.dumps({"DQ1": invalidated_setup(), "DQ3": delta_before_cost()}, indent=2))
