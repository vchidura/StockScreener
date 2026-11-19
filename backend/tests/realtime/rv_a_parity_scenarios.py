"""G106 review RV-A (Nov 19): fixed synthetic inputs for the OFF-parity check of the OS expression refill, the flow20
strict sub-verdict and the AL7 coverage record. Uses only APIs that exist at 38c890f (the live image r143's code), so the
same file runs against that tree and this one; `test_g106_rv_a.py` pins the HEAD output's hash.

`PYTHONPATH=. python tests/realtime/rv_a_parity_scenarios.py` (from backend/) prints the canonical JSON and its sha256."""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

from options.dual_origin import ActivityLiquidityFloorPolicy
from realtime.advanced_options_o1_gates import (
    AGGRESSOR_CONTRADICTION_POLICY,
    AGGRESSOR_SIDE_POLICY,
    O1AggressorPrint,
    O1AggressorPrints,
    O1GateMode,
    O1GateRun,
    o1_aggressor_documents,
)
from realtime.advanced_options_os_participation import (
    Flow20Tally,
    OSParticipationLaneRecord,
    OSParticipationMode,
    OSParticipationPrint,
    OSSignalView,
    contract_participation,
    evaluate_os_participation,
    os_participation_documents,
    os_participation_policy_from,
)

UTC = timezone.utc
CUTOFF = datetime(2026, 11, 18, 18, 0, tzinfo=UTC)
FLOOR = ActivityLiquidityFloorPolicy(minimum_prior_open_interest=100, minimum_day_volume=500)
# Keys the RV-A change adds (record only); stripped before comparing with HEAD.
NEW_LINE_KEYS = ("refill",)
NEW_FLOW20_KEYS = ("strict",)
NEW_WINDOW_KEYS = ("refill", "flow20_strict_sha256", "flow20_strict_confirmed")
NEW_O1_EVENT_KEYS = ("coverage",)
NEW_O1_WINDOW_KEYS = ("coverage",)


def put(name, strike):
    return f"O:{name}261127P00{strike}000"


def call(name, strike):
    return f"O:{name}261127C00{strike}000"


def os_print(ticker, minutes_before, *, oi, volume, premium="50000", side="AT_OR_ABOVE_ASK", size=100,
             underlyer="NVDA", confidence="HIGH"):
    return OSParticipationPrint(
        contract_ticker=ticker, underlyer=underlyer, call_put=ticker[-9], event_time=CUTOFF - timedelta(minutes=minutes_before),
        size=size, premium=Decimal(premium), side_class=side, multi_leg=False, day_volume=volume, open_interest=oi,
        side_confidence=confidence)


def signal(direction=-1, detector="OS2", underlyer="NVDA"):
    return OSSignalView(detector, str(uuid5(NAMESPACE_URL, f"rv-a:{detector}:{underlyer}:{direction}")), underlyer,
                        direction, CUTOFF - timedelta(minutes=5), CUTOFF + timedelta(minutes=25), True)


# Seven confirming puts (ratios 10..4) and three alternative-grade puts; each scenario names which are packageable.
LADDER = [os_print(put("NVDA", 170 - i), 2 + i, oi=100, volume=1000 - 100 * i, premium=str(90000 - 5000 * i))
          for i in range(7)]
SCENARIOS = {
    # The review's case: ratio 10 unmarked, ratio 6 packageable.
    "review_ratio10_unmarked": dict(
        prints=[os_print(put("NVDA", 175), 3, oi=100, volume=1000), os_print(put("NVDA", 172), 4, oi=100, volume=600)],
        packageable=(put("NVDA", 172),)),
    "all_packageable": dict(prints=LADDER[:3], packageable=tuple(row.contract_ticker for row in LADDER)),
    "third_packageable": dict(prints=LADDER, packageable=(LADDER[2].contract_ticker,)),
    "sixth_packageable": dict(prints=LADDER, packageable=(LADDER[5].contract_ticker,)),
    "none_packageable_short": dict(prints=LADDER[:3], packageable=()),
    "below_baseline_alternative": dict(
        prints=[os_print(put("NVDA", 150), 5, oi=5000, volume=6000, size=500, premium="60000"),
                os_print(put("NVDA", 149), 4, oi=5000, volume=6200, size=400, premium="90000"),
                os_print(put("NVDA", 148), 3, oi=5000, volume=6100, size=600, premium="70000")],
        packageable=(put("NVDA", 148),)),
    "below_floor": dict(prints=[os_print(put("NVDA", 140), 1, oi=42, volume=181)], packageable=(put("NVDA", 140),)),
    "no_prints": dict(prints=[], packageable=()),
    "wrong_type": dict(prints=[os_print(call("NVDA", 180), 1, oi=200, volume=900)], packageable=(call("NVDA", 180),)),
}
FLOWS = {
    "none": None,
    "bear_strong": Flow20Tally(Decimal(20000), Decimal(400000), Decimal(600000), 12),
    "review_100001": Flow20Tally(Decimal(100001), Decimal(100000), Decimal(1000000), 30),
    "bull_strong": Flow20Tally(Decimal(500000), Decimal(10000), Decimal(700000), 9),
}


def _outcome_document(outcome) -> dict:
    return {
        "confirmed_contract": outcome.confirmed_contract, "alternative_contract": outcome.alternative_contract,
        "reasons": list(outcome.reasons), "alternative_reasons": list(outcome.alternative_reasons),
        "best": outcome.best, "best_alternative": outcome.best_alternative, "candidates": outcome.candidates,
        "packageable": outcome.packageable, "alternative_packageable": outcome.alternative_packageable,
        "flow20": outcome.flow20,
    }


def os_outputs(evaluate=evaluate_os_participation, **kwargs) -> dict:
    """Every scenario x flow x confirmation basis: the outcome, the packageable calls in order, and the record lines."""
    result = {}
    for basis in ("RATIO", "FLOW20"):
        policy = os_participation_policy_from({"REALTIME_V3_OS_PARTICIPATION_CONFIRMATION": basis}, FLOOR)
        outcomes = []
        for name, scenario in SCENARIOS.items():
            for flow_name, flow in FLOWS.items():
                calls = []

                def packageable(ticker, allowed=scenario["packageable"], calls=calls):
                    calls.append(ticker)
                    return ticker in allowed

                outcome = evaluate(signal(), contract_participation(scenario["prints"], CUTOFF), cutoff=CUTOFF,
                                   policy=policy, packageable=packageable, flow20=flow, **kwargs)
                outcomes.append(outcome)
                result[f"{basis}:{name}:{flow_name}"] = {"outcome": _outcome_document(outcome), "calls": calls}
        record = OSParticipationLaneRecord("OS2", OSParticipationMode.RECORD, policy, CUTOFF, outcomes=tuple(outcomes))
        lines, window = os_participation_documents(record, {})
        result[f"{basis}:lines"] = lines
        result[f"{basis}:window"] = window
    return result


# --- AL7 ------------------------------------------------------------------------------------------------------------------

SESSION = date(2026, 11, 18)


def _o1_print(ticker, minutes_before, side, confidence, premium, n=0):
    return O1AggressorPrint(ticker, CUTOFF - timedelta(minutes=minutes_before),
                            str(uuid5(NAMESPACE_URL, f"rv-a-print:{ticker}:{minutes_before}:{n}")), Decimal(premium),
                            side, confidence)


O1_CALL, O1_PUT, O1_THIN = "O:AAPL261127C00230000", "O:AAPL261127P00220000", "O:AAPL261127C00240000"
O1_PRINTS = (
    _o1_print(O1_CALL, 200, "AT_OR_BELOW_BID", "HIGH", "300000"),     # morning: sold
    _o1_print(O1_CALL, 25, "AT_OR_ABOVE_ASK", "HIGH", "60000"),       # recent: bought
    _o1_print(O1_CALL, 10, "AT_OR_ABOVE_ASK", "MEDIUM", "40000"),
    _o1_print(O1_CALL, 5, "INSIDE_SPREAD", "MEDIUM", "20000"),
    _o1_print(O1_PUT, 40, "AT_OR_ABOVE_ASK", "HIGH", "25000"),        # the review's 1% coverage case
    *(_o1_print(O1_PUT, 20, "INSIDE_SPREAD", "HIGH", "24750", n) for n in range(100)),
    _o1_print(O1_THIN, 3, "AT_OR_ABOVE_ASK", "LOW", "90000"),
    _o1_print(O1_THIN, 2, "QUOTE_STALE", "NONE", "1000"),
)
O1_EVENTS = (("call", O1_CALL, "CALL", 2), ("put", O1_PUT, "PUT", 1), ("thin", O1_THIN, "CALL", 1),
             ("none", "O:AAPL261127P00200000", "PUT", 1))


def o1_outputs() -> dict:
    """The aggressor RECORD documents (STRICT and CONTRADICTION_ONLY) for fixed prints and events, through the
    executor's gate run (O1GateRun.apply with the tally the loader attaches)."""
    book = O1AggressorPrints(O1_PRINTS)
    result = {}
    for policy in (AGGRESSOR_SIDE_POLICY, AGGRESSOR_CONTRADICTION_POLICY):
        run = O1GateRun(O1GateMode.OFF, O1GateMode.RECORD, None, policy)
        for name, ticker, kind, minutes in O1_EVENTS:
            at = CUTOFF - timedelta(minutes=minutes)
            source = SimpleNamespace(underlyer="AAPL", contract_ticker=ticker, contract_type=kind,
                                     expiration_date=date(2026, 11, 27), volume_session=SESSION, open_interest=1000,
                                     day_volume=5000, market_time=at)
            invocation = SimpleNamespace(event_id=uuid5(NAMESPACE_URL, f"rv-a-o1:{name}"), source=source, package=None,
                                         aggressor=book.tally(ticker, at, policy))
            finding = SimpleNamespace(disposition="DETECTED", decision_at=at + timedelta(seconds=20),
                                      volume_oi_ratio=Decimal(5))
            run.apply(invocation, finding, None)
        window, events = o1_aggressor_documents(mode=O1GateMode.RECORD, cutoff=CUTOFF, entries=run.entries,
                                                policy=policy, selection_enabled=True)
        result[policy.version] = {"window": window, "events": events}
    return result


# --- comparison -------------------------------------------------------------------------------------------------------------

def strip_new(outputs_os: dict, outputs_o1: dict) -> dict:
    """The outputs without the keys RV-A adds (the HEAD shape)."""
    os_out = json.loads(json.dumps(outputs_os, default=str))
    for key, value in os_out.items():
        if key.endswith(":lines"):
            for line in value:
                for name in NEW_LINE_KEYS:
                    line.pop(name, None)
                for name in NEW_FLOW20_KEYS:
                    (line.get("flow20") or {}).pop(name, None)
        elif key.endswith(":window"):
            for name in NEW_WINDOW_KEYS:
                value.pop(name, None)
        else:
            for name in NEW_FLOW20_KEYS:
                (value["outcome"].get("flow20") or {}).pop(name, None)
    o1_out = json.loads(json.dumps(outputs_o1, default=str))
    for value in o1_out.values():
        for name in NEW_O1_WINDOW_KEYS:
            value["window"].pop(name, None)
        for event in value["events"]:
            for name in NEW_O1_EVENT_KEYS:
                event.pop(name, None)
    return {"os": os_out, "o1": o1_out}


def canonical(document) -> str:
    return json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))


def digest(document) -> str:
    return hashlib.sha256(canonical(document).encode("utf-8")).hexdigest()


if __name__ == "__main__":
    stripped = strip_new(os_outputs(), o1_outputs())
    print(canonical(stripped))
    print("SHA256", digest(stripped))
