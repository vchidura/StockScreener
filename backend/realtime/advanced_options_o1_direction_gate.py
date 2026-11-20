"""G106 design 13.7 item 2 (Nov 20 2026): the O1 direction gate, `REALTIME_V3_O1_DIRECTION_GATE` on the Options window.

Evidence (G106_TARGET_DESIGN.md 13.7; live session EOD Nov 19): O1 takes its direction from the contract type that shows
participation. Nov 19: 38 alerts, all bullish calls or call verticals, on a day all 11 names fell ~3%; close outcome
-33.5%; the stock thesis (QR6 O1_STOCK_CONFIRMED) agreed with 0 of the 38. Nov 18: 16 bullish alerts, -18.2%. Published
research (design section 14) supports signed name-level flow as a direction, not one contract's volume / OI.

Rule (policy `o1_direction_gate_v1`): a SELECTED O1 event stays a tradable alert only when its direction is confirmed by
a thesis independent of the contract type. v1's confirming source is the stock thesis (QR6 `O1_STOCK_CONFIRMED`:
trend / VWAP / momentum on the 5m bars, the identity policy and its seeds, unchanged): KEEP when that identity is
BULLISH / BEARISH and its direction equals the package's direction (call +1, put -1). Otherwise the event becomes an
OBSERVATION without a package:
- `O1DG_STOCK_CONFLICT`: the stock thesis opposes the option direction (QR6 CONFLICT);
- `O1DG_STOCK_UNKNOWN`: no stock thesis (neutral, unavailable, not loaded; QR6 UNKNOWN);
- `O1DG_CONFIRMED_AGAINST_PACKAGE`: the stock confirms the flow's reading, which is the opposite of the bought contract
  (sold calls in a falling stock: the thesis is bearish, the package is a call).
The per-contract aggressor verdict (QR6 `O1_FLOW_DIRECTIONAL`) never confirms on its own (13.7 asks for a name-level
verdict; Nov 19 flow-BULLISH alerts did worst, -66%, n 5); it only sets the option direction QR6 compares with. A
name-level flow source (study S1) joins in a later policy version, with its own hash.

On the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today's O1, byte for byte: no read, no line, no identity change |
| RECORD | O1 unchanged. The QR6 stock inputs are attached when `REALTIME_V3_O1_IDENTITY` has not already loaded them (the
           same guarded read). One `O1_DIRECTION_GATE_RECORD` line per window: every SELECTED event's decision, the window
           alerts that would become observations, and the event an alert would come from instead |
| ON | the same line; unconfirmed SELECTED events become OBSERVATION without a package (the payload is unchanged); the
       policy hash and the decision inputs (stock bars, aggressor tallies) join the O1 input identity |
ON condition (13.7, seed): >= 5 sessions including up days, n >= 30 confirmed alerts, CONFIRMED beats all-O1 at the horizon
on both up and down days. Fail closed under ON: a stock read that failed gives no thesis (UNKNOWN: observation); any error
in the gate makes every SELECTED event an observation. RECORD never changes an evaluation. Any value but OFF, RECORD or ON
stops the window service at start (`scripts/run_advanced_options_v3_production.py`).
"""
from __future__ import annotations

import json
import os
import sys
from collections import Counter
from dataclasses import replace
from datetime import datetime
from enum import Enum
from typing import Mapping, Sequence

from .advanced_options_o1_gates import o1_aggressor_side_policy, type_direction
from .advanced_options_o1_identity import (
    BEARISH,
    BULLISH,
    CONFLICT,
    O1_IDENTITY_POLICY_SHA256,
    UNKNOWN,
    _theses,
    flow_identity,
    load_o1_identity_inputs_guarded,
    stock_identity,
)
from .contracts import canonical_sha256

O1_DIRECTION_GATE_SETTING = "REALTIME_V3_O1_DIRECTION_GATE"
O1_DIRECTION_GATE_RECORD_EVENT = "O1_DIRECTION_GATE_RECORD"
O1_DIRECTION_GATE_RECORD_FAILED_EVENT = "O1_DIRECTION_GATE_RECORD_FAILED"
RECORD_CONTRACT = "o1-direction-gate-record-v1"
LINE_BYTE_LIMIT = 15000
_LISTED = 20

KEEP, OBSERVE = "KEEP", "OBSERVE"
O1DG_STOCK_CONFLICT = "O1DG_STOCK_CONFLICT"
O1DG_STOCK_UNKNOWN = "O1DG_STOCK_UNKNOWN"
O1DG_CONFIRMED_AGAINST_PACKAGE = "O1DG_CONFIRMED_AGAINST_PACKAGE"
O1DG_GATE_FAILED = "O1DG_GATE_FAILED"

O1_DIRECTION_GATE_POLICY_DOCUMENT = {
    "version": "o1_direction_gate_v1",
    "design": "G106_TARGET_DESIGN_13_7_ITEM_2",
    "scope": "SELECTED_O1_EVENTS_AFTER_THE_FLOOR_THE_GATES_AND_THE_EPISODE_RULE_BEFORE_F0DTE",
    "confirming_sources": ["O1_STOCK_CONFIRMED"],
    "identity_policy_sha256": O1_IDENTITY_POLICY_SHA256,
    "keep": "CONFIRMING_SOURCE_BULLISH_OR_BEARISH_AND_ITS_DIRECTION_EQUALS_THE_PACKAGE_DIRECTION_CALL_PLUS_PUT_MINUS",
    "otherwise": "OBSERVATION_WITHOUT_PACKAGE_PAYLOAD_UNCHANGED",
    "per_contract_flow": "SETS_THE_OPTION_DIRECTION_QR6_COMPARES_WITH_NEVER_CONFIRMS_ALONE",
    "on_failure": "ON_FAIL_CLOSED_OBSERVATION_RECORD_UNCHANGED",
    "on_condition_seed": "GE_5_SESSIONS_WITH_UP_DAYS_GE_30_CONFIRMED_ALERTS_CONFIRMED_BEATS_ALL_O1_UP_AND_DOWN_DAYS",
    "execution_permission": False,
}
O1_DIRECTION_GATE_POLICY_SHA256 = canonical_sha256(O1_DIRECTION_GATE_POLICY_DOCUMENT)


class O1DirectionGateMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def o1_direction_gate_mode(environ: Mapping[str, str] | None = None) -> O1DirectionGateMode:
    """`REALTIME_V3_O1_DIRECTION_GATE`; unset or blank is OFF. Anything but OFF, RECORD or ON (any case) raises."""
    raw = (os.environ if environ is None else environ).get(O1_DIRECTION_GATE_SETTING)
    value = (raw or "").strip().upper() or O1DirectionGateMode.OFF.value
    try:
        return O1DirectionGateMode(value)
    except ValueError:
        raise ValueError(f"{O1_DIRECTION_GATE_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


# --- the loader's hooks ---------------------------------------------------------------------------------------------------

def attach_o1_direction_gate_inputs(cursor, plan, lane):
    """OFF: the lane as it is (no read). RECORD / ON: the QR6 stock inputs, read here only when the identity switch did
    not already attach them (the same guarded read). An invalid value raises (the window fails loudly; the service
    refuses to start with one); a failed read is the inputs' own `inputs_reason` (UNKNOWN for every event)."""
    if o1_direction_gate_mode() is O1DirectionGateMode.OFF or lane.blocked_reason_codes:
        return lane
    if getattr(lane, "o1_identity", None) is not None:
        return lane
    return replace(lane, o1_identity=load_o1_identity_inputs_guarded(cursor, plan, lane.invocations))


def _inputs_identity(lane) -> tuple:
    """What the ON decision reads: the stock bars per name (or the read's reason) and each event's aggressor tally."""
    inputs = getattr(lane, "o1_identity", None)
    if inputs is None:
        stock = ("NOT_LOADED",)
    elif inputs.inputs_reason is not None:
        stock = ("UNAVAILABLE", inputs.inputs_reason)
    else:
        stock = (
            inputs.session_date.isoformat(), inputs.cutoff.isoformat(), tuple(inputs.underlyings),
            tuple(inputs.not_read),
            tuple((name, tuple((bar.session_date.isoformat(), bar.bar_end.isoformat(), str(bar.open), str(bar.high),
                                str(bar.low), str(bar.close), str(bar.volume), None if bar.vwap is None else str(bar.vwap))
                               for bar in bars))
                  for name, bars in sorted(inputs.bars.items())),
        )
    flows = []
    for invocation in lane.invocations:
        tally = getattr(invocation, "aggressor", None)
        recent = getattr(tally, "recent", None)
        flows.append((
            str(invocation.event_id),
            None if tally is None else canonical_sha256(tally.identity()),
            None if recent is None else (recent.start.isoformat(), canonical_sha256(recent.tally.identity())),
        ))
    return stock, tuple(flows)


def o1_direction_gate_identity(lane, identity):
    """ON only: the gate policy hash and its inputs join the O1 input identity (they decide selection). OFF / RECORD:
    `identity` itself."""
    if o1_direction_gate_mode() is not O1DirectionGateMode.ON:
        return identity
    return (*identity, ("O1_DIRECTION_GATE", O1_DIRECTION_GATE_POLICY_SHA256, _inputs_identity(lane)))


# --- the rule (pure) ------------------------------------------------------------------------------------------------------

def direction_decision(stock: Mapping[str, object], package_direction: int) -> tuple[str, tuple[str, ...]]:
    """KEEP / OBSERVE for one SELECTED event from its QR6 `O1_STOCK_CONFIRMED` block and its package direction."""
    state = stock["state"]
    if state in (BULLISH, BEARISH):
        if stock["direction"] == package_direction:
            return KEEP, ()
        return OBSERVE, (O1DG_CONFIRMED_AGAINST_PACKAGE,)
    if state == CONFLICT:
        return OBSERVE, (O1DG_STOCK_CONFLICT, *stock["reasons"])
    return OBSERVE, (O1DG_STOCK_UNKNOWN, *stock["reasons"])


def _variant(package) -> str:
    if package is not None and len(package.legs) == 2:
        return f"O1_DEBIT_VERTICAL:{package.legs[1].contract_ticker}"
    return ""


def judge(evaluations: Sequence, lane, cutoff: datetime) -> tuple[dict[str, tuple[str, tuple[str, ...]]], dict]:
    """(decision per SELECTED O1 event id, the record document). Pure apart from the process's AL7 policy (read only
    when an event carries a tally)."""
    by_event = {str(invocation.event_id): invocation for invocation in lane.invocations}
    selected = [e for e in evaluations
                if e.selection_status == "SELECTED" and e.package is not None and str(e.event_id) in by_event]
    inputs = getattr(lane, "o1_identity", None)
    theses, status = _theses(inputs, (by_event[str(e.event_id)].source.underlyer.upper() for e in selected))
    policy = None
    decisions: dict[str, tuple[str, tuple[str, ...]]] = {}
    events = []
    for evaluation in sorted(selected, key=lambda item: (item.observed_at, str(item.event_id))):
        source = by_event[str(evaluation.event_id)].source
        tally = getattr(by_event[str(evaluation.event_id)], "aggressor", None)
        if tally is not None and policy is None:
            policy = o1_aggressor_side_policy()
        flow = flow_identity(tally, source.contract_type, policy)
        thesis = theses[source.underlyer.upper()]
        stock = stock_identity(thesis, flow, source.contract_type)
        package_direction = type_direction(source.contract_type)
        decision = direction_decision(stock, package_direction)
        decisions[str(evaluation.event_id)] = decision
        events.append({
            "event_id": str(evaluation.event_id), "underlyer": source.underlyer.upper(),
            "contract": source.contract_ticker, "type": source.contract_type, "variant": _variant(evaluation.package),
            "observed_at": evaluation.observed_at.isoformat(), "package_direction": package_direction,
            "decision": decision[0], "reasons": list(decision[1]), "stock_state": stock["state"],
            "thesis": stock["thesis"], "thesis_kind": stock["thesis_kind"], "basis": stock["basis"],
            "flow_state": flow["state"],
        })
    alerts: dict[tuple[str, str], dict] = {}
    kept: dict[tuple[str, str], dict] = {}
    for event in events:
        key = (event["contract"], event["variant"])
        alerts.setdefault(key, event)
        if event["decision"] == KEEP:
            kept.setdefault(key, event)
    alert_rows = []
    for key in sorted(alerts):
        first = alerts[key]
        if first["decision"] == KEEP:
            continue
        instead = kept.get(key)
        alert_rows.append({
            "contract": key[0], "variant": key[1] or None, "underlyer": first["underlyer"],
            "alert_event_id": first["event_id"], "alert_at": first["observed_at"], "stock_state": first["stock_state"],
            "reasons": first["reasons"],
            "instead_event_id": None if instead is None else instead["event_id"],
            "delay_seconds": None if instead is None else round(
                (datetime.fromisoformat(instead["observed_at"]) - datetime.fromisoformat(first["observed_at"]))
                .total_seconds(), 3),
        })
    observe = [e for e in events if e["decision"] == OBSERVE]
    document = {
        "contract": RECORD_CONTRACT, "status": status, "cutoff": cutoff.isoformat(),
        "policy": O1_DIRECTION_GATE_POLICY_DOCUMENT["version"], "policy_sha256": O1_DIRECTION_GATE_POLICY_SHA256,
        "identity_policy_sha256": O1_IDENTITY_POLICY_SHA256,
        "aggressor_policy_sha256": None if policy is None else policy.sha256,
        "stock_read_ms": None if inputs is None else inputs.read_ms,
        "counts": {
            "selected": len(events),
            "kept": len(events) - len(observe),
            "unconfirmed": len(observe),
            "by_stock_state": {state: sum(1 for e in events if e["stock_state"] == state)
                               for state in (BULLISH, BEARISH, CONFLICT, UNKNOWN)},
            "by_type": {kind: {"selected": sum(1 for e in events if e["type"] == kind),
                               "kept": sum(1 for e in events if e["type"] == kind and e["decision"] == KEEP)}
                        for kind in ("CALL", "PUT")},
            "reasons": dict(sorted(Counter(e["reasons"][0] for e in observe).items())),
            "alerts": len(alerts),
            "alerts_unconfirmed": len(alert_rows),
            "alerts_dropped": sum(1 for row in alert_rows if row["instead_event_id"] is None),
            "alerts_from_later_event": sum(1 for row in alert_rows if row["instead_event_id"] is not None),
        },
        "stock": {name: thesis.document() for name, thesis in sorted(theses.items())},
        "alerts": alert_rows[:_LISTED],
        "events": sorted(events, key=lambda e: (e["decision"] == KEEP, e["observed_at"], e["event_id"]))[:_LISTED],
        "lists_truncated": len(alert_rows) > _LISTED or len(events) > _LISTED,
    }
    return decisions, _fit(document)


def _fit(document: dict) -> dict:
    for key in ("events", "stock", "alerts"):
        while document[key] and len(json.dumps(document, sort_keys=True, default=str)) > LINE_BYTE_LIMIT:
            if isinstance(document[key], dict):
                document[key] = dict(list(document[key].items())[:-1])
            else:
                document[key] = document[key][:-1]
            document["lists_truncated"] = True
    return document


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stderr, flush=True)


class O1DirectionGateRun:
    """One window's gate. `apply` returns the evaluations to use (RECORD: unchanged) and logs the line. Never raises."""

    def __init__(self, mode: O1DirectionGateMode, lane):
        self.mode, self.lane = mode, lane

    @classmethod
    def for_window(cls, lane) -> "O1DirectionGateRun | None":
        """None when OFF. An invalid value raises (the window fails loudly; the service refuses to start with one)."""
        mode = o1_direction_gate_mode()
        return None if mode is O1DirectionGateMode.OFF else cls(mode, lane)

    def apply(self, evaluations: Sequence, cutoff: datetime) -> list:
        evaluations = list(evaluations)
        on = self.mode is O1DirectionGateMode.ON
        try:
            decisions, document = judge(evaluations, self.lane, cutoff)
            document.update(mode=self.mode.value, applied=on)
            _print_line(O1_DIRECTION_GATE_RECORD_EVENT, document)
        except Exception as error:  # noqa: BLE001 - the gate never fails the window
            try:
                _print_line(O1_DIRECTION_GATE_RECORD_FAILED_EVENT, {
                    "contract": RECORD_CONTRACT, "mode": self.mode.value, "status": "RECORD_FAILED",
                    "cutoff": str(cutoff), "policy_sha256": O1_DIRECTION_GATE_POLICY_SHA256,
                    "fail_closed": on, "reason": f"{type(error).__name__}: {error}"[:200]})
            except Exception:  # noqa: BLE001
                pass
            if not on:
                return evaluations
            # ON fails closed: no unconfirmed tradable alert, so every selected event is an observation.
            return [replace(e, selection_status="OBSERVATION", package=None) if e.selection_status == "SELECTED" else e
                    for e in evaluations]
        if not on:
            return evaluations
        demote = {event_id for event_id, (decision, _) in decisions.items() if decision == OBSERVE}
        return [
            replace(e, selection_status="OBSERVATION", package=None)
            if e.selection_status == "SELECTED" and str(e.event_id) in demote else e
            for e in evaluations
        ]


__all__ = [
    "KEEP", "LINE_BYTE_LIMIT", "O1DG_CONFIRMED_AGAINST_PACKAGE", "O1DG_GATE_FAILED", "O1DG_STOCK_CONFLICT",
    "O1DG_STOCK_UNKNOWN", "O1DirectionGateMode", "O1DirectionGateRun", "O1_DIRECTION_GATE_POLICY_DOCUMENT",
    "O1_DIRECTION_GATE_POLICY_SHA256", "O1_DIRECTION_GATE_RECORD_EVENT", "O1_DIRECTION_GATE_RECORD_FAILED_EVENT",
    "O1_DIRECTION_GATE_SETTING", "OBSERVE", "attach_o1_direction_gate_inputs", "direction_decision", "judge",
    "o1_direction_gate_identity", "o1_direction_gate_mode",
]
