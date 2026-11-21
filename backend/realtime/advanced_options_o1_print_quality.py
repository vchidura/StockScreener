"""G106 OP3 (Nov 20 2026): O1 print quality, `REALTIME_V3_O1_PRINT_QUALITY` on the Options window (OFF / RECORD / ON).

Review stockscreener-20 (G106 matrix section 10; ops `evidence/open-review-20261120/RESULTS.md` 3, Nov 19, read-only):
173 of the 646 flow events meeting O1's rule were multi-leg prints (27%; 69% of their premium), and 5 of the 38 O1 alerts
on Nov 19 (1 of 16 on Nov 18) were triggered by one. A multi-leg print reports a net price over its legs, so the option
flow classifier gives it no side (`option_flow/classifier.py`), and the contract type of one leg says little about the
position. The rule OP3 proposes: a multi-leg print cannot be the triggering event of an O1 detection.

On the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today's O1, byte for byte: no read, no line, the O1 query and every hash unchanged |
| RECORD | O1 unchanged. One guarded read per window: the stored `is_multi_leg` (with size, premium and side class) of the
           window's O1 events (`rt.option_flow_events` by cohort, session date, source flow, event time range and event
           id; a savepoint in the loader's read-only transaction; no journal read). One `O1_PRINT_QUALITY_RECORD` line:
           the detected events whose triggering print is multi-leg, the window alerts whose event is one, and the event
           the alert would come from instead (the earliest selected event of the same contract and package variant in
           the window that is not a known multi-leg print; none = the alert would wait for a later window's single-leg
           event, or never come) |
| ON (Nov 21, image r158) | the same guarded read; the rule is applied in the O1 gates (`advanced_options_o1_gates.O1GateRun`):
           an event DETECTED after the liquidity floor and the 0DTE gate whose triggering print is a stored multi-leg print
           becomes NOT_DETECTED with `O1PQ_MULTI_LEG_TRIGGER` (the v3 finding, policy `o1_print_quality_gate_v1` in the gate
           policy hash), before the aggressor side. The window's alert per contract and variant is then its earliest
           SELECTED event that is not a known multi-leg print (the RECORD line's "instead" event, or none in the window).
           The flags join the O1 input identity (`o1_print_quality_identity`); the O1 query and its hashed row tuple are
           untouched. One `O1_PRINT_QUALITY_RECORD` line per window from the gates (`o1-print-quality-gate-v1`, applied
           true): what the gate dropped and the event each alert would come from instead |
Evidence for ON (ops `evidence/eod-detectors-20261120/EOD_DETECTORS.md` 1, 70 RECORD windows): 29 multi-leg-triggered
alert hits, 9 would drop (all bullish calls, every one lost on the long leg by the close), 20 would come from a later event.
Any value but OFF, RECORD or ON (any case) stops the window service at start (`scripts/run_advanced_options_v3_production.py`).

Not in scope: multi-leg volume stays in the volume / OI ratio (the frozen flow policy and its hash are unchanged).
An event whose flag could not be read counts as not multi-leg (no evidence of one) and is listed as missing; under ON that
keeps today's detection (fail open; the finding says NOT_READ). A failed read never fails the window (the line says
INPUTS_UNAVAILABLE); recording never raises (any error: one `O1_PRINT_QUALITY_RECORD_FAILED` line).
"""
from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass, field, replace
from datetime import datetime
from decimal import Decimal
from enum import Enum
from time import monotonic
from typing import Iterable, Mapping, Sequence

from .contracts import canonical_sha256

O1_PRINT_QUALITY_SETTING = "REALTIME_V3_O1_PRINT_QUALITY"
O1_PRINT_QUALITY_RECORD_EVENT = "O1_PRINT_QUALITY_RECORD"
O1_PRINT_QUALITY_RECORD_FAILED_EVENT = "O1_PRINT_QUALITY_RECORD_FAILED"
O1PQ_MULTI_LEG_TRIGGER = "O1PQ_MULTI_LEG_TRIGGER"
RECORD_CONTRACT = "o1-print-quality-record-v1"
GATE_RECORD_CONTRACT = "o1-print-quality-gate-v1"
MULTI_LEG, SINGLE_LEG, NOT_READ = "MULTI_LEG", "SINGLE_LEG", "NOT_READ"
SAVEPOINT_NAME = "o1_print_quality_inputs"
LINE_BYTE_LIMIT = 15000  # docker splits a log line over 16 KiB: lists are capped, counts are always complete
_EVENTS_LISTED = 20
_ALERTS_LISTED = 20
_DETECTED = ("SELECTED", "OBSERVATION")

O1_PRINT_QUALITY_POLICY_DOCUMENT = {
    "version": "o1_print_quality_record_v1",
    "applied": False,
    "rule": "A_MULTI_LEG_PRINT_CANNOT_BE_THE_TRIGGERING_EVENT_OF_AN_O1_DETECTION",
    "flag": "RT_OPTION_FLOW_EVENTS_IS_MULTI_LEG_OF_THE_TRIGGERING_EVENT_UNREAD_IS_NOT_MULTI_LEG",
    "scope": "O1_EVALUATIONS_AFTER_THE_FLOOR_THE_GATES_AND_THE_EPISODE_RULE_BEFORE_F0DTE",
    "alert": "EARLIEST_SELECTED_EVENT_PER_CONTRACT_AND_PACKAGE_VARIANT_IN_THE_WINDOW",
    "instead": "EARLIEST_SELECTED_EVENT_OF_THE_SAME_CONTRACT_AND_VARIANT_IN_THE_WINDOW_NOT_A_KNOWN_MULTI_LEG_PRINT",
    "unchanged": "MULTI_LEG_VOLUME_STAYS_IN_THE_VOLUME_OI_RATIO",
}
O1_PRINT_QUALITY_POLICY_SHA256 = canonical_sha256(O1_PRINT_QUALITY_POLICY_DOCUMENT)


class O1PrintQualityMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def o1_print_quality_mode(environ: Mapping[str, str] | None = None) -> O1PrintQualityMode:
    """`REALTIME_V3_O1_PRINT_QUALITY`; unset or blank is OFF. Anything but OFF, RECORD or ON (any case) raises."""
    raw = (os.environ if environ is None else environ).get(O1_PRINT_QUALITY_SETTING)
    value = (raw or "").strip().upper() or O1PrintQualityMode.OFF.value
    try:
        return O1PrintQualityMode(value)
    except ValueError:
        raise ValueError(f"{O1_PRINT_QUALITY_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


# --- the read (RECORD) ----------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class O1PrintFlag:
    """What the stored flow event says about its print."""

    multi_leg: bool
    size: int | None = None
    premium: Decimal | None = None
    side_class: str | None = None


@dataclass(frozen=True, slots=True)
class O1PrintQualityInputs:
    """The flags of the window's O1 events (event id text -> flag); `inputs_reason` when the read failed."""

    flags: Mapping[str, O1PrintFlag] = field(default_factory=dict)
    requested: int = 0
    inputs_reason: str | None = None
    read_ms: float | None = None


_FLAGS_SQL = (
    "SELECT event.event_id::text AS event_id,event.is_multi_leg,event.size,event.premium,event.side_class "
    "FROM rt.option_flow_events AS event "
    "WHERE event.cohort_id=%s AND event.session_date=%s AND event.source_flow_id=%s "
    "AND event.event_time>=%s AND event.event_time<=%s "
    "AND event.trade_treatment='INCLUDED' "
    "AND event.event_id=ANY(%s::uuid[])"
)


def load_o1_print_flags_guarded(cursor, plan, invocations: Iterable) -> O1PrintQualityInputs:
    """RECORD: one guarded read (a savepoint in the loader's read-only transaction) of the window's O1 events' flags.
    No event: no SQL. A failed read returns `inputs_reason` and rolls back to the savepoint. Never raises."""
    events = [(str(invocation.event_id), invocation.source.market_time) for invocation in invocations]
    if not events:
        return O1PrintQualityInputs()
    ids = sorted({event_id for event_id, _ in events})
    times = [at for _, at in events]
    started = monotonic()
    try:
        cursor.execute(f"SAVEPOINT {SAVEPOINT_NAME}")
    except Exception as error:  # noqa: BLE001
        return O1PrintQualityInputs(requested=len(ids), inputs_reason=type(error).__name__)
    try:
        cursor.execute(_FLAGS_SQL, (
            str(plan.control_plane.cohort_id),
            plan.control_plane.session_date,
            str(plan.source_flow.source_flow_id),
            min(times),
            max(times),
            ids,
        ))
        flags: dict[str, O1PrintFlag] = {}
        for row in cursor.fetchall():
            key = str(row["event_id"])
            flag = O1PrintFlag(
                multi_leg=bool(row["is_multi_leg"]),
                size=None if row.get("size") is None else int(row["size"]),
                premium=None if row.get("premium") is None else Decimal(str(row["premium"])),
                side_class=None if row.get("side_class") is None else str(row["side_class"]),
            )
            held = flags.get(key)
            flags[key] = flag if held is None or (flag.multi_leg and not held.multi_leg) else held
    except Exception as error:  # noqa: BLE001
        try:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {SAVEPOINT_NAME}")
        except Exception:  # noqa: BLE001
            pass
        return O1PrintQualityInputs(requested=len(ids), inputs_reason=type(error).__name__,
                                    read_ms=round((monotonic() - started) * 1000, 1))
    cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")
    return O1PrintQualityInputs(flags=flags, requested=len(ids), read_ms=round((monotonic() - started) * 1000, 1))


def attach_o1_print_quality_inputs(cursor, plan, lane):
    """The loader's hook: OFF (or an invalid value: the start check refuses it; the executor's line says why) returns the
    lane as it is and reads nothing; RECORD and ON attach the read (`o1_print_quality`, never compared; in the O1 input
    identity under ON only, `o1_print_quality_identity`). Never raises."""
    try:
        if o1_print_quality_mode() is O1PrintQualityMode.OFF or lane.blocked_reason_codes:
            return lane
        return replace(lane, o1_print_quality=load_o1_print_flags_guarded(cursor, plan, lane.invocations))
    except Exception:  # noqa: BLE001 - the record says the flags were not loaded
        return lane


def print_leg_of(inputs: O1PrintQualityInputs | None, event_id) -> str:
    """MULTI_LEG / SINGLE_LEG from the stored flag of one event; NOT_READ when the read failed, was not made, or did not
    find the event (no evidence of a multi-leg print: ON keeps the detection)."""
    if inputs is None or inputs.inputs_reason is not None:
        return NOT_READ
    flag = inputs.flags.get(str(event_id))
    if flag is None:
        return NOT_READ
    return MULTI_LEG if flag.multi_leg else SINGLE_LEG


def _inputs_identity(lane) -> tuple:
    """What the ON gate reads: each O1 event's print leg (or why none was read)."""
    inputs = getattr(lane, "o1_print_quality", None)
    if inputs is None:
        return ("NOT_LOADED",)
    if inputs.inputs_reason is not None:
        return ("UNAVAILABLE", inputs.inputs_reason)
    return tuple(sorted((str(invocation.event_id), print_leg_of(inputs, invocation.event_id))
                        for invocation in lane.invocations))


def o1_print_quality_identity(lane, identity):
    """ON only: the gate policy hash and each event's print leg join the O1 input identity (they decide detection). OFF /
    RECORD: `identity` itself (an invalid value raises: the window fails loudly; the service refuses to start)."""
    if o1_print_quality_mode() is not O1PrintQualityMode.ON:
        return identity
    from .advanced_options_o1_gates import PRINT_QUALITY_GATE_POLICY

    return (*identity, ("O1_PRINT_QUALITY", PRINT_QUALITY_GATE_POLICY.sha256, _inputs_identity(lane)))


# --- the record (pure) ----------------------------------------------------------------------------------------------------

def _variant(package) -> str:
    if package is not None and len(package.legs) == 2:
        return f"O1_DEBIT_VERTICAL:{package.legs[1].contract_ticker}"
    return ""


def _money(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def o1_print_quality_document(*, cutoff: datetime, evaluations: Sequence, invocations: Sequence,
                              inputs: O1PrintQualityInputs | None) -> dict:
    """The one O1_PRINT_QUALITY_RECORD document of a window (pure)."""
    by_event = {str(invocation.event_id): invocation for invocation in invocations}
    flags = {} if inputs is None else dict(inputs.flags)
    if inputs is None:
        status = "INPUTS_NOT_LOADED"
    elif inputs.inputs_reason is not None:
        status = f"INPUTS_UNAVAILABLE:{inputs.inputs_reason}"
    else:
        status = "OK"

    def multi_leg(event_id) -> bool:
        flag = flags.get(str(event_id))
        return flag is not None and flag.multi_leg

    def source(event_id):
        invocation = by_event.get(str(event_id))
        return None if invocation is None else invocation.source

    detected = [row for row in evaluations if row.selection_status in _DETECTED]
    detected_multi = [row for row in detected if multi_leg(row.event_id)]
    events_multi = sum(1 for invocation in invocations if multi_leg(invocation.event_id))
    missing = [row for row in detected if str(row.event_id) not in flags]
    selected = sorted((row for row in evaluations if row.selection_status == "SELECTED"),
                      key=lambda row: (row.observed_at, str(row.event_id)))
    alerts: dict[tuple[str, str], object] = {}
    instead: dict[tuple[str, str], object] = {}
    for row in selected:
        held = source(row.event_id)
        key = (str(held.contract_ticker) if held is not None else "?", _variant(row.package))
        alerts.setdefault(key, row)
        if not multi_leg(row.event_id):
            instead.setdefault(key, row)
    alert_rows = []
    for key in sorted(alerts):
        first = alerts[key]
        if not multi_leg(first.event_id):
            continue
        replacement = instead.get(key)
        alert_rows.append({
            "contract": key[0], "variant": key[1] or None, "underlyer": first.underlyer,
            "alert_event_id": str(first.event_id), "alert_at": first.observed_at.isoformat(),
            "instead_event_id": None if replacement is None else str(replacement.event_id),
            "instead_at": None if replacement is None else replacement.observed_at.isoformat(),
            "delay_seconds": None if replacement is None else round(
                (replacement.observed_at - first.observed_at).total_seconds(), 3),
        })
    event_rows = []
    for row in sorted(detected_multi, key=lambda item: (item.observed_at, str(item.event_id))):
        held, flag = source(row.event_id), flags[str(row.event_id)]
        event_rows.append({
            "event_id": str(row.event_id), "underlyer": row.underlyer,
            "contract": None if held is None else str(held.contract_ticker),
            "contract_type": None if held is None else str(held.contract_type),
            "dte": None if held is None else (held.expiration_date - held.volume_session).days,
            "selection": row.selection_status, "observed_at": row.observed_at.isoformat(),
            "size": flag.size, "premium": _money(flag.premium), "side_class": flag.side_class,
        })
    document = {
        "contract": RECORD_CONTRACT, "mode": O1PrintQualityMode.RECORD.value, "status": status,
        "cutoff": cutoff.isoformat(), "policy": O1_PRINT_QUALITY_POLICY_DOCUMENT["version"],
        "policy_sha256": O1_PRINT_QUALITY_POLICY_SHA256, "applied": False,
        "read": None if inputs is None else {"requested": inputs.requested, "found": len(flags),
                                             "read_ms": inputs.read_ms, "reason": inputs.inputs_reason},
        "counts": {
            "events": len(invocations),
            "events_multi_leg": events_multi,
            "detected": len(detected),
            "detected_multi_leg": len(detected_multi),
            "selected_multi_leg": sum(1 for row in detected_multi if row.selection_status == "SELECTED"),
            "observation_multi_leg": sum(1 for row in detected_multi if row.selection_status == "OBSERVATION"),
            "detected_flag_missing": len(missing),
            "alerts": len(alerts),
            "alerts_multi_leg_trigger": len(alert_rows),
            "alerts_dropped": sum(1 for row in alert_rows if row["instead_event_id"] is None),
            "alerts_from_later_event": sum(1 for row in alert_rows if row["instead_event_id"] is not None),
        },
        "alerts": alert_rows[:_ALERTS_LISTED],
        "events": event_rows[:_EVENTS_LISTED],
        "missing_event_ids": [str(row.event_id) for row in missing][:_EVENTS_LISTED],
        "lists_truncated": len(alert_rows) > _ALERTS_LISTED or len(event_rows) > _EVENTS_LISTED
        or len(missing) > _EVENTS_LISTED,
    }
    return _fit(document)


def o1_print_quality_gate_document(*, cutoff: datetime, entries: Sequence, inputs: O1PrintQualityInputs | None,
                                   policy_sha256: str, selection_enabled: bool = True) -> dict:
    """ON: the one O1_PRINT_QUALITY_RECORD document of a window, from the O1 gates' entries (`O1GateEntry`: the event's
    disposition entering the gate, its print leg, its package). `dropped` = the events DETECTED after the floor and the
    0DTE gate whose triggering print is multi-leg (now NOT_DETECTED); the alerts compare the window's earliest selectable
    event per contract and variant without and with the gate (later rules, e.g. the aggressor side ON, not applied)."""
    if inputs is None:
        status = "INPUTS_NOT_LOADED"
    elif inputs.inputs_reason is not None:
        status = f"INPUTS_UNAVAILABLE:{inputs.inputs_reason}"
    else:
        status = "OK"
    judged = [entry for entry in entries if entry.after_zero_dte == "DETECTED"]
    dropped = [entry for entry in judged if entry.print_leg == MULTI_LEG]
    not_read = [entry for entry in judged if entry.print_leg == NOT_READ]
    selectable = sorted((entry for entry in judged if selection_enabled and entry.has_package),
                        key=lambda item: (item.observed_at, str(item.event_id)))
    without: dict[tuple[str, str], object] = {}
    with_gate: dict[tuple[str, str], object] = {}
    for entry in selectable:
        key = (entry.contract_ticker, entry.variant)
        without.setdefault(key, entry)
        if entry.print_leg != MULTI_LEG:
            with_gate.setdefault(key, entry)
    alert_rows = []
    for key in sorted(without):
        first = without[key]
        if first.print_leg != MULTI_LEG:
            continue
        replacement = with_gate.get(key)
        alert_rows.append({
            "contract": key[0], "variant": key[1] or None, "underlyer": first.underlyer,
            "alert_event_id": str(first.event_id), "alert_at": first.observed_at.isoformat(),
            "instead_event_id": None if replacement is None else str(replacement.event_id),
            "instead_at": None if replacement is None else replacement.observed_at.isoformat(),
            "delay_seconds": None if replacement is None else round(
                (replacement.observed_at - first.observed_at).total_seconds(), 3),
        })
    event_rows = [{
        "event_id": str(entry.event_id), "underlyer": entry.underlyer, "contract": entry.contract_ticker,
        "contract_type": entry.contract_type, "dte": entry.dte, "variant": entry.variant or None,
        "observed_at": entry.observed_at.isoformat(), "has_package": entry.has_package,
    } for entry in sorted(dropped, key=lambda item: (item.observed_at, str(item.event_id)))]
    document = {
        "contract": GATE_RECORD_CONTRACT, "mode": O1PrintQualityMode.ON.value, "status": status,
        "cutoff": cutoff.isoformat(), "policy": "o1_print_quality_gate_v1", "policy_sha256": policy_sha256,
        "applied": True,
        "read": None if inputs is None else {"requested": inputs.requested, "found": len(inputs.flags),
                                             "read_ms": inputs.read_ms, "reason": inputs.inputs_reason},
        "counts": {
            "events": len(entries),
            "judged": len(judged),
            "dropped": len(dropped),
            "dropped_with_package": sum(1 for entry in dropped if entry.has_package),
            "not_read": len(not_read),
            "alerts_without_gate": len(without),
            "alerts_with_gate": len(with_gate),
            "alerts_multi_leg_trigger": len(alert_rows),
            "alerts_dropped": sum(1 for row in alert_rows if row["instead_event_id"] is None),
            "alerts_from_later_event": sum(1 for row in alert_rows if row["instead_event_id"] is not None),
        },
        "alerts": alert_rows[:_ALERTS_LISTED],
        "events": event_rows[:_EVENTS_LISTED],
        "missing_event_ids": [str(entry.event_id) for entry in not_read][:_EVENTS_LISTED],
        "lists_truncated": len(alert_rows) > _ALERTS_LISTED or len(event_rows) > _EVENTS_LISTED
        or len(not_read) > _EVENTS_LISTED,
    }
    return _fit(document)


def _fit(document: dict) -> dict:
    """Keep the line under the docker limit: the events list goes first, then the missing ids, then the alerts."""
    for key in ("events", "missing_event_ids", "alerts"):
        while document[key] and len(json.dumps(document, sort_keys=True, default=str)) > LINE_BYTE_LIMIT:
            document[key] = document[key][:-1]
            document["lists_truncated"] = True
    return document


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stderr, flush=True)


def log_o1_print_quality_gate(document: Mapping[str, object] | None = None, *, failure: str | None = None,
                              cutoff=None) -> None:
    """ON: the gates' line (or one O1_PRINT_QUALITY_RECORD_FAILED line). Never raises."""
    try:
        if document is not None:
            _print_line(O1_PRINT_QUALITY_RECORD_EVENT, document)
        else:
            _print_line(O1_PRINT_QUALITY_RECORD_FAILED_EVENT, {
                "contract": GATE_RECORD_CONTRACT, "mode": O1PrintQualityMode.ON.value, "status": "RECORD_FAILED",
                "cutoff": str(cutoff), "reason": str(failure)[:200]})
    except Exception:  # noqa: BLE001
        pass


def record_o1_print_quality(cutoff: datetime, evaluations: Sequence, lane) -> None:
    """The O1 executor's hook, after every gate and the episode rule: OFF = nothing (no work, no line); RECORD = one
    O1_PRINT_QUALITY_RECORD line; ON = nothing here (the gates log the applied line, `O1GateRun.log`). Changes nothing;
    never raises (any error: one O1_PRINT_QUALITY_RECORD_FAILED line)."""
    try:
        if o1_print_quality_mode() in (O1PrintQualityMode.OFF, O1PrintQualityMode.ON):
            return
        document = o1_print_quality_document(cutoff=cutoff, evaluations=list(evaluations),
                                             invocations=tuple(lane.invocations),
                                             inputs=getattr(lane, "o1_print_quality", None))
        _print_line(O1_PRINT_QUALITY_RECORD_EVENT, document)
    except Exception as error:  # noqa: BLE001 - the record never fails the window
        try:
            _print_line(O1_PRINT_QUALITY_RECORD_FAILED_EVENT, {
                "contract": RECORD_CONTRACT, "status": "RECORD_FAILED", "cutoff": str(cutoff),
                "policy_sha256": O1_PRINT_QUALITY_POLICY_SHA256, "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass


__all__ = [
    "GATE_RECORD_CONTRACT", "MULTI_LEG", "NOT_READ", "SINGLE_LEG", "log_o1_print_quality_gate",
    "o1_print_quality_gate_document", "o1_print_quality_identity", "print_leg_of",
    "LINE_BYTE_LIMIT", "O1PQ_MULTI_LEG_TRIGGER", "O1PrintFlag", "O1PrintQualityInputs", "O1PrintQualityMode",
    "O1_PRINT_QUALITY_POLICY_DOCUMENT", "O1_PRINT_QUALITY_POLICY_SHA256", "O1_PRINT_QUALITY_RECORD_EVENT",
    "O1_PRINT_QUALITY_RECORD_FAILED_EVENT", "O1_PRINT_QUALITY_SETTING", "attach_o1_print_quality_inputs",
    "load_o1_print_flags_guarded", "o1_print_quality_document", "o1_print_quality_mode", "record_o1_print_quality",
]
