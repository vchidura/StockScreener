"""G106 FU1 (Nov 19 2026): per-stage counts (the funnel) of every Options detector lane, RECORD only.

Review G106_DETECTOR_QUALITY_REVIEW_20261118, "How to measure improvement": captured -> data-eligible ->
thesis-qualified -> expression candidates -> quote-enriched -> package-qualified -> published episodes -> priced outcomes,
with what is UNAVAILABLE kept apart from what is REJECTED and from what is legitimately ZERO.

Switch `REALTIME_V3_LANE_FUNNEL` on realtime-v3-options-p8-window:

| OFF    | unset or blank: nothing at all (no object, no read, no line): today's window, byte for byte.            |
| RECORD | one `LANE_FUNNEL_RECORD {json}` line per lane (O1, O3, OS1, OS2, F0DTE) per window, from what the window |
|        | already computed. No database read, no write, no change to any decision, identity or hash.             |

Anything else stops the window service at start (`lane_funnel_mode`, in the start checks of
scripts/run_advanced_options_v3_production.py). Recording never raises: a failure is one
`LANE_FUNNEL_RECORD_FAILED {json}` line with the reason, and the window goes on.

The line (compact JSON, sorted keys, under 15 kB):

    LANE_FUNNEL_RECORD {"contract":"lane-funnel-record-v1","cutoff":"...","lane":"O1","lane_reasons":[],
     "lane_state":"COMPLETE","mode":"RECORD","outcome":{"class":"REJECTED","result":"STOPPED","stage":"ratio_qualified"},
     "policies":{...},"stages":[{"applied":true,"count":12,"stage":"events","unit":"event"},
     {"applied":true,"count":11,"dropped":{"UNAVAILABLE":{"POSITIVE_OPEN_INTEREST_REQUIRED":1}},"stage":"assessed",
     "unit":"event"},{"applied":true,"count":0,"dropped":{"REJECTED":{"PARTICIPATION_BELOW_BASELINE":11}},
     "stage":"ratio_qualified","unit":"event"}, ...],"version":"g106-fu1-lane-funnel-v1"}

Each stage: `count` (None = could not be counted), `unit`, `applied` (False: a RECORD-only or OFF gate, whose count is
what WOULD pass; the next stage counts from the last applied one), `dropped` (applied) or `would_drop` (record-only):
{class: {reason: items}} with class UNAVAILABLE (an input missing or failed), REJECTED (failed a rule) or ZERO (nothing
to evaluate). Every dropped item is counted once, under its first reason, so for two applied stages of one unit
`previous count - count == sum(dropped)`; a stage that breaks it is listed in `unbalanced` (never expected). `zero`
names why a stage that starts the lane is empty. `outcome`: PASSED (the last applied stage has items), STOPPED (the first
applied stage with none, and the dominant class there), UNAVAILABLE (a count is unknown) or BLOCKED (the lane was).

Stages per lane:

O1 (unit event; alerts: unit alert = one contract and package variant, the projection's grouping)
    events           the O1 flow events of watched contracts in the window's 10-minute look-back (zero: none)
    assessed         the detector could judge it (dropped UNAVAILABLE: the detector's own reasons)
    ratio_qualified  volume / prior OI >= 3 (dropped REJECTED: PARTICIPATION_BELOW_BASELINE)
    liquidity_floor  REALTIME_V3_O1_LIQUIDITY_FLOOR (ON: applied; RECORD: would_drop; OFF: pass)
    zero_dte         REALTIME_V3_O1_ZERO_DTE, as above (a gate failure under ON: UNAVAILABLE O1GATE_FAILED)
    aggressor        REALTIME_V3_O1_AGGRESSOR_SIDE, as above (O1AG_SOLD / O1AG_UNCLEAR; inputs missing: UNAVAILABLE)
    packaged         a package (single / debit vertical; detail: the vertical rule's outcomes and rejection reasons)
    selected         REALTIME_V3_O1_PACKAGE_SELECTION (dropped REJECTED when DISABLED)
    alerts           the window's alerts (several events of one contract are one alert)
    published        new session alerts after the episode rule (ZERO: already published this session; REJECTED:
                     O1_EPISODE_FOLDED under REALTIME_V3_O1_EPISODES=ON; None when the session's alerts were not read)
OS1 / OS2, the live path (v1 pairing; unit signal):
    signals          this window's stock signals (needs the v2 record: REALTIME_V3_OS_PARTICIPATION RECORD or ON)
    paired           an O1 event of its name and type in the window (dropped ZERO: OS_NO_O1_EVENT_TO_PAIR)
    confirmed        a pairing CONFIRMED (dropped: the decision's first reason; UNAVAILABLE when no pairing judged)
    packaged         a confirmed pairing with a package (dropped UNAVAILABLE: OS_PACKAGE_UNAVAILABLE)
    alerts           SELECTED pairings (unit evaluation)
  and the v2 path (`shadow` under RECORD; the stages themselves under ON; unit signal):
    signals_live -> with_candidates (ZERO: no watched print of the name and type within 30 min) -> confirmed ->
    packageable (today's pick has a usable mark) -> refill (REALTIME_V3_OS_REFILL: RECORD would_pass, ON applied)
    [ON only: -> packages -> alerts]
O3 (producer at this cutoff, then the lane; unit vertical unless noted)
    watched_contracts (unit contract) -> pairs (unit pair; dropped_unit underlying: O3_SPOT_UNAVAILABLE) -> built ->
    kept (O3_CANDIDATE_BOUND) -> data_eligible (activity source, valuation, marks) -> trend_confirmed (O3_DECISION:*) ->
    structural_passed (= records) -> refill (REALTIME_V3_O3_REFILL: RECORD would_pass, ON applied) -> accepted (the
    lane's invocations: records with every leg marked at the window) -> selected
F0DTE (unit contract; a contract counts at its first failing stage, under that stage's first reason)
    contracts (watched 0DTE) -> in_scope (entry time, universe, window late, flow evidence) -> with_prints ->
    triggered (volume, premium, aggressor) -> expression_ok (quote, mid, spread, spot, delta) -> packageable (marks) ->
    alerts (after the caps) -> delivered (REALTIME_V3_F0DTE=ON; RECORD: applied False)

`priced outcomes` are an end-of-day measure and are not in a window line.
"""
from __future__ import annotations

import json
import os
import sys
import threading
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from enum import Enum

LANE_FUNNEL_SETTING = "REALTIME_V3_LANE_FUNNEL"
LANE_FUNNEL_RECORD_EVENT = "LANE_FUNNEL_RECORD"
LANE_FUNNEL_RECORD_FAILED_EVENT = "LANE_FUNNEL_RECORD_FAILED"
RECORD_CONTRACT = "lane-funnel-record-v1"
FUNNEL_VERSION = "g106-fu1-lane-funnel-v1"
LINE_BYTE_LIMIT = 15_000

UNAVAILABLE = "UNAVAILABLE"
REJECTED = "REJECTED"
ZERO = "ZERO"
DROP_CLASSES = (UNAVAILABLE, REJECTED, ZERO)
_REASONS_PER_CLASS = 12
_OTHER = "_OTHER"
_KEEP_CUTOFFS = 4


class LaneFunnelMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def lane_funnel_mode(environ: Mapping[str, str] | None = None) -> LaneFunnelMode:
    """`REALTIME_V3_LANE_FUNNEL`; unset or blank is OFF. Anything but OFF or RECORD raises (never silently OFF)."""
    raw = (os.environ if environ is None else environ).get(LANE_FUNNEL_SETTING)
    value = (raw or "").strip().upper() or LaneFunnelMode.OFF.value
    try:
        return LaneFunnelMode(value)
    except ValueError:
        raise ValueError(f"{LANE_FUNNEL_SETTING} must be OFF or RECORD, not {raw!r}") from None


def _mode_or_invalid() -> LaneFunnelMode | None:
    """The window's read: None for an invalid value (the service start refuses one; a line then says so)."""
    try:
        return lane_funnel_mode()
    except Exception:  # noqa: BLE001
        return None


def lane_funnel_recording() -> bool:
    """True only under RECORD. Never raises."""
    return _mode_or_invalid() is LaneFunnelMode.RECORD


# --- the line ----------------------------------------------------------------------------------------------------------

def _print(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, separators=(',', ':'), default=str)}",
          file=sys.stderr, flush=True)


def _bounded(reasons: Mapping[str, int], limit: int) -> dict[str, int]:
    ordered = sorted(reasons.items(), key=lambda item: (-item[1], item[0]))
    kept = dict(ordered[:limit])
    rest = sum(count for _reason, count in ordered[limit:])
    if rest:
        kept[_OTHER] = kept.get(_OTHER, 0) + rest
    return kept


def _classes(counter: Mapping[tuple[str, str], int] | None, limit: int = _REASONS_PER_CLASS) -> dict:
    """{(class, reason): n} -> {class: {reason: n}} (only non-empty classes; at most `limit` reasons per class)."""
    out: dict[str, dict[str, int]] = {}
    for (cls, reason), count in (counter or {}).items():
        if count:
            out.setdefault(cls, {})
            out[cls][str(reason)] = out[cls].get(str(reason), 0) + int(count)
    return {cls: _bounded(out[cls], limit) for cls in DROP_CLASSES if cls in out}


def _stage(name: str, unit: str, count: int | None, *, applied: bool = True, dropped=None, would_drop=None,
           zero: str | None = None, detail: Mapping[str, object] | None = None, mode: str | None = None,
           dropped_unit: str | None = None) -> dict:
    doc: dict[str, object] = {"stage": name, "unit": unit, "count": count, "applied": applied}
    if mode is not None:
        doc["mode"] = mode
    dropped_doc = _classes(dropped)
    if dropped_doc:
        doc["dropped"] = dropped_doc
    would_doc = _classes(would_drop)
    if would_doc:
        doc["would_drop"] = would_doc
    if dropped_unit is not None:
        doc["dropped_unit"] = dropped_unit
    if zero:
        doc["zero"] = zero
    if detail:
        doc["detail"] = dict(detail)
    return doc


def _total(classes: Mapping[str, Mapping[str, int]] | None) -> int:
    return sum(sum(reasons.values()) for reasons in (classes or {}).values())


def unbalanced_stages(stages: Iterable[Mapping[str, object]]) -> list[str]:
    """The applied stages whose drops do not explain the step from the previous applied stage of the same unit."""
    bad, previous = [], None
    for stage in stages:
        if not stage.get("applied"):
            continue
        if (previous is not None and previous["unit"] == stage["unit"] and "dropped_unit" not in stage
                and previous["count"] is not None and stage["count"] is not None
                and previous["count"] - stage["count"] != _total(stage.get("dropped"))):
            bad.append(str(stage["stage"]))
        previous = stage
    return bad


def funnel_outcome(stages: Iterable[Mapping[str, object]], lane_state: str = "COMPLETE") -> dict:
    stages = [stage for stage in stages if stage.get("applied")]
    if lane_state == "BLOCKED":
        return {"result": "BLOCKED", "class": UNAVAILABLE}
    if lane_state == "FAILED":
        return {"result": "FAILED", "class": UNAVAILABLE}
    for stage in stages:
        if stage["count"] is None:
            return {"result": "UNAVAILABLE", "stage": stage["stage"], "class": UNAVAILABLE}
        if stage["count"] == 0:
            totals = {cls: sum(reasons.values()) for cls, reasons in (stage.get("dropped") or {}).items()}
            if stage.get("zero") or not totals:
                cls = ZERO
            else:  # the class that took out the most items (a tie: UNAVAILABLE, then REJECTED, then ZERO)
                cls = max(totals, key=lambda name: (totals[name], -DROP_CLASSES.index(name)))
            return {"result": "STOPPED", "stage": stage["stage"], "class": cls}
    if not stages:
        return {"result": "UNAVAILABLE", "class": UNAVAILABLE}
    return {"result": "PASSED", "stage": stages[-1]["stage"], "count": stages[-1]["count"]}


def lane_document(lane: str, cutoff, stages: list[dict], *, lane_state: str = "COMPLETE",
                  lane_reasons: Iterable[str] = (), policies: Mapping[str, object] | None = None,
                  extra: Mapping[str, object] | None = None) -> dict:
    document = {
        "contract": RECORD_CONTRACT, "version": FUNNEL_VERSION, "mode": LaneFunnelMode.RECORD.value, "lane": lane,
        "cutoff": _iso(cutoff), "lane_state": lane_state, "lane_reasons": [str(item) for item in lane_reasons][:12],
        "policies": dict(policies or {}), "stages": stages, "outcome": funnel_outcome(stages, lane_state),
    }
    bad = unbalanced_stages(stages)
    if bad:
        document["unbalanced"] = bad
    for key, value in (extra or {}).items():
        document[key] = value
    return document


def render_lane_funnel_line(document: Mapping[str, object], limit: int = LINE_BYTE_LIMIT) -> str:
    """`LANE_FUNNEL_RECORD {json}` under `limit` bytes: first the details go, then reasons beyond the top 3 per class,
    then everything but the stage counts (`truncated`)."""
    def text(doc):
        return f"{LANE_FUNNEL_RECORD_EVENT} {json.dumps(doc, sort_keys=True, separators=(',', ':'), default=str)}"

    line = text(document)
    if len(line.encode()) < limit:
        return line
    doc = json.loads(json.dumps(document, default=str))
    for stage in [*doc.get("stages", []), *((doc.get("shadow") or {}).get("stages", []))]:
        stage.pop("detail", None)
        for key in ("dropped", "would_drop"):
            if key in stage:
                stage[key] = {cls: _bounded(reasons, 3) for cls, reasons in stage[key].items()}
    doc["truncated"] = "DETAIL"
    line = text(doc)
    if len(line.encode()) < limit:
        return line
    minimal = {key: doc.get(key) for key in ("contract", "version", "mode", "lane", "cutoff", "lane_state", "outcome")}
    minimal["stages"] = [{key: stage.get(key) for key in ("stage", "unit", "count", "applied")}
                         for stage in doc.get("stages", [])]
    minimal["truncated"] = "STAGES_ONLY"
    line = text(minimal)
    while len(line.encode()) >= limit and minimal["stages"]:  # never in practice: a lane has about ten stages
        minimal["stages"].pop()
        minimal["stages_left_out"] = minimal.get("stages_left_out", 0) + 1
        line = text(minimal)
    return line


def _iso(value) -> str | None:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _emit(lane: str, cutoff, build: Callable[[], dict]) -> None:
    """OFF: returns at once (`build` is not called). RECORD: one line. Never raises."""
    try:
        mode = _mode_or_invalid()
        if mode is LaneFunnelMode.OFF:
            return
        if mode is None:
            raise ValueError(f"{LANE_FUNNEL_SETTING} is not OFF or RECORD")
        line = render_lane_funnel_line(build())
        print(line, file=sys.stderr, flush=True)
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        try:
            _print(LANE_FUNNEL_RECORD_FAILED_EVENT, {
                "contract": RECORD_CONTRACT, "version": FUNNEL_VERSION, "lane": lane, "cutoff": _iso(cutoff),
                "status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass


# --- per-cutoff notes (the window is one process; bounded to the last few cutoffs) ---------------------------------------

_LOCK = threading.Lock()
_O1_FINDINGS: dict[str, dict[str, tuple[str, tuple[str, ...]]]] = {}
_O3_BUILDS: dict[str, dict] = {}


def _key(cutoff) -> str:
    return _iso(cutoff) or ""


def _trim(store: dict) -> None:
    for key in sorted(store)[:-_KEEP_CUTOFFS]:
        store.pop(key, None)


def _pop(store: dict, cutoff):
    with _LOCK:
        return store.pop(_key(cutoff), None)


def note_o1_finding(cutoff, event_id, finding) -> None:
    """In the O1 executor's loop (RECORD only): the detector's own finding of one event, before the floor and the gates.
    OFF: returns at once. Never raises."""
    try:
        if not lane_funnel_recording():
            return
        value = (str(finding.disposition), tuple(str(reason) for reason in (finding.reasons or ())))
        with _LOCK:
            _O1_FINDINGS.setdefault(_key(cutoff), {})[str(event_id)] = value
            _trim(_O1_FINDINGS)
    except Exception:  # noqa: BLE001
        pass


def reset_lane_funnel_notes() -> None:
    with _LOCK:
        _O1_FINDINGS.clear()
        _O3_BUILDS.clear()


# --- classification helpers ---------------------------------------------------------------------------------------------

_UNAVAILABLE_TOKENS = ("UNAVAILABLE", "NOT_AVAILABLE", "MISSING", "UNMARKED", "STALE", "FAILED", "AFTER_CUTOFF",
                       "NOT_LOADED", "UNPACKAGEABLE", "WINDOW_LATE", "NO_FLOW_EVIDENCE", "NOT_NOTED")


def reason_class(reason: str) -> str:
    """UNAVAILABLE when the reason says an input was missing, late, stale or failed; else REJECTED (a rule)."""
    text = str(reason).upper()
    return UNAVAILABLE if any(token in text for token in _UNAVAILABLE_TOKENS) else REJECTED


def _value(item) -> str:
    return str(getattr(item, "value", item))


def _sha(policy) -> str | None:
    if policy is None:
        return None
    for name in ("sha256", "policy_sha256"):
        value = getattr(policy, name, None)
        if isinstance(value, str):
            return value
    return None


def _payload(evaluation) -> Mapping[str, object]:
    payload = getattr(evaluation, "payload", None)
    return payload if isinstance(payload, Mapping) else {}


def _is_f0dte(evaluation) -> bool:
    return _payload(evaluation).get("contract") == "f0dte-evaluation-v1"


def _variant(package) -> str:
    legs = getattr(package, "legs", ()) or ()
    return f"O1_DEBIT_VERTICAL:{legs[1].contract_ticker}" if len(legs) == 2 else ""


def _alert_key(package) -> tuple[str, str]:
    return str(package.legs[0].contract_ticker), _variant(package)


# --- O1 ----------------------------------------------------------------------------------------------------------------

def record_o1_lane_funnel(cutoff, inputs, evaluations, *, floor_mode=None, floor_policy=None, floor_entries=(),
                          floor_failures=None, gates=None, vertical_entries=(), selection_enabled: bool = True,
                          unavailable_reasons=None) -> None:
    """At the end of the O1 executor (after the episode rule, before F0DTE joins the lane). OFF: returns at once.
    RECORD: one LANE_FUNNEL_RECORD line for O1. Never raises."""
    if _mode_or_invalid() is LaneFunnelMode.OFF:
        return
    findings = _pop(_O1_FINDINGS, cutoff) or {}
    _emit("O1", cutoff, lambda: o1_funnel_document(
        cutoff, tuple(getattr(inputs, "invocations", ()) or ()), findings, tuple(evaluations or ()),
        floor_mode=floor_mode, floor_policy=floor_policy, floor_entries=tuple(floor_entries or ()),
        floor_failures=dict(floor_failures or {}), gates=gates, vertical_entries=tuple(vertical_entries or ()),
        selection_enabled=selection_enabled, episode_inputs=getattr(inputs, "o1_episodes", None),
        unavailable_reasons=unavailable_reasons))


def _gate_stage(name, ids, mode, judge, *, detail=None):
    """One O1 gate over `ids`: judge(event_id) -> None (passes) or (class, reason). ON drops, RECORD would drop, OFF
    passes. Returns (stage, the ids that go on)."""
    drops: Counter = Counter()
    going = []
    for event_id in ids:
        verdict = None if mode == "OFF" else judge(event_id)
        if verdict is None:
            going.append(event_id)
            continue
        drops[verdict] += 1
        if mode != "ON":
            going.append(event_id)
    if mode == "ON":
        return _stage(name, "event", len(going), dropped=drops, mode=mode, detail=detail), going
    would = len(ids) - sum(drops.values())
    return _stage(name, "event", would, applied=False, would_drop=drops, mode=mode, detail=detail), going


def o1_funnel_document(cutoff, invocations, findings, evaluations, *, floor_mode=None, floor_policy=None,
                       floor_entries=(), floor_failures=None, gates=None, vertical_entries=(),
                       selection_enabled: bool = True, episode_inputs=None, unavailable_reasons=None) -> dict:
    by_id = {str(row.event_id): row for row in invocations}
    ids = list(by_id)
    stages = [_stage("events", "event", len(ids), zero=None if ids else "O1_NO_FLOW_EVENTS_IN_LOOKBACK", detail={
        "contracts": len({row.source.contract_ticker for row in invocations}),
        "underlyings": len({row.source.underlyer for row in invocations}),
    })]
    # assessed: the detector could judge the event (its UNAVAILABLE reasons)
    drops: Counter = Counter()
    assessed = []
    for event_id in ids:
        finding = findings.get(event_id)
        if finding is None:
            drops[(UNAVAILABLE, "FUNNEL_FINDING_NOT_NOTED")] += 1
        elif finding[0] == "UNAVAILABLE":
            drops[(UNAVAILABLE, finding[1][0] if finding[1] else "O1_FINDING_UNAVAILABLE")] += 1
        else:
            assessed.append(event_id)
    stages.append(_stage("assessed", "event", len(assessed), dropped=drops))
    # ratio_qualified: DETECTED (NOT_DETECTED: PARTICIPATION_BELOW_BASELINE)
    drops = Counter()
    current = []
    for event_id in assessed:
        disposition, reasons = findings[event_id]
        if disposition == "DETECTED":
            current.append(event_id)
        else:
            drops[(REJECTED, reasons[0] if reasons else f"O1_{disposition}")] += 1
    stages.append(_stage("ratio_qualified", "event", len(current), dropped=drops))
    # liquidity_floor
    floor_value = _value(floor_mode) if floor_mode is not None else "OFF"
    floor_by_id = {str(entry.event_id): entry for entry in floor_entries}

    def floor_judge(event_id):
        entry = floor_by_id.get(event_id)
        if entry is None:
            return UNAVAILABLE, "O1LF_FLOOR_FAILED"
        if not entry.below_floor:
            return None
        reasons = tuple(entry.liquidity_reasons or ())
        reason = reasons[0] if reasons else "O1LF_BELOW_FLOOR"
        return reason_class(reason), reason

    stage, current = _gate_stage("liquidity_floor", current, floor_value, floor_judge,
                                 detail={"failures": dict(sorted((floor_failures or {}).items()))}
                                 if floor_failures else None)
    stages.append(stage)
    # zero_dte and aggressor (the gates object: None when both are OFF)
    gate_by_id = {str(entry.event_id): entry for entry in (getattr(gates, "entries", None) or ())}
    passed_gates = {str(row[0]) for row in vertical_entries}
    zero_value = _value(gates.zero_dte_mode) if gates is not None else "OFF"
    aggressor_value = _value(gates.aggressor_mode) if gates is not None else "OFF"
    # G106 OP3 ON (Nov 21): the print-quality gate, after the 0DTE gate (its stage exists only when it is ON).
    print_quality_on = getattr(gates, "print_quality", None) is not None
    # A gate that raised leaves the event out only when a gate is ON (fail closed); counted at the first ON gate.
    failed_at = ("zero_dte" if zero_value == "ON" else "print_quality" if print_quality_on
                 else "aggressor" if aggressor_value == "ON" else None)

    def gate_failed(event_id, stage):
        return failed_at == stage and event_id not in passed_gates

    def zero_judge(event_id):
        if gate_failed(event_id, "zero_dte"):
            return UNAVAILABLE, "O1GATE_FAILED"
        entry = gate_by_id.get(event_id)
        if entry is not None and entry.detected and entry.dte_reasons:
            return REJECTED, str(entry.dte_reasons[0])
        return None

    stage, current = _gate_stage("zero_dte", current, zero_value, zero_judge,
                                 detail={"failures": dict(sorted(gates.failures.items()))}
                                 if gates is not None and gates.failures else None)
    stages.append(stage)
    if print_quality_on:
        def print_judge(event_id):
            if gate_failed(event_id, "print_quality"):
                return UNAVAILABLE, "O1GATE_FAILED"
            entry = gate_by_id.get(event_id)
            if entry is not None and entry.print_quality_drop:
                return REJECTED, "O1PQ_MULTI_LEG_TRIGGER"
            return None

        stage, current = _gate_stage("print_quality", current, "ON", print_judge)
        stages.append(stage)
    side_policy = getattr(gates, "aggressor_side", None)
    by_class: Counter = Counter()
    for event_id in current:
        evidence = getattr(gate_by_id.get(event_id), "aggressor", None)
        if evidence is not None:
            by_class[evidence.aggressor_class] += 1

    def aggressor_judge(event_id):
        if gate_failed(event_id, "aggressor"):
            return UNAVAILABLE, "O1GATE_FAILED"
        entry = gate_by_id.get(event_id)
        evidence = getattr(entry, "aggressor", None)
        if evidence is None or side_policy is None or side_policy.keeps(evidence.aggressor_class):
            return None
        reasons = tuple(evidence.reasons or ())
        if any("INPUTS_UNAVAILABLE" in str(reason) for reason in reasons):
            return UNAVAILABLE, f"O1AG_{evidence.aggressor_class}:INPUTS_UNAVAILABLE"
        return REJECTED, f"O1AG_{evidence.aggressor_class}"

    stage, current = _gate_stage("aggressor", current, aggressor_value, aggressor_judge,
                                 detail={"by_class": dict(sorted(by_class.items())),
                                         "status": getattr(gates, "aggressor_status", None)} if by_class else None)
    stages.append(stage)
    # packaged
    drops = Counter()
    kinds: Counter = Counter()
    vertical: Counter = Counter()
    vertical_rejected: Counter = Counter()
    packaged = []
    unpackaged_hint: Counter = Counter()  # the vertical rule's reason for an event left without a package
    for event_id in current:
        invocation = by_id[event_id]
        outcome = getattr(invocation, "debit_vertical", None)
        if outcome is not None:
            if getattr(outcome, "vertical", None) is None:
                vertical_rejected[str(outcome.reason)] += 1
            else:
                vertical["used" if outcome.used else "built_not_used"] += 1
        package = invocation.package
        if package is None:
            # The loader builds no single contract without a two-sided event quote or a mark at this window (a stored
            # package with a leg unmarked is left out too); it does not say which, so the class is UNAVAILABLE.
            drops[(UNAVAILABLE, "O1_PACKAGE_UNAVAILABLE")] += 1
            unpackaged_hint[str(getattr(outcome, "reason", None) or "NO_VERTICAL_OUTCOME")] += 1
            continue
        kinds["debit_vertical" if len(package.legs) == 2 else "single"] += 1
        packaged.append(event_id)
    detail = dict(sorted(kinds.items()))
    if vertical or vertical_rejected:
        detail["vertical"] = {**dict(sorted(vertical.items())),
                              "rejected": _bounded(vertical_rejected, _REASONS_PER_CLASS)}
    if unpackaged_hint and (vertical or vertical_rejected):
        detail["unpackaged_vertical_reasons"] = _bounded(unpackaged_hint, _REASONS_PER_CLASS)
    stages.append(_stage("packaged", "event", len(packaged), dropped=drops, detail=detail))
    # selected (before the episode rule)
    drops = Counter()
    if selection_enabled:
        selected = packaged
    else:
        selected = []
        if packaged:
            drops[(REJECTED, "O1_PACKAGE_SELECTION_DISABLED")] = len(packaged)
    lane_selected = {str(row.event_id) for row in evaluations
                     if row.selection_status == "SELECTED" and not _is_f0dte(row)}
    stage_detail = {}
    missing = lane_selected - set(selected)
    if missing:
        stage_detail["selected_not_in_funnel"] = len(missing)  # never expected: the lane's rule changed
    stages.append(_stage("selected", "event", len(selected), dropped=drops, detail=stage_detail))
    # alerts: one per contract and package variant
    alert_keys = {}
    for event_id in selected:
        alert_keys.setdefault(_alert_key(by_id[event_id].package), event_id)
    stages.append(_stage("alerts", "alert", len(alert_keys),
                         detail={"events": len(selected)} if len(selected) != len(alert_keys) else None))
    # published: new session alerts after the episode rule
    after: dict[tuple[str, str], object] = {}
    for row in evaluations:
        if row.selection_status == "SELECTED" and row.package is not None and not _is_f0dte(row):
            after.setdefault(_alert_key(row.package), row)
    drops = Counter()
    folded = [key for key in alert_keys if key not in after]
    if folded:
        drops[(REJECTED, "O1_EPISODE_FOLDED")] += len(folded)
    stored_reason = None
    stored_ids: set[str] | None = None
    if episode_inputs is None:
        stored_reason = "O1_SESSION_ALERTS_NOT_READ"
    elif getattr(episode_inputs, "inputs_reason", None):
        stored_reason = f"O1_SESSION_ALERTS_UNAVAILABLE:{episode_inputs.inputs_reason}"
    else:
        stored_ids = {str(alert.alert_id) for alert in episode_inputs.alerts}
    published = None
    if stored_ids is not None:
        try:
            from .advanced_options_o1_episodes import _alert_identity

            repeats = 0
            for row in after.values():
                identity = _alert_identity(row, episode_inputs.session_date)
                repeats += identity is not None and identity[0] in stored_ids
            published = len(after) - repeats
            if repeats:
                drops[(ZERO, "O1_ALERT_ALREADY_PUBLISHED")] += repeats
        except Exception as error:  # noqa: BLE001 - the session alert key changed: say so, keep the line
            stored_reason = f"O1_SESSION_ALERT_KEY_FAILED:{type(error).__name__}"
    stages.append(_stage("published", "alert", published, dropped=drops if published is not None else None,
                         detail={"alerts_after_episode_rule": len(after), "stored_alerts": stored_reason}
                         if stored_reason else None))
    policies = _o1_policies(floor_value, floor_policy, gates, zero_value, aggressor_value, episode_inputs,
                            selection_enabled)
    state = "COMPLETE"
    reasons = ()
    if unavailable_reasons is not None and not evaluations:
        state, reasons = "UNAVAILABLE", tuple(unavailable_reasons)
    return lane_document("O1", cutoff, stages, lane_state=state, lane_reasons=reasons, policies=policies)


def _o1_policies(floor_value, floor_policy, gates, zero_value, aggressor_value, episode_inputs, selection_enabled):
    try:
        from options.dual_origin import ACTIVITY_POLICY

        activity = ACTIVITY_POLICY.sha256
    except Exception:  # noqa: BLE001
        activity = None
    episodes = "OFF"
    if episode_inputs is not None:
        try:
            from .advanced_options_o1_episodes import o1_episodes_mode

            episodes = o1_episodes_mode().value
        except Exception:  # noqa: BLE001
            episodes = "UNKNOWN"
    return {
        "o1_activity_sha256": activity,
        "liquidity_floor": {"mode": floor_value, "sha256": _sha(floor_policy)},
        "zero_dte": {"mode": zero_value, "sha256": _sha(getattr(gates, "minimum_dte", None))},
        "aggressor": {"mode": aggressor_value, "sha256": _sha(getattr(gates, "aggressor_side", None))},
        "episodes": {"mode": episodes},
        "package_selection": "ENABLED" if selection_enabled else "DISABLED",
        # G106 OP3 ON only (the key is absent otherwise, so the line is as before)
        **({"print_quality": {"mode": "ON", "sha256": _sha(gates.print_quality)}}
           if getattr(gates, "print_quality", None) is not None else {}),
    }


# --- the lanes the wrapper sees (O1 blocked, O3, OS1, OS2) ------------------------------------------------------------

def lane_funnel_executors(bundle) -> Mapping:
    """The cycle's executors (`AdvancedOptionsNativeInputBundle.executors()`). OFF: exactly that mapping. RECORD: each
    O3 / OS1 / OS2 executor also logs its lane's line after it ran (O1 logs its own; a BLOCKED O1 is logged here).
    The executors' results and errors are unchanged."""
    executors = bundle.executors()
    if _mode_or_invalid() is LaneFunnelMode.OFF:
        return executors
    try:
        lanes = {"O1": bundle.o1, "O3": bundle.o3, "OS1": bundle.os1, "OS2": bundle.os2}
        return {detector: _wrapped(_value(detector), lanes.get(_value(detector)), execute)
                for detector, execute in executors.items()}
    except Exception:  # noqa: BLE001
        return executors


def _wrapped(lane: str, inputs, execute):
    def run(context):
        try:
            result = execute(context)
        except BaseException as error:
            if lane != "O1":
                _emit(lane, getattr(context, "cutoff", None), lambda: lane_document(
                    lane, getattr(context, "cutoff", None), [], lane_state="FAILED",
                    lane_reasons=(f"{type(error).__name__}"[:120],)))
            raise
        state = _value(getattr(result, "state", ""))
        if lane == "O1":
            if state == "BLOCKED":
                _emit(lane, context.cutoff, lambda: lane_document(
                    lane, context.cutoff, [], lane_state="BLOCKED", lane_reasons=result.reason_codes))
            return result
        if lane == "O3":
            _emit(lane, context.cutoff, lambda: o3_funnel_document(context.cutoff, inputs, result,
                                                                   _pop(_O3_BUILDS, context.cutoff)))
        else:
            _emit(lane, context.cutoff, lambda: os_funnel_document(lane, context.cutoff, inputs, result))
        return result

    return run


# --- OS1 / OS2 ---------------------------------------------------------------------------------------------------------

def _os_v1_stages(record, evaluations) -> list[dict]:
    pairs = [row for row in evaluations
             if _payload(row).get("contract") == "advanced-options-stock-first-evaluation-v1"]
    by_signal: dict[str, list] = {}
    for row in pairs:
        signal_id = str((_payload(row).get("signal") or {}).get("signal_id"))
        by_signal.setdefault(signal_id, []).append(row)
    if record is not None and _value(getattr(record, "status", "OK")) == "OK":
        signals = {str(outcome.signal.signal_id) for outcome in record.outcomes if outcome.signal.first_window}
        signals |= set(by_signal)
        signal_count = len(signals)
        zero = "OS_NO_STOCK_SIGNAL" if not signals else None
        signal_stage = _stage("signals", "signal", signal_count, zero=zero)
    else:
        signal_count = None
        why = "OS_SIGNALS_NOT_RECORDED" if record is None else f"OS_SIGNALS_UNAVAILABLE:{record.status}"
        signal_stage = _stage("signals", "signal", None, detail={"why": why})
    stages = [signal_stage]
    drops: Counter = Counter()
    if signal_count is not None and signal_count > len(by_signal):
        drops[(ZERO, "OS_NO_O1_EVENT_TO_PAIR")] = signal_count - len(by_signal)
    stages.append(_stage("paired", "signal", len(by_signal), dropped=drops, detail={"pairings": len(pairs)}))
    drops = Counter()
    confirmed = []
    for signal_id, rows in by_signal.items():
        decisions = [(_payload(row).get("decision") or {}) for row in rows]
        if any(decision.get("disposition") == "CONFIRMED" for decision in decisions):
            confirmed.append(signal_id)
            continue
        judged = [decision for decision in decisions if decision.get("disposition") != "UNAVAILABLE"]
        if judged:
            reasons = list(judged[0].get("reasons") or ())
            drops[(REJECTED, reasons[0] if reasons else f"OS_{judged[0].get('disposition')}")] += 1
        else:
            reasons = list(decisions[0].get("reasons") or ()) if decisions else []
            drops[(UNAVAILABLE, reasons[0] if reasons else "OS_DECISION_UNAVAILABLE")] += 1
    stages.append(_stage("confirmed", "signal", len(confirmed), dropped=drops))
    drops = Counter()
    packaged = 0
    for signal_id in confirmed:
        if any(row.selection_status == "SELECTED" for row in by_signal[signal_id]):
            packaged += 1
        else:
            drops[(UNAVAILABLE, "OS_PACKAGE_UNAVAILABLE")] += 1
    stages.append(_stage("packaged", "signal", packaged, dropped=drops))
    stages.append(_stage("alerts", "evaluation", sum(row.selection_status == "SELECTED" for row in pairs)))
    return stages


def _os_v2_stages(record, evaluations, invocations, *, live: bool) -> list[dict]:
    outcomes = tuple(record.outcomes)
    first = sum(bool(outcome.signal.first_window) for outcome in outcomes)
    stages = [_stage("signals_live", "signal", len(outcomes), zero=None if outcomes else "OS_NO_LIVE_SIGNAL",
                     detail={"first_window": first, "carried": len(outcomes) - first} if outcomes else None)]
    drops: Counter = Counter()
    with_candidates = [outcome for outcome in outcomes if outcome.candidates > 0]
    if len(outcomes) > len(with_candidates):
        drops[(ZERO, "OSP_NO_WATCHED_PRINT_WITHIN_30_MIN")] = len(outcomes) - len(with_candidates)
    stages.append(_stage("with_candidates", "signal", len(with_candidates), dropped=drops))
    drops = Counter()
    confirmed = []
    for outcome in with_candidates:
        if outcome.confirmed:
            confirmed.append(outcome)
            continue
        reason = str(outcome.reasons[0]) if outcome.reasons else "OSP_NOT_CONFIRMED"
        # A candidate without a ratio (no prior open interest) is input missing, not a rule.
        cls = UNAVAILABLE if reason == "OSP_NO_WATCHED_PRINT_WITHIN_30_MIN" else reason_class(reason)
        drops[(cls, reason)] += 1
    stages.append(_stage("confirmed", "signal", len(confirmed), dropped=drops))
    # packageable: the expression contract has a usable mark at the cutoff. Refill OFF / RECORD: today's pick (RECORD adds
    # a record-only `refill` stage: what the refill would express); ON: the refill's pick (`outcome.packageable`).
    refill_mode = _value(getattr(record, "refill_mode", "OFF"))
    drops = Counter()
    packageable = []
    for outcome in confirmed:
        refill = outcome.refill or None
        ok = (bool(refill["evidence_packageable"]) if refill and refill_mode != "ON" else bool(outcome.packageable))
        if ok:
            packageable.append(outcome)
        else:
            drops[(UNAVAILABLE, "OS_CONTRACT_NOT_PACKAGEABLE")] += 1
    detail = None
    if refill_mode != "OFF":
        statuses = Counter(str(((outcome.refill or {}).get("expression") or {}).get("status")) for outcome in confirmed)
        detail = {"refill_statuses": dict(sorted(statuses.items()))}
        if refill_mode == "ON":
            detail["refilled"] = statuses.get("REFILLED", 0)
    stages.append(_stage("packageable", "signal", len(packageable), dropped=drops, mode=refill_mode, detail=detail))
    if refill_mode == "RECORD":
        found = [outcome for outcome in confirmed
                 if ((outcome.refill or {}).get("expression") or {}).get("contract")]
        stages.append(_stage("refill", "signal", len(found), applied=False, mode="RECORD",
                             detail={"would_recover": len(found) - len(packageable)}))
    after_refill = packageable
    if live:
        participation = [row for row in invocations if hasattr(row, "outcome")]
        with_package = sum(row.package is not None for row in participation if row.outcome.confirmed)
        drops = Counter()
        if len(after_refill) > with_package:
            drops[(UNAVAILABLE, "OS_PACKAGE_NOT_BUILT")] = len(after_refill) - with_package
        stages.append(_stage("packages", "signal", with_package, dropped=drops))
        stages.append(_stage("alerts", "evaluation", sum(row.selection_status == "SELECTED" for row in evaluations)))
    return stages


def os_funnel_document(lane: str, cutoff, inputs, result) -> dict:
    state = _value(getattr(result, "state", "COMPLETE"))
    record = getattr(inputs, "record", None)
    policies = {"os_participation": {"mode": _value(record.mode) if record is not None else "OFF",
                                     "sha256": _sha(getattr(record, "policy", None))}}
    if record is not None:
        policies["os_refill"] = {"mode": _value(getattr(record, "refill_mode", "OFF"))}
    if state == "BLOCKED":
        return lane_document(lane, cutoff, [], lane_state=state, lane_reasons=result.reason_codes, policies=policies)
    evaluations = tuple(getattr(result, "evaluations", ()) or ())
    invocations = tuple(getattr(inputs, "invocations", ()) or ())
    extra = None
    v2_ok = record is not None and _value(record.status) == "OK"
    if record is not None and _value(record.mode) == "ON":
        stages = (_os_v2_stages(record, evaluations, invocations, live=True) if v2_ok
                  else [_stage("signals_live", "signal", None, detail={"why": str(record.status)})])
    else:
        stages = _os_v1_stages(record, evaluations)
        if record is not None:
            extra = {"shadow": {"path": "v2", "applied": False,
                                "stages": _os_v2_stages(record, evaluations, invocations, live=False) if v2_ok
                                else [_stage("signals_live", "signal", None, detail={"why": str(record.status)})]}}
    return lane_document(lane, cutoff, stages, lane_state=state, lane_reasons=getattr(result, "reason_codes", ()),
                         policies=policies, extra=extra)


# --- O3 ----------------------------------------------------------------------------------------------------------------

_O3_SELECT_REASONS = ("O3_LEG_MARK_UNAVAILABLE", "O3_LEG_MARK_AFTER_CUTOFF", "O3_LEG_ACTIVITY_BELOW_POLICY",
                      "O3_NON_POSITIVE_CREDIT", "O3_CREDIT_NOT_BOUNDED", "O3_ACTIVITY_LEG_UNAVAILABLE")
_O3_BOUND_REASONS = ("O3_CANDIDATE_BOUND", "O3_REFILL_BUDGET")


def _o3_eval_stage(reason: str) -> str:
    if reason.startswith("O3_DECISION"):
        return "trend_confirmed"
    if reason == "O3_STRUCTURAL_LEVELS_UNAVAILABLE" or reason.startswith("O3_ASSESSMENT"):
        return "structural_passed"
    return "data_eligible"


def note_o3_assembly(cutoff, *, contracts, spots, candidates, outcomes, rejections, considered, records,
                     refill_mode=None, refill=None) -> None:
    """At the end of `assemble_o3_inputs` (RECORD only): the counts the producer computed for this cutoff, for the O3
    lane's line. `outcomes` = each of today's verticals' outcome (a record or its reason codes) by identity; empty under
    REALTIME_V3_O3_REFILL=ON (the counts are then derived from the reason totals). OFF: returns at once. Never raises."""
    try:
        if not lane_funnel_recording():
            return
        summary = o3_build_summary(contracts=contracts, spots=spots, candidates=candidates, outcomes=outcomes,
                                   rejections=rejections, considered=considered, records=records,
                                   refill_mode=refill_mode, refill=refill)
        with _LOCK:
            _O3_BUILDS[_key(cutoff)] = summary
            _trim(_O3_BUILDS)
    except Exception as error:  # noqa: BLE001
        try:
            with _LOCK:
                _O3_BUILDS[_key(cutoff)] = {"failed": f"{type(error).__name__}: {error}"[:200]}
                _trim(_O3_BUILDS)
        except Exception:  # noqa: BLE001
            pass


def o3_build_summary(*, contracts, spots, candidates, outcomes, rejections, considered, records, refill_mode=None,
                     refill=None) -> dict:
    underlyings = sorted({str(row.underlying) for row in contracts})
    no_spot = [name for name in underlyings if name not in spots]
    totals = Counter(dict(rejections))
    candidates = tuple(candidates)
    outcomes = dict(outcomes or {})
    exact = bool(candidates) and all(row.identity_sha256 in outcomes for row in candidates)
    first: Counter = Counter()  # (stage, reason) -> verticals, each under its first reason
    evaluated_reasons: Counter = Counter()  # every reason the evaluation stage gave (several per vertical possible)
    if exact or not candidates:
        for row in candidates:
            outcome = outcomes[row.identity_sha256]
            if isinstance(outcome, tuple):
                evaluated_reasons.update(str(reason) for reason in outcome)
                reason = str(outcome[0]) if outcome else "O3_REJECTED"
                first[(_o3_eval_stage(reason), reason)] += 1
        basis = "PER_VERTICAL"
    else:
        for reason, count in totals.items():
            if reason in _O3_SELECT_REASONS or reason in _O3_BOUND_REASONS or reason == "O3_SPOT_UNAVAILABLE":
                continue
            evaluated_reasons[reason] += count
        basis = "AGGREGATED"
    select = Counter()
    for reason, count in totals.items():
        rest = count - evaluated_reasons.get(reason, 0)
        if reason == "O3_SPOT_UNAVAILABLE":
            rest -= len(no_spot)
        if rest > 0:
            select[reason] = rest
    bound = sum(select.pop(reason, 0) for reason in _O3_BOUND_REASONS)
    kept = int(considered)
    built = kept + bound
    pairs = built + sum(select.values())
    return {
        "basis": basis, "contracts": len(contracts), "underlyings": len(underlyings), "no_spot": len(no_spot),
        "pairs": pairs, "select": dict(select), "built": built, "bound": bound, "kept": kept,
        "first": {f"{stage}|{reason}": count for (stage, reason), count in first.items()},
        "evaluated_reasons": dict(evaluated_reasons), "records": len(records),
        "refill_mode": _value(refill_mode) if refill_mode is not None else "OFF",
        "refill": None if not isinstance(refill, Mapping) else {
            key: refill.get(key) for key in ("status", "today_confirmed", "refill_confirmed", "budget_hit")},
    }


def o3_funnel_document(cutoff, inputs, result, build: Mapping | None) -> dict:
    state = _value(getattr(result, "state", "COMPLETE"))
    evaluations = tuple(getattr(result, "evaluations", ()) or ())
    invocations = tuple(getattr(inputs, "invocations", ()) or ())
    stages: list[dict] = []
    policies: dict[str, object] = {}
    if build is None or "failed" in build:
        why = "O3_PRODUCER_NOT_NOTED" if build is None else f"O3_PRODUCER_NOTE_FAILED:{build['failed']}"
        stages.append(_stage("watched_contracts", "contract", None, detail={"why": why}))
    else:
        policies["o3_refill"] = {"mode": build["refill_mode"]}
        stages.append(_stage("watched_contracts", "contract", build["contracts"],
                             zero=None if build["contracts"] else "O3_NO_WATCHED_CONTRACTS",
                             detail={"underlyings": build["underlyings"]}))
        drops: Counter = Counter()
        if build["no_spot"]:
            drops[(UNAVAILABLE, "O3_SPOT_UNAVAILABLE")] = build["no_spot"]
        stages.append(_stage("pairs", "pair", build["pairs"], dropped=drops, dropped_unit="underlying",
                             zero=None if build["pairs"] else "O3_NO_CREDIT_VERTICAL_PAIR"))
        drops = Counter({(reason_class(reason), reason): count for reason, count in build["select"].items()})
        stages.append(_stage("built", "pair", build["built"], dropped=drops))
        drops = Counter()
        if build["bound"]:
            drops[(REJECTED, "O3_CANDIDATE_BOUND")] = build["bound"]
        stages.append(_stage("kept", "pair", build["kept"], dropped=drops, detail={"basis": build["basis"]}))
        count = build["kept"]
        first: dict[str, Counter] = {"data_eligible": Counter(), "trend_confirmed": Counter(),
                                     "structural_passed": Counter()}
        if build["basis"] == "PER_VERTICAL":
            for key, value in build["first"].items():
                stage, reason = key.split("|", 1)
                first[stage][(reason_class(reason), reason)] += value
            for name in ("data_eligible", "trend_confirmed", "structural_passed"):
                count -= sum(first[name].values())
                detail = None
                if name == "trend_confirmed":
                    every = {reason: value for reason, value in build["evaluated_reasons"].items()
                             if reason.startswith("O3_DECISION")}
                    detail = {"reasons_all": _bounded(every, _REASONS_PER_CLASS)} if every else None
                stages.append(_stage(name, "pair", count, dropped=first[name], detail=detail))
        else:
            # ON: reason totals only; a decision can name several reasons, so its verticals are the remainder.
            for reason, value in build["evaluated_reasons"].items():
                first[_o3_eval_stage(reason)][(reason_class(reason), reason)] += value
            records = build["records"]
            structural = records
            trend = structural + sum(first["structural_passed"].values())
            data = count - sum(first["data_eligible"].values())
            stages.append(_stage("data_eligible", "pair", data, dropped=first["data_eligible"]))
            every = {reason: value for (_cls, reason), value in first["trend_confirmed"].items()}
            stages.append(_stage("trend_confirmed", "pair", trend, detail={
                "reasons_all": _bounded(every, _REASONS_PER_CLASS), "basis": "AGGREGATED"},
                dropped=Counter({(REJECTED, "O3_DECISION_NOT_CONFIRMED"): data - trend}) if data > trend else None))
            stages.append(_stage("structural_passed", "pair", structural, dropped=first["structural_passed"]))
        refill = build.get("refill")
        if build["refill_mode"] != "OFF" and refill:
            stages.append(_stage("refill", "pair", refill.get("refill_confirmed"),
                                 applied=build["refill_mode"] == "ON", mode=build["refill_mode"],
                                 detail={"today_confirmed": refill.get("today_confirmed"),
                                         "status": refill.get("status"), "budget_hit": refill.get("budget_hit")}))
        records = build["records"]
        if state != "BLOCKED":
            drops = Counter()
            if records > len(invocations):
                drops[(UNAVAILABLE, "O3_LEG_UNMARKED_AT_WINDOW")] = records - len(invocations)
            stages.append(_stage("accepted", "pair", len(invocations), dropped=drops,
                                 detail={"accepted_more_than_records": len(invocations) - records}
                                 if len(invocations) > records else None))
    if state != "BLOCKED":
        if build is None or "failed" in build:
            stages.append(_stage("accepted", "pair", len(invocations)))
        stages.append(_stage("selected", "pair", sum(row.selection_status == "SELECTED" for row in evaluations)))
    return lane_document("O3", cutoff, stages, lane_state=state, lane_reasons=getattr(result, "reason_codes", ()),
                         policies=policies)


# --- F0DTE -------------------------------------------------------------------------------------------------------------

_F0DTE_STAGES = (
    ("in_scope", (("F0DTE_OUTSIDE_ENTRY_TIME", ZERO), ("F0DTE_OUTSIDE_UNIVERSE", REJECTED),
                  ("F0DTE_WINDOW_LATE", UNAVAILABLE), ("F0DTE_NO_FLOW_EVIDENCE", UNAVAILABLE))),
    ("with_prints", (("F0DTE_PRINTS_UNAVAILABLE", UNAVAILABLE), ("F0DTE_NO_PRINTS", ZERO))),
    ("triggered", (("F0DTE_DAY_VOLUME_UNAVAILABLE", UNAVAILABLE), ("F0DTE_VOLUME_BELOW_THRESHOLD", REJECTED),
                   ("F0DTE_PREMIUM_BELOW_THRESHOLD", REJECTED), ("F0DTE_SOLD", REJECTED),
                   ("F0DTE_AGGRESSOR_UNCLEAR", REJECTED))),
    ("expression_ok", (("F0DTE_QUOTE_UNAVAILABLE", UNAVAILABLE), ("F0DTE_MID_OUTSIDE_RANGE", REJECTED),
                       ("F0DTE_SPREAD_TOO_WIDE", REJECTED), ("F0DTE_SPOT_UNAVAILABLE", UNAVAILABLE),
                       ("F0DTE_DELTA_UNAVAILABLE", UNAVAILABLE), ("F0DTE_DELTA_OUTSIDE_RANGE", REJECTED))),
    ("packageable", (("F0DTE_UNPACKAGEABLE", UNAVAILABLE),)),
)


def record_f0dte_lane_funnel(result, *, mode, policy=None, prints_reason=None, alerts_built: int = 0,
                             package_failures=None) -> None:
    """After the F0DTE_RECORD line (the window's F0DTE run). OFF: returns at once. Never raises."""
    if _mode_or_invalid() is LaneFunnelMode.OFF:
        return
    cutoff = getattr(result, "cutoff", None)
    _emit("F0DTE", cutoff, lambda: f0dte_funnel_document(result, mode=mode, policy=policy,
                                                         prints_reason=prints_reason, alerts_built=alerts_built,
                                                         package_failures=package_failures))


def record_f0dte_lane_failed(cutoff, mode, reason: str) -> None:
    """The F0DTE run itself failed (its F0DTE_RECORD line says RECORD_FAILED). OFF: nothing. Never raises."""
    if _mode_or_invalid() is LaneFunnelMode.OFF:
        return
    _emit("F0DTE", cutoff, lambda: lane_document("F0DTE", cutoff, [], lane_state="FAILED",
                                                 lane_reasons=(str(reason)[:120],),
                                                 policies={"f0dte": {"mode": _value(mode)}}))


def f0dte_funnel_document(result, *, mode, policy=None, prints_reason=None, alerts_built: int = 0,
                          package_failures=None) -> dict:
    candidates = tuple(result.candidates)
    stages = [_stage("contracts", "contract", len(candidates),
                     zero=None if candidates else "F0DTE_NO_0DTE_CONTRACTS")]
    known = {reason for _name, pairs in _F0DTE_STAGES for reason, _cls in pairs}
    remaining = list(candidates)
    for index, (name, pairs) in enumerate(_F0DTE_STAGES):
        drops: Counter = Counter()
        going = []
        last = index == len(_F0DTE_STAGES) - 1
        for row in remaining:
            reasons = tuple(row.reasons)
            hit = next(((cls, reason) for reason, cls in pairs if reason in reasons), None)
            if hit is None and last:
                unknown = [reason for reason in reasons if reason not in known]
                if unknown:
                    hit = (reason_class(unknown[0]), unknown[0])
            if hit is None:
                going.append(row)
            else:
                drops[hit] += 1
        detail = None
        if name == "with_prints" and prints_reason:
            detail = {"prints_reason": str(prints_reason)[:120]}
        stages.append(_stage(name, "contract", len(going), dropped=drops, detail=detail))
        remaining = going
    drops = Counter()
    for _row, reason in result.capped:
        drops[(REJECTED, str(reason))] += 1
    stages.append(_stage("alerts", "contract", len(result.alerts), dropped=drops))
    failures = dict(package_failures or {})
    drops = Counter({(UNAVAILABLE, str(reason)): int(count) for reason, count in failures.items()})
    mode_value = _value(mode)
    stages.append(_stage("delivered", "contract", int(alerts_built), applied=mode_value == "ON", mode=mode_value,
                         dropped=drops if mode_value == "ON" else None,
                         would_drop=drops if mode_value != "ON" else None))
    policies = {"f0dte": {"mode": mode_value, "policy": getattr(policy, "version", None), "sha256": _sha(policy)}}
    return lane_document("F0DTE", getattr(result, "cutoff", None), stages, policies=policies,
                         extra={"in_entry_time": bool(getattr(result, "in_entry_time", False))})


__all__ = [
    "DROP_CLASSES", "FUNNEL_VERSION", "LANE_FUNNEL_RECORD_EVENT", "LANE_FUNNEL_RECORD_FAILED_EVENT",
    "LANE_FUNNEL_SETTING", "LINE_BYTE_LIMIT", "LaneFunnelMode", "RECORD_CONTRACT", "REJECTED", "UNAVAILABLE", "ZERO",
    "f0dte_funnel_document", "funnel_outcome", "lane_document", "lane_funnel_executors", "lane_funnel_mode",
    "lane_funnel_recording", "note_o1_finding", "note_o3_assembly", "o1_funnel_document", "o3_build_summary",
    "o3_funnel_document", "os_funnel_document", "reason_class", "record_f0dte_lane_failed", "record_f0dte_lane_funnel",
    "record_o1_lane_funnel", "render_lane_funnel_line", "reset_lane_funnel_notes", "unbalanced_stages",
]
