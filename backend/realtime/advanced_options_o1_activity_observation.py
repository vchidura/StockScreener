"""G106 SP7 / O1 review F1 (Nov 21 2026): O1 is an activity observation, `REALTIME_V3_O1_ACTIVITY_OBSERVATION` on the
Options window.

Why (docs/g106/G106_O1_REVIEW_20261121.md): O1's trigger is "day volume / prior open interest >= 3" on a watched contract.
OPTION_PACKAGE_STRUCTURE_AND_STRATEGY_EVALUATION.md ("Activity And Volatility Observations") and
ADVANCED_OPTIONS_FLOW_POLICY.md ("Activity context across styles: observations are not trades") make that an observation:
it cannot supply legs, direction or a recommendation. The detector says so itself (`direction: None`,
`NONE_ACTIVITY_IS_NOT_AGGRESSOR_DIRECTION`); the executor then published every detection with a package as a trade alert
whose direction is the contract type. Nov 18-20 those alerts lost on every day; the direction gate's stock rule is right
48% of the time over 102 sessions, so a gate does not repair it.

Rule (policy `o1_activity_observation_v1`): after the floor, the gates, the episode rule, the direction gate and their
records, every O1 event that is still SELECTED becomes an OBSERVATION without a package (the payload - the finding - is
unchanged, so the stored observation is the detector's own document with `direction: null`). Detection is untouched: the
same contracts are detected under the same floor and gates. F0DTE rows (added to the O1 lane afterwards) and the OS1 / OS2
/ O3 lanes (which read O1's inputs, never its evaluations) are untouched.

Shadow package: the package the event would have been published with is not stored (an observation cannot carry one:
evidence, the page source and a table CHECK refuse it). It is written once per session, contract and variant to the
`O1_ACTIVITY_OBSERVATION_RECORD` lines as an `rt.alert_current`-shaped row, which `scripts/o1_shadow_alerts.py` turns into
an `--alerts-file` for `scripts/options_alert_outcomes.py`. So O1 outcomes stay measurable while nothing is published.

| OFF (default, unset, blank) | today's O1, byte for byte: no object, no line, no identity change |
| RECORD | O1 unchanged; the line(s) per window: counts and the shadow rows (what ON would stop publishing) |
| ON | the same line(s); every SELECTED O1 event becomes an OBSERVATION without a package; the policy hash joins the O1
       input identity |
ON fails closed: an error while building the record still demotes every SELECTED event. RECORD never changes an
evaluation. Any value but OFF, RECORD or ON stops the window service at start
(`scripts/run_advanced_options_v3_production.py`).

Known effects under ON: O1 writes no session alert, so the episode rule (which reads stored O1 alerts) sees no earlier
alert, and the lane funnel (recorded before this step) still names the pre-observation count as published.
"""
from __future__ import annotations

import json
import os
import sys
import threading
from collections import Counter
from dataclasses import replace
from datetime import date, datetime
from enum import Enum
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

from .contracts import canonical_sha256

O1_ACTIVITY_OBSERVATION_SETTING = "REALTIME_V3_O1_ACTIVITY_OBSERVATION"
O1_ACTIVITY_OBSERVATION_RECORD_EVENT = "O1_ACTIVITY_OBSERVATION_RECORD"
O1_ACTIVITY_OBSERVATION_RECORD_FAILED_EVENT = "O1_ACTIVITY_OBSERVATION_RECORD_FAILED"
RECORD_CONTRACT = "o1-activity-observation-record-v1"
SHADOW_LIFECYCLE = "SHADOW_NOT_PUBLISHED"
LINE_BYTE_LIMIT = 15000  # Docker splits a log line over 16 KiB
_EXCHANGE_ZONE = ZoneInfo("America/New_York")

O1_ACTIVITY_OBSERVATION_POLICY_DOCUMENT = {
    "version": "o1_activity_observation_v1",
    "design": "G106_O1_REVIEW_20261121_F1",
    "family": "VOLUME_OI_ANOMALY",
    "style": "ACTIVITY_CONTEXT_ACROSS_STYLES",
    "direction": "NONE_ACTIVITY_IS_NOT_AGGRESSOR_DIRECTION",
    "scope": "SELECTED_O1_EVENTS_AFTER_EVERY_O1_GATE_AND_RECORD_BEFORE_F0DTE",
    "output": "OBSERVATION_WITHOUT_PACKAGE_PAYLOAD_UNCHANGED",
    "shadow_package": "RECORD_LINE_ONCE_PER_SESSION_CONTRACT_AND_VARIANT_NEVER_STORED_NEVER_PUBLISHED",
    "trade_use": "SUPPORTING_EVIDENCE_FOR_AN_INDEPENDENTLY_SELECTED_CANDIDATE_ONLY",
    "on_failure": "ON_FAIL_CLOSED_OBSERVATION_RECORD_UNCHANGED",
    "execution_permission": False,
}
O1_ACTIVITY_OBSERVATION_POLICY_SHA256 = canonical_sha256(O1_ACTIVITY_OBSERVATION_POLICY_DOCUMENT)


class O1ActivityObservationMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def o1_activity_observation_mode(environ: Mapping[str, str] | None = None) -> O1ActivityObservationMode:
    """`REALTIME_V3_O1_ACTIVITY_OBSERVATION`; unset or blank is OFF. Anything but OFF, RECORD or ON (any case) raises."""
    raw = (os.environ if environ is None else environ).get(O1_ACTIVITY_OBSERVATION_SETTING)
    value = (raw or "").strip().upper() or O1ActivityObservationMode.OFF.value
    try:
        return O1ActivityObservationMode(value)
    except ValueError:
        raise ValueError(f"{O1_ACTIVITY_OBSERVATION_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def o1_activity_observation_identity(identity):
    """ON only: the policy hash joins the O1 input identity (it decides selection). OFF / RECORD: `identity` itself."""
    if o1_activity_observation_mode() is not O1ActivityObservationMode.ON:
        return identity
    return (*identity, ("O1_ACTIVITY_OBSERVATION", O1_ACTIVITY_OBSERVATION_POLICY_SHA256))


# --- the shadow row (pure) ------------------------------------------------------------------------------------------------

def _value(item):
    return getattr(item, "value", item)


def _package_direction(package) -> int:
    """As the alert row reads it today (projection `_alert_run_row`): a debit vertical's BUY leg, else the legs' sum,
    else +1. Kept only so the shadow outcome series continues the published one; it is not a thesis."""
    from .advanced_options_o1_debit_vertical import debit_vertical_structure

    structure = debit_vertical_structure(package)
    if structure is not None:
        return structure[1]
    total = 0
    for leg in package.legs:
        side, kind = _value(leg.side), _value(leg.contract_type)
        if side not in ("BUY", "SELL") or kind not in ("CALL", "PUT"):
            return 1
        total += (1 if side == "BUY" else -1) * (1 if kind == "CALL" else -1) * int(leg.ratio)
    return 1 if total > 0 else -1 if total < 0 else 1


def shadow_key(package) -> tuple[str, str]:
    """(long contract, variant): one shadow per contract and package shape, as one alert per contract today."""
    legs = package.legs
    return legs[0].contract_ticker, (f"O1_DEBIT_VERTICAL:{legs[1].contract_ticker}" if len(legs) == 2 else "")


def session_date_of(moment: datetime) -> date:
    return moment.astimezone(_EXCHANGE_ZONE).date()


def shadow_alert_row(evaluation, cutoff: datetime) -> dict:
    """The `rt.alert_current`-shaped row (`alert_id`, `event_id`, `alert_kind`, `lifecycle`, `projection`) of the package
    a SELECTED O1 event carried: what `options_alert_outcomes.alerts_from_rows` reads."""
    from .advanced_options_o1_debit_vertical import debit_vertical_structure

    package = evaluation.package
    contract, variant = shadow_key(package)
    structure = debit_vertical_structure(package)
    payload = evaluation.payload if isinstance(evaluation.payload, Mapping) else {}
    session = session_date_of(evaluation.observed_at)
    ratio = payload.get("volume_oi_ratio")
    return {
        "alert_id": f"O1-SHADOW:{session.isoformat()}:{contract}:{variant}",
        "event_id": str(evaluation.event_id),
        "alert_kind": "OPTION",
        "lifecycle": SHADOW_LIFECYCLE,
        "projection": {
            "session_date": session.isoformat(),
            "detector_id": "O1",
            "category": "O1",
            "underlyer": evaluation.underlyer,
            "direction": _package_direction(package),
            "direction_basis": "CONTRACT_TYPE_NOT_A_THESIS",
            "triggered_at": evaluation.observed_at.isoformat(),
            "first_selected_at": evaluation.observed_at.isoformat(),
            "scheduled_cycle": cutoff.isoformat(),
            "exit_deadline": None if package.exit_deadline is None else package.exit_deadline.isoformat(),
            "candidate_id": str(package.candidate_id),
            "hit_count": 1,
            "outcome_status": SHADOW_LIFECYCLE,
            "original_package": {
                "status": "SHADOW",
                "structure_type": None if structure is None else structure[0],
                "net_premium": str(package.entry_net_premium),
                "capital_at_risk": str(package.capital_at_risk),
                "market_data_time": package.entry_market_time.isoformat(),
                "legs": [
                    {
                        "leg_index": leg.leg_index,
                        "contract_id": leg.contract_id,
                        "contract_ticker": leg.contract_ticker,
                        "side": _value(leg.side),
                        "ratio": leg.ratio,
                        "multiplier": leg.multiplier,
                        "expiration_date": leg.expiration_date.isoformat(),
                        "strike": str(leg.strike),
                        "contract_type": _value(leg.contract_type),
                        "model_mark": str(leg.entry_mark),
                    }
                    for leg in package.legs
                ],
            },
            "observation": {
                "episode_id": None if payload.get("episode_id") is None else str(payload["episode_id"]),
                "volume_oi_ratio": None if ratio is None else str(ratio),
                "family": O1_ACTIVITY_OBSERVATION_POLICY_DOCUMENT["family"],
                "direction": None,
            },
        },
    }


# --- once per session, contract and variant (process state) ---------------------------------------------------------------

_LOCK = threading.Lock()
_LOGGED: dict[date, set[tuple[str, str]]] = {}


def _first_time(session: date, key: tuple[str, str]) -> bool:
    with _LOCK:
        for old in [held for held in _LOGGED if held < session]:
            del _LOGGED[old]
        seen = _LOGGED.setdefault(session, set())
        if key in seen:
            return False
        seen.add(key)
        return True


def reset_logged_shadows() -> None:
    """Tests: a fresh window process."""
    with _LOCK:
        _LOGGED.clear()


# --- the record -----------------------------------------------------------------------------------------------------------

def _is_o1_selected(evaluation) -> bool:
    if evaluation.selection_status != "SELECTED" or evaluation.package is None:
        return False
    payload = evaluation.payload
    # F0DTE rows ride the O1 lane; they are added after this step, and are never touched if one is present.
    return not (isinstance(payload, Mapping) and payload.get("contract") == "f0dte-evaluation-v1")


def observation_documents(evaluations: Sequence, cutoff: datetime, *, mode: O1ActivityObservationMode) -> list[dict]:
    """The window's line documents: one, or several when the new shadow rows do not fit one Docker line (never trimmed:
    a shadow row is the only copy of that package)."""
    selected = sorted((e for e in evaluations if _is_o1_selected(e)), key=lambda e: (e.observed_at, str(e.event_id)))
    statuses = Counter(e.selection_status for e in evaluations)
    by_type: Counter = Counter()
    first: dict[tuple[str, str], object] = {}
    for evaluation in selected:
        by_type[str(_value(evaluation.package.legs[0].contract_type))] += 1
        first.setdefault(shadow_key(evaluation.package), evaluation)
    rows, failures = [], Counter()
    for key, evaluation in first.items():
        try:
            row = shadow_alert_row(evaluation, cutoff)
        except Exception as error:  # noqa: BLE001 - one unreadable package never stops the others
            failures[f"SHADOW_ROW_FAILED:{type(error).__name__}"] += 1
            continue
        if _first_time(session_date_of(evaluation.observed_at), key):
            rows.append(row)
    base = {
        "contract": RECORD_CONTRACT,
        "mode": mode.value,
        "applied": mode is O1ActivityObservationMode.ON,
        "status": "OK",
        "cutoff": cutoff.isoformat(),
        "policy": O1_ACTIVITY_OBSERVATION_POLICY_DOCUMENT["version"],
        "policy_sha256": O1_ACTIVITY_OBSERVATION_POLICY_SHA256,
        "family": O1_ACTIVITY_OBSERVATION_POLICY_DOCUMENT["family"],
        "direction": None,
        "counts": {
            "events": len(evaluations),
            "selected_before": len(selected),
            "observations_before": statuses["OBSERVATION"],
            "not_selected": statuses["NOT_SELECTED"],
            "to_observation": len(selected) if mode is O1ActivityObservationMode.ON else 0,
            "shadow_contracts": len(first),
            "shadow_new": len(rows),
            "by_type": {kind: by_type[kind] for kind in ("CALL", "PUT")},
        },
        "failures": dict(sorted(failures.items())),
    }
    chunks: list[list[dict]] = [[]]
    for row in rows:
        trial = {**base, "part": 99, "parts": 99, "shadows": [*chunks[-1], row]}
        if chunks[-1] and len(json.dumps(trial, sort_keys=True, default=str)) > LINE_BYTE_LIMIT:
            chunks.append([])
        chunks[-1].append(row)
    return [{**base, "part": index + 1, "parts": len(chunks), "shadows": chunk} for index, chunk in enumerate(chunks)]


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stderr, flush=True)


class O1ActivityObservationRun:
    """One window's step. `apply` returns the evaluations to use (RECORD: unchanged) and logs the line(s). Never raises."""

    def __init__(self, mode: O1ActivityObservationMode):
        self.mode = mode

    @classmethod
    def for_window(cls) -> "O1ActivityObservationRun | None":
        """None when OFF. An invalid value raises (the window fails loudly; the service refuses to start with one)."""
        mode = o1_activity_observation_mode()
        return None if mode is O1ActivityObservationMode.OFF else cls(mode)

    def apply(self, evaluations: Sequence, cutoff: datetime) -> list:
        evaluations = list(evaluations)
        on = self.mode is O1ActivityObservationMode.ON
        try:
            for document in observation_documents(evaluations, cutoff, mode=self.mode):
                _print_line(O1_ACTIVITY_OBSERVATION_RECORD_EVENT, document)
        except Exception as error:  # noqa: BLE001 - the record never fails the window; ON still applies below
            try:
                _print_line(O1_ACTIVITY_OBSERVATION_RECORD_FAILED_EVENT, {
                    "contract": RECORD_CONTRACT, "mode": self.mode.value, "status": "RECORD_FAILED",
                    "cutoff": str(cutoff), "policy_sha256": O1_ACTIVITY_OBSERVATION_POLICY_SHA256, "applied": on,
                    "reason": f"{type(error).__name__}: {error}"[:200]})
            except Exception:  # noqa: BLE001
                pass
        if not on:
            return evaluations
        return [replace(e, selection_status="OBSERVATION", package=None) if _is_o1_selected(e) else e
                for e in evaluations]


# --- offline: the shadow rows back out of the window's log ----------------------------------------------------------------

def shadow_rows_from_log_lines(lines, *, session_date: date | None = None) -> tuple[list[dict], dict]:
    """(alert rows for `options_alert_outcomes --alerts-file`, counts) from window log lines (with or without a Docker
    timestamp prefix). One row per alert id (session, contract, variant): the earliest trigger wins, so a restarted
    window process (which logs a contract again) adds no second row."""
    token = O1_ACTIVITY_OBSERVATION_RECORD_EVENT + " "
    kept: dict[str, dict] = {}
    counts: Counter = Counter()
    for line in lines:
        at = line.find(token)
        if at < 0:
            continue
        counts["lines"] += 1
        try:
            document = json.loads(line[at + len(token):])
        except ValueError:
            counts["unreadable_lines"] += 1
            continue
        for row in document.get("shadows") or ():
            counts["shadow_rows"] += 1
            projection = row.get("projection") or {}
            if session_date is not None and projection.get("session_date") != session_date.isoformat():
                counts["other_session"] += 1
                continue
            held = kept.get(row["alert_id"])
            if held is None or projection.get("triggered_at", "") < held["projection"].get("triggered_at", ""):
                kept[row["alert_id"]] = row
    rows = sorted(kept.values(), key=lambda row: (row["projection"].get("triggered_at", ""), row["alert_id"]))
    counts["alerts"] = len(rows)
    return rows, dict(counts)


__all__ = [
    "shadow_rows_from_log_lines",
    "LINE_BYTE_LIMIT", "O1ActivityObservationMode", "O1ActivityObservationRun",
    "O1_ACTIVITY_OBSERVATION_POLICY_DOCUMENT", "O1_ACTIVITY_OBSERVATION_POLICY_SHA256",
    "O1_ACTIVITY_OBSERVATION_RECORD_EVENT", "O1_ACTIVITY_OBSERVATION_RECORD_FAILED_EVENT",
    "O1_ACTIVITY_OBSERVATION_SETTING", "SHADOW_LIFECYCLE", "o1_activity_observation_identity",
    "o1_activity_observation_mode", "observation_documents", "reset_logged_shadows", "session_date_of",
    "shadow_alert_row", "shadow_key",
]
