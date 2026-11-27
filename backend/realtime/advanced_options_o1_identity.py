"""G106 O1 identity split (Nov 19 2026), RECORD first: what kind of evidence each O1 detection carries.

Why (docs/g106/G106_DETECTOR_QUALITY_REVIEW_20261118.md section 2): O1 measures unusual activity (day volume over prior
open interest) more directly than trade direction; today every detection is published with the contract type as its
direction (call +1, put -1). On Nov 18 all 16 O1 alerts were bullish NVDA/MU calls into a -5% NVDA day (-18.2% mean to
the close). The review recommends three separate identities; this module records them for every O1 detection, changes
nothing, and gives the evidence to decide which identity (if any) may publish what.

`REALTIME_V3_O1_IDENTITY` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today's O1, byte for byte: no read, no line |
| RECORD | detections, selection, packages, identities, hashes and writes unchanged; one guarded read-only read per window
           (the 5m RTH bars of the underlyings of the window's O1 events at O1's ratio, see below) attached to the O1 lane
           (never in an identity), and one `O1_IDENTITY_RECORD {json}` line per window (sorted keys, < 15 kB) |
Anything else (ON included: labelling the published alert would need the alert writer, not built) and the window
service refuses to start (`scripts/run_advanced_options_v3_production.py`). Recording never fails the window: any
error is one `O1_IDENTITY_RECORD_FAILED {json}` line; a failed read is the line's `status` (flow still classified).

Scope: every detected O1 event of the window after the gates that are ON (the liquidity floor, the 0DTE gate): the O1
evaluations SELECTED or OBSERVATION (an event the floor or the 0DTE gate drops is NOT_SELECTED and is not classified).

The identities (policy `o1_identity_split_v1`, `O1_IDENTITY_POLICY_SHA256`; the thresholds are UNCALIBRATED SEEDS):
- `O1_ACTIVITY` - every detected event. Direction UNKNOWN unless supported by the declared information set, which is the
  event's own aggressor flow: BULLISH / BEARISH only when `O1_FLOW_DIRECTIONAL` is. Never the contract type.
- `O1_FLOW_DIRECTIONAL` - from the contract's stored prints (the AL7 read; since switch batch 2 retired the AL7 gate and
  its switch, the loader makes it whenever this record, the direction gate or the alert context is on; no tally =
  UNKNOWN `O1ID_FLOW_NOT_LOADED`). The recent verdict = the AL7 rule (ask >= 2x bid and >= $25k, the
  process's thresholds) over the 30 minutes before the event, BOUGHT / SOLD only with the coverage seed met (classified
  HIGH/MEDIUM ask + bid premium >= 30% of all premium: `coverage_verdict`, `o1_aggressor_coverage_record_v1`). BOUGHT ->
  the contract type's direction, SOLD -> the opposite. CONFLICT when the session verdict (same rule and seed, all prints
  of the session at or before the event) is the opposite side. UNKNOWN otherwise (low coverage, no dominant side, no
  recent prints, inputs unavailable). A SOLD classification is evidence about the likely aggressor side, not an
  instruction to sell the contract nor proof of unhedged intent. Complex prints (EXCLUDED_COMPLEX) are never directional
  evidence; their share of the premium is recorded on its own.
- `O1_STOCK_CONFIRMED` - an independently defined stock thesis (below) compatible with the option direction. The option
  direction = the flow direction when `O1_FLOW_DIRECTIONAL` is BULLISH / BEARISH (basis FLOW), else the published
  package's direction, the contract type (basis CONTRACT_TYPE). Same direction -> BULLISH / BEARISH; opposite -> CONFLICT
  (`O1ID_STOCK_AGAINST_FLOW` / `O1ID_STOCK_AGAINST_CONTRACT_TYPE`); no thesis or no stock data -> UNKNOWN.
  `with_package` says whether the thesis agrees with the published package (call +1 / put -1).

Stock thesis (one per underlying per window, at the window cutoff - the decision time - from bars known by it):
- bars: the underlying's final RTH 5m RAW bars known by the cutoff (`load_known_bar_revisions_cursor`, bar_end <= cutoff),
  this session and the prior one (the latest 160 keys from 7 days back);
- last = the close of the latest bar; vwap = the session's volume-weighted bar vwap (typical price when a bar has none);
  momentum = last over the close of the latest bar ending >= 30 minutes before the latest one; prior close = the last
  RTH 5m close of the prior session;
- BULLISH: last >= vwap + 10 bp AND momentum >= +15 bp; BEARISH: the mirror; NEUTRAL otherwise (at VWAP, flat, or VWAP
  side and momentum disagree); kind CONTINUATION when last is on the thesis side of the prior close, else REVERSAL;
- UNAVAILABLE: no bars, the latest bar ended more than 15 minutes before the cutoff, no bar 30 minutes before it this
  session (the first ~35 minutes), no volume, the name over the read cap (25), or the read failed.

The read (RECORD only, the window's own read-only loader transaction, in a savepoint): one statement for the underlyings'
stock instruments and one bar read, for the underlyings (at most 25) of the window's O1 events at O1's ratio (day volume
>= 3x prior OI, as the AL7 read). No event at the ratio: no SQL. It never fails the window.
"""
from __future__ import annotations

import json
import os
import sys
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time as clock_time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from time import monotonic
from typing import Iterable, Mapping, Sequence

from .advanced_options_o1_gates import (
    O1_AGGRESSOR_COVERAGE_MIN_CLASSIFIED_SHARE_PCT,
    O1_AGGRESSOR_COVERAGE_POLICY_DOCUMENT,
    O1_AGGRESSOR_COVERAGE_POLICY_SHA256,
    O1_AGGRESSOR_RECENT_WINDOW,
    classify_aggressor,
    coverage_verdict,
    days_to_expiration,
    o1_aggressor_side_policy,
    type_direction,
)
from .contracts import canonical_sha256

UTC = timezone.utc

O1_IDENTITY_SETTING = "REALTIME_V3_O1_IDENTITY"
O1_IDENTITY_RECORD_EVENT = "O1_IDENTITY_RECORD"
O1_IDENTITY_RECORD_FAILED_EVENT = "O1_IDENTITY_RECORD_FAILED"
RECORD_CONTRACT = "o1-identity-record-v1"
LINE_BYTE_LIMIT = 15000
_EVENTS_LISTED = 24
SAVEPOINT_NAME = "o1_identity_inputs"

O1_ACTIVITY, O1_FLOW_DIRECTIONAL, O1_STOCK_CONFIRMED = "O1_ACTIVITY", "O1_FLOW_DIRECTIONAL", "O1_STOCK_CONFIRMED"
IDENTITIES = (O1_ACTIVITY, O1_FLOW_DIRECTIONAL, O1_STOCK_CONFIRMED)
BULLISH, BEARISH, CONFLICT, UNKNOWN = "BULLISH", "BEARISH", "CONFLICT", "UNKNOWN"
NEUTRAL, UNAVAILABLE = "NEUTRAL", "UNAVAILABLE"
STATES = {O1_ACTIVITY: (BULLISH, BEARISH, UNKNOWN), O1_FLOW_DIRECTIONAL: (BULLISH, BEARISH, CONFLICT, UNKNOWN),
          O1_STOCK_CONFIRMED: (BULLISH, BEARISH, CONFLICT, UNKNOWN)}

# Reasons
O1ID_ACTIVITY_DIRECTION_UNSUPPORTED = "O1ID_ACTIVITY_DIRECTION_UNSUPPORTED"
O1ID_FLOW_NOT_LOADED = "O1ID_FLOW_NOT_LOADED"
O1ID_FLOW_INPUTS_UNAVAILABLE = "O1ID_FLOW_INPUTS_UNAVAILABLE"
O1ID_FLOW_RECENT_NOT_LOADED = "O1ID_FLOW_RECENT_NOT_LOADED"
O1ID_FLOW_RECENT_LOW_COVERAGE = "O1ID_FLOW_RECENT_LOW_COVERAGE"
O1ID_FLOW_RECENT_UNCLEAR = "O1ID_FLOW_RECENT_UNCLEAR"
O1ID_FLOW_RECENT_VS_SESSION = "O1ID_FLOW_RECENT_VS_SESSION"
O1ID_STOCK_NOT_LOADED = "O1ID_STOCK_NOT_LOADED"
O1ID_STOCK_INPUTS_UNAVAILABLE = "O1ID_STOCK_INPUTS_UNAVAILABLE"
O1ID_STOCK_NOT_READ_CAP = "O1ID_STOCK_NOT_READ_CAP"
O1ID_STOCK_NO_BARS = "O1ID_STOCK_NO_BARS"
O1ID_STOCK_BARS_STALE = "O1ID_STOCK_BARS_STALE"
O1ID_STOCK_TOO_EARLY = "O1ID_STOCK_TOO_EARLY"
O1ID_STOCK_NO_VOLUME = "O1ID_STOCK_NO_VOLUME"
O1ID_STOCK_AT_VWAP = "O1ID_STOCK_AT_VWAP"
O1ID_STOCK_FLAT = "O1ID_STOCK_FLAT"
O1ID_STOCK_VWAP_VS_MOMENTUM = "O1ID_STOCK_VWAP_VS_MOMENTUM"
O1ID_STOCK_UNAVAILABLE = "O1ID_STOCK_UNAVAILABLE"
O1ID_STOCK_NO_THESIS = "O1ID_STOCK_NO_THESIS"
O1ID_STOCK_AGAINST_FLOW = "O1ID_STOCK_AGAINST_FLOW"
O1ID_STOCK_AGAINST_CONTRACT_TYPE = "O1ID_STOCK_AGAINST_CONTRACT_TYPE"

# SEED thresholds (uncalibrated; named in the policy document, so the hash changes with any of them).
SEED_STOCK_VWAP_MARGIN_BP = 10
SEED_STOCK_MOMENTUM_MIN_BP = 15
SEED_STOCK_MOMENTUM_WINDOW = timedelta(minutes=30)
SEED_STOCK_MAX_BAR_AGE = timedelta(minutes=15)
STOCK_BAR_INTERVAL = "5m"
STOCK_BAR_LOOKBACK = timedelta(days=7)
STOCK_BAR_LATEST_KEYS = 160  # this session (<= 78 RTH 5m bars) and the prior one
STOCK_READ_MAX_UNDERLYINGS = 25

O1_IDENTITY_POLICY_DOCUMENT = {
    "version": "o1_identity_split_v1",
    "applied": False,
    "thresholds": "UNCALIBRATED_SEEDS",
    "scope": "O1_EVALUATIONS_SELECTED_OR_OBSERVATION_AFTER_THE_GATES_THAT_ARE_ON",
    "identities": {
        O1_ACTIVITY: "EVERY_DETECTED_EVENT_DIRECTION_FROM_O1_FLOW_DIRECTIONAL_WHEN_DIRECTIONAL_ELSE_UNKNOWN_NEVER_TYPE",
        O1_FLOW_DIRECTIONAL: ("RECENT_COVERAGE_VERDICT_BOUGHT_IS_TYPE_SOLD_IS_OPPOSITE_CONFLICT_WHEN_SESSION_COVERAGE_"
                              "VERDICT_IS_THE_OPPOSITE_SIDE_ELSE_UNKNOWN"),
        O1_STOCK_CONFIRMED: ("STOCK_THESIS_EQUALS_OPTION_DIRECTION_FLOW_WHEN_DIRECTIONAL_ELSE_CONTRACT_TYPE_CONFLICT_"
                             "WHEN_OPPOSITE_UNKNOWN_WHEN_NEUTRAL_OR_UNAVAILABLE"),
    },
    "flow": {
        "prints": "THE_AL7_READ_STORED_INCLUDED_REVISION_1_PRINTS_OF_THE_CONTRACT_THIS_SESSION_AT_OR_BEFORE_THE_EVENT",
        "aggressor_rule": "THE_PROCESS_AL7_POLICY_ITS_SHA256_ON_EACH_LINE",
        "coverage_policy": O1_AGGRESSOR_COVERAGE_POLICY_DOCUMENT["version"],
        "seed_coverage_min_classified_share_pct": O1_AGGRESSOR_COVERAGE_MIN_CLASSIFIED_SHARE_PCT,
        "recent_window_seconds": int(O1_AGGRESSOR_RECENT_WINDOW.total_seconds()),
        "complex_prints": "NEVER_DIRECTIONAL_EVIDENCE_SHARE_RECORDED_SEPARATELY",
        "sold_side": "EVIDENCE_OF_THE_LIKELY_AGGRESSOR_SIDE_NOT_AN_INSTRUCTION_TO_SELL",
    },
    "stock_thesis": {
        "bars": "FINAL_RTH_5M_RAW_UNADJUSTED_KNOWN_BY_THE_WINDOW_CUTOFF_THIS_AND_THE_PRIOR_SESSION",
        "evaluated_at": "THE_WINDOW_CUTOFF",
        "last": "CLOSE_OF_THE_LATEST_BAR",
        "vwap": "SESSION_VOLUME_WEIGHTED_BAR_VWAP_TYPICAL_PRICE_WHEN_MISSING",
        "momentum": "LAST_OVER_THE_CLOSE_OF_THE_LATEST_BAR_ENDING_AT_LEAST_THE_WINDOW_BEFORE_THE_LATEST",
        "prior_close": "LAST_RTH_5M_CLOSE_OF_THE_PRIOR_SESSION",
        "bullish": "LAST_AT_LEAST_VWAP_PLUS_MARGIN_AND_MOMENTUM_AT_LEAST_PLUS_MINIMUM",
        "bearish": "LAST_AT_MOST_VWAP_MINUS_MARGIN_AND_MOMENTUM_AT_MOST_MINUS_MINIMUM",
        "kind": "CONTINUATION_WHEN_LAST_IS_ON_THE_THESIS_SIDE_OF_THE_PRIOR_CLOSE_ELSE_REVERSAL",
        "seed_vwap_margin_bp": SEED_STOCK_VWAP_MARGIN_BP,
        "seed_momentum_min_bp": SEED_STOCK_MOMENTUM_MIN_BP,
        "seed_momentum_window_seconds": int(SEED_STOCK_MOMENTUM_WINDOW.total_seconds()),
        "seed_max_bar_age_seconds": int(SEED_STOCK_MAX_BAR_AGE.total_seconds()),
        "read_max_underlyings": STOCK_READ_MAX_UNDERLYINGS,
        "read_latest_keys": STOCK_BAR_LATEST_KEYS,
    },
    "execution_permission": False,
}
O1_IDENTITY_POLICY_SHA256 = canonical_sha256(O1_IDENTITY_POLICY_DOCUMENT)


class O1IdentityMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def o1_identity_mode(environ: Mapping[str, str] | None = None) -> O1IdentityMode:
    """`REALTIME_V3_O1_IDENTITY`; unset or blank is OFF. Anything but OFF or RECORD (any case) raises."""
    raw = (os.environ if environ is None else environ).get(O1_IDENTITY_SETTING)
    value = (raw or "").strip().upper() or O1IdentityMode.OFF.value
    try:
        return O1IdentityMode(value)
    except ValueError:
        raise ValueError(f"{O1_IDENTITY_SETTING} must be OFF or RECORD, not {raw!r}") from None


# --- inputs (RECORD: the loader's guarded read) ----------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class O1IdentityBar:
    session_date: date
    bar_end: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    vwap: Decimal | None = None


@dataclass(frozen=True, slots=True)
class O1IdentityInputs:
    """The 5m RTH bars (this session and the prior one) of the underlyings of the window's O1 events at O1's ratio, known
    by the cutoff. `inputs_reason` is set when the read failed (then `bars` is empty)."""

    session_date: date
    cutoff: datetime
    bars: Mapping[str, tuple[O1IdentityBar, ...]] = field(default_factory=dict)
    underlyings: tuple[str, ...] = ()
    not_read: tuple[str, ...] = ()
    inputs_reason: str | None = None
    read_ms: int | None = None


_INSTRUMENTS_SQL = (
    "SELECT instrument_id,security_id::text AS security_id FROM rt.instruments "
    "WHERE security_id=ANY(%s::uuid[]) AND contract_id IS NULL"
)


def _at_ratio(source) -> bool:
    from options.dual_origin import ACTIVITY_POLICY

    oi, volume = source.open_interest, source.day_volume
    return bool(oi) and volume is not None and int(volume) >= ACTIVITY_POLICY.minimum_volume_oi_ratio * int(oi)


def load_o1_identity_inputs_guarded(cursor, plan, invocations: Iterable) -> O1IdentityInputs:
    """RECORD: one guarded read (a savepoint in the loader's read-only transaction): the stock instruments of the
    underlyings of the O1 events at O1's ratio, then their 5m RTH bars. No such event: no SQL. Never raises."""
    session_date = date.fromisoformat(str(plan.control_plane.session_date))
    cutoff = plan.cutoff
    names: dict[str, str] = {}
    for invocation in invocations:
        source = invocation.source
        if _at_ratio(source):
            names.setdefault(str(source.underlyer).upper(), str(source.security_id))
    if not names:
        return O1IdentityInputs(session_date, cutoff)
    ordered = sorted(names)
    read, not_read = tuple(ordered[:STOCK_READ_MAX_UNDERLYINGS]), tuple(ordered[STOCK_READ_MAX_UNDERLYINGS:])
    started = monotonic()
    try:
        cursor.execute(f"SAVEPOINT {SAVEPOINT_NAME}")
    except Exception as error:  # noqa: BLE001
        return O1IdentityInputs(session_date, cutoff, underlyings=read, not_read=not_read,
                                inputs_reason=type(error).__name__)
    try:
        from .equity_bar_repository import load_known_bar_revisions_cursor

        by_security = {names[name]: name for name in read}
        cursor.execute(_INSTRUMENTS_SQL, (sorted(by_security),))
        instruments = {int(row["instrument_id"]): by_security[str(row["security_id"])]
                       for row in cursor.fetchall() if str(row["security_id"]) in by_security}
        day = datetime.combine(session_date, clock_time(0), tzinfo=UTC)
        loaded = load_known_bar_revisions_cursor(
            cursor, instrument_ids=tuple(sorted(instruments)), interval=STOCK_BAR_INTERVAL, basis="RAW_UNADJUSTED",
            known_by=cutoff, start=day - STOCK_BAR_LOOKBACK, end=cutoff, scopes=("RTH",),
            latest=STOCK_BAR_LATEST_KEYS,
        ) if instruments else {}
        best: dict[str, dict[datetime, tuple]] = {}
        for instrument_id, rows in loaded.items():
            name = instruments.get(int(instrument_id))
            for row in rows:
                if name is None or not row["is_final"] or row["bar_end"] > cutoff:
                    continue
                bar = O1IdentityBar(
                    session_date=date.fromisoformat(str(row["session_date"])), bar_end=row["bar_end"],
                    open=Decimal(str(row["open_price"])), high=Decimal(str(row["high_price"])),
                    low=Decimal(str(row["low_price"])), close=Decimal(str(row["close_price"])),
                    volume=Decimal(str(row["volume"])),
                    vwap=None if row.get("vwap") is None else Decimal(str(row["vwap"])))
                held = best.setdefault(name, {}).get(row["bar_end"])
                if held is None or row["observed_at"] > held[0]:
                    best[name][row["bar_end"]] = (row["observed_at"], bar)
    except Exception as error:  # noqa: BLE001
        try:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {SAVEPOINT_NAME}")
        except Exception:  # noqa: BLE001
            pass
        return O1IdentityInputs(session_date, cutoff, underlyings=read, not_read=not_read,
                                inputs_reason=f"{type(error).__name__}: {error}"[:160])
    try:
        cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")
    except Exception as error:  # noqa: BLE001
        return O1IdentityInputs(session_date, cutoff, underlyings=read, not_read=not_read,
                                inputs_reason=f"RELEASE:{type(error).__name__}")
    bars = {name: tuple(bar for _end, (_observed, bar) in sorted(rows.items())) for name, rows in best.items()}
    return O1IdentityInputs(session_date, cutoff, bars, read, not_read,
                            read_ms=int((monotonic() - started) * 1000))


def attach_o1_identity_inputs(cursor, plan, lane):
    """The loader's hook: OFF (or an invalid value: the start check refuses it; the executor's line says why) returns the
    lane as it is and reads nothing; RECORD attaches the read (`o1_identity`, never in an identity). Never raises."""
    try:
        if o1_identity_mode() is O1IdentityMode.OFF or lane.blocked_reason_codes:
            return lane
        return replace(lane, o1_identity=load_o1_identity_inputs_guarded(cursor, plan, lane.invocations))
    except Exception:  # noqa: BLE001 - the record says the stock inputs were not loaded
        return lane


# --- the rules (pure) ----------------------------------------------------------------------------------------------------

def _bp(value: Decimal, base: Decimal) -> float:
    return float((value / base - 1) * 10_000)


def _sign(value: float, threshold: float) -> int:
    return 1 if value >= threshold else -1 if value <= -threshold else 0


def _direction_state(direction: int | None) -> str:
    return BULLISH if direction == 1 else BEARISH if direction == -1 else UNKNOWN


@dataclass(frozen=True, slots=True)
class StockThesis:
    state: str  # BULLISH / BEARISH / NEUTRAL / UNAVAILABLE
    direction: int | None = None
    kind: str | None = None  # CONTINUATION / REVERSAL / None (no prior close)
    reasons: tuple[str, ...] = ()
    features: Mapping[str, object] = field(default_factory=dict)

    def document(self) -> dict:
        return {"state": self.state, "direction": self.direction, "kind": self.kind, "reasons": list(self.reasons),
                **self.features}


def stock_thesis(bars: Sequence[O1IdentityBar], *, session_date: date, at: datetime) -> StockThesis:
    """The underlying's thesis at `at` (the window cutoff) from its 5m RTH bars (see the module doc)."""
    bars = sorted((bar for bar in bars if bar.bar_end <= at), key=lambda bar: bar.bar_end)
    today = [bar for bar in bars if bar.session_date == session_date]
    prior = [bar for bar in bars if bar.session_date < session_date]
    if not today:
        return StockThesis(UNAVAILABLE, reasons=(O1ID_STOCK_NO_BARS,), features={"bars_today": 0})
    latest = today[-1]
    features: dict[str, object] = {"bars_today": len(today), "bar_end": latest.bar_end.isoformat(),
                                   "last": str(latest.close)}
    if at - latest.bar_end > SEED_STOCK_MAX_BAR_AGE:
        return StockThesis(UNAVAILABLE, reasons=(O1ID_STOCK_BARS_STALE,), features=features)
    reference = [bar for bar in today if bar.bar_end <= latest.bar_end - SEED_STOCK_MOMENTUM_WINDOW]
    if not reference:
        return StockThesis(UNAVAILABLE, reasons=(O1ID_STOCK_TOO_EARLY,), features=features)
    volume = sum((bar.volume for bar in today), Decimal(0))
    if volume <= 0:
        return StockThesis(UNAVAILABLE, reasons=(O1ID_STOCK_NO_VOLUME,), features=features)
    vwap = sum(((bar.vwap if bar.vwap is not None else (bar.high + bar.low + bar.close) / 3) * bar.volume
                for bar in today), Decimal(0)) / volume
    gap_bp, momentum_bp = _bp(latest.close, vwap), _bp(latest.close, reference[-1].close)
    prior_close = prior[-1].close if prior else None
    session_bp = None if prior_close is None or not prior_close else _bp(latest.close, prior_close)
    features.update({
        "vwap": str(vwap.quantize(Decimal("0.0001"))), "vwap_gap_bp": round(gap_bp, 1),
        "momentum_bp": round(momentum_bp, 1), "momentum_from": reference[-1].bar_end.isoformat(),
        "prior_close": None if prior_close is None else str(prior_close),
        "session_bp": None if session_bp is None else round(session_bp, 1),
    })
    side, momentum = _sign(gap_bp, SEED_STOCK_VWAP_MARGIN_BP), _sign(momentum_bp, SEED_STOCK_MOMENTUM_MIN_BP)
    if side and side == momentum:
        kind = None if session_bp is None else "CONTINUATION" if session_bp * side > 0 else "REVERSAL"
        return StockThesis(_direction_state(side), side, kind, (), features)
    reasons = tuple(reason for reason, hit in ((O1ID_STOCK_AT_VWAP, not side), (O1ID_STOCK_FLAT, not momentum),
                                               (O1ID_STOCK_VWAP_VS_MOMENTUM, bool(side and momentum)))
                    if hit)
    return StockThesis(NEUTRAL, reasons=reasons, features=features)


def unavailable_thesis(reason: str) -> StockThesis:
    return StockThesis(UNAVAILABLE, reasons=(reason,))


def _share(part: Decimal, whole: Decimal) -> str | None:
    return None if whole <= 0 else str((part / whole).quantize(Decimal("0.0001")))


def _tally_inputs(tally, policy) -> dict:
    aggressor_class, reasons = classify_aggressor(tally, policy)
    classified, total = tally.ask_premium + tally.bid_premium, tally.total_premium
    return {
        "class": aggressor_class, "class_reasons": list(reasons),
        "verdict": coverage_verdict(aggressor_class, classified, total), "prints": tally.prints,
        "ask": str(tally.ask_premium), "bid": str(tally.bid_premium), "total": str(total),
        "classified_share": _share(classified, total), "inside_share": _share(tally.inside_premium, total),
        "complex_share": _share(tally.complex_premium, total),
    }


def flow_identity(tally, contract_type: str, policy) -> dict:
    """`O1_FLOW_DIRECTIONAL` of one event from its AL7 tally (with `recent`), under the process's AL7 policy."""
    if tally is None:
        return {"state": UNKNOWN, "direction": None, "reasons": [O1ID_FLOW_NOT_LOADED], "session": None, "recent": None}
    if tally.inputs_reason is not None:
        return {"state": UNKNOWN, "direction": None, "reasons": [O1ID_FLOW_INPUTS_UNAVAILABLE],
                "session": {"inputs_reason": tally.inputs_reason}, "recent": None}
    session = _tally_inputs(tally, policy)
    recent_window = getattr(tally, "recent", None)
    if recent_window is None:
        return {"state": UNKNOWN, "direction": None, "reasons": [O1ID_FLOW_RECENT_NOT_LOADED], "session": session,
                "recent": None}
    recent = _tally_inputs(recent_window.tally, policy)
    recent["window_start"] = recent_window.start.isoformat()
    verdict = recent["verdict"]
    if verdict in ("BOUGHT", "SOLD"):
        if session["verdict"] in ("BOUGHT", "SOLD") and session["verdict"] != verdict:
            state, direction, reasons = CONFLICT, None, [O1ID_FLOW_RECENT_VS_SESSION]
        else:
            direction = type_direction(contract_type) * (1 if verdict == "BOUGHT" else -1)
            state, reasons = _direction_state(direction), []
    elif verdict == "UNCLEAR_LOW_COVERAGE":
        state, direction, reasons = UNKNOWN, None, [O1ID_FLOW_RECENT_LOW_COVERAGE]
    else:
        state, direction, reasons = UNKNOWN, None, [O1ID_FLOW_RECENT_UNCLEAR, *recent["class_reasons"]]
    return {"state": state, "direction": direction, "reasons": reasons, "session": session, "recent": recent}


def activity_identity(flow: Mapping[str, object]) -> dict:
    """`O1_ACTIVITY`: the flow's direction when it is directional (supported), else UNKNOWN - never the contract type."""
    if flow["state"] in (BULLISH, BEARISH):
        return {"state": flow["state"], "direction": flow["direction"], "supported_by": "FLOW", "reasons": []}
    return {"state": UNKNOWN, "direction": None, "supported_by": None,
            "reasons": [O1ID_ACTIVITY_DIRECTION_UNSUPPORTED, *flow["reasons"]]}


def stock_identity(thesis: StockThesis, flow: Mapping[str, object], contract_type: str) -> dict:
    """`O1_STOCK_CONFIRMED`: the stock thesis against the option direction (flow when directional, else the type)."""
    package = type_direction(contract_type)
    if flow["state"] in (BULLISH, BEARISH):
        option_direction, basis = flow["direction"], "FLOW"
    else:
        option_direction, basis = package, "CONTRACT_TYPE"
    document = {"basis": basis, "option_direction": option_direction, "thesis": thesis.state,
                "thesis_kind": thesis.kind, "with_package": None if thesis.direction is None
                else thesis.direction == package}
    if thesis.state == UNAVAILABLE:
        return {**document, "state": UNKNOWN, "direction": None, "reasons": [O1ID_STOCK_UNAVAILABLE, *thesis.reasons]}
    if thesis.state == NEUTRAL:
        return {**document, "state": UNKNOWN, "direction": None, "reasons": [O1ID_STOCK_NO_THESIS, *thesis.reasons]}
    if thesis.direction == option_direction:
        return {**document, "state": thesis.state, "direction": thesis.direction, "reasons": []}
    reason = O1ID_STOCK_AGAINST_FLOW if basis == "FLOW" else O1ID_STOCK_AGAINST_CONTRACT_TYPE
    return {**document, "state": CONFLICT, "direction": None, "reasons": [reason]}


# --- the record ----------------------------------------------------------------------------------------------------------

def _theses(inputs: O1IdentityInputs | None, names: Iterable[str]) -> tuple[dict[str, StockThesis], str]:
    names = sorted(set(names))
    if inputs is None:
        return {name: unavailable_thesis(O1ID_STOCK_NOT_LOADED) for name in names}, (
            "STOCK_INPUTS_NOT_LOADED" if names else "OK")
    if inputs.inputs_reason is not None:
        return ({name: unavailable_thesis(O1ID_STOCK_INPUTS_UNAVAILABLE) for name in names},
                f"STOCK_INPUTS_UNAVAILABLE:{inputs.inputs_reason}")
    theses = {}
    for name in names:
        if name in inputs.not_read:
            theses[name] = unavailable_thesis(O1ID_STOCK_NOT_READ_CAP)
        elif name not in inputs.underlyings:
            theses[name] = unavailable_thesis(O1ID_STOCK_NOT_LOADED)
        else:
            theses[name] = stock_thesis(inputs.bars.get(name, ()), session_date=inputs.session_date, at=inputs.cutoff)
    return theses, "OK"


def _summary(events: Sequence[dict]) -> dict:
    return {identity: {state: sum(1 for e in events if e[identity]["state"] == state) for state in STATES[identity]}
            for identity in IDENTITIES}


def _event_line(event: dict) -> dict:
    """The listed form of one event (compact: the inputs that decided each identity)."""
    flow = event[O1_FLOW_DIRECTIONAL]

    def side(block):
        if not block:
            return block
        keys = ("class", "verdict", "prints", "ask", "bid", "total", "classified_share", "complex_share",
                "inputs_reason")
        return {key: block[key] for key in keys if key in block}

    stock = event[O1_STOCK_CONFIRMED]
    return {
        "event_id": event["event_id"], "underlyer": event["underlyer"], "contract": event["contract"],
        "type": event["type"], "dte": event["dte"], "observed_at": event["observed_at"],
        "selection": event["selection"], "package_direction": event["package_direction"],
        "activity": {"state": event[O1_ACTIVITY]["state"], "reasons": event[O1_ACTIVITY]["reasons"]},
        "flow": {"state": flow["state"], "reasons": flow["reasons"], "session": side(flow["session"]),
                 "recent": side(flow["recent"])},
        "stock": {key: stock[key] for key in ("state", "reasons", "basis", "thesis", "thesis_kind", "with_package")},
    }


def _fit(document: dict) -> dict:
    """Keep the line under LINE_BYTE_LIMIT: the event list shrinks, every count stays whole; `truncated` says so."""
    def size():
        return len(json.dumps(document, sort_keys=True, default=str))

    while size() > LINE_BYTE_LIMIT and document["events"]:
        document["events"] = document["events"][:max(0, len(document["events"]) - 2)]
        document["events_listed"] = len(document["events"])
        document["truncated"] = True
    return document


def o1_identity_document(*, cutoff: datetime, evaluations: Sequence, invocations: Sequence,
                         inputs: O1IdentityInputs | None, aggressor_policy=None) -> dict:
    """The one O1_IDENTITY_RECORD document of a window (pure). `aggressor_policy`: the process's AL7 policy (needed only
    when an event carries a tally)."""
    by_event = {invocation.event_id: invocation for invocation in invocations}
    detected = [e for e in evaluations
                if e.event_id in by_event and e.selection_status in ("SELECTED", "OBSERVATION")]
    theses, status = _theses(inputs, (by_event[e.event_id].source.underlyer.upper() for e in detected))
    events = []
    for evaluation in sorted(detected, key=lambda item: (item.observed_at, str(item.event_id))):
        invocation = by_event[evaluation.event_id]
        source = invocation.source
        tally = getattr(invocation, "aggressor", None)
        if tally is not None and aggressor_policy is None:
            aggressor_policy = o1_aggressor_side_policy()
        flow = flow_identity(tally, source.contract_type, aggressor_policy)
        events.append({
            "event_id": str(evaluation.event_id), "underlyer": source.underlyer.upper(),
            "contract": source.contract_ticker, "type": source.contract_type, "dte": days_to_expiration(source),
            "observed_at": evaluation.observed_at.isoformat(), "selection": evaluation.selection_status,
            "package_direction": type_direction(source.contract_type),
            O1_ACTIVITY: activity_identity(flow), O1_FLOW_DIRECTIONAL: flow,
            O1_STOCK_CONFIRMED: stock_identity(theses[source.underlyer.upper()], flow, source.contract_type),
        })
    selected = [e for e in events if e["selection"] == "SELECTED"]
    listed = sorted(events, key=lambda e: (e["selection"] != "SELECTED", e["observed_at"], e["event_id"]))
    document = {
        "contract": RECORD_CONTRACT,
        "mode": O1IdentityMode.RECORD.value,
        "applied": False,
        "status": status,
        "policy": O1_IDENTITY_POLICY_DOCUMENT["version"],
        "policy_sha256": O1_IDENTITY_POLICY_SHA256,
        "aggressor_policy_sha256": None if aggressor_policy is None else aggressor_policy.sha256,
        "coverage_policy_sha256": O1_AGGRESSOR_COVERAGE_POLICY_SHA256,
        "cutoff": cutoff.isoformat(),
        "stock_at": None if inputs is None else inputs.cutoff.isoformat(),
        "stock_read_ms": None if inputs is None else inputs.read_ms,
        "o1_events": len(invocations),
        "detected": len(events),
        "selected": len(selected),
        "summary": _summary(events),
        "selected_summary": _summary(selected),
        "with_package": {
            "stock_thesis_agrees": sum(e[O1_STOCK_CONFIRMED]["with_package"] is True for e in events),
            "stock_thesis_opposes": sum(e[O1_STOCK_CONFIRMED]["with_package"] is False for e in events),
            "flow_opposes": sum(e[O1_FLOW_DIRECTIONAL]["direction"] == -e["package_direction"] for e in events),
        },
        "reasons": {identity: dict(sorted(Counter(r for e in events for r in e[identity]["reasons"]).items()))
                    for identity in IDENTITIES},
        "stock": {name: thesis.document() for name, thesis in sorted(theses.items())},
        "events_listed": min(len(listed), _EVENTS_LISTED),
        "events": [_event_line(e) for e in listed[:_EVENTS_LISTED]],
    }
    return _fit(document)


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stderr, flush=True)


def record_o1_identity(cutoff: datetime, evaluations: Sequence, lane) -> None:
    """The O1 executor's hook, after every gate: OFF = nothing (no work, no line); RECORD = one O1_IDENTITY_RECORD line.
    Changes nothing; never raises (any error: one O1_IDENTITY_RECORD_FAILED line)."""
    try:
        if o1_identity_mode() is O1IdentityMode.OFF:
            return
        document = o1_identity_document(cutoff=cutoff, evaluations=list(evaluations),
                                        invocations=tuple(lane.invocations),
                                        inputs=getattr(lane, "o1_identity", None))
        _print_line(O1_IDENTITY_RECORD_EVENT, document)
    except Exception as error:  # noqa: BLE001 - the record never fails the window
        try:
            _print_line(O1_IDENTITY_RECORD_FAILED_EVENT, {
                "contract": RECORD_CONTRACT, "status": "RECORD_FAILED", "cutoff": str(cutoff),
                "policy_sha256": O1_IDENTITY_POLICY_SHA256, "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass


__all__ = [
    "BEARISH", "BULLISH", "CONFLICT", "IDENTITIES", "LINE_BYTE_LIMIT", "NEUTRAL", "O1IdentityBar", "O1IdentityInputs",
    "O1IdentityMode", "O1_ACTIVITY", "O1_FLOW_DIRECTIONAL", "O1_IDENTITY_POLICY_DOCUMENT", "O1_IDENTITY_POLICY_SHA256",
    "O1_IDENTITY_RECORD_EVENT", "O1_IDENTITY_RECORD_FAILED_EVENT", "O1_IDENTITY_SETTING", "O1_STOCK_CONFIRMED",
    "SEED_STOCK_MAX_BAR_AGE", "SEED_STOCK_MOMENTUM_MIN_BP", "SEED_STOCK_MOMENTUM_WINDOW", "SEED_STOCK_VWAP_MARGIN_BP",
    "StockThesis", "UNAVAILABLE", "UNKNOWN", "activity_identity", "attach_o1_identity_inputs", "flow_identity",
    "load_o1_identity_inputs_guarded", "o1_identity_document", "o1_identity_mode", "record_o1_identity",
    "stock_identity", "stock_thesis",
]
