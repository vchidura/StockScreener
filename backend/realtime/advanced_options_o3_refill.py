"""G106 O3 refill (Nov 19 2026): refill O3's credit-vertical shortlist after a failed candidate, RECORD first.

Why (G106_DETECTOR_QUALITY_REVIEW_20261118 section 3, O3): `select_o3_candidates` keeps the best 2 verticals per
underlying by credit/width and counts the rest as O3_CANDIDATE_BOUND; the producer (`assemble_o3_inputs`) then checks
dated activity source, leg valuation, mark staleness, the canonical trend decision, structural levels and O3 itself
(structural invalidation), and a failed candidate is never replaced. SPY puts 585/588/591/594/597 with invalidation at
593: 597/594 and 594/591 take both slots and both fail, while 591/588 and 588/585 pass and are never tried.

The refill: per underlying, the same ordered list (credit/width, then return on risk, then identity: credit/width and
return on risk are monotonic transforms for these spreads, no new ranking factor) oversampled to 8, walked from the
top through every existing check until 2 candidates pass or the list or the work budget is exhausted. The per-
(underlying, window) stock and levels caches of the producer are shared. Confirmed records are ranked 1..2 in walk
order.

`REALTIME_V3_O3_REFILL` on the Options window (`realtime-v3-options-p8-window`, where `produce_o3_inputs` runs):
| OFF (default, unset, blank) | today, byte for byte: no extra work, no line |
| RECORD | today's records, writes and log line unchanged; after today's pass the walk runs on the oversampled list,
           reusing today's outcomes for today's two picks, inside a savepoint, persisting nothing; one
           `O3_REFILL_RECORD {json}` line per run. Any failure is one `O3_REFILL_RECORD_FAILED {json}` line; it never
           raises into the producer or the window |
| ON | the persisted O3 records come from the walk (ranks 1..2 in walk order); same line with `applied: true` |
Anything else and the window service refuses to start (never silently OFF).

Budget (policy `o3_refill_v1`, hash in every line): only the walk's evaluations below today's picks (position > 2)
count; their cumulative time per window is bounded by 2000 ms, checked before each one (one evaluation in flight may
finish past it). When it is spent the rest is not tried (`budget_hit`, `unwalked`); under ON today's two picks of every
underlying are still evaluated as today.
"""
from __future__ import annotations

import json
import os
import sys
import time
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Callable, Literal, Mapping, Sequence

from pydantic import Field

from equity.behavior import Contract

O3_REFILL_SETTING = "REALTIME_V3_O3_REFILL"
O3_REFILL_RECORD_EVENT = "O3_REFILL_RECORD"
O3_REFILL_RECORD_FAILED_EVENT = "O3_REFILL_RECORD_FAILED"
RECORD_CONTRACT = "o3-refill-record-v1"
LINE_BYTE_LIMIT = 15000  # Docker splits a log line over 16 KiB
SAVEPOINT_NAME = "o3_refill_record"


class O3RefillMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def o3_refill_mode(environ: Mapping[str, str] | None = None) -> O3RefillMode:
    """`REALTIME_V3_O3_REFILL`; unset or blank is OFF. Anything but OFF, RECORD or ON raises (never silently OFF)."""
    raw = (os.environ if environ is None else environ).get(O3_REFILL_SETTING)
    value = (raw or "").strip().upper() or O3RefillMode.OFF.value
    try:
        return O3RefillMode(value)
    except ValueError:
        raise ValueError(f"{O3_REFILL_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def o3_refill_mode_or_off() -> O3RefillMode:
    """The producer's read: the service start already refused an invalid value, so a window never fails on it."""
    try:
        return o3_refill_mode()
    except Exception:  # noqa: BLE001
        return O3RefillMode.OFF


class O3RefillPolicy(Contract):
    """G106 O3 refill: walk an oversampled shortlist until `keep` candidates pass every existing check."""

    version: Literal["o3_refill_v1"] = "o3_refill_v1"
    ordering: Literal["CREDIT_TO_WIDTH_DESC_RETURN_ON_RISK_DESC_IDENTITY_ASC"] = (
        "CREDIT_TO_WIDTH_DESC_RETURN_ON_RISK_DESC_IDENTITY_ASC")
    oversample_per_underlying: int = Field(default=8, ge=1, strict=True)
    keep_confirmed_per_underlying: int = Field(default=2, ge=1, strict=True)
    checks: Literal["EVERY_EXISTING_O3_PRODUCER_CHECK"] = "EVERY_EXISTING_O3_PRODUCER_CHECK"
    stop_rule: Literal["KEEP_CONFIRMED_OR_LIST_OR_BUDGET_EXHAUSTED"] = "KEEP_CONFIRMED_OR_LIST_OR_BUDGET_EXHAUSTED"
    refill_budget_ms: int = Field(default=2000, ge=1, strict=True)
    budget_scope: Literal["CUMULATIVE_EVALUATIONS_BELOW_TODAYS_PICKS_PER_WINDOW"] = (
        "CUMULATIVE_EVALUATIONS_BELOW_TODAYS_PICKS_PER_WINDOW")
    rank_rule: Literal["CONFIRMED_IN_WALK_ORDER_FROM_1"] = "CONFIRMED_IN_WALK_ORDER_FROM_1"
    execution_permission: Literal[False] = False


O3_REFILL_POLICY = O3RefillPolicy()


# --- the walk (pure but for the evaluate callable) ---------------------------------------------------------------------

@dataclass
class RefillUnderlying:
    underlying: str
    available: int  # verticals in the oversampled list
    tried: int = 0  # walked positions (today's reused outcomes included)
    evaluated: int = 0  # evaluations run by the walk itself
    confirmed: list = field(default_factory=list)  # (position, ranked vertical, record)
    today_confirmed: list = field(default_factory=list)  # (position, vertical) of today's picks that pass
    failed: list = field(default_factory=list)  # (position, vertical, reasons)
    budget_hit: bool = False
    unwalked_keep: int = 0  # not walked: `keep` confirmed already
    unwalked_budget: int = 0  # not walked: the budget was spent


@dataclass
class RefillWalk:
    underlyings: tuple[RefillUnderlying, ...]
    budget_hit: bool
    refill_seconds: float  # cumulative time of the budgeted evaluations


def refill_walk(
    ordered: Mapping[str, Sequence[object]],
    *,
    evaluate: Callable[[object], object],
    policy: O3RefillPolicy,
    today_bound: int,
    reuse: Mapping[str, object] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> RefillWalk:
    """Per underlying (sorted), walk its ordered verticals until `keep` pass. `evaluate(vertical)` returns the record or
    a tuple of reason codes; it gets the vertical ranked as it would be stored (confirmed so far + 1). `reuse` (RECORD)
    maps today's picks' identities to today's outcomes, which are not evaluated again. Positions above `today_bound`
    are budgeted."""
    budget = policy.refill_budget_ms / 1000.0
    spent = 0.0
    budget_hit = False
    results = []
    for underlying in sorted(ordered):
        rows = list(ordered[underlying])
        entry = RefillUnderlying(underlying, len(rows))
        for position, vertical in enumerate(rows, start=1):
            if len(entry.confirmed) >= policy.keep_confirmed_per_underlying:
                entry.unwalked_keep = len(rows) - position + 1
                break
            outcome = None if reuse is None else reuse.get(vertical.identity_sha256)
            ranked = replace(vertical, rank=len(entry.confirmed) + 1)
            if outcome is None:
                if position > today_bound:
                    if budget_hit or spent >= budget:
                        budget_hit = entry.budget_hit = True
                        entry.unwalked_budget = len(rows) - position + 1
                        break
                    started = clock()
                    outcome = evaluate(ranked)
                    spent += clock() - started
                else:
                    outcome = evaluate(ranked)
                entry.evaluated += 1
            entry.tried += 1
            if isinstance(outcome, tuple):
                entry.failed.append((position, vertical, outcome))
                continue
            entry.confirmed.append((position, ranked, outcome))
            if position <= today_bound:
                entry.today_confirmed.append((position, vertical))
        results.append(entry)
    return RefillWalk(tuple(results), budget_hit, spent)


# --- the line ---------------------------------------------------------------------------------------------------------

def _vertical(row, position: int | None = None) -> dict:
    out = {
        "legs": f"{row.short.call_put} {row.short.strike}/{row.long.strike} {row.expiration.isoformat()}",
        "credit": str(row.net_credit),
        "cw": str(row.credit_to_width.quantize(Decimal("0.0001"))),
        "id": str(row.identity_sha256)[:16],
    }
    if position is not None:
        out["pos"] = position
    return out


def refill_document(walk: RefillWalk, *, mode: O3RefillMode, policy: O3RefillPolicy, session_date: date,
                    cutoff: datetime, seconds: float) -> dict:
    """The window's O3_REFILL_RECORD document (pure). `names` lists underlyings with at least one vertical."""
    names, changed = [], []
    today_total = refill_total = 0
    for entry in walk.underlyings:
        today = [_vertical(row, position) for position, row in entry.today_confirmed]
        refill = [_vertical(row, position) for position, row, _record in entry.confirmed]
        today_total += len(today)
        refill_total += len(refill)
        is_changed = [row["id"] for row in today] != [row["id"] for row in refill]
        if is_changed:
            changed.append(entry.underlying)
        if not entry.available:
            continue
        names.append({
            "underlying": entry.underlying, "available": entry.available, "tried": entry.tried,
            "evaluated": entry.evaluated, "today_confirmed": today, "refill_confirmed": refill,
            "failed": [{**_vertical(row, position), "reasons": list(reasons)} for position, row, reasons in entry.failed],
            "changed": is_changed, "budget_hit": entry.budget_hit,
            "unwalked": entry.unwalked_keep + entry.unwalked_budget,
        })
    return {
        "contract": RECORD_CONTRACT, "status": "APPLIED" if mode is O3RefillMode.ON else "RECORDED",
        "mode": mode.value, "applied": mode is O3RefillMode.ON, "execution_permission": False,
        "policy": policy.version, "policy_sha256": policy.sha256,
        "oversample": policy.oversample_per_underlying, "keep": policy.keep_confirmed_per_underlying,
        "budget_ms": policy.refill_budget_ms, "budget_hit": walk.budget_hit,
        "refill_ms": round(walk.refill_seconds * 1000, 1), "seconds": round(seconds, 3),
        "session": str(session_date), "cutoff": cutoff.isoformat(),
        "underlyings": len(walk.underlyings), "today_confirmed": today_total, "refill_confirmed": refill_total,
        "changed": changed, "names": names,
    }


def refill_failed_document(error: BaseException | str, *, mode: O3RefillMode, policy: O3RefillPolicy,
                           session_date: date | None, cutoff: datetime | None, seconds: float) -> dict:
    reason = error if isinstance(error, str) else f"{type(error).__name__}: {error}"
    return {
        "contract": RECORD_CONTRACT, "status": "RECORD_FAILED", "mode": mode.value, "applied": False,
        "policy": policy.version, "policy_sha256": policy.sha256,
        "session": None if session_date is None else str(session_date),
        "cutoff": None if cutoff is None else cutoff.isoformat(),
        "reason": str(reason).splitlines()[0][:200] if str(reason) else type(error).__name__,
        "seconds": round(seconds, 3),
    }


def render_refill_line(document: Mapping[str, object], limit: int = LINE_BYTE_LIMIT) -> str:
    """`O3_REFILL_RECORD {json}` (or `O3_REFILL_RECORD_FAILED`) under `limit` bytes: first the unchanged names lose
    their lists, then they are dropped, then the changed ones are halved (`truncated` says so); counts stay whole."""
    event = O3_REFILL_RECORD_FAILED_EVENT if document.get("status") == "RECORD_FAILED" else O3_REFILL_RECORD_EVENT

    def text(value):
        return json.dumps(value, sort_keys=True, default=str, separators=(",", ":"))

    def fits(value):
        return len(event) + 1 + len(text(value).encode("utf-8")) <= limit

    if fits(document):
        return f"{event} {text(document)}"
    trimmed = dict(document)
    names = [dict(row) for row in trimmed.get("names") or ()]
    trimmed["truncated"] = True
    for row in names:
        if not row.get("changed"):
            row["failed"] = len(row.get("failed") or ())
            row.pop("today_confirmed", None)
            row.pop("refill_confirmed", None)
    trimmed["names"] = names
    if fits(trimmed):
        return f"{event} {text(trimmed)}"
    names = [row for row in names if row.get("changed")]
    trimmed["names"] = names
    while names and not fits(trimmed):
        names = names[: len(names) // 2]
        trimmed["names"] = names
    if not fits(trimmed):
        trimmed.pop("names", None)
    return f"{event} {text(trimmed)}"


def emit_refill_line(document: Mapping[str, object] | None) -> None:
    """Print the line (stderr, like the other lanes' lines). Never raises."""
    if document is None:
        return
    try:
        print(render_refill_line(document), file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001 - a log line never fails the producer
        pass


__all__ = [
    "O3_REFILL_POLICY", "O3_REFILL_RECORD_EVENT", "O3_REFILL_RECORD_FAILED_EVENT", "O3_REFILL_SETTING",
    "O3RefillMode", "O3RefillPolicy", "RefillUnderlying", "RefillWalk", "emit_refill_line", "o3_refill_mode",
    "o3_refill_mode_or_off", "refill_document", "refill_failed_document", "refill_walk", "render_refill_line",
]
