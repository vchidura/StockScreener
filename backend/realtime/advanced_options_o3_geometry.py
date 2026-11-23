"""G106 DQ5 (Nov 21 2026): O3 geometry first, RECORD only.

Why (G106_DETECTOR_QUALITY_REVIEW_20261121, DQ5): O3 builds adjacent pairs of the window's watched contracts, ranks them
by credit/width and bounds them (2 today; 8 with the QR2 refill) *before* any structural check. When the highest
credit/width pairs sit inside the structural invalidation, the refill cannot reach a valid pair below its oversample,
and a non-adjacent (wider) protective wing is never built at all.

The geometry, per underlying (both directions: +1 bullish PUT_CREDIT_VERTICAL, -1 bearish CALL_CREDIT_VERTICAL):
1. expiry: the watched contracts of the side within O3's entry DTE (7-30, unchanged);
2. protective widths: every watched wing further out of the money on the same expiry with width <= O3's
   `maximum_center_distance_fraction` of spot (2%, unchanged), not only the adjacent strike;
3. O3's defining evidence is kept: a dated O1 activity source on a leg (activity O3 stays distinct from any
   stock-first credit detector);
4. today's pricing and floors (`price_credit_vertical`: mid credit > 0, bounded loss, leg OI >= 500, volume >= 50),
   plus an executable credit (short bid - long ask > 0);
5. direction, then invalidation (the producer's `screen`, by evaluate's own rules and caches): the leg activity source
   evaluate would pick, its canonical trend decision CONFIRMED for the direction, then today's invalidation rule
   (`bind_direct_structural_levels`) on the levels of that source's 30m window. The levels are computed only for a
   confirmed direction;
6. shorts outside the invalidation region (put: strike <= invalidation; call: strike >= invalidation);
7. ordered as today (credit/width, return on risk, identity: no new ranking factor) and walked through every existing
   O3 producer check (the producer's own `evaluate`) until 2 pass per underlying.
Steps 1-4 are pure; 5 and 7 share one budget (2000 ms per window). The geometry never relaxes a risk constraint: every
candidate still passes all of O3's checks, including its own structural invalidation test.

`REALTIME_V3_O3_GEOMETRY` on the Options window (`realtime-v3-options-p8-window`, where `produce_o3_inputs` runs):
| OFF (default, unset, blank) | today, byte for byte: no extra work, no line |
| RECORD | today's records, writes and log lines unchanged; after today's pass (and the refill) the geometry walk runs
           inside its own savepoint, persisting nothing; one `O3_GEOMETRY_RECORD {json}` line per run (<= 15,000
           bytes). Any failure is one `O3_GEOMETRY_RECORD_FAILED {json}` line; it never raises into the producer |
Anything else (ON is not built) and the window service refuses to start (never silently OFF).

The line answers the review's questions per window: the pairs the old oversample could not reach that pass every check
(`passed_beyond_old_oversample`: non-adjacent, or adjacent below position 8), the losses before the oversample
(geometry candidates outside the old top 8) and after it (old top-8 pairs whose short is inside the invalidation), and
the cost (`seconds`, `screen_ms`, `evaluation_ms`, `budget_hit`).
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Callable, Literal, Mapping, Sequence

from pydantic import Field

from equity.behavior import Contract

from .advanced_options_o3_inputs import CreditVertical, LegQuote, O3InputPolicy, WatchedContract, price_credit_vertical

O3_GEOMETRY_SETTING = "REALTIME_V3_O3_GEOMETRY"
O3_GEOMETRY_SETTING_EVENT = "O3_GEOMETRY_SETTING"
O3_GEOMETRY_RECORD_EVENT = "O3_GEOMETRY_RECORD"
O3_GEOMETRY_RECORD_FAILED_EVENT = "O3_GEOMETRY_RECORD_FAILED"
RECORD_CONTRACT = "o3-geometry-record-v1"
LINE_BYTE_LIMIT = 15000  # Docker splits a log line over 16 KiB
SAVEPOINT_NAME = "o3_geometry_record"
STRUCTURAL_REASON = "O3_ASSESSMENT:Value error, O3 short strike is inside structural invalidation"
SCREEN_OK = "OK"
SCREEN_BUDGET = "BUDGET"


class O3GeometryMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def o3_geometry_mode(environ: Mapping[str, str] | None = None) -> O3GeometryMode:
    """`REALTIME_V3_O3_GEOMETRY`; unset or blank is OFF. Anything but OFF or RECORD raises (never silently OFF)."""
    raw = (os.environ if environ is None else environ).get(O3_GEOMETRY_SETTING)
    value = (raw or "").strip().upper() or O3GeometryMode.OFF.value
    try:
        return O3GeometryMode(value)
    except ValueError:
        raise ValueError(f"{O3_GEOMETRY_SETTING} must be OFF or RECORD, not {raw!r}") from None


def o3_geometry_mode_or_off() -> O3GeometryMode:
    """The producer's read: the service start already refused an invalid value, so a window never fails on it."""
    try:
        return o3_geometry_mode()
    except Exception:  # noqa: BLE001
        return O3GeometryMode.OFF


class O3GeometryPolicy(Contract):
    """G106 DQ5: construct O3 credit verticals geometry first; every existing O3 producer check still decides."""

    version: Literal["o3_geometry_v1"] = "o3_geometry_v1"
    construction: Literal["EXPIRY_WIDTHS_ACTIVITY_CREDIT_THEN_DIRECTION_INVALIDATION_SHORTS"] = (
        "EXPIRY_WIDTHS_ACTIVITY_CREDIT_THEN_DIRECTION_INVALIDATION_SHORTS")
    width_rule: Literal["ANY_FURTHER_OTM_WATCHED_WING_SAME_EXPIRY_WIDTH_LE_MAX_CENTER_DISTANCE_FRACTION_OF_SPOT"] = (
        "ANY_FURTHER_OTM_WATCHED_WING_SAME_EXPIRY_WIDTH_LE_MAX_CENTER_DISTANCE_FRACTION_OF_SPOT")
    activity_rule: Literal["DATED_O1_ACTIVITY_SOURCE_ON_A_LEG"] = "DATED_O1_ACTIVITY_SOURCE_ON_A_LEG"
    pricing: Literal["PRICE_CREDIT_VERTICAL_MID_AND_LEG_FLOORS"] = "PRICE_CREDIT_VERTICAL_MID_AND_LEG_FLOORS"
    executable_credit: Literal["SHORT_BID_MINUS_LONG_ASK_GT_ZERO"] = "SHORT_BID_MINUS_LONG_ASK_GT_ZERO"
    direction: Literal["EVALUATE_ACTIVITY_SOURCE_CANONICAL_TREND_CONFIRMED"] = (
        "EVALUATE_ACTIVITY_SOURCE_CANONICAL_TREND_CONFIRMED")
    invalidation: Literal["BIND_DIRECT_STRUCTURAL_LEVELS_AT_THE_SOURCES_30M_WINDOW"] = (
        "BIND_DIRECT_STRUCTURAL_LEVELS_AT_THE_SOURCES_30M_WINDOW")
    short_rule: Literal["PUT_STRIKE_LE_INVALIDATION_CALL_STRIKE_GE_INVALIDATION"] = (
        "PUT_STRIKE_LE_INVALIDATION_CALL_STRIKE_GE_INVALIDATION")
    ordering: Literal["CREDIT_TO_WIDTH_DESC_RETURN_ON_RISK_DESC_IDENTITY_ASC"] = (
        "CREDIT_TO_WIDTH_DESC_RETURN_ON_RISK_DESC_IDENTITY_ASC")
    checks: Literal["EVERY_EXISTING_O3_PRODUCER_CHECK"] = "EVERY_EXISTING_O3_PRODUCER_CHECK"
    keep_confirmed_per_underlying: int = Field(default=2, ge=1, strict=True)
    old_oversample_per_underlying: int = Field(default=8, ge=1, strict=True)  # QR2's oversample: the comparison
    budget_ms: int = Field(default=2000, ge=1, strict=True)
    budget_scope: Literal["CUMULATIVE_SCREENS_AND_EVALUATIONS_PER_WINDOW"] = (
        "CUMULATIVE_SCREENS_AND_EVALUATIONS_PER_WINDOW")
    execution_permission: Literal[False] = False


O3_GEOMETRY_POLICY = O3GeometryPolicy()


def log_o3_geometry_setting(mode: O3GeometryMode, policy: O3GeometryPolicy = O3_GEOMETRY_POLICY) -> None:
    """One start line on the window service (the operator's check right after the deploy). Never raises."""
    try:
        document = {"mode": mode.value, "setting": O3_GEOMETRY_SETTING, "policy": policy.version,
                    "policy_sha256": policy.sha256, "keep": policy.keep_confirmed_per_underlying,
                    "budget_ms": policy.budget_ms, "old_oversample": policy.old_oversample_per_underlying}
        print(f"{O3_GEOMETRY_SETTING_EVENT} {json.dumps(document, sort_keys=True, separators=(',', ':'))}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001 - a log line never stops the service
        pass


# --- the construction (pure) ------------------------------------------------------------------------------------------

def beyond_invalidation(direction: int, strike: Decimal, invalidation: Decimal) -> bool:
    """O3's own test, inverted: the short strike is outside the invalidation region."""
    return strike <= invalidation if direction == 1 else strike >= invalidation


def geometry_pairs(
    contracts: Sequence[WatchedContract],
    quotes: Mapping[int, LegQuote],
    *,
    underlying: str,
    direction: int,
    spot: Decimal,
    session_date: date,
    cutoff: datetime,
    input_policy: O3InputPolicy,
    activity_contract_ids: frozenset[int] | set[int],
) -> tuple[list[CreditVertical], Counter]:
    """Steps 1-4 for one underlying and direction: the priced, executable credit verticals with a dated activity source
    on a leg, and the stage counts."""
    side = "P" if direction == 1 else "C"
    stages: Counter = Counter()
    by_expiry: dict[date, list[WatchedContract]] = defaultdict(list)
    for row in contracts:
        if row.underlying != underlying or row.call_put != side:
            continue
        dte = (row.expiration - session_date).days
        if not input_policy.minimum_entry_dte <= dte <= input_policy.maximum_entry_dte:
            stages["dte_outside_policy"] += 1
            continue
        by_expiry[row.expiration].append(row)
    built = []
    for _expiration, rows in sorted(by_expiry.items()):
        ordered = sorted(rows, key=lambda row: (row.strike, row.contract_ticker))
        for short in ordered:
            stages["shorts"] += 1
            for long in ordered:
                if not (long.strike < short.strike if side == "P" else long.strike > short.strike):
                    continue
                width = abs(short.strike - long.strike)
                if width / spot > input_policy.maximum_center_distance_fraction:
                    stages["width_over_bound"] += 1
                    continue
                if long.multiplier != short.multiplier:
                    stages["multiplier_mismatch"] += 1
                    continue
                stages["pairs"] += 1
                if short.contract_id not in activity_contract_ids and long.contract_id not in activity_contract_ids:
                    stages["no_activity_source"] += 1
                    continue
                priced = price_credit_vertical(short, long, quotes, cutoff=cutoff, policy=input_policy)
                if isinstance(priced, str):
                    stages[priced] += 1
                    continue
                short_quote, long_quote = quotes[short.instrument_id], quotes[long.instrument_id]
                if short_quote.bid - long_quote.ask <= 0:
                    stages["executable_credit_not_positive"] += 1
                    continue
                stages["priced"] += 1
                built.append(priced)
    return built, stages


def _order(rows) -> list[CreditVertical]:
    return sorted(rows, key=lambda row: (-row.credit_to_width, -row.return_on_risk, row.identity_sha256))


# --- the walk ---------------------------------------------------------------------------------------------------------

@dataclass
class GeometryUnderlying:
    underlying: str
    invalidations: set = field(default_factory=set)  # "P:590" (one per side and 30m window seen)
    stages: Counter = field(default_factory=Counter)
    screen: Counter = field(default_factory=Counter)
    candidates: int = 0
    tried: int = 0
    evaluated: int = 0
    reused: int = 0
    passed: list = field(default_factory=list)  # (vertical ranked, flags)
    failed: list = field(default_factory=list)  # (vertical, reasons)
    old_top_inside: int = 0  # old top-N pairs whose short is inside the invalidation (slots spent on them)
    old_top_screen: Counter = field(default_factory=Counter)
    lost_before_oversample: int = 0  # geometry candidates outside the old top N
    today: tuple = ()  # today's confirmed vertical identities (the window's records)
    budget_hit: bool = False
    unwalked: int = 0


@dataclass
class GeometryWalk:
    underlyings: list
    budget_hit: bool = False
    screen_seconds: float = 0.0
    evaluation_seconds: float = 0.0


def geometry_walk(
    *,
    contracts: Sequence[WatchedContract],
    quotes: Mapping[int, LegQuote],
    spots: Mapping[str, Decimal],
    session_date: date,
    cutoff: datetime,
    input_policy: O3InputPolicy,
    activity_contract_ids: frozenset[int] | set[int],
    old_lists: Mapping[str, Sequence[CreditVertical]],
    screen: Callable[[CreditVertical], tuple[str, Decimal | None]],
    evaluate: Callable[[CreditVertical], object],
    known: Mapping[str, object],
    today: Mapping[str, Sequence[str]],
    policy: O3GeometryPolicy = O3_GEOMETRY_POLICY,
    clock: Callable[[], float] = time.monotonic,
) -> GeometryWalk:
    """Per underlying (sorted): build both directions' pairs, screen them (direction, then invalidation), keep the
    shorts outside the invalidation, and walk them in today's order until `keep` pass. `screen(vertical)` returns
    ("OK", invalidation) or (reason, None); `evaluate(vertical)` is the producer's own (record, or a tuple of reason
    codes); `known` maps identities already judged this window (today's pass, the refill) to their outcome, reused at
    no cost. `old_lists` are the old ordered adjacent lists (the first `old_oversample` are what QR2 could reach)."""
    budget = policy.budget_ms / 1000.0
    walk = GeometryWalk([])

    def over_budget() -> bool:
        if walk.budget_hit or walk.screen_seconds + walk.evaluation_seconds >= budget:
            walk.budget_hit = True
        return walk.budget_hit

    def screened(vertical: CreditVertical) -> tuple[str, Decimal | None]:
        if over_budget():
            return SCREEN_BUDGET, None
        started = clock()
        try:
            return screen(vertical)
        finally:
            walk.screen_seconds += clock() - started

    for underlying in sorted({row.underlying for row in contracts}):
        entry = GeometryUnderlying(underlying, today=tuple(today.get(underlying, ())))
        walk.underlyings.append(entry)
        spot = spots.get(underlying)
        if spot is None or not spot.is_finite() or spot <= 0:
            entry.stages["spot_unavailable"] += 1
            continue
        candidates = []
        for direction in (1, -1):
            built, stages = geometry_pairs(
                contracts, quotes, underlying=underlying, direction=direction, spot=spot, session_date=session_date,
                cutoff=cutoff, input_policy=input_policy, activity_contract_ids=activity_contract_ids)
            entry.stages.update(stages)
            for vertical in built:
                status, invalidation = screened(vertical)
                entry.screen[status] += 1
                if status != SCREEN_OK:
                    continue
                entry.invalidations.add(f"{vertical.short.call_put}:{invalidation}")
                if beyond_invalidation(direction, vertical.short.strike, invalidation):
                    candidates.append(vertical)
                else:
                    entry.stages["inside_invalidation"] += 1
        entry.stages["shorts_beyond_invalidation"] += len({row.short.instrument_id for row in candidates})
        old = list(old_lists.get(underlying, ()))
        top = old[: policy.old_oversample_per_underlying]
        for vertical in top:
            status, invalidation = screened(vertical)
            entry.old_top_screen[status] += 1
            if status == SCREEN_OK and not beyond_invalidation(vertical.direction, vertical.short.strike, invalidation):
                entry.old_top_inside += 1
        ordered = _order(candidates)
        entry.candidates = len(ordered)
        top_ids = {row.identity_sha256 for row in top}
        old_position = {row.identity_sha256: position for position, row in enumerate(old, start=1)}
        entry.lost_before_oversample = sum(1 for row in ordered if row.identity_sha256 not in top_ids)
        for position, vertical in enumerate(ordered, start=1):
            if len(entry.passed) >= policy.keep_confirmed_per_underlying:
                entry.unwalked = len(ordered) - position + 1
                break
            ranked = replace(vertical, rank=len(entry.passed) + 1)
            outcome = known.get(vertical.identity_sha256)
            if outcome is None:
                if over_budget():
                    entry.budget_hit = True
                    entry.unwalked = len(ordered) - position + 1
                    break
                started = clock()
                try:
                    outcome = evaluate(ranked)
                finally:
                    walk.evaluation_seconds += clock() - started
                entry.evaluated += 1
            else:
                entry.reused += 1
            entry.tried += 1
            if isinstance(outcome, tuple):
                entry.failed.append((vertical, tuple(outcome)))
                continue
            index = old_position.get(vertical.identity_sha256)
            entry.passed.append((ranked, {
                "pos": position, "old_pos": index, "adjacent": index is not None,
                "beyond_old_oversample": index is None or index > policy.old_oversample_per_underlying,
                "exec_credit": str(quotes[vertical.short.instrument_id].bid - quotes[vertical.long.instrument_id].ask),
                "width": str(vertical.width),
            }))
        if entry.screen.get(SCREEN_BUDGET) or entry.old_top_screen.get(SCREEN_BUDGET):
            entry.budget_hit = True
    return walk


# --- the line ---------------------------------------------------------------------------------------------------------

def _brief(row: CreditVertical) -> dict:
    return {
        "legs": f"{row.short.call_put} {row.short.strike}/{row.long.strike} {row.expiration.isoformat()}",
        "credit": str(row.net_credit),
        "cw": str(row.credit_to_width.quantize(Decimal("0.0001"))),
        "id": str(row.identity_sha256)[:16],
    }


def geometry_document(walk: GeometryWalk, *, policy: O3GeometryPolicy, session_date: date, cutoff: datetime,
                      seconds: float) -> dict:
    """The window's O3_GEOMETRY_RECORD document (pure). `names` lists underlyings with a screened pair or a record
    today."""
    totals: Counter = Counter()
    stages: Counter = Counter()
    screen: Counter = Counter()
    old_screen: Counter = Counter()
    failed_reasons: Counter = Counter()
    names, changed, gained = [], [], []
    for entry in walk.underlyings:
        stages.update(entry.stages)
        screen.update(entry.screen)
        old_screen.update(entry.old_top_screen)
        passed_ids = [row.identity_sha256 for row, _flags in entry.passed]
        is_changed = set(passed_ids) != set(entry.today)
        reasons = Counter(reason for _row, outcome in entry.failed for reason in outcome)
        failed_reasons.update(reasons)
        totals.update({
            "candidates": entry.candidates, "tried": entry.tried, "evaluated": entry.evaluated, "reused": entry.reused,
            "passed": len(entry.passed),
            "passed_beyond_old_oversample": sum(1 for _row, flags in entry.passed if flags["beyond_old_oversample"]),
            "passed_non_adjacent": sum(1 for _row, flags in entry.passed if not flags["adjacent"]),
            "lost_before_oversample": entry.lost_before_oversample, "lost_after_oversample": entry.old_top_inside,
            "today_confirmed": len(entry.today),
            "today_confirmed_not_geometry_passed": len(set(entry.today) - set(passed_ids)),
            "structural_mismatch": reasons.get(STRUCTURAL_REASON, 0), "unwalked": entry.unwalked,
        })
        if not entry.screen and not entry.today:
            continue
        if is_changed:
            changed.append(entry.underlying)
        if passed_ids and not entry.today:
            gained.append(entry.underlying)
        names.append({
            "underlying": entry.underlying, "invalidation": sorted(entry.invalidations),
            "screen": dict(sorted(entry.screen.items())), "candidates": entry.candidates, "tried": entry.tried,
            "evaluated": entry.evaluated, "reused": entry.reused,
            "passed": [{**_brief(row), **flags} for row, flags in entry.passed],
            "failed": [{**_brief(row), "reasons": list(outcome)} for row, outcome in entry.failed[:4]],
            "failed_reasons": dict(sorted(reasons.items())), "today": [value[:16] for value in entry.today],
            "lost_before_oversample": entry.lost_before_oversample, "lost_after_oversample": entry.old_top_inside,
            "changed": is_changed, "budget_hit": entry.budget_hit, "unwalked": entry.unwalked,
        })
    return {
        "contract": RECORD_CONTRACT, "status": "RECORDED", "mode": O3GeometryMode.RECORD.value, "applied": False,
        "execution_permission": False, "policy": policy.version, "policy_sha256": policy.sha256,
        "keep": policy.keep_confirmed_per_underlying, "old_oversample": policy.old_oversample_per_underlying,
        "budget_ms": policy.budget_ms, "budget_hit": walk.budget_hit,
        "screen_ms": round(walk.screen_seconds * 1000, 1), "evaluation_ms": round(walk.evaluation_seconds * 1000, 1),
        "seconds": round(seconds, 3), "session": str(session_date), "cutoff": cutoff.isoformat(),
        "underlyings": len(walk.underlyings), "underlyings_gained": len(gained), "underlyings_changed": len(changed),
        "changed": changed, "totals": dict(sorted(totals.items())), "stages": dict(sorted(stages.items())),
        "screen": dict(sorted(screen.items())), "old_top_screen": dict(sorted(old_screen.items())),
        "failed_reasons": dict(sorted(failed_reasons.items())), "names": names,
    }


def geometry_failed_document(error: BaseException | str, *, policy: O3GeometryPolicy, session_date: date | None,
                             cutoff: datetime | None, seconds: float) -> dict:
    reason = error if isinstance(error, str) else f"{type(error).__name__}: {error}"
    return {
        "contract": RECORD_CONTRACT, "status": "RECORD_FAILED", "mode": O3GeometryMode.RECORD.value, "applied": False,
        "policy": policy.version, "policy_sha256": policy.sha256,
        "session": None if session_date is None else str(session_date),
        "cutoff": None if cutoff is None else cutoff.isoformat(),
        "reason": str(reason).splitlines()[0][:200] if str(reason) else type(error).__name__,
        "seconds": round(seconds, 3),
    }


def render_geometry_line(document: Mapping[str, object], limit: int = LINE_BYTE_LIMIT) -> str:
    """`O3_GEOMETRY_RECORD {json}` (or `_FAILED`) under `limit` bytes: first the unchanged names lose their lists,
    then they are dropped, then the changed ones lose their failed list and are halved (`truncated` says so); totals,
    stages and screen counts stay whole."""
    event = O3_GEOMETRY_RECORD_FAILED_EVENT if document.get("status") == "RECORD_FAILED" else O3_GEOMETRY_RECORD_EVENT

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
            row.pop("failed_reasons", None)
            row.pop("passed", None)
    trimmed["names"] = names
    if fits(trimmed):
        return f"{event} {text(trimmed)}"
    names = [row for row in names if row.get("changed")]
    for row in names:
        if isinstance(row.get("failed"), list):
            row["failed"] = len(row["failed"])
    trimmed["names"] = names
    while names and not fits(trimmed):
        names = names[: len(names) // 2]
        trimmed["names"] = names
    if not fits(trimmed):
        trimmed.pop("names", None)
    return f"{event} {text(trimmed)}"


def emit_geometry_line(document: Mapping[str, object] | None) -> None:
    """Print the line (stderr, like the other lanes' lines). Never raises."""
    if document is None:
        return
    try:
        print(render_geometry_line(document), file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001 - a log line never fails the producer
        pass


__all__ = [
    "O3_GEOMETRY_POLICY", "O3_GEOMETRY_RECORD_EVENT", "O3_GEOMETRY_RECORD_FAILED_EVENT", "O3_GEOMETRY_SETTING",
    "O3_GEOMETRY_SETTING_EVENT", "O3GeometryMode", "O3GeometryPolicy", "GeometryUnderlying", "GeometryWalk",
    "beyond_invalidation", "emit_geometry_line", "geometry_document", "geometry_failed_document", "geometry_pairs",
    "geometry_walk", "log_o3_geometry_setting", "o3_geometry_mode", "o3_geometry_mode_or_off", "render_geometry_line",
]
