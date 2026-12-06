"""G106 RB5b (Nov 25 2026): O1 participation and the O3 leg-activity gate read contract activity in the Options
window role. RECORD is the original shadow; r209 accepts its built O3 ON path with W2 ON.

RB5 (`advanced_options_activity_input`) lets OS participation read the scheduler's contract activity rows. This module
measures what the same rows would do for O1 and O3, without changing either lane: each window it re-runs the lanes'
own pure rules once on today's stream inputs and once with the activity rows merged, and logs the difference on one
`O1_O3_ACTIVITY_SHADOW_RECORD` line. Nothing it computes reaches a lane, an evidence row, an identity, a package or an
alert.

The rows it reads (never its own selection, never a write)
- RB5's stored selection for the window: the batch ids in `rt.option_activity_selections` under RB5's consumer
  (`OS_ACTIVITY_INPUT`), read with RB5's own reader (`read_activity_cursor`: savepoint, own statement timeout, the
  same NOT_PINNED / NO_BATCH / STALE / READ_FAILED statuses). The shadow pins nothing: with
  REALTIME_V3_OS_ACTIVITY_INPUT OFF no selection is stored and the line says NOT_PINNED.
- One read per cohort and cutoff (all the window's option underlyings), kept in memory: the window's three native
  input assemblies (preflight, input-ready preflight, load) evaluate on the same rows.

O1 (`detect_option_participation` + `apply_activity_liquidity_floor`, the lane's own functions)
- Per O1 event of the window: today's `ActivitySource` (the event's cumulative volume, its dated prior OI, its time),
  and the same source with the activity row merged by RB5's rule: when the contract's newest eligible REST trade is
  newer than the event, its time and the chain's day volume (state SNAPSHOT only) replace the event's. The event's
  dated prior-session OI is kept (the activity row's OI carries no stated date; open check 7.1). Pass = DETECTED
  after the floor. Gained / lost are counted per event; every event is on a bound contract (an O1 event is a print of
  a contract the stream trades).
- Activity rows without an O1 event in the window: the same rule applied to the row directly (OI > 0, day volume / OI
  >= 3, a trade in the last 30 minutes, the floor). A bound contract that passes is counted `no_flow_event` (O1 is
  event-driven: no stored flow event, no invocation and no package evidence). A contract outside the bound set that
  passes is `needs_stream_promotion` (no cutoff mark without its quotes on the stream; RB6), as RB5 records for OS.
- Not evaluated: print quality, the 0DTE gate, the aggressor side, the direction gate, episodes, packages and the
  debit vertical. Activity rows are direction-free (unclassified volume, no side) and carry no individual print, so
  they cannot inform those; they are unchanged by this shadow.

O3 (`price_credit_vertical`, `credit_vertical_pairs`, `select_o3_candidates`, the producer's own functions)
- The O3 producer (`assemble_o3_inputs`, before the preflight) keeps its watched contracts, leg quotes, spots and
  policy in memory for this cutoff (`note_o3_activity_shadow_inputs`; no read). The assembly hook evaluates every pair
  with today's leg quotes and with leg quotes whose day volume (and OI, when the row has one) is the activity row's,
  when that row's trade is newer than the stream's last print of the contract (RB5's rule). Bid, ask and quote time
  stay the stream's: the marks are unchanged.
- Counted: the leg-activity gate (both legs OI >= 500 and day volume >= 50), the priced vertical, and the producer's
  selection (best two per underlying). O3 pairs are built from watched (bound) contracts only. Pairs that would need
  a contract outside the bound set as a leg are counted apart (`needs_stream_promotion`, gate only: no mark, so never
  priced).
- Not evaluated: the dated O1 activity source on a leg (`O3_DATED_ACTIVITY_SOURCE_UNAVAILABLE`: an activity row is
  not an `ActivitySource`), leg valuation, mark staleness, the 30m trend decision, structural levels and
  `assess_o3_credit`.

`REALTIME_V3_O1_O3_ACTIVITY_SHADOW`, read by the Options window role:
| OFF (default, unset, blank) | nothing: no read, no memory, no line, the lanes exactly as before |
| RECORD | the read, the comparison and one `O1_O3_ACTIVITY_SHADOW_RECORD` line per window; lanes, evidence, identities,
           packages and alerts exactly as OFF |
| ON | G106 W2 (r209): accepted only with W2 ON. Under ON
       the O3 producer stores RB5's selection itself (before its pass, `pin_activity_selection`), reads its rows and
       gives every watched leg without an O1 flow-event source an O1 `ActivitySource` from its activity row
       (`advanced_options_o3_activity_policy.rest_activity_sources`: newest REST trade, SNAPSHOT day volume, the
       reference state's dated prior OI); O3's own pass (and refill) then judges with O1 + REST sources at O3's 7-30
       DTE, and its records are stored as today. O1 merges a stored eligible activity row only when its REST trade is
       newer than the event, retaining the event identity and dated prior OI; the stored selection and row identities
       join O1's native input identity. The RECORD line runs as under RECORD. |
Anything else stops the window service at start.

G106 W2 RECORD (`REALTIME_V3_O1_O3_REST_ACTIVITY`, `advanced_options_o3_activity_policy`): the assembly hook hands this
window's rows and bound set to `attach_rest_marks` (which reads X5's pin once, after X5) and the record hook writes its
`O1_O3_REST_ACTIVITY_RECORD` line first. With that switch OFF both calls return at once.
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Callable, Mapping

from .contracts import canonical_sha256

SETTING = "REALTIME_V3_O1_O3_ACTIVITY_SHADOW"
SETTING_EVENT = "O1_O3_ACTIVITY_SHADOW_SETTING"
RECORD_EVENT = "O1_O3_ACTIVITY_SHADOW_RECORD"
VERSION = "o1-o3-activity-shadow-v1"
LINE_BYTE_LIMIT = 15_000
LISTED = 10
NOT_BOUND = "NOT_BOUND_NO_CUTOFF_MARK"
NO_FLOW_EVENT = "NO_FLOW_EVENT_IN_WINDOW"

POLICY: dict[str, object] = {
    "version": VERSION,
    "applied": False,
    "selection": "RB5's stored selection (rt.option_activity_selections, consumer OS_ACTIVITY_INPUT), read with RB5's "
                 "reader; the shadow stores none; one read per cohort and cutoff, kept for the window's assemblies",
    "bound": "a contract of the window's activity selection (the slot set: it can have a cutoff mark)",
    "o1": {
        "rule": "detect_option_participation, then apply_activity_liquidity_floor (the process's floor policy); "
                "pass = DETECTED after the floor",
        "merge": "the activity row's newest REST trade time and SNAPSHOT day volume replace the event's when the "
                 "trade is newer than the event; the event's dated prior OI is kept",
        "rows_without_event": "OI > 0, day volume / OI >= 3, trade within 1800 s of the cutoff, the floor; "
                              "bound -> NO_FLOW_EVENT_IN_WINDOW, not bound -> NOT_BOUND_NO_CUTOFF_MARK",
        "not_evaluated": ["print quality", "0DTE gate", "aggressor side", "direction gate", "episodes", "package",
                          "debit vertical", "dated OI of an activity row"],
    },
    "o3": {
        "rule": "credit_vertical_pairs, price_credit_vertical (leg gate: OI >= 500 and day volume >= 50 per leg), "
                "select_o3_candidates, on the O3 producer's inputs of the cutoff",
        "merge": "the activity row's SNAPSHOT day volume (and OI when present) replace the leg's when its trade is "
                 "newer than the stream's last print of the contract; bid, ask and quote time stay the stream's",
        "broad": "pairs with a leg outside the bound set: leg gate only (no mark, never priced)",
        "not_evaluated": ["dated O1 activity source on a leg", "leg valuation", "mark staleness",
                          "30m trend decision", "structural levels", "assess_o3_credit"],
    },
}
POLICY_SHA256 = canonical_sha256(POLICY)
_OCC = re.compile(r"^O:([A-Z][A-Z0-9.]*?)(\d{6})([CP])(\d{8})$")


class O1O3ActivityShadowMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"  # G106 W2 (Dec 2): built for O3; accepted by r209 only with W2 ON


def o1_o3_activity_shadow_mode(environ: Mapping[str, str] | None = None) -> O1O3ActivityShadowMode:
    """`REALTIME_V3_O1_O3_ACTIVITY_SHADOW`; unset or blank is OFF; OFF, RECORD or ON; anything else raises."""
    raw = (os.environ if environ is None else environ).get(SETTING)
    value = (raw or "").strip().upper() or O1O3ActivityShadowMode.OFF.value
    try:
        return O1O3ActivityShadowMode(value)
    except ValueError:
        raise ValueError(f"{SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def o1_o3_activity_shadow_on(environ: Mapping[str, str] | None = None) -> bool:
    """The O3 producer's read of ON. Never raises (an invalid value was refused at start)."""
    try:
        return o1_o3_activity_shadow_mode(environ) is O1O3ActivityShadowMode.ON
    except Exception:  # noqa: BLE001
        return False


def prepare_o1_o3_activity_shadow(environ: Mapping[str, str] | None = None) -> O1O3ActivityShadowMode:
    """The window service's start check. ON is accepted only with W2 ON; RECORD remains evidence-only."""
    environment = os.environ if environ is None else environ
    mode = o1_o3_activity_shadow_mode(environ)
    if mode is O1O3ActivityShadowMode.ON:
        from .advanced_options_o3_activity_policy import REST_SETTING, RecordMode, rest_activity_mode

        if rest_activity_mode(environment) is not RecordMode.ON:
            raise ValueError(f"{SETTING}=ON needs {REST_SETTING}=ON")
    if mode is not O1O3ActivityShadowMode.OFF:
        try:
            from options import dual_origin  # noqa: F401

            from . import advanced_options_activity_input, advanced_options_o3_inputs  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


def _dumps(document) -> str:
    return json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))


def _emit(event: str, document: Mapping[str, object]) -> None:
    """`EVENT {json}` under LINE_BYTE_LIMIT bytes: over it the example lists go first, then every detail but the
    counts (marked `truncated`)."""
    text = _dumps(document)

    def fits(value: str) -> bool:
        return len(event) + 1 + len(value.encode("utf-8")) <= LINE_BYTE_LIMIT

    if not fits(text):
        trimmed = json.loads(text)
        for lane in ("o1", "o3"):
            section = trimmed.get(lane)
            for key, value in list(section.items() if isinstance(section, dict) else ()):
                if isinstance(value, list):
                    section[key] = []
        trimmed["truncated"] = True
        text = _dumps(trimmed)
        if not fits(text):
            kept = {key: value for key, value in trimmed.items() if not isinstance(value, (dict, list))}
            for lane in ("o1", "o3"):
                section = trimmed.get(lane) if isinstance(trimmed.get(lane), dict) else {}
                kept[lane] = {key: section[key] for key in (
                    "status", "events", "pairs", "gained", "lost", "leg_gate", "no_flow_event_count",
                    "needs_stream_promotion_count") if key in section}
            text = _dumps(kept)
    print(f"{event} {text}", file=sys.stderr, flush=True)


def log_o1_o3_activity_shadow_setting(mode: O1O3ActivityShadowMode, emit: Callable = _emit) -> None:
    if mode is O1O3ActivityShadowMode.OFF:
        return
    try:
        emit(SETTING_EVENT, {"mode": mode.value, "setting": SETTING, "version": VERSION,
                             "applied": mode is O1O3ActivityShadowMode.ON,
                             "policy": POLICY, "policy_sha256": POLICY_SHA256})
    except Exception:  # noqa: BLE001
        pass


# ---- the window's state -------------------------------------------------------------------------------------------

# key = (cohort id, cutoff): `read` is the window's one ActivityRead, `document` what its last assembly computed.
# _O3_NOTE: the O3 producer's inputs of one cohort and cutoff.
_STATE: dict = {
    "key": None,
    "key_cutoff": None,
    "read": None,
    "reads": 0,
    "assemblies": 0,
    "document": None,
}
_O3_NOTE: dict = {"key": None, "inputs": None}


def _off(environ) -> bool:
    try:
        return o1_o3_activity_shadow_mode(environ) is O1O3ActivityShadowMode.OFF
    except Exception:  # noqa: BLE001 - the service refused an invalid value at start; never act on one here
        return True


def note_o3_activity_shadow_inputs(*, cohort_id, cutoff: datetime, session_date, contracts, quotes, spots, policy,
                                   environ: Mapping[str, str] | None = None) -> None:
    """Called by the O3 producer (`assemble_o3_inputs`). OFF: returns at once. RECORD: keeps this cutoff's watched
    contracts, leg quotes, spots and policy in memory (no read; the producer's own values). Never raises."""
    if _off(environ):
        return
    try:
        _O3_NOTE.update(key=(str(cohort_id), cutoff.isoformat()), inputs={
            "session_date": session_date, "contracts": tuple(contracts), "quotes": dict(quotes),
            "spots": dict(spots), "policy": policy})
    except Exception:  # noqa: BLE001
        _O3_NOTE.update(key=None, inputs=None)


# ---- pure parts -----------------------------------------------------------------------------------------------------

def _usable(row: Mapping | None, cutoff: datetime) -> str | None:
    """Why an activity row cannot stand as day volume at the cutoff (None = it can). RB5's row rules."""
    if row is None:
        return "NO_ACTIVITY_ROW"
    latest = row.get("latest_trade_at")
    if latest is None:
        return "NO_TRADE"
    if latest > cutoff:
        return "TRADE_AFTER_CUTOFF"
    if row.get("day_volume_state") != "SNAPSHOT" or row.get("day_volume") is None:
        return "DAY_VOLUME_UNKNOWN"
    return None


def _ratio(volume, open_interest) -> float | None:
    if volume is None or not open_interest:
        return None
    return round(float(Decimal(int(volume)) / Decimal(int(open_interest))), 3)


def o1_participation(source, floor_policy) -> dict:
    """The O1 lane's participation outcome for one source: v1 (`detect_option_participation`, at the source's own
    time as the lane calls it) and the floor (`apply_activity_liquidity_floor`)."""
    from options.dual_origin import apply_activity_liquidity_floor, detect_option_participation

    v1 = detect_option_participation(source, market_cutoff=source.market_time, decision_at=source.received_at)
    floored = apply_activity_liquidity_floor(source, v1, floor_policy)
    return {"v1": v1.disposition, "disposition": floored.disposition, "pass": floored.disposition == "DETECTED",
            "reasons": list(floored.reasons), "day_volume": source.day_volume, "open_interest": source.open_interest,
            "ratio": None if v1.volume_oi_ratio is None else round(float(v1.volume_oi_ratio), 3)}


def o1_merged_source(source, row: Mapping | None, cutoff: datetime):
    """(the event's source with the activity row merged, how) or (None, why not). RB5's rule: the row's newest trade
    time and SNAPSHOT day volume replace the event's when the trade is newer; the dated prior OI stays the event's."""
    from options.dual_origin import ActivitySource

    reason = _usable(row, cutoff)
    if reason is not None:
        return None, reason
    latest = row["latest_trade_at"]
    if latest <= source.market_time:
        return None, "STREAM_NEWER"
    received = max(source.received_at, latest)
    values = source.model_dump()
    values.update(day_volume=int(row["day_volume"]), market_time=latest, observed_at=received, recorded_at=received,
                  received_at=received)
    return ActivitySource.model_validate(values), "ACTIVITY_NEWER"


def apply_o1_rest_activity(
    lane,
    identity,
    *,
    environ: Mapping[str, str] | None = None,
):
    """Apply W2 ON to O1 after the stored selection is read. OFF/RECORD return the exact input objects."""
    try:
        from .advanced_options_o3_activity_policy import rest_activity_applied

        if (
            not rest_activity_applied(environ)
            or o1_o3_activity_shadow_mode(environ)
            is not O1O3ActivityShadowMode.ON
        ):
            return lane, identity
        read = _STATE.get("read")
        if read is None:
            return lane, identity
        rows = read.rows if read.usable else {}
        invocations = []
        row_identity = []
        for invocation in lane.invocations:
            ticker = str(invocation.source.contract_ticker)
            row = rows.get(ticker)
            merged, how = o1_merged_source(
                invocation.source,
                row,
                _STATE["key_cutoff"],
            )
            invocations.append(
                invocation
                if merged is None
                else replace(invocation, source=merged)
            )
            if row is not None:
                row_identity.append((
                    str(invocation.event_id),
                    ticker,
                    canonical_sha256(dict(row)),
                    how,
                ))
        applied_identity = {
            "contract": "o1-rest-activity-input-v1",
            "status": read.status,
            "selection": dict(read.manifest),
            "rows": tuple(row_identity),
        }
        return (
            replace(lane, invocations=tuple(invocations)),
            (*identity, applied_identity),
        )
    except Exception:  # noqa: BLE001 - an unproven W2 merge leaves today's O1 lane
        return lane, identity


def o1_row_rule(row: Mapping, cutoff: datetime, floor_policy) -> tuple[bool, tuple[str, ...]]:
    """O1's participation rule on an activity row without an O1 event: (passes, reasons)."""
    from options.dual_origin import ACTIVITY_POLICY, activity_liquidity_floor_reasons

    reason = _usable(row, cutoff)
    if reason is not None:
        return False, (reason,)
    open_interest = row.get("open_interest")
    if cutoff - row["latest_trade_at"] >= timedelta(seconds=ACTIVITY_POLICY.maximum_source_age_seconds):
        return False, ("ACTIVITY_EXPIRED",)
    if open_interest is None or int(open_interest) <= 0:
        return False, ("POSITIVE_OPEN_INTEREST_REQUIRED",)
    if Decimal(int(row["day_volume"])) / Decimal(int(open_interest)) < ACTIVITY_POLICY.minimum_volume_oi_ratio:
        return False, ("PARTICIPATION_BELOW_BASELINE",)
    floor = activity_liquidity_floor_reasons(int(open_interest), int(row["day_volume"]), floor_policy)
    return (not floor), tuple(floor)


def o3_merged_quote(quote, row: Mapping | None, last_print_at: datetime | None, cutoff: datetime):
    """(the leg quote with the activity row's day volume and OI, how) or (the quote unchanged, why not). The row is
    used when its trade is newer than the stream's last print of the contract (or the stream has none)."""
    from .advanced_options_o3_inputs import LegQuote

    reason = _usable(row, cutoff)
    if reason is not None:
        return quote, reason
    if quote is not None and quote.day_volume is not None and last_print_at is not None \
            and row["latest_trade_at"] <= last_print_at:
        return quote, "STREAM_NEWER"
    open_interest = row.get("open_interest")
    merged = LegQuote(
        instrument_id=quote.instrument_id, bid=quote.bid, ask=quote.ask, market_time=quote.market_time,
        day_volume=int(row["day_volume"]),
        open_interest=int(open_interest) if open_interest is not None else quote.open_interest,
    )
    return merged, "ACTIVITY_NEWER" if quote.day_volume is not None else "ACTIVITY_ONLY"


def _leg_gate(quotes, short, long, policy) -> bool:
    for leg in (short, long):
        quote = quotes.get(leg.instrument_id)
        if quote is None or (quote.open_interest or 0) < policy.minimum_leg_open_interest \
                or (quote.day_volume or 0) < policy.minimum_leg_day_volume:
            return False
    return True


def _broad_contract(row: Mapping, instrument_id: int):
    """A contract outside the bound set as a `WatchedContract` (terms from its OCC ticker), or None when its ticker
    is not a standard contract of its underlying."""
    from .advanced_options_o3_inputs import WatchedContract

    found = _OCC.match(str(row.get("contract_ticker") or ""))
    if found is None or found.group(1) != str(row.get("underlying") or ""):
        return None
    root, day, side, strike = found.groups()
    try:
        return WatchedContract(instrument_id=instrument_id, contract_id=instrument_id,
                               catalog_version_id=instrument_id, contract_ticker=str(row["contract_ticker"]),
                               underlying=root, call_put=side, strike=Decimal(int(strike)) / 1000,
                               expiration=datetime.strptime(day, "%y%m%d").date(), multiplier=100)
    except ValueError:
        return None


# ---- the evaluation -------------------------------------------------------------------------------------------------

def _bound(plan) -> tuple[frozenset, frozenset]:
    """(bound tickers, tickers marked at the cutoff) from the window's activity selection (= its slot set)."""
    contracts = tuple(plan.enrollment.activity_selection.contracts)
    unmarked = {int(value) for value in (getattr(plan, "unmarked_instrument_ids", ()) or ())}
    bound = frozenset(str(row.contract_ticker) for row in contracts)
    marked = frozenset(str(row.contract_ticker) for row in contracts if int(row.instrument_id) not in unmarked)
    return bound, marked


def _o1_document(plan, o1, rows: Mapping[str, Mapping], bound: frozenset, marked: frozenset) -> dict:
    from .advanced_options_o1_liquidity_floor import o1_liquidity_floor_mode, o1_liquidity_floor_policy

    cutoff = plan.cutoff
    floor_policy = o1_liquidity_floor_policy()
    try:
        floor_mode = o1_liquidity_floor_mode().value
    except ValueError:
        floor_mode = "INVALID"
    document: dict = {"status": "OK", "floor_mode": floor_mode, "floor_policy_sha256": floor_policy.sha256}
    blocked = tuple(getattr(o1, "blocked_reason_codes", ()) or ())
    invocations = () if blocked else tuple(getattr(o1, "invocations", ()) or ())
    if blocked:
        document["status"] = "LANE_BLOCKED"
        document["lane_reasons"] = list(blocked)
    merge: dict[str, int] = {}
    stream_counts = {"v1_detected": 0, "pass": 0}
    merged_counts = {"v1_detected": 0, "pass": 0}
    split = {"bound": {"gained": 0, "lost": 0}, "not_bound": {"gained": 0, "lost": 0}}
    gained = lost = with_row = failed = 0
    examples = []
    event_tickers = set()
    for invocation in invocations:
        source = invocation.source
        ticker = str(source.contract_ticker)
        event_tickers.add(ticker)
        row = rows.get(ticker)
        try:
            today = o1_participation(source, floor_policy)
        except (ValueError, TypeError, ArithmeticError):
            failed += 1  # the lane's own evaluation of this event fails the same way: nothing to compare
            continue
        with_row += int(row is not None)
        try:
            merged_source, how = o1_merged_source(source, row, cutoff)
            merged = today if merged_source is None else o1_participation(merged_source, floor_policy)
        except (ValueError, TypeError, ArithmeticError) as error:
            how, merged = f"MERGE_INVALID:{type(error).__name__}", today
        merge[how] = merge.get(how, 0) + 1
        for counts, outcome in ((stream_counts, today), (merged_counts, merged)):
            counts["v1_detected"] += int(outcome["v1"] == "DETECTED")
            counts["pass"] += int(outcome["pass"])
        changed = today["pass"] != merged["pass"]
        gained += int(merged["pass"] and not today["pass"])
        lost += int(today["pass"] and not merged["pass"])
        side = split["bound" if ticker in bound else "not_bound"]
        side["gained"] += int(merged["pass"] and not today["pass"])
        side["lost"] += int(today["pass"] and not merged["pass"])
        if changed and len(examples) < LISTED:
            examples.append({
                "event_id": str(invocation.event_id), "contract": ticker, "underlyer": str(source.underlyer),
                "change": "GAINED" if merged["pass"] else "LOST", "how": how, "marked": ticker in marked,
                "activity_age_s": None if row is None or row.get("latest_trade_at") is None
                else round((cutoff - row["latest_trade_at"]).total_seconds(), 1),
                "stream": today, "merged": merged,
            })
    no_event = {"evaluated": 0, "pass_bound": 0, "pass_not_bound": 0}
    reasons: dict[str, int] = {}
    no_flow_event, promotion = [], []
    for ticker, row in sorted(rows.items()):
        if ticker in event_tickers:
            continue
        no_event["evaluated"] += 1
        passes, why = o1_row_rule(row, cutoff, floor_policy)
        if not passes:
            for reason in why or ("FLOOR",):
                reasons[reason] = reasons.get(reason, 0) + 1
            continue
        entry = {"contract": ticker, "underlyer": str(row.get("underlying")), "ratio": _ratio(
            row.get("day_volume"), row.get("open_interest")), "open_interest": row.get("open_interest"),
            "day_volume": row.get("day_volume"),
            "last_trade_age_s": round((cutoff - row["latest_trade_at"]).total_seconds(), 1)}
        if ticker in bound:
            no_event["pass_bound"] += 1
            if len(no_flow_event) < LISTED:
                no_flow_event.append({**entry, "marked": ticker in marked, "reason": NO_FLOW_EVENT})
        else:
            no_event["pass_not_bound"] += 1
            if len(promotion) < LISTED:
                promotion.append({**entry, "reason": NOT_BOUND})
    document.update(
        events=len(invocations), events_failed=failed, events_with_activity_row=with_row,
        merge=dict(sorted(merge.items())), stream=stream_counts, merged=merged_counts, gained=gained, lost=lost,
        # An O1 event is a print of a slot-set contract, so `not_bound` stays 0 unless the bound set is unknown.
        bound=split["bound"], not_bound=split["not_bound"],
        rows_without_event=no_event, rows_without_event_reasons=dict(sorted(reasons.items())),
        no_flow_event_count=no_event["pass_bound"], needs_stream_promotion_count=no_event["pass_not_bound"],
        examples=examples, no_flow_event=no_flow_event, needs_stream_promotion=promotion,
    )
    return document


def _o3_document(plan, inputs: Mapping | None, rows: Mapping[str, Mapping], bound: frozenset) -> dict:
    from .advanced_options_o3_inputs import (
        CreditVertical, LegQuote, credit_vertical_pairs, price_credit_vertical, select_o3_candidates,
    )

    if inputs is None:
        # The producer did not run for this cutoff (REALTIME_V3_O3_INPUTS not ON) or failed before its pairs.
        return {"status": "NO_PRODUCER_INPUTS"}
    cutoff = plan.cutoff
    contracts, quotes, spots, policy = inputs["contracts"], inputs["quotes"], inputs["spots"], inputs["policy"]
    session_date = inputs["session_date"]
    last_print = {}
    for state in tuple(getattr(plan.rolling_state, "contract_volumes", ()) or ()):
        checkpoint = state.checkpoint
        last_print[str(checkpoint.contract_ticker)] = checkpoint.last_event_time
    merged_quotes, merge = dict(quotes), {}
    with_row = 0
    for contract in contracts:
        row = rows.get(contract.contract_ticker)
        quote = quotes.get(contract.instrument_id)
        if row is None or quote is None:
            continue
        with_row += 1
        merged_quotes[contract.instrument_id], how = o3_merged_quote(
            quote, row, last_print.get(contract.contract_ticker), cutoff)
        merge[how] = merge.get(how, 0) + 1
    pairs = credit_vertical_pairs(contracts, session_date=session_date, spot_by_underlying=spots, policy=policy)
    gate = {"stream_pass": 0, "merged_pass": 0, "gained": 0, "lost": 0}
    priced = {"stream": 0, "merged": 0, "gained": 0, "lost": 0}
    reasons_stream: dict[str, int] = {}
    reasons_merged: dict[str, int] = {}
    examples = []
    for short, long in pairs:
        before, after = _leg_gate(quotes, short, long, policy), _leg_gate(merged_quotes, short, long, policy)
        built_before = price_credit_vertical(short, long, quotes, cutoff=cutoff, policy=policy)
        built_after = price_credit_vertical(short, long, merged_quotes, cutoff=cutoff, policy=policy)
        ok_before, ok_after = isinstance(built_before, CreditVertical), isinstance(built_after, CreditVertical)
        gate["stream_pass"] += int(before)
        gate["merged_pass"] += int(after)
        gate["gained"] += int(after and not before)
        gate["lost"] += int(before and not after)
        priced["stream"] += int(ok_before)
        priced["merged"] += int(ok_after)
        priced["gained"] += int(ok_after and not ok_before)
        priced["lost"] += int(ok_before and not ok_after)
        for counts, built in ((reasons_stream, built_before), (reasons_merged, built_after)):
            if isinstance(built, str):
                counts[built] = counts.get(built, 0) + 1
        if (before != after or ok_before != ok_after) and len(examples) < LISTED:
            def legs(given):
                return {leg.contract_ticker: [getattr(given.get(leg.instrument_id), "day_volume", None),
                                              getattr(given.get(leg.instrument_id), "open_interest", None)]
                        for leg in (short, long)}
            examples.append({
                "underlying": short.underlying, "short": short.contract_ticker, "long": long.contract_ticker,
                "gate": {"stream": before, "merged": after},
                "priced": {"stream": "BUILT" if ok_before else built_before,
                           "merged": "BUILT" if ok_after else built_after},
                "legs_stream": legs(quotes), "legs_merged": legs(merged_quotes),
            })

    def selected(given) -> set:
        return {row.identity_sha256 for row in select_o3_candidates(
            contracts, given, session_date=session_date, cutoff=cutoff, spot_by_underlying=spots,
            policy=policy).candidates}

    before_set, after_set = selected(quotes), selected(merged_quotes)
    # Pairs a contract outside the bound set would add: leg gate only (no mark: never priced, never an alert).
    watched = {contract.contract_ticker for contract in contracts}
    broad_contracts, broad_quotes = [], dict(merged_quotes)
    for index, (ticker, row) in enumerate(sorted(rows.items()), start=1):
        if ticker in watched or ticker in bound or _usable(row, cutoff) is not None:
            continue
        contract = _broad_contract(row, -index)
        if contract is None or contract.underlying not in spots:
            continue
        broad_contracts.append(contract)
        open_interest = row.get("open_interest")
        broad_quotes[contract.instrument_id] = LegQuote(contract.instrument_id, None, None, None,
                                                        int(row["day_volume"]),
                                                        None if open_interest is None else int(open_interest))
    broad_pairs = [pair for pair in credit_vertical_pairs(
        tuple(contracts) + tuple(broad_contracts), session_date=session_date, spot_by_underlying=spots,
        policy=policy) if pair[0].instrument_id < 0 or pair[1].instrument_id < 0] if broad_contracts else []
    promotion, promotion_count = [], 0
    for short, long in broad_pairs:
        if _leg_gate(broad_quotes, short, long, policy):
            promotion_count += 1
            if len(promotion) < LISTED:
                promotion.append({"underlying": short.underlying, "short": short.contract_ticker,
                                  "long": long.contract_ticker,
                                  "not_bound": [leg.contract_ticker for leg in (short, long) if leg.instrument_id < 0],
                                  "reason": NOT_BOUND})
    return {
        "status": "OK", "contracts": len(contracts), "legs_with_activity_row": with_row,
        "merge": dict(sorted(merge.items())), "pairs": len(pairs), "leg_gate": gate, "priced": priced,
        "priced_reasons_stream": dict(sorted(reasons_stream.items())),
        "priced_reasons_merged": dict(sorted(reasons_merged.items())),
        "selected": {"stream": len(before_set), "merged": len(after_set), "gained": len(after_set - before_set),
                     "lost": len(before_set - after_set)},
        # O3 pairs are built from watched contracts: every pair above is bound.
        "bound": {"pairs": len(pairs), "gate_gained": gate["gained"]},
        "broad": {"pairs": len(broad_pairs), "gate_pass": promotion_count},
        "needs_stream_promotion_count": promotion_count,
        "examples": examples, "needs_stream_promotion": promotion,
    }


def _underlyings(plan, o1, inputs) -> list[str]:
    names = set()
    try:
        names.update(str(value) for value in plan.control_plane.universe.option_underlyings)
    except Exception:  # noqa: BLE001 - a plan without a universe: the lanes' own names below
        pass
    for invocation in tuple(getattr(o1, "invocations", ()) or ()):
        names.add(str(invocation.source.underlyer))
    for contract in (inputs or {}).get("contracts", ()):
        names.add(str(contract.underlying))
    return sorted(names)


def attach_o1_o3_activity_shadow(cursor, plan, o1, *, environ: Mapping[str, str] | None = None) -> None:
    """The native input assembly's hook. OFF: returns at once (no statement, nothing kept). RECORD: the window's one
    read (the first assembly of the cohort and cutoff; later assemblies reuse it) and the O1 / O3 comparison, kept for
    the window's line. The lanes, the evidence and every identity are never touched. Never raises."""
    if _off(environ):
        return
    cutoff_text = None
    try:
        cutoff_text = plan.cutoff.isoformat()
        key = (str(plan.control_plane.cohort_id), cutoff_text)
        if _STATE["key"] != key:
            _STATE.update(
                key=key,
                key_cutoff=plan.cutoff,
                read=None,
                reads=0,
                assemblies=0,
                document=None,
            )
        _STATE["assemblies"] += 1
        inputs = _O3_NOTE["inputs"] if _O3_NOTE["key"] == key else None
        if _STATE["read"] is None:
            from .advanced_options_activity_input import CONSUMER, read_activity_cursor

            started = time.perf_counter()
            read = read_activity_cursor(cursor, session_date=plan.control_plane.session_date, cutoff=plan.cutoff,
                                        underlyings=_underlyings(plan, o1, inputs),
                                        cohort_id=plan.control_plane.cohort_id)
            _STATE.update(read=read, reads=_STATE["reads"] + 1,
                          read_s=round(time.perf_counter() - started, 3), consumer=CONSUMER)
        read = _STATE["read"]
        rows = dict(read.rows) if read.usable else {}
        document = {
            "status": read.status, "manifest": read.manifest, "error": read.error,
            "selection_consumer": _STATE.get("consumer"), "read_s": _STATE.get("read_s"),
            "activity_rows": len(rows),
        }
        try:
            from .advanced_options_activity_input import os_activity_input_mode

            document["os_activity_input"] = os_activity_input_mode().value
        except Exception:  # noqa: BLE001
            document["os_activity_input"] = "INVALID"
        try:
            bound, marked = _bound(plan)
            document.update(activity_rows_bound=sum(1 for ticker in rows if ticker in bound),
                            activity_rows_not_bound=sum(1 for ticker in rows if ticker not in bound))
        except Exception as error:  # noqa: BLE001 - no bound set: every row counts as not bound, said on the line
            bound, marked = frozenset(), frozenset()
            document["bound_error"] = f"{type(error).__name__}"
        for lane, build in (("o1", lambda: _o1_document(plan, o1, rows, bound, marked)),
                            ("o3", lambda: _o3_document(plan, inputs, rows, bound))):
            try:
                document[lane] = build()
            except Exception as error:  # noqa: BLE001 - one lane's failure is its reason on the line
                document[lane] = {"status": f"FAILED:{type(error).__name__}", "error": str(error)[:200]}
        _STATE["document"] = document
        # --- G106 W2 (Dec 2): REALTIME_V3_O1_O3_REST_ACTIVITY (OFF = returns at once). RECORD: this window's rows and
        # bound set for the O1_O3_REST_ACTIVITY_RECORD line, and (after X5, once) the pinned REST cutoff marks.
        from .advanced_options_o3_activity_policy import attach_rest_marks

        attach_rest_marks(cursor, plan, rows=rows, bound=bound, marked=marked, inputs=inputs,
                          manifest=read.manifest if read.usable else None, environ=environ)
        # --- end G106 W2
    except Exception as error:  # noqa: BLE001 - the shadow never fails an assembly
        if cutoff_text is not None and (_STATE["key"] is None or _STATE["key"][1] != cutoff_text):
            _STATE.update(key=(None, cutoff_text), key_cutoff=plan.cutoff, read=None, reads=0, assemblies=0)
        _STATE["document"] = {"status": f"FAILED:{type(error).__name__}", "error": str(error)[:200]}


def record_o1_o3_activity_shadow(*, cutoff: datetime, window_id: str | None = None,
                                 environ: Mapping[str, str] | None = None, emit: Callable = _emit) -> dict | None:
    """After the window's run: OFF -> None at once. RECORD -> one O1_O3_ACTIVITY_SHADOW_RECORD line for this cutoff
    (status NO_ASSEMBLY when nothing was kept), then the window's state is cleared. Never raises."""
    # --- G106 W2 (Dec 2): REALTIME_V3_O1_O3_REST_ACTIVITY (OFF = returns at once). RECORD: its line first. ---
    try:
        from .advanced_options_o3_activity_policy import record_o3_activity_policy

        record_o3_activity_policy(cutoff=cutoff, window_id=window_id, environ=environ)
    except Exception:  # noqa: BLE001
        pass
    # --- end G106 W2
    if _off(environ):
        return None
    try:
        document = None
        reads = assemblies = 0
        if _STATE["key"] is not None and _STATE["key"][1] == cutoff.isoformat():
            document, reads, assemblies = _STATE["document"], _STATE["reads"], _STATE["assemblies"]
        _STATE.update(key=None, key_cutoff=None, read=None, reads=0, assemblies=0, document=None)
        if _O3_NOTE["key"] is not None and _O3_NOTE["key"][1] == cutoff.isoformat():
            _O3_NOTE.update(key=None, inputs=None)
        document = dict(document or {"status": "NO_ASSEMBLY"})
        mode = o1_o3_activity_shadow_mode(environ)
        document.update(contract=VERSION, mode=mode.value, applied=mode is O1O3ActivityShadowMode.ON,
                        policy_sha256=POLICY_SHA256, cutoff=cutoff.isoformat(), window_id=window_id, reads=reads,
                        assemblies=assemblies)
        emit(RECORD_EVENT, document)
        o1, o3 = document.get("o1") or {}, document.get("o3") or {}
        return {"status": document.get("status"), "o1_gained": o1.get("gained"), "o1_lost": o1.get("lost"),
                "o1_needs_stream_promotion": o1.get("needs_stream_promotion_count"),
                "o3_gate_gained": (o3.get("leg_gate") or {}).get("gained"),
                "o3_needs_stream_promotion": o3.get("needs_stream_promotion_count")}
    except Exception:  # noqa: BLE001
        return {"status": "RECORD_FAILED"}


__all__ = [
    "NOT_BOUND", "NO_FLOW_EVENT", "O1O3ActivityShadowMode", "POLICY", "POLICY_SHA256", "RECORD_EVENT", "SETTING",
    "SETTING_EVENT", "apply_o1_rest_activity", "attach_o1_o3_activity_shadow", "log_o1_o3_activity_shadow_setting",
    "note_o3_activity_shadow_inputs", "o1_merged_source", "o1_o3_activity_shadow_mode", "o1_o3_activity_shadow_on",
    "o1_participation",
    "o1_row_rule", "o3_merged_quote", "prepare_o1_o3_activity_shadow", "record_o1_o3_activity_shadow",
]
