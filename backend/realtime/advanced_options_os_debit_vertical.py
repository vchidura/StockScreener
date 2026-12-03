"""G106 D7 (Nov 18 night): the OS1 / OS2 debit-spread variant, RECORD only.

What it records: for every OS1 / OS2 invocation of a window (a stock-first signal paired with an Options contract: the
v1 pairing with an O1 event's contract, or with REALTIME_V3_OS_PARTICIPATION=ON the contract that confirmed the signal),
the directional debit vertical the O1 rule would build on that contract (`advanced_options_o1_debit_vertical.
select_debit_vertical`: long = the contract, short = same expiry and type further out of the money among the window's
watched contracts marked at the cutoff, nearest strike first; width 0.5%-10% of spot, reward / risk >= 1, leg open
interest / day volume floors, DTE <= 60, the O1 policy file and its environment thresholds), priced at the window's
cutoff marks. Alerts are unchanged: the OS packages stay what they are today (single contract, or the O1 vertical when
REALTIME_V3_O1_DEBIT_VERTICAL=ON gave the O1 event one), nothing here is hashed, stored or published.

`REALTIME_V3_OS_DEBIT_VERTICAL` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, no line (today, byte for byte) |
| RECORD | the native input load computes each OS invocation's vertical (reusing the O1 vertical inputs when that lane
           read them, else one guarded read of the same inputs behind a savepoint), and each OS executor logs one
           `OS_DEBIT_VERTICAL_RECORD {json}` line per window and lane: per invocation its evaluation status (SELECTED /
           OBSERVATION / NOT_SELECTED), today's package structure and the vertical or the reason none qualifies |
| ON | refused at the window service's start (`ON_NOT_BUILT`, r206): what ON would change is defined there |
Anything else and the window service refuses to start. Never fails the window: a read or build failure becomes the
reason on the line.

r206 (Dec 3 2026), the v2 legs (`options/policies/os_debit_vertical_v2.json`), under their own switch
`REALTIME_V3_OS_DEBIT_VERTICAL_V2` (OFF default / unset: this module, the window and W1 exactly as before; RECORD: needs
this switch at RECORD, refused at start otherwise):
- Every v1 field of the line is exactly as before (the O1 rule on the 1 s stream marks, O1's policy). Each item with a
  contract also gets a `v2` block, and the line a `v2` summary: the same rule (`select_debit_vertical`, unchanged) with
  the v2 policy's thresholds (O1 v1's, copied) on more leg marks and more short legs:
  (a) a leg without a 1 s stream mark takes the youngest of the stream's last quote at the window barrier at most 5 s
      old (`STREAM_NBBO_OLDER`, the journal head the window already reads; `advanced_options_o1dv_mark_tolerance`) and
      W1's REST cutoff mark (`REST_CUTOFF`, the window's pinned X5 quote, `options_rest_cutoff_mark`);
  (b) when no watched short leg qualifies, the window's DQ2 chain contracts (observed at or before the cutoff, not
      watched; their open interest / day volume as leg liquidity) are tried as short legs, priced from REST_CUTOFF only.
  Each leg names its mark source and age; a built v2 vertical carries both legs' entry quotes (W4 values the spread
  and its long leg side by side: `options_alert_outcomes_daily.os_vertical_shadow_rows`).
- Reads: none new for the stream heads (the window publishes the heads it read for REALTIME_V3_MARKS_AT_CUTOFF,
  `stream_heads_mode`); one guarded read of the window's X5 pin per assembly when REALTIME_V3_REST_CUTOFF_MARK=RECORD
  and some invocation has a contract (the pin exists only after the X5 step, i.e. in the executing assembly); the chain
  rows are the OS catalog lane's (no read).
- W1 feed: with the v2 legs on, REALTIME_V3_REST_CUTOFF_MARK=RECORD runs its v2 policy
  (`options_rest_cutoff_mark_v2.json`): the legs each v2 vertical still needs (`V2Outcome.needs`: an unmarked long, the
  first width- and liquidity-eligible short without a mark, watched first, then chain) ahead of the route and O1 legs,
  at most `feed.os_vertical.requests_maximum` requests a window.
"""
from __future__ import annotations

import json
import os
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Iterable, Mapping, Sequence
from uuid import UUID

OS_DEBIT_VERTICAL_SETTING = "REALTIME_V3_OS_DEBIT_VERTICAL"
OS_DEBIT_VERTICAL_V2_SETTING = "REALTIME_V3_OS_DEBIT_VERTICAL_V2"  # r206: the v2 legs (OFF / RECORD)
OS_DEBIT_VERTICAL_RECORD_EVENT = "OS_DEBIT_VERTICAL_RECORD"
OS_DEBIT_VERTICAL_CONTRACT = "os-debit-vertical-record-v1"
_LIST_LIMIT = 60
_LINE_BYTE_LIMIT = 15_000  # Docker splits a log line over 16 KiB; only v2 blocks are trimmed to stay under it
OS_DEBIT_VERTICAL_V2_POLICY_PATH = Path(__file__).resolve().parents[1] / "options" / "policies" / "os_debit_vertical_v2.json"
MARK_STREAM = "STREAM_NBBO"
MARK_STREAM_OLDER = "STREAM_NBBO_OLDER"
MARK_REST = "REST_CUTOFF"
LEG_WATCHED = "WATCHED"
LEG_CHAIN = "CHAIN"
# The v1 rule's reasons that depend on the short leg: v2 then tries the chain contracts as short legs.
SHORT_SIDE_REASONS = frozenset({
    "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT", "O1DV_SHORT_LEG_UNMARKED", "O1DV_SHORT_LEG_LIQUIDITY_BELOW_POLICY",
    "O1DV_NON_POSITIVE_DEBIT", "O1DV_DEBIT_NOT_BELOW_WIDTH", "O1DV_REWARD_RISK_BELOW_POLICY",
    "O1DV_NO_SHORT_WITHIN_WIDTH_POLICY",
})
ON_NOT_BUILT = (
    f"{OS_DEBIT_VERTICAL_SETTING}=ON is not built (G106 D7, r206). ON would make a SELECTED OS1 / OS2 invocation's "
    "package the debit vertical (BUY the confirmed contract, SELL the v2 short leg, both at their cutoff marks, exit at "
    "the session close) instead of the single contract. Missing: the OS vertical package, its candidate identity and "
    "its place in the native input identity; STREAM_NBBO_OLDER / REST_CUTOFF legs in package evidence, publication "
    "freshness and monitoring (W1 ON is not built either); outcome evidence that the spread beats the single contract "
    "(W4 os_vertical_shadow_rows over RECORD sessions); the user's word. Use RECORD"
)


class OSDebitVerticalMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def os_debit_vertical_mode(environ: Mapping[str, str] | None = None) -> OSDebitVerticalMode:
    """`REALTIME_V3_OS_DEBIT_VERTICAL`; unset or blank is OFF. Anything but OFF, RECORD or ON raises; ON is refused by
    the window service's start check (`prepare_os_debit_vertical`)."""
    raw = (os.environ if environ is None else environ).get(OS_DEBIT_VERTICAL_SETTING)
    value = (raw or "").strip().upper() or OSDebitVerticalMode.OFF.value
    try:
        return OSDebitVerticalMode(value)
    except ValueError:
        raise ValueError(f"{OS_DEBIT_VERTICAL_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def os_debit_vertical_v2_mode(environ: Mapping[str, str] | None = None) -> OSDebitVerticalMode:
    """`REALTIME_V3_OS_DEBIT_VERTICAL_V2` (r206): OFF (unset, blank) or RECORD; anything else raises."""
    raw = (os.environ if environ is None else environ).get(OS_DEBIT_VERTICAL_V2_SETTING)
    value = (raw or "").strip().upper() or OSDebitVerticalMode.OFF.value
    if value not in (OSDebitVerticalMode.OFF.value, OSDebitVerticalMode.RECORD.value):
        raise ValueError(f"{OS_DEBIT_VERTICAL_V2_SETTING} must be OFF or RECORD, not {raw!r}")
    return OSDebitVerticalMode(value)


def os_debit_vertical_v2_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """The v2 legs run: REALTIME_V3_OS_DEBIT_VERTICAL=RECORD and REALTIME_V3_OS_DEBIT_VERTICAL_V2=RECORD. Never raises
    (an invalid value is refused at the window start; here it is off)."""
    try:
        return (os_debit_vertical_mode(environ) is OSDebitVerticalMode.RECORD
                and os_debit_vertical_v2_mode(environ) is OSDebitVerticalMode.RECORD)
    except ValueError:
        return False


def prepare_os_debit_vertical(environ: Mapping[str, str] | None = None) -> OSDebitVerticalMode:
    """The window service's start check: an invalid value of either switch raises, ON raises (`ON_NOT_BUILT`), v2
    RECORD without the vertical at RECORD raises (it would record nothing), v2 RECORD loads the v2 policy (a broken
    file stops the service here, never a window). Both OFF / unset: nothing is read."""
    mode = os_debit_vertical_mode(environ)
    v2 = os_debit_vertical_v2_mode(environ)
    if mode is OSDebitVerticalMode.ON:
        raise ValueError(ON_NOT_BUILT)
    if v2 is OSDebitVerticalMode.RECORD:
        if mode is not OSDebitVerticalMode.RECORD:
            raise ValueError(f"{OS_DEBIT_VERTICAL_V2_SETTING}=RECORD needs {OS_DEBIT_VERTICAL_SETTING}=RECORD")
        os_debit_vertical_v2_policy()
    return mode


# ---- the v2 policy (r206) ---------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class OSDebitVerticalV2Policy:
    version: str
    sha256: str
    vertical: object  # advanced_options_o1_debit_vertical.O1DebitVerticalPolicy (v2 thresholds, v2 version)
    sources: tuple[str, ...]
    stream_older_maximum_age_seconds: int
    chain_short_leg: bool


def os_debit_vertical_v2_policy_from(document: Mapping) -> OSDebitVerticalV2Policy:
    """Validate the v2 policy document (a broken file stops the window service at start)."""
    from .advanced_options_o1_debit_vertical import O1DebitVerticalPolicy
    from .advanced_options_o1dv_mark_tolerance import O1DV_MARK_TOLERANCES_SECONDS
    from .contracts import canonical_sha256

    if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
        raise ValueError("OS debit vertical v2 policy: version is required")
    if document.get("applied") is not False:
        raise ValueError("OS debit vertical v2 policy: applied must be false (RECORD only)")
    block, marks, chain = document.get("vertical"), document.get("marks"), document.get("chain_short_leg")
    if not isinstance(block, Mapping) or not isinstance(marks, Mapping) or not isinstance(chain, Mapping):
        raise ValueError("OS debit vertical v2 policy: vertical, marks and chain_short_leg are required")
    vertical = O1DebitVerticalPolicy.from_document({"version": str(document["version"]), **{
        key: block[key] for key in ("minimum_dte", "maximum_dte", "minimum_width_fraction", "maximum_width_fraction",
                                    "minimum_return_on_risk", "minimum_leg_open_interest", "minimum_leg_day_volume")}})
    sources = tuple(str(value) for value in marks.get("sources") or ())
    if sources != (MARK_STREAM, MARK_STREAM_OLDER, MARK_REST):
        raise ValueError("OS debit vertical v2 policy: marks.sources must be "
                         f"{[MARK_STREAM, MARK_STREAM_OLDER, MARK_REST]}")
    age = marks.get("stream_older_maximum_age_seconds")
    if type(age) is not int or age not in O1DV_MARK_TOLERANCES_SECONDS:
        raise ValueError("OS debit vertical v2 policy: marks.stream_older_maximum_age_seconds must be one of the "
                         f"window's stream-head tolerances {list(O1DV_MARK_TOLERANCES_SECONDS)}")
    if type(chain.get("enabled")) is not bool:
        raise ValueError("OS debit vertical v2 policy: chain_short_leg.enabled must be true or false")
    return OSDebitVerticalV2Policy(version=str(document["version"]), sha256=canonical_sha256(dict(document)),
                                   vertical=vertical, sources=sources, stream_older_maximum_age_seconds=age,
                                   chain_short_leg=chain["enabled"])


_V2_POLICY: dict = {}


def os_debit_vertical_v2_policy(path: Path | str = OS_DEBIT_VERTICAL_V2_POLICY_PATH) -> OSDebitVerticalV2Policy:
    """The v2 policy file, read once per process."""
    key = str(Path(path).resolve())
    if key not in _V2_POLICY:
        _V2_POLICY[key] = os_debit_vertical_v2_policy_from(json.loads(Path(path).read_text(encoding="utf-8")))
    return _V2_POLICY[key]


def stream_heads_mode(base, cutoff_read, environ: Mapping[str, str] | None = None):
    """The mode the window publishes its stream heads with (`publish_o1dv_window_quotes`): RECORD when the v2 legs
    run (`os_debit_vertical_v2_enabled`) and the window already read the heads (REALTIME_V3_MARKS_AT_CUTOFF RECORD /
    JOURNAL), so D7 never adds a journal read; otherwise `base` (REALTIME_V3_O1DV_MARK_TOLERANCE's mode, unchanged).
    The O1 loader and executor read the published heads only under their own switch. Never raises."""
    try:
        from .advanced_options_o1dv_mark_tolerance import O1DVMarkToleranceMode

        if base is O1DVMarkToleranceMode.RECORD or cutoff_read is None:
            return base
        if not os_debit_vertical_v2_enabled(environ):
            return base
        return O1DVMarkToleranceMode.RECORD
    except Exception:  # noqa: BLE001 - the window's own read of the switch fails loudly elsewhere
        return base


# ---- outcomes ---------------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class OSDebitVerticalOutcome:
    """What the vertical rule gives one OS invocation at one cutoff: a vertical, or the stable reason it has none."""

    event_id: UUID
    signal_id: str
    underlyer: str
    direction: int
    pairing: str  # V1_O1_EVENT / V2_PARTICIPATION
    contract_ticker: str | None
    package_structure: str | None  # today's package: SINGLE_CONTRACT / O1_DEBIT_VERTICAL / None
    vertical: object | None = None  # advanced_options_o1_debit_vertical.DebitVertical
    reason: str | None = None
    v2: object | None = None  # V2Outcome (r206; RECORD with a contract only)


@dataclass(frozen=True, slots=True)
class OSDebitVerticalLane:
    """One lane's outcomes (aligned with the lane's invocations), or the reason the lane has none."""

    outcomes: tuple[OSDebitVerticalOutcome, ...] = ()
    status: str = "OK"
    policy_version: str | None = None
    policy_sha256: str | None = None
    inputs_source: str | None = None  # O1_LANE / OWN_READ / NONE
    v2: object | None = None  # V2Inputs status / policy (r206); None = v2 not computed


@dataclass(frozen=True, slots=True)
class OlderStreamMark:
    """The stream's last quote at the window barrier, older than the 1 s cutoff mark but within the v2 bound
    (duck-types the window's leg mark for the vertical rule)."""

    instrument_id: int
    bid: Decimal
    ask: Decimal
    mark: Decimal
    market_time: datetime
    age_seconds: float
    evidence_id: object = None
    mark_source: str = MARK_STREAM_OLDER


@dataclass(frozen=True)
class V2Inputs:
    """The window's extra leg marks and short legs for v2 (built once per assembly)."""

    older: Mapping[int, OlderStreamMark]  # instrument id -> head within the v2 bound
    older_wide: frozenset  # instrument ids with a head within the widest tolerance (record only)
    rest: Mapping[str, object]  # contract ticker -> options_rest_cutoff_mark.RestMark
    chain_rows: tuple
    status: Mapping[str, object]


@dataclass(frozen=True)
class V2Outcome:
    """One invocation's v2 vertical, or its reason; `needs` = the contracts that still need a REST cutoff mark."""

    vertical: object | None = None
    reason: str | None = None  # the final reason (the chain pass's when it ran)
    watched_reason: str | None = None  # the watched pass's reason
    long_from: str | None = None
    long_source: str | None = None
    chain_shorts: int = 0
    needs: tuple[str, ...] = ()
    wider_head: bool = False  # LONG_LEG_UNMARKED with a stream head inside the widest tolerance (record only)


def _package_structure(package) -> str | None:
    if package is None:
        return None
    from .advanced_options_o1_debit_vertical import is_o1_debit_vertical_package

    if is_o1_debit_vertical_package(package):
        return "O1_DEBIT_VERTICAL"
    legs = getattr(package, "legs", ()) or ()
    return "SINGLE_CONTRACT" if len(legs) == 1 else f"LEGS_{len(legs)}"


def _invocation_view(invocation) -> tuple[str, str | None, str]:
    """(pairing, contract ticker, signal id) of a v1 or v2 OS invocation."""
    signal = invocation.signal
    if hasattr(invocation, "outcome"):  # AdvancedOSParticipationInvocation (AL5 ON)
        outcome = invocation.outcome
        contract = getattr(outcome, "confirmed_contract", None) if getattr(outcome, "confirmed", False) else None
        return "V2_PARTICIPATION", contract, str(signal.signal_id)
    source = invocation.source
    return "V1_O1_EVENT", (None if source is None else str(source.contract_ticker)), str(signal.signal_id)


# ---- v2 (pure) --------------------------------------------------------------------------------------------------------

def _t(value) -> str:
    return str(value or "").strip().upper()


def leg_source(mark) -> str:
    return getattr(mark, "mark_source", None) or MARK_STREAM


def _age(mark, cutoff: datetime) -> float:
    age = getattr(mark, "age_seconds", None)
    return round(float(age if age is not None else (cutoff - mark.market_time).total_seconds()), 3)


def _youngest(older, rest, cutoff: datetime):
    """The younger of the older stream head and the REST mark (ties: the stream)."""
    found = [mark for mark in (older, rest) if mark is not None and mark.market_time <= cutoff]
    if not found:
        return None
    return min(found, key=lambda mark: (cutoff - mark.market_time, 0 if leg_source(mark) == MARK_STREAM_OLDER else 1))


def _further(rows, long) -> list:
    call = long.call_put == "C"
    return [row for row in rows
            if row.underlying == long.underlying and row.expiration == long.expiration
            and row.call_put == long.call_put and row.multiplier == long.multiplier
            and row.instrument_id != long.instrument_id
            and (row.strike > long.strike if call else row.strike < long.strike)]


def _first_short_need(long, candidates, marks, quotes, unmarked, *, spot, cutoff, policy,
                      skip_marked: bool) -> tuple[str, str | None]:
    """The short leg a REST mark should be asked for: the rule's order (nearest strike first, inside the width policy),
    passing the liquidity floors. ("NEED", ticker) for the first such leg without a usable mark; ("MARKED", None) when
    the first such leg is marked and `skip_marked` is false (the rule tries it first: nothing to ask); ("NONE", None)
    when no leg passes. `skip_marked`: the marked legs already failed (a short-side reason), look further."""
    from .advanced_options_o1_debit_vertical import _liquid, usable_mark

    if spot is None or not spot.is_finite() or spot <= 0:
        return "NONE", None
    for row in sorted(candidates, key=lambda row: (abs(row.strike - long.strike), row.contract_ticker)):
        fraction = abs(row.strike - long.strike) / spot
        if fraction < policy.minimum_width_fraction:
            continue
        if fraction > policy.maximum_width_fraction:
            break
        if not _liquid(row, quotes, policy):
            continue
        if usable_mark(row, marks, unmarked, cutoff) is None:
            return "NEED", _t(row.contract_ticker)
        if not skip_marked:
            return "MARKED", None
    return "NONE", None


def _chain_reason(reason: str) -> str:
    if reason == "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT":
        return "OSDV2_CHAIN_NO_FURTHER_OTM_CONTRACT"
    if reason == "O1DV_SHORT_LEG_UNMARKED":
        return "OSDV2_CHAIN_SHORT_LEG_NO_REST_MARK"
    return "OSDV2_CHAIN_" + (reason[5:] if reason.startswith("O1DV_") else reason)


def v2_vertical(ticker: str, inputs, plan, legs: V2Inputs, policy: OSDebitVerticalV2Policy) -> V2Outcome:
    """The v2 vertical of one contract (never raises on data): the O1 rule on the watched contracts with merged leg
    marks, then (short-side failure) on the chain contracts as short legs."""
    from .advanced_options_o1_debit_vertical import select_debit_vertical, usable_mark
    from .options_rest_cutoff_mark import chain_contracts

    try:
        cutoff = plan.cutoff
        rule = policy.vertical
        unmarked0 = frozenset(int(value) for value in plan.unmarked_instrument_ids)
        by_ticker = {_t(row.contract_ticker): row for row in inputs.contracts}
        usable_rows = [row for row in legs.chain_rows
                       if getattr(row, "observed_at", None) is not None and row.observed_at <= cutoff]
        long, long_from = by_ticker.get(_t(ticker)), LEG_WATCHED
        if long is None:
            found = chain_contracts([row for row in usable_rows if _t(row.contract_ticker) == _t(ticker)],
                                    watched=by_ticker)[0]
            if not found:
                return V2Outcome(reason="O1DV_LONG_LEG_NOT_WATCHED", watched_reason="O1DV_LONG_LEG_NOT_WATCHED")
            long, long_from = found[0], LEG_CHAIN
        # Only the long's underlying, expiry and type matter to the rule: the rest of the window is not touched.
        key = (_t(long.underlying), long.expiration, long.call_put)
        watched = [row for row in inputs.contracts
                   if (_t(row.underlying), row.expiration, row.call_put) == key and row is not long]
        marks = {int(row.instrument_id): inputs.marks[row.instrument_id] for row in (*watched, long)
                 if row.instrument_id in inputs.marks}
        quotes = {int(row.instrument_id): inputs.quotes[row.instrument_id] for row in (*watched, long)
                  if row.instrument_id in inputs.quotes}
        unmarked = set(unmarked0)
        for contract in (*watched, long) if long_from == LEG_WATCHED else watched:
            instrument_id = int(contract.instrument_id)
            if usable_mark(contract, inputs.marks, unmarked0, cutoff) is not None:
                continue
            rest = legs.rest.get(_t(contract.contract_ticker))
            pick = _youngest(legs.older.get(instrument_id),
                             None if rest is None else rest.with_instrument(instrument_id), cutoff)
            if pick is not None:
                marks[instrument_id] = pick
                unmarked.discard(instrument_id)
        chain, liquidity = chain_contracts(
            [row for row in usable_rows if (_t(row.underlying), row.expiration, row.call_put) == key],
            watched=by_ticker)
        chain_marks = {}
        for contract in chain:
            rest = legs.rest.get(contract.contract_ticker)
            if rest is not None:
                chain_marks[contract.instrument_id] = rest.with_instrument(contract.instrument_id)
        contracts = [*watched, long]
        if long_from == LEG_CHAIN:
            quotes[long.instrument_id] = liquidity[long.instrument_id]
            if long.instrument_id in chain_marks:
                marks[long.instrument_id] = chain_marks[long.instrument_id]
        spot = inputs.spots.get(long.underlying)
        common = dict(spot=spot, session_date=plan.control_plane.session_date, cutoff=cutoff, policy=rule)
        long_mark = usable_mark(long, marks, frozenset(unmarked), cutoff)
        long_source = None if long_mark is None else leg_source(long_mark)
        first = select_debit_vertical(long, contracts, marks, quotes, unmarked=unmarked, **common)
        if not isinstance(first, str):
            return V2Outcome(vertical=first, long_from=long_from, long_source=long_source)
        further = [row for row in _further(chain, long) if row.contract_ticker != long.contract_ticker]
        merged_marks, merged_quotes = {**marks, **chain_marks}, {**quotes, **liquidity}
        needs = []
        if first == "O1DV_LONG_LEG_UNMARKED" or first in SHORT_SIDE_REASONS:
            if long_mark is None:
                needs.append(_t(long.contract_ticker))
            skip_marked = first in SHORT_SIDE_REASONS
            found, short = _first_short_need(long, _further(contracts, long), marks, quotes, frozenset(unmarked),
                                             spot=spot, cutoff=cutoff, policy=rule, skip_marked=skip_marked)
            if found == "NONE" and policy.chain_short_leg:
                found, short = _first_short_need(long, further, merged_marks, merged_quotes, frozenset(unmarked),
                                                 spot=spot, cutoff=cutoff, policy=rule, skip_marked=skip_marked)
            if short is not None:
                needs.append(short)
        wider = first == "O1DV_LONG_LEG_UNMARKED" and int(long.instrument_id) in legs.older_wide
        if first not in SHORT_SIDE_REASONS or not policy.chain_short_leg or not further:
            return V2Outcome(reason=first, watched_reason=first, long_from=long_from, long_source=long_source,
                             needs=tuple(needs), wider_head=wider)
        second = select_debit_vertical(long, [long, *further], merged_marks, merged_quotes, unmarked=unmarked,
                                       **common)
        if not isinstance(second, str):
            return V2Outcome(vertical=second, watched_reason=first, long_from=long_from, long_source=long_source,
                             chain_shorts=len(further))
        return V2Outcome(reason=_chain_reason(second), watched_reason=first, long_from=long_from,
                         long_source=long_source, chain_shorts=len(further), needs=tuple(needs))
    except (ValueError, TypeError, ArithmeticError, KeyError, AttributeError) as error:
        return V2Outcome(reason=f"OSDV2_BUILD_FAILED:{type(error).__name__}")


def v2_record(vertical, cutoff: datetime) -> dict:
    """The built v2 vertical with each leg's source, age and entry quote (what W4 values)."""
    def leg(contract, mark) -> dict:
        return {"contract": contract.contract_ticker, "source": leg_source(mark), "age_s": _age(mark, cutoff),
                "bid": str(mark.bid), "ask": str(mark.ask), "mark": str(mark.mark),
                "market_time": mark.market_time.isoformat(), "strike": str(contract.strike),
                "from": LEG_CHAIN if int(contract.instrument_id) < 0 else LEG_WATCHED}

    record = vertical.record()
    return {**record, "expiration": vertical.long.expiration.isoformat(), "multiplier": vertical.multiplier,
            "legs": {"long": leg(vertical.long, vertical.long_mark), "short": leg(vertical.short, vertical.short_mark)}}


def load_v2_inputs(cursor, plan, policy: OSDebitVerticalV2Policy) -> V2Inputs:
    """The window's stream heads (published by the window), its pinned REST marks (one guarded read, W1 RECORD only)
    and its DQ2 chain rows (the OS catalog lane's). Never raises: a failed source is its status."""
    status: dict = {}
    older, wide = {}, frozenset()
    try:
        from .advanced_options_o1dv_mark_tolerance import current_window

        window = current_window(plan.cutoff, plan.control_plane.cohort_id)
        if window is None:
            status["stream_heads"] = "NOT_PUBLISHED"
        else:
            status["stream_heads"] = window.status
            for instrument_id, head in (window.marks.get(policy.stream_older_maximum_age_seconds) or {}).items():
                older[int(instrument_id)] = OlderStreamMark(int(instrument_id), head.bid, head.ask, head.mark,
                                                            head.market_time, head.age_ms / 1000)
            widest = max(window.marks) if window.marks else None
            wide = frozenset(int(key) for key in (window.marks.get(widest) or {})) if widest is not None else frozenset()
    except Exception as error:  # noqa: BLE001
        status["stream_heads"] = f"FAILED:{type(error).__name__}"
    rest = {}
    try:
        from .options_rest_cutoff_mark import (
            RestCutoffMarkMode, active_policy, rest_cutoff_mark_mode, rest_marks_from_pin,
        )

        if rest_cutoff_mark_mode() is not RestCutoffMarkMode.RECORD:
            status["rest"] = "W1_OFF"
        else:
            from .options_rest_cutoff_quotes import read_pinned_cutoff_quotes_cursor

            pinned = read_pinned_cutoff_quotes_cursor(cursor, session_date=plan.control_plane.session_date,
                                                      cohort_id=plan.control_plane.cohort_id, cutoff=plan.cutoff)
            marks = rest_marks_from_pin(pinned, cutoff=plan.cutoff, policy=active_policy())
            rest = dict(marks.marks)
            status["rest"] = pinned.status
            status["rest_marks"] = len(rest)
    except Exception as error:  # noqa: BLE001
        status["rest"] = f"FAILED:{type(error).__name__}"
    rows: tuple = ()
    try:
        from .options_rest_cutoff_mark import catalog_rows

        rows = tuple(row for items in catalog_rows(plan.control_plane.cohort_id, plan.cutoff).values()
                     for row in items)
        status["chain_rows"] = len(rows)
    except Exception as error:  # noqa: BLE001
        status["chain_rows"] = f"FAILED:{type(error).__name__}"
    return V2Inputs(older=older, older_wide=wide, rest=rest, chain_rows=rows, status=status)


def os_debit_vertical_outcomes(invocations: Sequence[object], inputs, plan, *, policy,
                               inputs_reason: str | None = None, v2: tuple | None = None,
                               ) -> tuple[OSDebitVerticalOutcome, ...]:
    """One outcome per invocation, in order. Never raises on market data (each failure is that invocation's reason).
    `v2` = (V2Inputs, OSDebitVerticalV2Policy): each outcome with a contract also gets its v2 vertical."""
    from .advanced_options_o1_debit_vertical import select_debit_vertical

    outcomes = []
    for invocation in invocations:
        signal = invocation.signal
        pairing, ticker, signal_id = _invocation_view(invocation)
        base = dict(
            event_id=invocation.event_id, signal_id=signal_id, underlyer=str(signal.underlyer),
            direction=int(signal.direction), pairing=pairing, contract_ticker=ticker,
            package_structure=_package_structure(getattr(invocation, "package", None)),
        )
        if ticker is None:
            outcomes.append(OSDebitVerticalOutcome(**base, reason="OSDV_NO_CONTRACT"))
            continue
        if v2 is not None and inputs is not None:
            base["v2"] = v2_vertical(ticker, inputs, plan, v2[0], v2[1])
        if inputs is None:
            outcomes.append(OSDebitVerticalOutcome(**base, reason=inputs_reason or "O1DV_INPUTS_UNAVAILABLE"))
            continue
        try:
            long = inputs.by_ticker.get(ticker.strip().upper())
            result = select_debit_vertical(
                long, inputs.contracts, inputs.marks, inputs.quotes,
                unmarked=plan.unmarked_instrument_ids,
                spot=None if long is None else inputs.spots.get(long.underlying),
                session_date=plan.control_plane.session_date, cutoff=plan.cutoff, policy=policy,
            )
        except (ValueError, TypeError, ArithmeticError, KeyError, AttributeError) as error:
            result = f"O1DV_BUILD_FAILED:{type(error).__name__}"
        if isinstance(result, str):
            outcomes.append(OSDebitVerticalOutcome(**base, reason=result))
        else:
            outcomes.append(OSDebitVerticalOutcome(**base, vertical=result))
    return tuple(outcomes)


def _v2_wanted(lanes: Mapping[object, object]) -> bool:
    return any(not lane.blocked_reason_codes and any(_invocation_view(item)[1] for item in lane.invocations)
               for lane in lanes.values())


def attach_os_debit_verticals(cursor, plan, lanes: Mapping[object, object], *, o1_vertical: Mapping | None = None):
    """RECORD: each OS lane with its outcomes on `os_vertical` (never part of an identity). Returns the lanes in the
    same mapping shape. Reads only when some lane has invocations and the O1 lane did not already read the inputs.
    Never raises: a failure is the lanes' status."""
    from dataclasses import replace

    from .advanced_options_o1_debit_vertical import load_o1_vertical_inputs_guarded, o1_debit_vertical_policy

    result = {}
    try:
        policy = o1_debit_vertical_policy()
        inputs, reason, source = None, None, "NONE"
        if any(lane.invocations for lane in lanes.values()):
            if o1_vertical and o1_vertical.get("inputs") is not None:
                inputs, source = o1_vertical["inputs"], "O1_LANE"
            else:
                inputs, reason = load_o1_vertical_inputs_guarded(cursor, plan)
                source = "OWN_READ"
        # r206 v2 (REALTIME_V3_OS_DEBIT_VERTICAL_V2=RECORD): its own guard, so nothing in it can change the v1 outcomes.
        v2, v2_state = None, None
        if inputs is not None:
            try:
                if os_debit_vertical_v2_enabled() and _v2_wanted(lanes):
                    v2_policy = os_debit_vertical_v2_policy()
                    legs = load_v2_inputs(cursor, plan, v2_policy)
                    v2 = (legs, v2_policy)
                    v2_state = {"policy": v2_policy.version, "policy_sha256": v2_policy.sha256,
                                "inputs": dict(legs.status)}
            except Exception as error:  # noqa: BLE001
                v2, v2_state = None, {"status": f"V2_FAILED:{type(error).__name__}"}
        for detector, lane in lanes.items():
            if lane.blocked_reason_codes:
                record = OSDebitVerticalLane(status="LANE_BLOCKED", policy_version=policy.version,
                                             policy_sha256=policy.policy_sha256, inputs_source=source)
            else:
                record = OSDebitVerticalLane(
                    outcomes=os_debit_vertical_outcomes(lane.invocations, inputs, plan, policy=policy,
                                                        inputs_reason=reason, v2=v2),
                    policy_version=policy.version, policy_sha256=policy.policy_sha256, inputs_source=source,
                    v2=v2_state)
            result[detector] = replace(lane, os_vertical=record)
        return result
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        status = f"RECORD_FAILED:{type(error).__name__}"[:80]
        out = {}
        for detector, lane in lanes.items():
            try:
                out[detector] = replace(lane, os_vertical=OSDebitVerticalLane(status=status))
            except Exception:  # noqa: BLE001
                out[detector] = lane
        return out


def _v2_item(outcome: V2Outcome, cutoff: datetime) -> dict:
    if outcome.vertical is not None:
        item = {"vertical": v2_record(outcome.vertical, cutoff), "long_from": outcome.long_from}
        if outcome.watched_reason:
            item["watched_reason"] = outcome.watched_reason
        return item
    item = {"reason": outcome.reason, "long_from": outcome.long_from, "long_source": outcome.long_source}
    if outcome.watched_reason and outcome.watched_reason != outcome.reason:
        item["watched_reason"] = outcome.watched_reason
    if outcome.chain_shorts:
        item["chain_shorts"] = outcome.chain_shorts
    if outcome.needs:
        item["needs"] = list(outcome.needs)
    if outcome.wider_head:
        item["wider_head"] = True
    return item


def _v2_summary(lane: OSDebitVerticalLane, statuses: Sequence, cutoff: datetime) -> dict:
    counts, reasons, sources = Counter(), Counter(), Counter()
    for index, outcome in enumerate(lane.outcomes):
        found = outcome.v2
        if found is None:
            continue
        status = statuses[index] if index < len(statuses) else None
        counts["evaluated"] += 1
        if found.vertical is not None:
            counts["built"] += 1
            counts["built_selected"] += int(status == "SELECTED")
            counts["built_observation"] += int(status == "OBSERVATION")
            counts["built_with_chain_short"] += int(int(found.vertical.short.instrument_id) < 0)
            sources["long:" + leg_source(found.vertical.long_mark)] += 1
            sources["short:" + leg_source(found.vertical.short_mark)] += 1
        else:
            reasons[found.reason] += 1
        counts["needs_rest"] += len(found.needs)
        counts["wider_head"] += int(found.wider_head)
    return {**(lane.v2 or {}), **{key: counts[key] for key in (
        "evaluated", "built", "built_selected", "built_observation", "built_with_chain_short", "needs_rest",
        "wider_head")}, "rejected": dict(sorted(reasons.items())), "leg_sources": dict(sorted(sources.items()))}


def os_debit_vertical_document(detector: str, cutoff: datetime, lane: OSDebitVerticalLane,
                               evaluations: Sequence[object] = ()) -> dict:
    """One lane's RECORD document for one window (pure). `evaluations` are the executor's, one per invocation."""
    statuses = [getattr(row, "selection_status", None) for row in evaluations]
    items, reasons, counts = [], Counter(), Counter()
    for index, outcome in enumerate(lane.outcomes):
        status = statuses[index] if index < len(statuses) else None
        counts["invocations"] += 1
        counts[f"status:{status}"] += 1
        item = {
            "event_id": str(outcome.event_id), "signal_id": outcome.signal_id, "underlyer": outcome.underlyer,
            "direction": outcome.direction, "pairing": outcome.pairing, "long": outcome.contract_ticker,
            "status": status, "package_today": outcome.package_structure,
        }
        if outcome.vertical is not None:
            counts["built"] += 1
            counts["built_selected"] += int(status == "SELECTED")
            item["vertical"] = outcome.vertical.record()
        else:
            reasons[outcome.reason] += 1
            item["reason"] = outcome.reason
        if outcome.v2 is not None:
            item["v2"] = _v2_item(outcome.v2, cutoff)
        items.append(item)
    # Selected first, then built, then the rest, so the cap keeps what matters.
    items.sort(key=lambda row: (row["status"] != "SELECTED", "vertical" not in row, row["underlyer"],
                                str(row["long"]), row["event_id"]))
    document = {
        "contract": OS_DEBIT_VERTICAL_CONTRACT, "mode": OSDebitVerticalMode.RECORD.value, "applied": False,
        "execution_permission": False, "detector": detector, "cutoff": cutoff.isoformat(),
        "status": lane.status, "policy": lane.policy_version, "policy_sha256": lane.policy_sha256,
        "inputs": lane.inputs_source,
        "invocations": counts["invocations"], "built": counts["built"], "built_selected": counts["built_selected"],
        "by_status": {key.split(":", 1)[1]: value for key, value in sorted(counts.items())
                      if key.startswith("status:")},
        "rejected": dict(sorted(reasons.items())),
        "items": items[:_LIST_LIMIT],
        "truncated": len(items) > _LIST_LIMIT,
    }
    if lane.v2 is not None:
        document["v2"] = _v2_summary(lane, statuses, cutoff)
        _bound_v2(document)
    return document


def _bound_v2(document: dict) -> None:
    """Keep the line under Docker's split size by dropping v2 item blocks from the end (v1 fields never change)."""
    def size() -> int:
        return len(json.dumps(document, sort_keys=True, default=str).encode("utf-8"))

    if size() <= _LINE_BYTE_LIMIT:
        return
    for item in reversed(document["items"]):
        if item.pop("v2", None) is not None:
            document["v2"]["items_trimmed"] = document["v2"].get("items_trimmed", 0) + 1
            if size() <= _LINE_BYTE_LIMIT:
                return


def log_os_debit_vertical_record(detector: str, cutoff: datetime, lane, evaluations: Iterable[object] = ()) -> None:
    """The executor's line (RECORD only: `lane` is None when OFF). Never raises."""
    if lane is None:
        return
    try:
        document = os_debit_vertical_document(detector, cutoff, lane, tuple(evaluations))
    except Exception as error:  # noqa: BLE001
        document = {"contract": OS_DEBIT_VERTICAL_CONTRACT, "mode": OSDebitVerticalMode.RECORD.value,
                    "detector": detector, "status": "RECORD_FAILED",
                    "reason": f"{type(error).__name__}: {error}"[:200]}
    try:
        print(f"{OS_DEBIT_VERTICAL_RECORD_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001
        pass


__all__ = [
    "MARK_REST", "MARK_STREAM", "MARK_STREAM_OLDER", "ON_NOT_BUILT", "OSDebitVerticalLane", "OSDebitVerticalMode",
    "OS_DEBIT_VERTICAL_V2_SETTING", "os_debit_vertical_v2_enabled", "os_debit_vertical_v2_mode",
    "OSDebitVerticalOutcome", "OSDebitVerticalV2Policy", "OS_DEBIT_VERTICAL_RECORD_EVENT",
    "OS_DEBIT_VERTICAL_SETTING", "OlderStreamMark", "V2Inputs", "V2Outcome", "attach_os_debit_verticals",
    "load_v2_inputs", "log_os_debit_vertical_record", "os_debit_vertical_document", "os_debit_vertical_mode",
    "os_debit_vertical_outcomes", "os_debit_vertical_v2_policy", "os_debit_vertical_v2_policy_from",
    "prepare_os_debit_vertical", "stream_heads_mode", "v2_record", "v2_vertical",
]
