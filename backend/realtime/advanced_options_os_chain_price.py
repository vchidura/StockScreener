"""OS chain price, record only (G106 section 17, Nov 30 2026): REST cutoff prices for the contracts an OS stock signal
needs and the stream does not carry.

Why: user, Nov 30: build what is possible now to get the prices too, to be validated in today's live run. Under the
stock-only confirmation an OS signal alerts only through a WATCHED contract with a streamed cutoff mark. On Nov 27, 119
of 259 signal expressions (46%) had an eligible contract only in the chain (all of IWM, SPY, QQQ, MU, AVGO, COIN, SNOW),
and the OS debit spread (D7) was built for 3 of 27 confirmed signals because the next strike out was not watched (23).
The X5 step (`options_rest_cutoff_quotes`, RECORD) already fetches, stores and pins as-of-cutoff REST quotes for a
window's promotion set, and its CHAIN_ONLY source was an empty hook. This module fills that hook.

What it does, per OS lane and window, for every live OS signal the lane evaluated:
- from the window's chain rows (the DQ2 read of `rt.option_breadth_current`, cached per window and shared with the
  expression catalog record; rows captured after the cutoff are never used) it picks the contract the stock-only rule
  would pick if the chain were watched: the rule's own seeds (`advanced_options_os_stock_arm.STOCK_ARM_SEEDS`: 5 to 45
  days, abs delta 0.35 to 0.60 nearest 0.45, spread at most 10% of mid, mid at least 0.25) and the liquidity floor,
  ranked as the rule ranks. The delta is the chain row's (the platform's local delta, else the provider's), where the
  rule computes its own from the streamed mid: a contract near a band edge can differ;
- a signal with no streamed expression asks for that contract (the long leg) and the next strike further out of the
  money in the same expiry (the spread's short leg);
- a signal that has a streamed expression asks only for the next strike out of that contract;
- the legs the stream does not carry go to X5 as CHAIN_ONLY requests, one leg a request, long legs first. X5 keeps
  its own cap (20 unique contracts a window), budget and deadline, and drops what does not fit, on its line.
One `OS_CHAIN_PRICE_RECORD {json}` line per lane and window says which signal asked for which contract; the price is on
X5's `OPTIONS_REST_CUTOFF_QUOTES_RECORD` line of the same window (`sources` holds CHAIN_ONLY), joined by contract.

`REALTIME_V3_OS_CHAIN_PRICE` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, no line, the X5 hook returns nothing |
| RECORD | the above. The prices need REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES=RECORD (live since Nov 27); without it only
           this module's line is written |
ON is not offered: nothing here confirms a signal, prices a package or publishes an alert. An alert on a REST price
needs the X5 ON work (REST mark evidence, lane admission, publication freshness, monitoring), which is not built. Any
other value writes one line saying so and does nothing. Never raises; the lanes do not read it.
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from datetime import date, datetime
from typing import Mapping, Sequence

from .advanced_options_os_stock_arm import OS_STOCK_ARM_POLICY_VERSION, STOCK_ARM_SEEDS

OS_CHAIN_PRICE_SETTING = "REALTIME_V3_OS_CHAIN_PRICE"
OS_CHAIN_PRICE_RECORD_EVENT = "OS_CHAIN_PRICE_RECORD"
RECORD_CONTRACT = "os-chain-price-record-v1"
MINIMUM_OPEN_INTEREST, MINIMUM_DAY_VOLUME = 100, 500   # the O1 liquidity floor's defaults
MAX_LINE_SIGNALS = 40

R_STALE, R_TYPE, R_DTE, R_QUOTE, R_MID, R_SPREAD, R_FLOOR, R_NO_DELTA, R_DELTA = (
    "AFTER_CUTOFF", "OTHER_TYPE", "DTE", "NO_QUOTE", "MID_LOW", "SPREAD_WIDE", "FLOOR", "DELTA_MISSING", "DELTA")

# One window at a time per process (the window assembles its inputs up to three times and has two OS lanes).
# `entries` (Dec 2, G106 W1): each signal's line entry, read by the REST cutoff mark record (memory only).
_WINDOW: dict = {"key": None, "requests": {}, "printed": set(), "entries": {}}


def mode(environ: Mapping[str, str] | None = None) -> str:
    """OFF or RECORD; anything else raises ValueError."""
    value = ((os.environ if environ is None else environ).get(OS_CHAIN_PRICE_SETTING) or "").strip().upper() or "OFF"
    if value not in ("OFF", "RECORD"):
        raise ValueError(f"{OS_CHAIN_PRICE_SETTING} must be OFF or RECORD, not {value!r}")
    return value


# ---- the pick (pure) --------------------------------------------------------------------------------------------------

def _seed(name: str) -> float:
    return float(STOCK_ARM_SEEDS[name])


def _usable(row, cutoff: datetime) -> bool:
    return row.observed_at is None or row.observed_at <= cutoff


def next_strike_out(rows: Sequence, *, call_put: str, expiration: date, strike: float, cutoff: datetime):
    """The same expiry's next strike further out of the money with a bid, or None."""
    call = call_put == "C"
    further = [row for row in rows
               if row.call_put == call_put and row.expiration == expiration and _usable(row, cutoff)
               and (row.strike > strike if call else row.strike < strike) and row.bid is not None and row.bid > 0
               and row.ask is not None and row.ask >= row.bid]
    if not further:
        return None
    return min(further, key=lambda row: (abs(row.strike - strike), row.contract_ticker))


def chain_pick(rows: Sequence, direction: int, *, cutoff: datetime, session_date: date) -> dict:
    """The contract the stock-only rule's seeds pick from the chain rows of one underlying, and its next strike out.
    {long, short, eligible, reasons}; long is None when nothing passes."""
    wanted = "C" if int(direction) == 1 else "P"
    reasons: Counter[str] = Counter()
    eligible = []
    low, high = _seed("preferred_dte_low"), _seed("preferred_dte_high")
    for row in rows:
        if row.call_put != wanted:
            reasons[R_TYPE] += 1
            continue
        if not _usable(row, cutoff):
            reasons[R_STALE] += 1
            continue
        dte = (row.expiration - session_date).days
        if not _seed("minimum_dte") <= dte <= _seed("maximum_dte"):
            reasons[R_DTE] += 1
            continue
        if row.bid is None or row.ask is None or not row.bid > 0 or not row.ask >= row.bid:
            reasons[R_QUOTE] += 1
            continue
        if row.mid < _seed("minimum_mid"):
            reasons[R_MID] += 1
            continue
        if row.spread_pct_of_mid > _seed("maximum_spread_pct_of_mid"):
            reasons[R_SPREAD] += 1
            continue
        if (row.open_interest is None or row.open_interest < MINIMUM_OPEN_INTEREST
                or row.day_volume is None or row.day_volume < MINIMUM_DAY_VOLUME):
            reasons[R_FLOOR] += 1
            continue
        if row.delta is None:
            reasons[R_NO_DELTA] += 1
            continue
        if not _seed("minimum_abs_delta") <= abs(row.delta) <= _seed("maximum_abs_delta"):
            reasons[R_DELTA] += 1
            continue
        distance = 0 if low <= dte <= high else min(abs(dte - low), abs(dte - high))
        eligible.append((abs(abs(row.delta) - _seed("target_abs_delta")), row.spread_pct_of_mid, distance,
                         row.contract_ticker, row, dte))
    eligible.sort(key=lambda item: item[:4])
    long = eligible[0][4] if eligible else None
    short = None if long is None else next_strike_out(
        rows, call_put=wanted, expiration=long.expiration, strike=long.strike, cutoff=cutoff)
    return {"long": long, "short": short, "eligible": len(eligible), "reasons": dict(sorted(reasons.items()))}


def _brief(row, cutoff: datetime, session_date: date, watched) -> dict | None:
    if row is None:
        return None
    age = None if row.quote_at is None else round((cutoff - row.quote_at).total_seconds(), 1)
    return {"contract": row.contract_ticker, "dte": (row.expiration - session_date).days, "strike": row.strike,
            "delta": None if row.delta is None else round(row.delta, 4), "bid": row.bid, "ask": row.ask,
            "chain_quote_age_s": age, "oi": row.open_interest, "volume": row.day_volume,
            "streamed": row.contract_ticker in watched}


def signal_entry(*, signal_id: str, underlyer: str, direction: int, streamed_contract: str | None, rows: Sequence,
                 watched: Mapping, cutoff: datetime, session_date: date) -> tuple[dict, list[tuple[str, str]]]:
    """One signal's part of the line and the legs it asks X5 for: [(role 'L' / 'S', contract)], unstreamed only."""
    entry = {"signal_id": signal_id, "underlyer": underlyer, "direction": int(direction),
             "streamed_contract": streamed_contract}
    legs: list[tuple[str, str]] = []
    if streamed_contract:
        contract = watched.get(streamed_contract)
        short = None if contract is None else next_strike_out(
            rows, call_put=str(contract.call_put), expiration=contract.expiration, strike=float(contract.strike),
            cutoff=cutoff)
        entry.update(case="STREAMED_EXPRESSION", short=_brief(short, cutoff, session_date, watched))
        if short is not None and short.contract_ticker not in watched:
            legs.append(("S", short.contract_ticker))
        return entry, legs
    pick = chain_pick(rows, direction, cutoff=cutoff, session_date=session_date)
    long, short = pick["long"], pick["short"]
    entry.update(case="NO_STREAMED_EXPRESSION" if long is not None else "NO_CHAIN_CONTRACT",
                 chain_rows=len(rows), eligible=pick["eligible"], reasons=pick["reasons"],
                 long=_brief(long, cutoff, session_date, watched),
                 short=_brief(short, cutoff, session_date, watched))
    for role, row in (("L", long), ("S", short)):
        if row is not None and row.contract_ticker not in watched:
            legs.append((role, row.contract_ticker))
    return entry, legs


# ---- the window -------------------------------------------------------------------------------------------------------

def _spot(signal, spots: Mapping[str, float]) -> float | None:
    spot = spots.get(str(signal.underlyer).upper())
    if spot:
        return float(spot)
    try:
        return float(signal.bars[-1].close)
    except Exception:  # noqa: BLE001
        return None


def record_os_chain_price(cursor, plan, detector: str, live: Sequence, outcomes: Sequence, vertical,
                          environ: Mapping[str, str] | None = None) -> dict | None:
    """The lane hook. OFF: returns None at once. RECORD: the lane's requests are kept for X5 and one line is written
    per lane and window. Never raises."""
    try:
        if mode(environ) == "OFF":
            return None
    except ValueError as error:
        return _emit({"contract": RECORD_CONTRACT, "status": "INVALID_SETTING", "reason": str(error)[:200]})
    if not live:
        return None
    started = time.perf_counter()
    document: dict = {"contract": RECORD_CONTRACT, "mode": "RECORD", "applied": False, "detector": detector,
                      "rule": OS_STOCK_ARM_POLICY_VERSION, "status": "OK"}
    try:
        from . import advanced_options_os_expression_record as catalog

        cutoff, session_date = plan.cutoff, plan.control_plane.session_date
        key = (str(plan.control_plane.cohort_id), cutoff.isoformat())
        if _WINDOW["key"] != key:
            _WINDOW.update(key=key, requests={}, printed=set(), entries={})
        document.update(cutoff=cutoff.isoformat(), session=str(session_date))
        watched = dict(getattr(vertical, "by_ticker", None) or {})
        spots_in = {str(k).upper(): float(v) for k, v in (getattr(vertical, "spots", None) or {}).items() if v}
        by_id = {str(signal.signal_id): signal for signal, _first in live}
        pairs = {}
        for signal in by_id.values():
            spot = _spot(signal, spots_in)
            if spot:
                pairs[(str(signal.underlyer).upper(), "call" if int(signal.direction) == 1 else "put")] = spot
        read = catalog._window_read(cursor, key, session_date=session_date, cutoff=cutoff, pairs=pairs)
        document["read"] = {name: read.get(name) for name in ("status", "ms", "row_count", "truncated")
                            if isinstance(read, Mapping) and name in read}
        entries, counts = [], Counter()
        for outcome in outcomes:
            signal = by_id.get(str(outcome.signal.signal_id))
            if signal is None:
                continue
            setup = getattr(outcome, "setup", None)
            if setup and not setup.get("valid"):
                counts["skipped_setup_invalid"] += 1
                continue
            name = str(signal.underlyer).upper()
            streamed = outcome.confirmed_contract if getattr(outcome, "confirmed", False) else None
            entry, legs = signal_entry(
                signal_id=str(signal.signal_id), underlyer=name, direction=int(signal.direction),
                streamed_contract=streamed, rows=catalog._WINDOW["rows"].get(name, ()), watched=watched,
                cutoff=cutoff, session_date=session_date)
            entry["requested"] = [f"{role}:{contract}" for role, contract in legs]
            _WINDOW["requests"][(detector, str(signal.signal_id))] = legs
            _WINDOW.setdefault("entries", {})[(detector, str(signal.signal_id))] = entry
            counts["signals"] += 1
            counts[entry["case"].lower()] += 1
            counts["requested_legs"] += len(legs)
            entries.append(entry)
        document.update(counts=dict(sorted(counts.items())), signals=entries[:MAX_LINE_SIGNALS],
                        truncated=len(entries) > MAX_LINE_SIGNALS)
    except Exception as error:  # noqa: BLE001 - evidence only
        document["status"] = "FAILED"
        document["reason"] = f"{type(error).__name__}: {error}"[:200]
    document["seconds"] = round(time.perf_counter() - started, 3)
    if (detector, document.get("cutoff")) in _WINDOW["printed"]:
        return document  # a later assembly of the same window: the same line, said once
    _WINDOW["printed"].add((detector, document.get("cutoff")))
    return _emit(document)


def window_requests(cohort_id, cutoff: datetime) -> list[tuple[str, str]]:
    """[(request key, contract)] the window's OS lanes kept for X5, long legs first. Empty for another window."""
    if _WINDOW["key"] != (str(cohort_id), cutoff.isoformat()):
        return []
    found = [(role, f"OS:{detector}:{signal_id}:{role}", contract)
             for (detector, signal_id), legs in _WINDOW["requests"].items() for role, contract in legs]
    found.sort(key=lambda item: (item[0] != "L", item[1]))
    return [(key, contract) for _role, key, contract in found]


def _emit(document: dict) -> dict:
    try:
        print(f"{OS_CHAIN_PRICE_RECORD_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001
        pass
    return document


__all__ = [
    "OS_CHAIN_PRICE_RECORD_EVENT", "OS_CHAIN_PRICE_SETTING", "chain_pick", "mode", "next_strike_out",
    "record_os_chain_price", "signal_entry", "window_requests",
]
