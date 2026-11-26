"""G106 A2 (Nov 25 2026, user's yes 16:36 UTC): the OS signal expressed by horizon, RECORD only.

Why: the OS debit verticals that exist today are near-DTE by construction. The D7 / O1 vertical's long leg is the flow
contract; the chain vertical's long leg is the DQ3 ranking's (mostly the next expiry). Their scenarios run 30-60
minutes and they exit at the session close. The OS signal's own target and stop are multi-day sized (Nov 25:
SPY 677.63 / 718.79, AMD -9.4 %, MU -11.8 %). The live session's study (Nov 25 16:30, Black-Scholes on leg IV, entry
ask - bid, exit minus half spreads, ATM long, short at the target) found:
- 2 DTE pays most at the target in a day but bleeds when the stock stays flat;
- 9-23 DTE keeps R/R 0.8-1.4 with flat P/L near 0;
- 36-51 DTE pays too little at the target.
This lane records, per live OS signal, the same debit vertical at several expiries beside each other, so later
sessions can score which horizon the signal actually suits.

Per OS signal (OS1 / OS2 lanes; setup-invalid signals skipped):
- expiries: NEAR (the first listed expiry with DTE >= 1), W1 / W2 / W3 (the listed expiries nearest 7 / 14 / 21 calendar
  days), MATCHED (below); one entry per distinct expiry, every tag it carries;
- MATCHED horizon: the "one-sigma time" of the target distance, (|target - spot| / spot / daily sigma)^2 trading days,
  daily sigma = the reference ATM IV / sqrt(252). The reference is the expiry nearest 14 DTE, else the nearest one with
  DTE >= 7. The result is clamped to 1-25 trading days, turned into calendar days x 7 / 5, and matched to the first listed
  expiry with DTE >= max(7, 1.5 x those days) (time value left at the horizon), else the farthest read;
- legs: long = the contract of the trade side nearest |delta| 0.50 (band 0.35-0.65); short = the strike nearest the
  signal's target, further out of the money than the long; both with a fresh two-sided quote at the cutoff (chain
  capture observed by the cutoff, quote <= `max_quote_age_s`); width 0.5-15 % of spot;
- entry: conservative (long ask - short bid) and mid; R/R at expiry on the conservative debit;
- scenarios: P/L per spread in dollars (conservative entry, four fees, exit at Black-Scholes value on each leg's IV minus
  / plus half its spread) at TARGET / FLAT / STOP, at 1 day and at the matched horizon (capped at the expiry), each also
  with both legs' IV +2 and -2 vol points; the horizon R/R = P/L at TARGET / -P/L at STOP.
Rows: the DQ2 window read of `rt.option_breadth_current` (DTE 0-45, strikes +-15 % of spot), shared with
`REALTIME_V3_OS_EXPRESSION_CATALOG` / `REALTIME_V3_OS_CHAIN_VERTICAL`: with either one on (both are RECORD live) this lane
reads nothing more; alone it makes that one bounded read (savepoint, 2 s statement timeout, never raises).

`REALTIME_V3_OS_HORIZON_EXPRESSION` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, nothing kept, no line |
| RECORD | at the native input assembly, per OS lane the documents; after the window's run the
           `OS_HORIZON_EXPRESSION_RECORD {json}` record: lane counts + the new signals, as numbered parts of
           <= 15,000 bytes each (c6's `record_parts`: nothing cut; usually one part) |
Anything else (ON included: nothing consumes it) and the window service refuses to start. No provider call, no write,
no change to a lane, identity, bound set, package or alert. Never fails or delays the window beyond the read above.
Offline scoring of the recorded spreads against later sessions: `scripts/score_os_horizon_expressions.py`.
"""
from __future__ import annotations

import math
import os
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from enum import Enum
from functools import lru_cache
from typing import Callable, Mapping, Sequence

from .contracts import canonical_sha256

OS_HORIZON_EXPRESSION_SETTING = "REALTIME_V3_OS_HORIZON_EXPRESSION"
OS_HORIZON_EXPRESSION_SETTING_EVENT = "OS_HORIZON_EXPRESSION_SETTING"
OS_HORIZON_EXPRESSION_RECORD_EVENT = "OS_HORIZON_EXPRESSION_RECORD"
OS_HORIZON_EXPRESSION_RECORD_FAILED_EVENT = "OS_HORIZON_EXPRESSION_RECORD_FAILED"
VERSION = "os-horizon-expression-record-v1"
LINE_BYTE_LIMIT = 15_000
# New signals listed per lane and window (the rest counted, `truncated`, and recorded at a later window). A window has
# 10-20 live OS signals; after the first windows of a session only the new ones (a few) are listed.
_SIGNAL_LIMIT = 40


class OSHorizonExpressionMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_os_horizon_expression_mode(raw: object) -> OSHorizonExpressionMode:
    if isinstance(raw, OSHorizonExpressionMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{OS_HORIZON_EXPRESSION_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or OSHorizonExpressionMode.OFF.value
    if value == "ON":
        raise ValueError(f"{OS_HORIZON_EXPRESSION_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: the "
                         "horizon expression is record-only, nothing acts on it)")
    try:
        return OSHorizonExpressionMode(value)
    except ValueError:
        raise ValueError(f"{OS_HORIZON_EXPRESSION_SETTING} must be OFF or RECORD, not {raw!r}") from None


def os_horizon_expression_mode(environ: Mapping[str, str] | None = None) -> OSHorizonExpressionMode:
    """`REALTIME_V3_OS_HORIZON_EXPRESSION`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_os_horizon_expression_mode(
        (os.environ if environ is None else environ).get(OS_HORIZON_EXPRESSION_SETTING))


@dataclass(frozen=True)
class HorizonExpressionPolicy:
    version: str = VERSION
    max_quote_age_s: int = 300
    long_abs_delta: tuple = (0.35, 0.65)
    long_delta_target: float = 0.50
    min_width_fraction: float = 0.005
    max_width_fraction: float = 0.15
    week_targets_dte: tuple = (7, 14, 21)
    reference_iv_dte: int = 14
    minimum_matched_dte: int = 7
    matched_buffer: float = 1.5
    horizon_trading_days: tuple = (1, 25)
    iv_shift: float = 0.02
    fee_per_contract: float = 0.65
    multiplier: int = 100
    applied: bool = False
    execution_permission: bool = False


POLICY_REASONS = {
    "expiries": "NEAR = today's near-DTE expression; W1-W3 = the 1-3 week band the Nov 25 study favoured; MATCHED = the "
                "expiry the signal's own target distance suggests",
    "matched": "one-sigma time: the trading days over which one daily sigma (ATM IV / sqrt 252) compounds to the target "
               "distance; x1.5 calendar buffer so the long keeps time value at the horizon",
    "long_abs_delta": "an at-the-money long (the study's ATM long), 0.35-0.65",
    "short": "the strike nearest the signal's target: the vertical pays its maximum where the signal says the move ends",
    "width": "0.5 % of spot (the O1 vertical's floor) to 15 % (OS targets were 2-14 % away on Nov 25)",
    "scenarios": "P/L per spread, conservative entry, exit at model value minus half each leg's spread, 4 x $0.65 fees; "
                 "IV +-2 vol points on both legs (sticky strike)",
}


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    document = {**{key: (list(value) if isinstance(value, tuple) else value)
                   for key, value in asdict(HorizonExpressionPolicy()).items()},
                "reasons": POLICY_REASONS,
                "rows": "rt.option_breadth_current at the cutoff (DQ2 window read, shared window cache)",
                "price_basis": "CONSERVATIVE (long ask - short bid); MID beside it",
                "model": "Black-Scholes at each leg's IV (rate 0), per share x 100"}
    return document, canonical_sha256(document)


def prepare_os_horizon_expression(environ: Mapping[str, str] | None = None) -> OSHorizonExpressionMode:
    """The window service's start check (raises when invalid); RECORD loads the lane's modules here."""
    mode = os_horizon_expression_mode(environ)
    if mode is OSHorizonExpressionMode.RECORD:
        try:
            from . import advanced_options_os_expression_record, advanced_options_spread_legs  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


def _emit(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_levels import render_line

    print(render_line(event, document, LINE_BYTE_LIMIT), file=sys.stderr, flush=True)


def log_os_horizon_expression_setting(mode: OSHorizonExpressionMode, emit: Callable = _emit) -> None:
    if mode is OSHorizonExpressionMode.OFF:
        return
    try:
        document, sha = policy()
        emit(OS_HORIZON_EXPRESSION_SETTING_EVENT, {"mode": mode.value, "setting": OS_HORIZON_EXPRESSION_SETTING,
                                                   "version": VERSION, "applied": False, "policy": document,
                                                   "policy_sha256": sha})
    except Exception:  # noqa: BLE001
        pass


# ---- the rule (pure) -------------------------------------------------------------------------------------------------

def _fresh(rows: Sequence[object], *, cutoff: datetime) -> dict[str, object]:
    newest: dict[str, object] = {}
    for row in rows:
        if row.observed_at is None or row.observed_at > cutoff:
            continue
        seen = newest.get(row.contract_ticker)
        if seen is None or row.observed_at > seen.observed_at:
            newest[row.contract_ticker] = row
    return newest


def _usable(row, *, cutoff: datetime, policy_value: HorizonExpressionPolicy) -> bool:
    from .advanced_options_spread_legs import quote_problem

    return (quote_problem(bid=row.bid, ask=row.ask, quote_at=row.quote_at, observed_at=row.observed_at,
                          cutoff=cutoff, max_quote_age_s=policy_value.max_quote_age_s) is None
            and row.iv is not None and row.iv > 0)


def horizon_expiries(expiries: Sequence[date], *, session: date, matched: date | None,
                     policy_value: HorizonExpressionPolicy) -> dict[date, list[str]]:
    """{expiry: tags} for NEAR, W1-W3 and MATCHED (pure). `expiries`: the listed expiries read for the signal."""
    listed = sorted({value for value in expiries if (value - session).days >= 1})
    tags: dict[date, list[str]] = {}
    if not listed:
        return tags
    tags.setdefault(listed[0], []).append("NEAR")
    for index, target in enumerate(policy_value.week_targets_dte, start=1):
        nearest = min(listed, key=lambda value: (abs((value - session).days - target), value))
        tags.setdefault(nearest, []).append(f"W{index}")
    if matched is not None and matched in listed:
        tags.setdefault(matched, []).append("MATCHED")
    return dict(sorted(tags.items()))


def _atm_iv(rows: Sequence[object], expiry: date, *, spot: float) -> float | None:
    side = [row for row in rows if row.expiration == expiry and row.iv is not None and row.iv > 0]
    if not side:
        return None
    return float(min(side, key=lambda row: (abs(row.strike - spot), row.contract_ticker)).iv)


def matched_horizon(rows: Sequence[object], *, session: date, spot: float, target: float,
                    policy_value: HorizonExpressionPolicy) -> dict:
    """The MATCHED horizon (pure): reference IV, daily sigma, one-sigma time, calendar days and the expiry."""
    listed = sorted({row.expiration for row in rows if (row.expiration - session).days >= 1})
    result = {"distance_pct": round(abs(target - spot) / spot * 100.0, 3), "reference_expiry": None, "iv_ref": None,
              "trading_days": None, "calendar_days": None, "expiry": None}
    if not listed:
        result["reason"] = "NO_LISTED_EXPIRY"
        return result
    week_or_more = [value for value in listed if (value - session).days >= policy_value.minimum_matched_dte]
    reference = min(week_or_more or listed,
                    key=lambda value: (abs((value - session).days - policy_value.reference_iv_dte), value))
    iv = _atm_iv(rows, reference, spot=spot)
    result["reference_expiry"] = reference.isoformat()
    if iv is None:
        result["reason"] = "REFERENCE_IV_UNAVAILABLE"
        return result
    sigma = iv / math.sqrt(252.0)
    low, high = policy_value.horizon_trading_days
    trading = max(low, min(high, round((abs(target - spot) / spot / sigma) ** 2))) if sigma > 0 else high
    calendar = math.ceil(trading * 7 / 5)
    floor = max(policy_value.minimum_matched_dte, math.ceil(policy_value.matched_buffer * calendar))
    expiry = next((value for value in listed if (value - session).days >= floor), listed[-1])
    result.update(iv_ref=round(iv, 4), daily_sigma_pct=round(sigma * 100.0, 3), trading_days=int(trading),
                  calendar_days=int(calendar), expiry=expiry.isoformat())
    return result


def choose_legs(rows: Sequence[object], *, expiry: date, call: bool, spot: float, target: float, cutoff: datetime,
                policy_value: HorizonExpressionPolicy) -> tuple[object, object] | str:
    """(long, short) at one expiry or the reason none qualifies (pure). `rows`: newest rows of the trade side."""
    usable = [row for row in rows if row.expiration == expiry and _usable(row, cutoff=cutoff, policy_value=policy_value)]
    low, high = policy_value.long_abs_delta
    longs = [row for row in usable if row.delta is not None and low <= abs(float(row.delta)) <= high]
    if not longs:
        return "OSHE_NO_ATM_LONG"
    long = min(longs, key=lambda row: (abs(abs(float(row.delta)) - policy_value.long_delta_target),
                                       row.contract_ticker))
    if (target <= long.strike) if call else (target >= long.strike):
        return "OSHE_TARGET_NOT_BEYOND_LONG"
    shorts = [row for row in usable if (row.strike > long.strike if call else row.strike < long.strike)]
    if not shorts:
        return "OSHE_NO_FURTHER_OTM_ROW"
    short = min(shorts, key=lambda row: (abs(row.strike - target), row.contract_ticker))
    width = abs(short.strike - long.strike) / spot
    if width < policy_value.min_width_fraction:
        return "OSHE_WIDTH_BELOW"
    if width > policy_value.max_width_fraction:
        return "OSHE_WIDTH_ABOVE"
    return long, short


def _pl(long, short, *, call: bool, level: float, at: datetime, conservative: float, iv_shift: float,
        policy_value: HorizonExpressionPolicy) -> float:
    from .advanced_options_spread_legs import bs_value, years_to_expiry

    years = years_to_expiry(long.expiration, at)
    value_long = bs_value(call, spot=level, strike=long.strike, years=years, iv=max(0.01, float(long.iv) + iv_shift))
    value_short = bs_value(call, spot=level, strike=short.strike, years=years, iv=max(0.01, float(short.iv) + iv_shift))
    exit_value = (value_long - (long.ask - long.bid) / 2.0) - (value_short + (short.ask - short.bid) / 2.0)
    fees = 4 * policy_value.fee_per_contract
    return round((exit_value - conservative) * policy_value.multiplier - fees, 1)


def expiry_entry(long, short, *, tags: Sequence[str], call: bool, spot: float, target: float, stop: float,
                 cutoff: datetime, horizon_days: int | None, policy_value: HorizonExpressionPolicy) -> dict | str:
    """One expiry's vertical: entry, R/R and the scenario grid (pure)."""
    from .advanced_options_os_expression_catalog import exchange_date
    from .advanced_options_spread_legs import expiry_close

    conservative = long.ask - short.bid
    mid = (long.bid + long.ask) / 2.0 - (short.bid + short.ask) / 2.0
    width = abs(short.strike - long.strike)
    if not conservative > 0 or not mid > 0:
        return "OSHE_NON_POSITIVE_DEBIT"
    if conservative >= width:
        return "OSHE_DEBIT_NOT_BELOW_WIDTH"
    close = expiry_close(long.expiration)
    one_day = min(cutoff + timedelta(days=1), close)
    horizon = min(cutoff + timedelta(days=horizon_days or 1), close)
    grid: dict[str, dict[str, list[float]]] = {}
    for label, shift in (("base", 0.0), ("iv+2", policy_value.iv_shift), ("iv-2", -policy_value.iv_shift)):
        grid[label] = {name: [_pl(long, short, call=call, level=level, at=at, conservative=conservative,
                                  iv_shift=shift, policy_value=policy_value) for level in (target, spot, stop)]
                       for name, at in (("1D", one_day), ("H", horizon))}
    target_h, _flat_h, stop_h = grid["base"]["H"]
    return {
        "tags": list(tags), "expiry": long.expiration.isoformat(), "dte": (long.expiration - exchange_date(cutoff)).days,
        "long": long.contract_ticker, "short": short.contract_ticker, "long_strike": long.strike,
        "short_strike": short.strike, "long_delta": round(float(long.delta), 3),
        "iv": [round(float(long.iv), 4), round(float(short.iv), 4)],
        "debit": round(conservative, 4), "mid": round(mid, 4), "width": round(width, 4),
        "rr_expiry": round((width - conservative) / conservative, 3),
        "rr_horizon": None if stop_h >= 0 else round(target_h / -stop_h, 3),
        "spread_of_mid": round(((long.ask - long.bid) + (short.ask - short.bid)) / mid, 4),
        "horizon_at": horizon.isoformat(timespec="minutes"),
        "pl": grid["base"], "pl_iv_up": grid["iv+2"], "pl_iv_down": grid["iv-2"],
    }


def evaluate_signal(signal, *, rows: Sequence[object], spot: float, cutoff: datetime,
                    policy_value: HorizonExpressionPolicy | None = None) -> dict:
    """One OS signal's verticals by horizon (pure). `rows`: every chain row read for the signal's (name, type)."""
    from .advanced_options_os_expression_catalog import exchange_date

    policy_value = policy_value or HorizonExpressionPolicy()
    direction = int(signal.direction)
    call = direction == 1
    target, stop = float(signal.target), float(signal.stop)
    session = exchange_date(cutoff)
    entry: dict[str, object] = {"signal_id": str(signal.signal_id), "underlyer": str(signal.underlyer).upper(),
                                "direction": direction, "spot": round(spot, 4), "target": target, "stop": stop}
    fresh = list(_fresh(rows, cutoff=cutoff).values())
    side = [row for row in fresh if row.call_put == ("C" if call else "P")]
    matched = matched_horizon(side, session=session, spot=spot, target=target, policy_value=policy_value)
    entry["matched"] = matched
    matched_expiry = None if not matched.get("expiry") else date.fromisoformat(matched["expiry"])
    expiries = horizon_expiries([row.expiration for row in side], session=session, matched=matched_expiry,
                                policy_value=policy_value)
    if not expiries:
        entry["reason"] = "OSHE_NO_LISTED_EXPIRY"
        return entry
    built, rejected = [], {}
    for expiry, tags in expiries.items():
        legs = choose_legs(side, expiry=expiry, call=call, spot=spot, target=target, cutoff=cutoff,
                           policy_value=policy_value)
        if isinstance(legs, str):
            rejected["/".join(tags)] = legs
            continue
        priced = expiry_entry(*legs, tags=tags, call=call, spot=spot, target=target, stop=stop, cutoff=cutoff,
                              horizon_days=matched.get("calendar_days"), policy_value=policy_value)
        if isinstance(priced, str):
            rejected["/".join(tags)] = priced
            continue
        built.append(priced)
    entry["expressions"] = built
    if rejected:
        entry["rejected"] = rejected
    if not built:
        entry["reason"] = "OSHE_NO_EXPRESSION"
    return entry


# ---- the window hook -------------------------------------------------------------------------------------------------

# The current window's documents per lane (the assembly runs up to three times per window: the last one is logged).
_MEMO: dict = {"key": None, "lanes": {}}
# Signals already recorded in full this session: (name, direction, target, stop). A live OS signal repeats in every
# window until it ends; its first sight is the entry the scorer needs, later windows only count it (`repeats`). Marked
# when a window's line is printed, so the assemblies of one window all see the same set. A restart records once more.
_SESSION: dict = {"session": None, "recorded": set()}


def _signal_key(name: str, signal) -> tuple:
    return (name, int(signal.direction), round(float(signal.target), 4), round(float(signal.stop), 4))


def _setup_invalid(invocation) -> bool:
    setup = getattr(getattr(invocation, "outcome", None), "setup", None)
    return bool(setup) and not setup.get("valid")


def lane_document(cursor, plan, detector: str, lane, *, policy_value: HorizonExpressionPolicy | None = None) -> dict:
    """One OS lane's document for this window (the DQ2 rows, cached per window). Never raises."""
    started = time.perf_counter()
    policy_value = policy_value or HorizonExpressionPolicy()
    try:
        from .advanced_options_o1_debit_vertical import spots_from_rolling_state
        from .advanced_options_os_expression_record import _WINDOW, _signal_spot, _window_read

        cutoff = plan.cutoff
        if getattr(lane, "blocked_reason_codes", ()):
            return {"detector": detector, "status": "LANE_BLOCKED", "signals": []}
        spots_in = {str(k).upper(): float(v) for k, v in spots_from_rolling_state(plan.rolling_state).items() if v}
        wanted = []
        for invocation in lane.invocations:
            signal = invocation.signal
            wanted.append((invocation, signal, str(signal.underlyer).upper(), _signal_spot(signal, spots_in)))
        session = plan.control_plane.session_date
        recorded = _SESSION["recorded"] if _SESSION["session"] == session else set()
        # Only the (name, type) pairs of signals not recorded yet need rows (with the catalog / chain lanes on they
        # are cached already and nothing is read).
        pairs = {(name, "call" if int(signal.direction) == 1 else "put"): spot
                 for invocation, signal, name, spot in wanted
                 if spot and not _setup_invalid(invocation) and _signal_key(name, signal) not in recorded}
        read = _window_read(cursor, (str(plan.control_plane.cohort_id), cutoff.isoformat()),
                            session_date=session, cutoff=cutoff, pairs=pairs)
        signals, counts, reasons, seen = [], Counter(), Counter(), set()
        for invocation, signal, name, spot in wanted:
            counts["signals"] += 1
            if _setup_invalid(invocation):
                counts["setup_invalid"] += 1
                continue
            key = _signal_key(name, signal)
            if key in recorded:  # recorded in full at its first sight this session
                counts["repeats"] += 1
                continue
            if key in seen:  # the same name, side, target and stop: one entry per window
                counts["duplicates"] += 1
                continue
            seen.add(key)
            if not spot:
                reasons["OSHE_SPOT_UNAVAILABLE"] += 1
                continue
            try:
                want = "C" if int(signal.direction) == 1 else "P"
                rows = [row for row in _WINDOW["rows"].get(name, ()) if row.call_put == want]
                entry = evaluate_signal(signal, rows=rows, spot=spot, cutoff=cutoff, policy_value=policy_value)
            except Exception as error:  # noqa: BLE001 - this signal only
                entry = {"signal_id": str(signal.signal_id), "underlyer": name,
                         "reason": f"OSHE_BUILD_FAILED:{type(error).__name__}"[:80]}
            expressions = entry.get("expressions") or []
            counts["expressions"] += len(expressions)
            if expressions:
                counts["built"] += 1
            else:
                reasons[entry.get("reason")] += 1
            for value in (entry.get("rejected") or {}).values():
                reasons[value] += 1
            signals.append(entry)
        signals.sort(key=lambda item: (not item.get("expressions"), item.get("underlyer") or "", item["signal_id"]))
        return {"detector": detector, "status": "OK",
                "read": {key: read.get(key) for key in ("status", "ms", "row_count", "truncated", "error")},
                "signals_n": counts["signals"], "new": len(seen), "repeats": counts["repeats"],
                "duplicates": counts["duplicates"],
                "built": counts["built"], "expressions": counts["expressions"],
                "setup_invalid": counts["setup_invalid"],
                "rejected": dict(sorted((str(k), v) for k, v in reasons.items())),
                "signals": signals[:_SIGNAL_LIMIT], "truncated": len(signals) > _SIGNAL_LIMIT,
                "build_ms": round((time.perf_counter() - started) * 1000, 1)}
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        return {"detector": detector, "status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200],
                "build_ms": round((time.perf_counter() - started) * 1000, 1)}


def _read_all_pairs(cursor, plan, lanes: Mapping[object, object]) -> None:
    """One DQ2 read for every lane's (name, type) pairs of signals not recorded yet and not read yet this window (the
    lanes then find them cached). Nothing is read when the catalog / chain lanes already read them."""
    from .advanced_options_o1_debit_vertical import spots_from_rolling_state
    from .advanced_options_os_expression_record import _signal_spot, _window_read

    session = plan.control_plane.session_date
    recorded = _SESSION["recorded"] if _SESSION["session"] == session else set()
    spots_in = {str(k).upper(): float(v) for k, v in spots_from_rolling_state(plan.rolling_state).items() if v}
    pairs = {}
    for lane in lanes.values():
        if getattr(lane, "blocked_reason_codes", ()):
            continue
        for invocation in lane.invocations:
            signal = invocation.signal
            name = str(signal.underlyer).upper()
            spot = _signal_spot(signal, spots_in)
            if spot and not _setup_invalid(invocation) and _signal_key(name, signal) not in recorded:
                pairs[(name, "call" if int(signal.direction) == 1 else "put")] = spot
    if pairs:
        _window_read(cursor, (str(plan.control_plane.cohort_id), plan.cutoff.isoformat()), session_date=session,
                     cutoff=plan.cutoff, pairs=pairs)


def attach_os_horizon_expressions(cursor, plan, lanes: Mapping[object, object], *,
                                  environ: Mapping[str, str] | None = None) -> None:
    """The native input assembly's hook: OFF returns at once (nothing read, nothing kept). RECORD computes each OS
    lane's document and keeps it for this window's line. Lanes are not changed. Never raises."""
    try:
        if os_horizon_expression_mode(environ) is OSHorizonExpressionMode.OFF:
            return
    except Exception:  # noqa: BLE001 - the service refuses to start on an invalid value; never fail a window here
        return
    try:
        key = (str(plan.control_plane.cohort_id), plan.cutoff.isoformat())
        if _MEMO["key"] != key:
            _MEMO.update(key=key, lanes={}, session=plan.control_plane.session_date)
        _read_all_pairs(cursor, plan, lanes)
        for detector, lane in lanes.items():
            name = getattr(detector, "value", str(detector))
            _MEMO["lanes"][name] = lane_document(cursor, plan, name, lane)
    except Exception as error:  # noqa: BLE001
        _MEMO["lanes"]["_failed"] = {"status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200]}


def window_document(cutoff: datetime, window_id: str | None, lanes: Mapping[str, dict]) -> dict:
    """The window's record: lane counts under `lanes`, every new signal (with its `lane`) under `signals`."""
    _document, sha = policy()
    signals = [{**entry, "lane": name} for name, lane in lanes.items() for entry in (lane.get("signals") or ())]
    return {"contract": VERSION, "mode": OSHorizonExpressionMode.RECORD.value, "applied": False,
            "execution_permission": False, "cutoff": cutoff.isoformat(), "window_id": window_id, "status": "OK",
            "policy_sha256": sha, "built": sum(int(lane.get("built") or 0) for lane in lanes.values()),
            "lanes": {name: {key: value for key, value in lane.items() if key != "signals"}
                      for name, lane in lanes.items()},
            "signals": signals}


def window_parts(document: Mapping[str, object]) -> list[dict]:
    """The record as numbered lines within LINE_BYTE_LIMIT (c6's `record_parts`): nothing is cut; usually one part
    (each signal is recorded once per session, so a window lists a few)."""
    from .advanced_options_levels import record_parts

    return record_parts(document, "signals", LINE_BYTE_LIMIT, event=OS_HORIZON_EXPRESSION_RECORD_EVENT)


def _mark_recorded(session, document: Mapping[str, object]) -> None:
    """The signals this record lists with at least one expression are not recorded again this session."""
    if _SESSION["session"] != session:
        _SESSION.update(session=session, recorded=set())
    for entry in document.get("signals") or ():
        if entry.get("expressions"):
            _SESSION["recorded"].add((entry["underlyer"], int(entry["direction"]),
                                      round(float(entry["target"]), 4), round(float(entry["stop"]), 4)))


def record_os_horizon_expressions(*, cutoff: datetime, window_id: str | None = None,
                                  environ: Mapping[str, str] | None = None, emit: Callable = _emit) -> dict | None:
    """After the window's run: OFF -> None at once. RECORD -> the OS_HORIZON_EXPRESSION_RECORD line(s) with this
    cutoff's lane documents (numbered parts when long; none kept: status NO_ASSEMBLY). Never raises."""
    try:
        if os_horizon_expression_mode(environ) is OSHorizonExpressionMode.OFF:
            return None
    except Exception:  # noqa: BLE001
        return None
    try:
        lanes, session = {}, None
        if _MEMO["key"] is not None and _MEMO["key"][1] == cutoff.isoformat():
            lanes, session = dict(_MEMO["lanes"]), _MEMO.get("session")
        _MEMO.update(key=None, lanes={}, session=None)
        document = window_document(cutoff, window_id, lanes)
        if not lanes:
            document["status"] = "NO_ASSEMBLY"
        parts = window_parts(document)
        for part in parts:
            emit(OS_HORIZON_EXPRESSION_RECORD_EVENT, part)
        if session is not None:
            _mark_recorded(session, document)
        return {"built": document["built"], "parts": len(parts)}
    except Exception as error:  # noqa: BLE001
        try:
            emit(OS_HORIZON_EXPRESSION_RECORD_FAILED_EVENT, {"contract": VERSION, "cutoff": str(cutoff),
                                                             "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "HorizonExpressionPolicy", "OSHorizonExpressionMode", "OS_HORIZON_EXPRESSION_RECORD_EVENT",
    "OS_HORIZON_EXPRESSION_RECORD_FAILED_EVENT", "OS_HORIZON_EXPRESSION_SETTING", "OS_HORIZON_EXPRESSION_SETTING_EVENT",
    "POLICY_REASONS", "attach_os_horizon_expressions", "choose_legs", "evaluate_signal", "expiry_entry",
    "horizon_expiries", "lane_document", "log_os_horizon_expression_setting", "matched_horizon",
    "os_horizon_expression_mode", "parse_os_horizon_expression_mode", "policy", "prepare_os_horizon_expression",
    "record_os_horizon_expressions", "window_document", "window_parts",
]
