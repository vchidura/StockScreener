"""G106 DIRECTIONAL_DEBIT_SPREAD for OS signals (Nov 23 2026): the chain debit vertical, RECORD only.

Why the D7 OS debit vertical (`advanced_options_os_debit_vertical`, REALTIME_V3_OS_DEBIT_VERTICAL) builds nothing: it
takes the long leg from the OS invocation's contract, which exists only when OS participation (RATIO, AL5 ON) confirmed
a watched contract (V2) or an O1 event was paired (V1). Nov 23 16:13: 28 invocations, 26 with no confirmed contract
(OSDV_NO_CONTRACT), 2 whose contract was not marked at the cutoff (O1DV_LONG_LEG_UNMARKED). Even with a long leg, its
short leg must be another WATCHED contract (24 per name) marked at the cutoff with open interest >= 250 and day volume
>= 100, further out of the money in the same expiry: rarely there.

This lane builds the vertical from the chain instead:
- long leg = the DQ3 v2 ranking's choice for the signal on the DQ2 catalog (`rt.option_breadth_current` at the cutoff:
  the same rows, catalog and ranking `REALTIME_V3_OS_EXPRESSION_CATALOG` records; read once per window and shared through
  that module's window cache, so with the catalog on RECORD this lane reads nothing more);
- short leg = same expiry and type, further out of the money, from the same chain rows (every captured contract of the
  band, not only the streamed ones): a fresh two-sided quote at the cutoff, |delta| in `short_abs_delta`, open interest /
  day volume floors, spread within policy. Anchor, in order: the first such strike at or beyond the trade side's OI x
  gamma wall of the chain slice (the wall is where the move is expected to stall: the coordinator's design input), else
  the first at or beyond the signal's stock target, else the one whose |delta| is nearest the middle of the band;
- priced at the cutoff quotes: natural debit (long ask - short bid) is the capital at risk (max loss = debit);
  width 0.5%-10% of spot and reward / risk >= 1 on the natural debit (the O1 vertical policy's limits); the round-trip
  spread cost of both legs (sum of the two quoted spreads) <= `max_combined_spread_fraction` of the mid debit (the
  Nov 16-20 replay: O1 verticals lost 13 points more than their single long leg at the close, all of it spread cost);
- exit plan by policy: take profit at value >= debit + `take_profit_fraction` x max profit or the stock at its target;
  stop at value <= (1 - `stop_fraction`) x debit or the stock at its stop; time exit at the session close (as OS);
- scenarios (comparison, not expectation): return on the natural debit + fees at the signal's TARGET / STOP / FLAT after
  its 30-minute horizon (Black-Scholes at each leg's IV, modelled exit at value -/+ half the spread), beside the single
  long leg's same scenarios (`scenario_returns`), so a reader sees which expression the model prefers;
- package greeks (net delta / gamma / theta per share, Black-Scholes at each row's IV).
Nothing here changes a lane, an identity, a package or an alert.

`REALTIME_V3_OS_CHAIN_VERTICAL` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, nothing kept, no line (today, byte for byte) |
| RECORD | at the native input assembly, per OS lane the verticals (the catalog read shared with DQ2, in a savepoint under
           its own statement timeout); after the window's run one `OS_CHAIN_VERTICAL_RECORD {json}` line (< 15,000
           bytes) |
Anything else (ON included: nothing consumes it) and the window service refuses to start. Never fails the window.
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from enum import Enum
from functools import lru_cache
from typing import Callable, Mapping, Sequence

from .contracts import canonical_sha256

OS_CHAIN_VERTICAL_SETTING = "REALTIME_V3_OS_CHAIN_VERTICAL"
OS_CHAIN_VERTICAL_SETTING_EVENT = "OS_CHAIN_VERTICAL_SETTING"
OS_CHAIN_VERTICAL_RECORD_EVENT = "OS_CHAIN_VERTICAL_RECORD"
OS_CHAIN_VERTICAL_RECORD_FAILED_EVENT = "OS_CHAIN_VERTICAL_RECORD_FAILED"
VERSION = "os-chain-vertical-record-v1"
DETECTOR_ID = "DIRECTIONAL_DEBIT_SPREAD"
LINE_BYTE_LIMIT = 15_000
_LIST_LIMIT = 60  # per lane and window; the line is split into parts (Nov 25), so the cap is no longer the size bound


class OSChainVerticalMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_os_chain_vertical_mode(raw: object) -> OSChainVerticalMode:
    if isinstance(raw, OSChainVerticalMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{OS_CHAIN_VERTICAL_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or OSChainVerticalMode.OFF.value
    if value == "ON":
        raise ValueError(f"{OS_CHAIN_VERTICAL_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: the chain "
                         "vertical is record-only, nothing acts on it)")
    try:
        return OSChainVerticalMode(value)
    except ValueError:
        raise ValueError(f"{OS_CHAIN_VERTICAL_SETTING} must be OFF or RECORD, not {raw!r}") from None


def os_chain_vertical_mode(environ: Mapping[str, str] | None = None) -> OSChainVerticalMode:
    """`REALTIME_V3_OS_CHAIN_VERTICAL`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_os_chain_vertical_mode((os.environ if environ is None else environ).get(OS_CHAIN_VERTICAL_SETTING))


@dataclass(frozen=True)
class ChainVerticalPolicy:
    """The lane's thresholds; each value's reason is in `POLICY_REASONS` and DESIGN.md (spread-detectors-20261123)."""

    version: str = VERSION
    max_quote_age_s: int = 300
    long_abs_delta: tuple = (0.30, 0.65)
    preferred_long_abs_delta: tuple = (0.45, 0.60)
    short_abs_delta: tuple = (0.20, 0.35)
    short_delta_target: float = 0.275
    min_width_fraction: float = 0.005
    max_width_fraction: float = 0.10
    min_reward_risk: float = 1.0
    short_min_open_interest: int = 250
    short_min_day_volume: int = 50
    short_max_spread_pct_of_mid: float = 25.0
    max_combined_spread_fraction: float = 0.10
    take_profit_fraction: float = 0.5
    stop_fraction: float = 0.5
    horizon_minutes: int = 30
    fee_per_contract: float = 0.65
    multiplier: int = 100
    wall_min_dte: int = 1
    applied: bool = False
    execution_permission: bool = False


POLICY_REASONS = {
    "long_leg": "the DQ3 v2 ranking's chosen contract (tier, cost bucket, target return) on the DQ2 catalog: the same "
                "contract the single-leg expression would use, so the two expressions are compared on one signal",
    "long_abs_delta": "the ranking's acceptable band (0.30-0.60) plus 0.05: a deeper long is a stock substitute; "
                      "0.45-0.60 (the design input) is flagged PREFERRED, the rest LONG_DELTA_OUTSIDE_PREFERRED",
    "short_abs_delta": "the design input (0.20-0.35): far enough out that the vertical keeps most of the long's move to "
                       "the target, near enough that the short premium cuts the debit materially",
    "anchor": "WALL (the OI x gamma wall on the trade side, ex-0DTE: where dealer hedging tends to stall the move), "
              "then the signal's TARGET (the vertical pays its max there), then DELTA (nearest 0.275)",
    "width": "the O1 vertical policy's 0.5%-10% of spot (legacy DIRECTIONAL_DEBIT_SPREAD block)",
    "min_reward_risk": "the O1 vertical policy's 1.0, on the NATURAL debit (executable), not the mid",
    "short_floors": "OI >= 250 (the O1 vertical's leg floor) and day volume >= 50 (O3's leg floor; an OTM short trades "
                    "less than the O1 vertical's 100 asks)",
    "short_max_spread_pct_of_mid": "a cheaper OTM leg has a wider relative spread; 25% bounds it, the combined rule "
                                   "below bounds the package",
    "max_combined_spread_fraction": "Nov 16-20 replay (o1-vertical-vs-single): O1 verticals paid a median 11% of "
                                    "capital at risk in leg spreads and lost 13 points more than the single leg at the "
                                    "close, all of it cost; 10% of the mid debit keeps the round trip near the single "
                                    "leg's cost bucket",
    "take_profit_fraction": "half the max profit: a 30-minute signal rarely reaches the short strike",
    "stop_fraction": "half the debit, the single-leg playbook's stop",
    "horizon_minutes": "the OS signal's validity (DQ3 scenarios)",
}


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    document = {**{key: (list(value) if isinstance(value, tuple) else value)
                   for key, value in asdict(ChainVerticalPolicy()).items()},
                "detector": DETECTOR_ID, "reasons": POLICY_REASONS,
                "rows": "rt.option_breadth_current at the cutoff (DQ2 catalog read, shared window cache)",
                "price_basis": "NATURAL (long ask - short bid) at the cutoff quotes; mid recorded beside it",
                "greeks": "Black-Scholes at each row's IV (rate 0), per share"}
    return document, canonical_sha256(document)


def prepare_os_chain_vertical(environ: Mapping[str, str] | None = None) -> OSChainVerticalMode:
    """The window service's start check (raises when invalid); RECORD loads the lane's modules here, not in the first
    window."""
    mode = os_chain_vertical_mode(environ)
    if mode is OSChainVerticalMode.RECORD:
        try:
            from options.analytics import greeks  # noqa: F401
            from options import domain  # noqa: F401

            from . import advanced_options_os_expression_record, advanced_options_spread_legs  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


def _emit(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_levels import render_line

    print(render_line(event, document, LINE_BYTE_LIMIT), file=sys.stderr, flush=True)


def log_os_chain_vertical_setting(mode: OSChainVerticalMode, emit: Callable = _emit) -> None:
    if mode is OSChainVerticalMode.OFF:
        return
    try:
        document, sha = policy()
        emit(OS_CHAIN_VERTICAL_SETTING_EVENT, {"mode": mode.value, "setting": OS_CHAIN_VERTICAL_SETTING,
                                               "version": VERSION, "applied": False, "policy": document,
                                               "policy_sha256": sha})
    except Exception:  # noqa: BLE001
        pass


# ---- the rule (pure) -------------------------------------------------------------------------------------------------

def _fresh(rows: Sequence[object], *, cutoff: datetime) -> dict[str, object]:
    """Newest row per contract observed by the cutoff."""
    newest: dict[str, object] = {}
    for row in rows:
        if row.observed_at is None or row.observed_at > cutoff:
            continue
        seen = newest.get(row.contract_ticker)
        if seen is None or row.observed_at > seen.observed_at:
            newest[row.contract_ticker] = row
    return newest


def wall_for(rows: Sequence[object], *, call: bool, spot: float, cutoff: datetime,
             policy_value: ChainVerticalPolicy) -> dict | None:
    from .advanced_options_os_expression_catalog import exchange_date
    from .advanced_options_spread_legs import side_wall

    return side_wall(({"strike": row.strike, "expiration": row.expiration, "open_interest": row.open_interest,
                       "iv": row.iv} for row in rows if (row.call_put == "C") == call),
                     call=call, spot=spot, at=cutoff, session=exchange_date(cutoff), min_dte=policy_value.wall_min_dte)


def _leg(row) -> dict:
    return {"contract": row.contract_ticker, "strike": row.strike, "bid": row.bid, "ask": row.ask,
            "delta": None if row.delta is None else round(float(row.delta), 4),
            "iv": None if row.iv is None else round(float(row.iv), 4), "oi": row.open_interest,
            "volume": row.day_volume}


def _short_problem(row, *, cutoff, policy_value: ChainVerticalPolicy) -> str | None:
    from .advanced_options_spread_legs import quote_problem, spread_pct_of_mid

    problem = quote_problem(bid=row.bid, ask=row.ask, quote_at=row.quote_at, observed_at=row.observed_at,
                            cutoff=cutoff, max_quote_age_s=policy_value.max_quote_age_s)
    if problem is not None:
        return f"OSCV_SHORT_{problem}"
    if row.delta is None:
        return "OSCV_SHORT_DELTA_UNAVAILABLE"
    low, high = policy_value.short_abs_delta
    if not low <= abs(float(row.delta)) <= high:
        return "OSCV_SHORT_DELTA_OUTSIDE"
    if (row.open_interest or 0) < policy_value.short_min_open_interest:
        return "OSCV_SHORT_OPEN_INTEREST_BELOW"
    if (row.day_volume or 0) < policy_value.short_min_day_volume:
        return "OSCV_SHORT_VOLUME_BELOW"
    spread = spread_pct_of_mid(row.bid, row.ask)
    if spread is None or spread > policy_value.short_max_spread_pct_of_mid:
        return "OSCV_SHORT_SPREAD_WIDE"
    return None


def price_vertical(long, short, *, spot: float, policy_value: ChainVerticalPolicy) -> dict | str:
    """The vertical's prices and limits (pure), or the reason it fails them."""
    width = abs(short.strike - long.strike)
    fraction = width / spot
    if fraction < policy_value.min_width_fraction:
        return "OSCV_WIDTH_BELOW"
    if fraction > policy_value.max_width_fraction:
        return "OSCV_WIDTH_ABOVE"
    natural = long.ask - short.bid
    mid = (long.bid + long.ask) / 2.0 - (short.bid + short.ask) / 2.0
    if not natural > 0 or not mid > 0:
        return "OSCV_NON_POSITIVE_DEBIT"
    if natural >= width:
        return "OSCV_DEBIT_NOT_BELOW_WIDTH"
    reward_risk = (width - natural) / natural
    if reward_risk < policy_value.min_reward_risk:
        return "OSCV_REWARD_RISK_BELOW"
    combined = (long.ask - long.bid) + (short.ask - short.bid)
    if combined > policy_value.max_combined_spread_fraction * mid:
        return "OSCV_COMBINED_SPREAD_WIDE"
    return {"width": round(width, 4), "width_fraction": round(fraction, 5), "natural_debit": round(natural, 4),
            "mid_debit": round(mid, 4), "max_profit": round(width - natural, 4), "max_loss": round(natural, 4),
            "reward_risk": round(reward_risk, 3), "combined_spread": round(combined, 4),
            "combined_spread_of_mid_debit": round(combined / mid, 4)}


def vertical_scenarios(long, short, *, direction: int, natural_debit: float, spot: float, target: float, stop: float,
                       cutoff: datetime, policy_value: ChainVerticalPolicy) -> dict:
    """Return on capital at risk (natural debit + four fills' fees) at TARGET / STOP / FLAT after the horizon, the
    legs at Black-Scholes on their own IV, exit at model value -/+ half each leg's spread (pure)."""
    from .advanced_options_spread_legs import bs_value, years_to_expiry

    if long.iv is None or short.iv is None or not long.iv > 0 or not short.iv > 0:
        return {name: None for name in ("TARGET", "STOP", "FLAT")}
    call = direction == 1
    at = cutoff + timedelta(minutes=policy_value.horizon_minutes)
    years = years_to_expiry(long.expiration, at)
    fees = 4 * policy_value.fee_per_contract / policy_value.multiplier
    risk = natural_debit + fees

    def outcome(level: float) -> float:
        value_long = bs_value(call, spot=level, strike=long.strike, years=years, iv=float(long.iv))
        value_short = bs_value(call, spot=level, strike=short.strike, years=years, iv=float(short.iv))
        exit_value = (value_long - (long.ask - long.bid) / 2.0) - (value_short + (short.ask - short.bid) / 2.0)
        return round((exit_value - natural_debit - fees) / risk * 100.0, 3)

    return {"TARGET": outcome(target), "STOP": outcome(stop), "FLAT": outcome(spot)}


def choose_short(long, candidates: Sequence[object], *, direction: int, spot: float, wall: dict | None,
                 target: float, cutoff: datetime, policy_value: ChainVerticalPolicy) -> tuple[object, dict, str] | str:
    """(short row, priced vertical, anchor) or the reason no short qualifies (pure). `candidates`: newest rows of the
    long's type and expiry, further out of the money."""
    eligible, reasons = [], Counter()
    for row in sorted(candidates, key=lambda item: abs(item.strike - long.strike)):
        problem = _short_problem(row, cutoff=cutoff, policy_value=policy_value)
        if problem is None:
            priced = price_vertical(long, row, spot=spot, policy_value=policy_value)
            problem = priced if isinstance(priced, str) else None
        if problem is not None:
            reasons[problem] += 1
            continue
        eligible.append((row, priced))
    if not eligible:
        if not candidates:
            return "OSCV_NO_FURTHER_OTM_ROW"
        return max(sorted(reasons), key=lambda key: reasons[key])

    def beyond(row, level) -> bool:
        return row.strike >= level if direction == 1 else row.strike <= level

    if wall is not None:
        hit = next(((row, priced) for row, priced in eligible if beyond(row, wall["strike"])), None)
        if hit is not None:
            return hit[0], hit[1], "WALL"
    hit = next(((row, priced) for row, priced in eligible if beyond(row, target)), None)
    if hit is not None:
        return hit[0], hit[1], "TARGET"
    row, priced = min(eligible, key=lambda item: (abs(abs(float(item[0].delta)) - policy_value.short_delta_target),
                                                  item[0].contract_ticker))
    return row, priced, "DELTA"


def evaluate_signal(signal, *, chosen: str | None, ranking_status: str | None, catalog_rows: Sequence[object],
                    rows: Sequence[object], spot: float, cutoff: datetime,
                    policy_value: ChainVerticalPolicy | None = None) -> dict:
    """One OS signal's chain vertical (pure): `chosen` = the ranking's contract, `catalog_rows` = the catalog's kept rows
    (where the long comes from), `rows` = every chain row read for the signal's (name, type)."""
    from .advanced_options_os_expression_catalog import RankingPolicy, exchange_date, scenario_returns
    from .advanced_options_spread_legs import leg_greeks, package_greeks, years_to_expiry

    policy_value = policy_value or ChainVerticalPolicy()
    direction = int(signal.direction)
    entry: dict[str, object] = {"signal_id": str(signal.signal_id), "underlyer": str(signal.underlyer).upper(),
                                "direction": direction, "ranking": ranking_status, "long": chosen,
                                "stock": {"spot": round(spot, 4), "target": float(signal.target),
                                          "stop": float(signal.stop)}}
    if not chosen:
        entry["reason"] = "OSCV_NO_RANKED_LONG"
        return entry
    long = next((row for row in catalog_rows if row.contract_ticker == chosen), None)
    if long is None or long.bid is None or long.ask is None:
        entry["reason"] = "OSCV_LONG_NOT_IN_CATALOG"
        return entry
    if long.delta is None:
        entry["reason"] = "OSCV_LONG_DELTA_UNAVAILABLE"
        return entry
    low, high = policy_value.long_abs_delta
    if not low <= abs(float(long.delta)) <= high:
        entry["reason"] = "OSCV_LONG_DELTA_OUTSIDE"
        return entry
    flags = []
    plow, phigh = policy_value.preferred_long_abs_delta
    if not plow <= abs(float(long.delta)) <= phigh:
        flags.append("LONG_DELTA_OUTSIDE_PREFERRED")
    call = direction == 1
    fresh = _fresh(rows, cutoff=cutoff)
    wall = wall_for(list(fresh.values()), call=call, spot=spot, cutoff=cutoff, policy_value=policy_value)
    entry["wall"] = None if wall is None else {**wall, "basis": "CHAIN_BAND_OI_GAMMA_EX0DTE"}
    candidates = [row for row in fresh.values()
                  if row.call_put == long.call_put and row.expiration == long.expiration
                  and row.contract_ticker != long.contract_ticker
                  and (row.strike > long.strike if call else row.strike < long.strike)]
    target, stop = float(signal.target), float(signal.stop)
    picked = choose_short(long, candidates, direction=direction, spot=spot, wall=wall, target=target, cutoff=cutoff,
                          policy_value=policy_value)
    entry["short_candidates"] = len(candidates)
    if isinstance(picked, str):
        entry["reason"] = picked
        entry["long_leg"] = _leg(long)
        return entry
    short, priced, anchor = picked
    years = years_to_expiry(long.expiration, cutoff)
    long_greeks = leg_greeks(call, spot=spot, strike=long.strike, years=years, iv=long.iv)
    short_greeks = leg_greeks(call, spot=spot, strike=short.strike, years=years, iv=short.iv)
    natural = priced["natural_debit"]
    width = priced["width"]
    single = scenario_returns(long, spot=spot, target=target, stop=stop, cutoff=cutoff, policy=RankingPolicy())
    entry.update({
        "structure": "CALL_DEBIT_VERTICAL" if call else "PUT_DEBIT_VERTICAL",
        "expiry": long.expiration.isoformat(), "dte": (long.expiration - exchange_date(cutoff)).days,
        "long_leg": _leg(long), "short_leg": _leg(short), "anchor": anchor, **priced,
        "capital_at_risk": round(natural * policy_value.multiplier, 2),
        "breakeven": round(long.strike + natural if call else long.strike - natural, 4),
        "short_vs_target_pct": round((short.strike - target) / spot * 100.0, 3),
        "greeks": package_greeks(((1, long_greeks), (-1, short_greeks))),
        "exit_plan": {"take_profit_value": round(natural + policy_value.take_profit_fraction * (width - natural), 4),
                      "stop_value": round((1 - policy_value.stop_fraction) * natural, 4),
                      "stock_target": target, "stock_stop": stop, "time_exit": "SESSION_CLOSE"},
        "scenarios": vertical_scenarios(long, short, direction=direction, natural_debit=natural, spot=spot,
                                        target=target, stop=stop, cutoff=cutoff, policy_value=policy_value),
        "single_leg_scenarios": {key: single.get(key) for key in ("TARGET", "STOP", "FLAT")},
        "flags": flags,
    })
    return entry


# ---- the window hook -------------------------------------------------------------------------------------------------

# The current window's documents per lane (the assembly runs up to three times per window: the last one is logged).
_MEMO: dict = {"key": None, "lanes": {}}


def _ranked(signal, name: str, spot: float, cutoff: datetime):
    """The DQ3 chain arm for one signal from the DQ2 window cache (computed and cached here when the catalog lane did
    not run): (status, contract, catalog rows)."""
    from .advanced_options_os_expression_catalog import expression_catalog, rank_expressions
    from .advanced_options_os_expression_record import (
        CATALOG_POLICY, RANKING_POLICY, _WINDOW, _arm,
    )

    if name not in _WINDOW["catalogs"]:
        _WINDOW["catalogs"][name] = expression_catalog(name, _WINDOW["rows"].get(name, ()), cutoff=cutoff, spot=spot,
                                                       policy=CATALOG_POLICY)
    catalog = _WINDOW["catalogs"][name]
    rank_key = (str(signal.signal_id), int(signal.direction), name)
    cached = _WINDOW["ranks"].get(rank_key)
    if cached is not None:
        chain_arm = cached[0]
    else:
        chain_arm = _arm(rank_expressions(int(signal.direction), catalog.rows, spot=spot, target=float(signal.target),
                                          stop=float(signal.stop), cutoff=cutoff, policy=RANKING_POLICY))
    return chain_arm["status"], chain_arm["contract"], catalog.rows


def _setup_invalid(invocation) -> bool:
    setup = getattr(getattr(invocation, "outcome", None), "setup", None)
    return bool(setup) and not setup.get("valid")


def lane_document(cursor, plan, detector: str, lane, *, policy_value: ChainVerticalPolicy | None = None) -> dict:
    """One OS lane's document for this window (one shared catalog read, cached per window). Never raises."""
    started = time.perf_counter()
    policy_value = policy_value or ChainVerticalPolicy()
    try:
        from .advanced_options_o1_debit_vertical import spots_from_rolling_state
        from .advanced_options_os_expression_record import _WINDOW, _signal_spot, _window_read

        cutoff = plan.cutoff
        if getattr(lane, "blocked_reason_codes", ()):
            return {"detector": detector, "status": "LANE_BLOCKED", "signals": []}
        spots_in = {str(k).upper(): float(v) for k, v in spots_from_rolling_state(plan.rolling_state).items() if v}
        signals, counts, reasons = [], Counter(), Counter()
        wanted = []
        for invocation in lane.invocations:
            signal = invocation.signal
            name = str(signal.underlyer).upper()
            spot = _signal_spot(signal, spots_in)
            wanted.append((invocation, signal, name, spot))
        pairs = {(name, "call" if int(signal.direction) == 1 else "put"): spot
                 for invocation, signal, name, spot in wanted if spot and not _setup_invalid(invocation)}
        read = _window_read(cursor, (str(plan.control_plane.cohort_id), cutoff.isoformat()),
                            session_date=plan.control_plane.session_date, cutoff=cutoff, pairs=pairs)
        for invocation, signal, name, spot in wanted:
            counts["signals"] += 1
            if _setup_invalid(invocation):
                counts["setup_invalid"] += 1
                signals.append({"signal_id": str(signal.signal_id), "underlyer": name, "skipped": "SETUP_INVALID"})
                continue
            if not spot:
                reasons["OSCV_SPOT_UNAVAILABLE"] += 1
                signals.append({"signal_id": str(signal.signal_id), "underlyer": name,
                                "reason": "OSCV_SPOT_UNAVAILABLE"})
                continue
            try:
                status, chosen, catalog_rows = _ranked(signal, name, spot, cutoff)
                want = "C" if int(signal.direction) == 1 else "P"
                rows = [row for row in _WINDOW["rows"].get(name, ()) if row.call_put == want]
                entry = evaluate_signal(signal, chosen=chosen, ranking_status=status, catalog_rows=catalog_rows,
                                        rows=rows, spot=spot, cutoff=cutoff, policy_value=policy_value)
            except Exception as error:  # noqa: BLE001 - this signal only
                entry = {"signal_id": str(signal.signal_id), "underlyer": name,
                         "reason": f"OSCV_BUILD_FAILED:{type(error).__name__}"[:80]}
            entry["today"] = _today(invocation)
            if "structure" in entry:
                counts["built"] += 1
                counts[f"anchor:{entry['anchor']}"] += 1
            else:
                reasons[entry.get("reason")] += 1
            signals.append(entry)
        signals.sort(key=lambda item: ("structure" not in item, item.get("underlyer") or "", item["signal_id"]))
        return {"detector": detector, "status": "OK", "read": {key: read.get(key) for key in (
            "status", "ms", "row_count", "truncated", "error")}, "signals_n": counts["signals"],
            "built": counts["built"], "setup_invalid": counts["setup_invalid"],
            "anchors": {key.split(":", 1)[1]: value for key, value in sorted(counts.items())
                        if key.startswith("anchor:")},
            "rejected": dict(sorted(reasons.items())), "signals": signals[:_LIST_LIMIT],
            "truncated": len(signals) > _LIST_LIMIT, "build_ms": round((time.perf_counter() - started) * 1000, 1)}
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        return {"detector": detector, "status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200],
                "build_ms": round((time.perf_counter() - started) * 1000, 1)}


def _today(invocation) -> dict:
    """Today's expression of the invocation (D7's view): the confirmed / paired contract and the package's legs."""
    outcome = getattr(invocation, "outcome", None)
    if outcome is not None:
        contract = getattr(outcome, "confirmed_contract", None) if getattr(outcome, "confirmed", False) else None
    else:
        source = getattr(invocation, "source", None)
        contract = None if source is None else str(source.contract_ticker)
    package = getattr(invocation, "package", None)
    return {"contract": contract, "package_legs": None if package is None else len(getattr(package, "legs", ()) or ())}


def _read_all_pairs(cursor, plan, lanes: Mapping[object, object]) -> None:
    """One DQ2 read for every lane's (name, type) pairs not read yet this window (the lanes then find them cached)."""
    from .advanced_options_o1_debit_vertical import spots_from_rolling_state
    from .advanced_options_os_expression_record import _signal_spot, _window_read

    spots_in = {str(k).upper(): float(v) for k, v in spots_from_rolling_state(plan.rolling_state).items() if v}
    pairs = {}
    for lane in lanes.values():
        if getattr(lane, "blocked_reason_codes", ()):
            continue
        for invocation in lane.invocations:
            signal = invocation.signal
            spot = _signal_spot(signal, spots_in)
            if spot and not _setup_invalid(invocation):
                pairs[(str(signal.underlyer).upper(), "call" if int(signal.direction) == 1 else "put")] = spot
    if pairs:
        _window_read(cursor, (str(plan.control_plane.cohort_id), plan.cutoff.isoformat()),
                     session_date=plan.control_plane.session_date, cutoff=plan.cutoff, pairs=pairs)


def attach_os_chain_verticals(cursor, plan, lanes: Mapping[object, object], *,
                              environ: Mapping[str, str] | None = None) -> None:
    """The native input assembly's hook: OFF returns at once (nothing read, nothing kept). RECORD computes each OS lane's
    document and keeps it for this window's line. Lanes are not changed. Never raises."""
    try:
        if os_chain_vertical_mode(environ) is OSChainVerticalMode.OFF:
            return
    except Exception:  # noqa: BLE001 - the service refuses to start on an invalid value; never fail a window here
        return
    try:
        key = (str(plan.control_plane.cohort_id), plan.cutoff.isoformat())
        if _MEMO["key"] != key:
            _MEMO.update(key=key, lanes={})
        _read_all_pairs(cursor, plan, lanes)
        for detector, lane in lanes.items():
            name = getattr(detector, "value", str(detector))
            _MEMO["lanes"][name] = lane_document(cursor, plan, name, lane)
    except Exception as error:  # noqa: BLE001
        _MEMO["lanes"]["_failed"] = {"status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200]}


def window_document(cutoff: datetime, window_id: str | None, lanes: Mapping[str, dict]) -> dict:
    _document, sha = policy()
    built = sum(int(lane.get("built") or 0) for lane in lanes.values())
    return {"contract": VERSION, "detector_id": DETECTOR_ID, "mode": OSChainVerticalMode.RECORD.value,
            "applied": False, "execution_permission": False, "cutoff": cutoff.isoformat(), "window_id": window_id,
            "status": "OK", "policy_sha256": sha, "built": built, "lanes": dict(lanes)}


def window_parts(document: Mapping[str, object]) -> list[dict]:
    """Nov 25 (log-line bounds): the window document as numbered parts under LINE_BYTE_LIMIT, nothing cut. The lanes'
    `signals` lists move to one top-level `signals` list (each entry names its `lane`, built ones first as before); part
    1 keeps every lane summary. Before, the limiter could shorten top-level lists only, so a window with builds was
    cut to its summary (19 of 21 lines on Nov 24, 39 of 42 on Nov 23)."""
    from .advanced_options_levels import record_parts

    lanes, signals = {}, []
    for name, lane in (document.get("lanes") or {}).items():
        lane = dict(lane) if isinstance(lane, Mapping) else lane
        if isinstance(lane, dict):
            signals.extend({"lane": name, **entry} for entry in lane.pop("signals", None) or ())
        lanes[name] = lane
    return record_parts({**document, "lanes": lanes, "signals": signals}, "signals", LINE_BYTE_LIMIT,
                        event=OS_CHAIN_VERTICAL_RECORD_EVENT)


def record_os_chain_verticals(*, cutoff: datetime, window_id: str | None = None,
                              environ: Mapping[str, str] | None = None, emit: Callable = _emit) -> dict | None:
    """After the window's run: OFF -> None at once. RECORD -> this cutoff's lane documents (none kept: status
    NO_ASSEMBLY) as OS_CHAIN_VERTICAL_RECORD line(s) in numbered parts (`window_parts`). Never raises."""
    try:
        if os_chain_vertical_mode(environ) is OSChainVerticalMode.OFF:
            return None
    except Exception:  # noqa: BLE001
        return None
    try:
        lanes = {}
        if _MEMO["key"] is not None and _MEMO["key"][1] == cutoff.isoformat():
            lanes = dict(_MEMO["lanes"])
        _MEMO.update(key=None, lanes={})
        document = window_document(cutoff, window_id, lanes)
        if not lanes:
            document["status"] = "NO_ASSEMBLY"
        for part in window_parts(document):
            emit(OS_CHAIN_VERTICAL_RECORD_EVENT, part)
        return {"built": document["built"]}
    except Exception as error:  # noqa: BLE001
        try:
            emit(OS_CHAIN_VERTICAL_RECORD_FAILED_EVENT, {"contract": VERSION, "cutoff": str(cutoff),
                                                         "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "ChainVerticalPolicy", "DETECTOR_ID", "OSChainVerticalMode", "OS_CHAIN_VERTICAL_RECORD_EVENT",
    "OS_CHAIN_VERTICAL_RECORD_FAILED_EVENT", "OS_CHAIN_VERTICAL_SETTING", "OS_CHAIN_VERTICAL_SETTING_EVENT",
    "POLICY_REASONS", "attach_os_chain_verticals", "choose_short", "evaluate_signal", "lane_document",
    "log_os_chain_vertical_setting", "os_chain_vertical_mode", "parse_os_chain_vertical_mode", "policy",
    "prepare_os_chain_vertical", "price_vertical", "record_os_chain_verticals", "vertical_scenarios", "wall_for",
    "window_document", "window_parts",
]
