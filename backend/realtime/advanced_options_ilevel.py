"""G106 I-LEVEL (Nov 23 2026): SPREAD_RANGE_LOCATOR from the captured chain, RECORD only, in the Options scheduler.

Detector manual section 8 ids: CR2 stock-first credit spread ("O3 without the activity requirement"), CR3 iron condor,
BF1 butterfly. Per name and Options window, after the chain capture, the levels recorder and V-CRUSH:

- levels (no extra SQL): the levels recorder's documents and chains of this window (`OPTIONS_LEVELS_RECORD`: spot, net
  dealer gamma sign, regime at spot, gamma flip, v1 walls, peak gamma, 0DTE peak; convention DEALER_LONG_CALLS_SHORT_PUTS,
  weight prior-settlement OI, every captured expiry). Multi-day structures (CR2 / CR3, 7-45 DTE) anchor on the walls
  WITHOUT today's expiry (`advanced_options_levels_stable.best_on_side` on `strike_gamma(chain).without_0dte()`, the
  stable-walls diagnostic `*_best_ex0dte`); BF1 (0-2 DTE) anchors on the 0DTE gamma peak (`zero_dte_peak`) or, without a
  0DTE expiry, the all-expiry peak gamma strike. Each candidate records its level basis;
- regime gate (design input): short premium (CR2, CR3, BF1) only when the name's regime at spot is POSITIVE_GAMMA and spot
  sits between the ex-0DTE put wall and call wall (dealer hedging dampens moves there). A short-premium candidate in
  NEGATIVE gamma is still priced and recorded, status REJECTED with REJECTED_NEGATIVE_GAMMA (a debit spread in the
  signal's direction is the expression there: the OS chain vertical lane);
- IV richness: the chosen expiry's ATM IV (mean local IV of the call and put at the strike nearest spot, this read)
  against realized volatility HV20 / HV30 (reference state; V-CRUSH's values when it ran), richness = IV / max(HV20,
  HV30); the 7d / 30d term from V-CRUSH (A2 method) when it ran for this window, else from the chain (nearest-strike
  IV per expiry, interpolated in total variance): INVERTED at a ratio >= 1.0 (the regime recorder's rule);
- the stock's 30-minute move from this recorder's own memory of the window spots (the O3 trend's role; unknown in the
  first 30 minutes and after a restart);
- legs from ONE bounded read of `rt.option_breadth_current` per window (the capture the levels used, the chosen expiry per
  name within a strike band; BF1's expiry within a narrow band), cutoff-safe at the capture (observed and quoted by it,
  quote <= `max_quote_age_s` old), both legs two-sided with OI / volume floors and spread limits;
- CR2: put credit vertical: short put at or below the ex-0DTE put wall with |delta| 0.15-0.30 (the highest such strike:
  most credit), long put one wing lower (width ~1% of spot, bounded 0.5%-2.5%); call credit vertical mirrored above the
  call wall; credit >= 15% of width (mid) and >= $0.10 natural; max loss = width - natural credit; breakeven; POP proxy
  1 - |short delta|; net delta / gamma / theta; invalidation (spot through the flip = regime change, short |delta| >=
  0.40, spot through the wall) and an exit plan (50% of the credit, loss = the credit, time);
- CR3: iron condor = the two CR2 sides on one expiry when the name is neutral (|30-minute move| small), IV rich
  (>= 1.2) and the term not inverted; |net delta| <= 0.10 per share;
- BF1: call butterfly, body at the pin, wings ~1% of spot, 0-2 DTE, positive gamma, spot within 0.5% of the body, at least
  60 minutes before the close on a 0DTE expiry; reward / risk >= 2.
Verdicts per candidate: CANDIDATE (every gate and the structure's limits), REJECTED (priced, a gate failed: reasons),
UNAVAILABLE (no structure: reason). Nothing is written, nothing is applied, no alert.

`REALTIME_V3_ILEVEL`, read by the Options scheduler at start (`realtime-v3-options-scheduler`):
| OFF (default, unset, blank) | nothing: no observer attached, no SQL, no line, no key in the cycle result |
| RECORD | with `REALTIME_V3_OPTIONS_LEVELS` RECORD / ON: one `OPTIONS_ILEVEL_SETTING` line at start; after each window's
           levels (and V-CRUSH, when on) one short read-only transaction (statement timeout 5 s: the legs; once per
           session HV) and one `OPTIONS_ILEVEL_RECORD` line (< 15,000 bytes). Levels OFF: a start line saying it is
           inactive, nothing else |
ON is refused (no consumer exists), like any other value: the scheduler refuses to start. Recording never fails the
window or the cycle: an error logs `OPTIONS_ILEVEL_RECORD_FAILED {reason}` and one DEGRADED fault.

GEX caveats (recorded in the policy): the walls weigh the PREVIOUS settlement's open interest (today's opening and
closing trades are not in it), the dealer side is assumed (DEALER_LONG_CALLS_SHORT_PUTS), and intraday 0DTE flow is not
in the OI; levels are context for where moves tend to stall, not facts about dealer books.
"""
from __future__ import annotations

import math
import os
import time
from collections import Counter, deque
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from enum import Enum
from functools import lru_cache
from typing import Callable, Mapping, Sequence

from .advanced_options_levels import FAULT_SERVICE, _failure_reason, _moment, _print_line
from .contracts import canonical_sha256
from .fault_journal import emit_fault

ILEVEL_SETTING = "REALTIME_V3_ILEVEL"
ILEVEL_SETTING_EVENT = "OPTIONS_ILEVEL_SETTING"
ILEVEL_RECORD_EVENT = "OPTIONS_ILEVEL_RECORD"
ILEVEL_RECORD_FAILED_EVENT = "OPTIONS_ILEVEL_RECORD_FAILED"
VERSION = "options-ilevel-record-v1"
MODEL = "SPREAD_RANGE_LOCATOR"
CR2, CR3, BF1 = "CR2", "CR3", "BF1"
CANDIDATE, REJECTED, UNAVAILABLE = "CANDIDATE", "REJECTED", "UNAVAILABLE"
STATEMENT_TIMEOUT = "5s"
READ_ROW_LIMIT = 20_000


@dataclass(frozen=True)
class IlevelPolicy:
    """The lane's thresholds; each value's reason is in `POLICY_REASONS` and DESIGN.md (spread-detectors-20261123)."""

    version: str = VERSION
    credit_min_dte: int = 7
    credit_max_dte: int = 45
    credit_target_dte: int = 21
    credit_strike_band: float = 0.15
    short_abs_delta: tuple = (0.15, 0.30)
    wing_fraction: float = 0.01
    min_width_fraction: float = 0.005
    max_width_fraction: float = 0.025
    min_credit_fraction: float = 0.15
    min_natural_credit: float = 0.10
    leg_min_open_interest: int = 500
    leg_min_day_volume: int = 50
    leg_max_spread_pct_of_mid: float = 30.0
    max_combined_spread_fraction: float = 0.25
    max_quote_age_s: int = 300
    hold_tolerance_pct: float = 0.25
    trend_minutes: int = 30
    trend_slack_minutes: int = 5
    min_richness_cr2: float = 1.0
    min_richness_cr3: float = 1.2
    inverted_ratio: float = 1.0
    condor_max_trend_pct: float = 0.5
    condor_max_net_delta: float = 0.10
    butterfly_max_dte: int = 2
    butterfly_strike_band: float = 0.03
    butterfly_pin_distance_pct: float = 0.5
    butterfly_wing_fraction: float = 0.01
    butterfly_min_minutes_to_close: int = 60
    butterfly_min_reward_risk: float = 2.0
    butterfly_leg_min_open_interest: int = 100
    butterfly_leg_min_day_volume: int = 100
    take_profit_credit_fraction: float = 0.5
    stop_loss_credit_multiple: float = 1.0
    defend_short_abs_delta: float = 0.40
    fee_per_contract: float = 0.65
    multiplier: int = 100
    applied: bool = False
    execution_permission: bool = False


POLICY_REASONS = {
    "credit_dte": "7-45 calendar days: the income band (theta outweighs gamma; the levels' ex-0DTE walls are multi-day "
                  "levels); in it the expiry with the most open interest (the standard monthly as a rule: the legs need "
                  "OI >= 500, weeklies 3 weeks out rarely have it; the Nov 20 close had 8 of 32 sides fail on short OI "
                  "at the expiry nearest 21 DTE); one expiry per name bounds the read",
    "credit_strike_band": "0.15-0.30 delta shorts and their wings at <= 45 DTE lie within +-15% of spot for every name",
    "short_abs_delta": "design input: |delta| 0.15-0.30 (risk-neutral ~70-85% chance to expire out of the money)",
    "wing_fraction": "the long wing ~1% of spot further out (SPY ~$7, a $300 stock $3): max loss bounded, credit material",
    "width_bounds": "0.5%-2.5% of spot: narrower is all fees and spread, wider makes the max loss a multi-week risk",
    "min_credit_fraction": "credit / width ~ the risk-neutral chance the spread finishes in the money (~ the legs' average "
                           "|delta|): 0.12-0.30 for these shorts and wings; 0.15 drops penny credits whose max loss is "
                           "> 5.7x the credit",
    "min_natural_credit": "$10 per spread: four fills' fees ($2.60) stay under ~26% of the credit",
    "leg_floors": "O3's leg floors (OI >= 500, day volume >= 50) so the chain lane is comparable to O3",
    "leg_max_spread_pct_of_mid": "an OTM leg's relative spread is wider; 30% bounds each leg, the package rule bounds the sum",
    "max_combined_spread_fraction": "the two legs' quoted spreads <= 25% of the mid credit: a credit spread is crossed once "
                                    "in and (at 50% profit) once out; more than this gives the edge to the market maker",
    "hold_tolerance_pct": "'stock above support and holding': a put credit spread needs the 30-minute move >= -0.25% (not "
                          "breaking down), a call credit spread <= +0.25% (the O3 trend's role without bars)",
    "richness": "IV / max(HV20, HV30): CR2 >= 1.0 (never sell premium below realized volatility); CR3 >= 1.2 (a neutral "
                "two-sided sale needs a variance premium; V-CRUSH's idiosyncratic ratio)",
    "inverted_ratio": "the regime recorder's INVERTED rule (7d / 30d >= 1.0): front fear above the back month -> no condor",
    "condor_neutral": "|30-minute move| <= 0.5% and |net delta| <= 0.10 per share (10 deltas per condor): neutral by both",
    "regime_gate": "POSITIVE_GAMMA at spot and spot between the ex-0DTE walls: dealer hedging dampens moves there; in "
                   "NEGATIVE gamma short premium is REJECTED_NEGATIVE_GAMMA (debit spreads instead)",
    "butterfly_leg_floors": "0-2 DTE contracts are opened intraday, so prior OI understates them: OI >= 100 and day "
                            "volume >= 100",
    "butterfly": "0-2 DTE only (a pin is a same-day / next-day effect), body at the 0DTE gamma peak, spot within 0.5% of it, "
                 ">= 60 min before a 0DTE close, wings 1% of spot, reward / risk >= 2 (a cheap, defined-risk pin bet)",
    "management": "take profit at 50% of the credit, stop when the loss equals the credit or the short |delta| reaches "
                  "0.40, invalidate when spot crosses the flip (regime change) or trades through the anchoring wall",
    "gex_caveats": "previous-settlement OI, assumed dealer side (DEALER_LONG_CALLS_SHORT_PUTS), intraday 0DTE flow not in OI",
}


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    document = {**{key: (list(value) if isinstance(value, tuple) else value)
                   for key, value in asdict(IlevelPolicy()).items()},
                "model": MODEL, "detectors": {CR2: "stock-first credit spread", CR3: "iron condor", BF1: "butterfly"},
                "reasons": POLICY_REASONS,
                "levels": "levels recorder documents + strike_gamma(chain).without_0dte() walls (no extra SQL)",
                "legs": "rt.option_breadth_current, the capture the levels used, one read per window",
                "price_basis": "NATURAL (short bid - long ask; butterfly: wings at the ask, body at the bid); mid beside",
                "greeks": "Black-Scholes at each row's IV (rate 0), per share"}
    return document, canonical_sha256(document)


# ---- the switch ------------------------------------------------------------------------------------------------------

class IlevelMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_ilevel_mode(raw: object) -> IlevelMode:
    if isinstance(raw, IlevelMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{ILEVEL_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or IlevelMode.OFF.value
    if value == "ON":
        raise ValueError(f"{ILEVEL_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: I-LEVEL is a "
                         "record-only strategy detector, nothing acts on it)")
    try:
        return IlevelMode(value)
    except ValueError:
        raise ValueError(f"{ILEVEL_SETTING} must be OFF or RECORD, not {raw!r}") from None


def ilevel_mode(environ: Mapping[str, str] | None = None) -> IlevelMode:
    """`REALTIME_V3_ILEVEL`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_ilevel_mode((os.environ if environ is None else environ).get(ILEVEL_SETTING))


# ---- SQL -------------------------------------------------------------------------------------------------------------

LEG_COLUMNS = ("underlying", "contract_ticker", "contract_type", "expiration_date", "strike_price", "bid", "ask",
               "quote_at", "observed_at", "open_interest", "day_volume", "implied_volatility", "delta", "local_iv",
               "local_delta")
LEGS_SQL = (
    "SELECT " + ",".join(f"row.{name}" for name in LEG_COLUMNS) + " "
    "FROM unnest(%(names)s::text[],%(observed)s::timestamptz[],%(expiries)s::date[],%(low)s::numeric[],"
    "%(high)s::numeric[]) AS band(underlying,observed_at,expiry,low,high) "
    "JOIN rt.option_breadth_current AS row ON row.session_date=%(session)s AND row.underlying=band.underlying "
    "AND row.expiration_date=band.expiry AND row.strike_price BETWEEN band.low AND band.high "
    "AND row.observed_at=band.observed_at ORDER BY row.underlying,row.expiration_date,row.strike_price LIMIT %(limit)s"
)


# ---- pure helpers ----------------------------------------------------------------------------------------------------

def _f(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _round(value, digits=4):
    return None if value is None else round(float(value), digits)


def listed_expiries(chain) -> list[tuple[date, int, float]]:
    """(expiry, calendar DTE, total open interest) of a capture's chain, ascending."""
    seen: dict[int, list] = {}
    for ordinal, dte, open_interest in zip(chain.expiry.tolist(), chain.calendar_dte.tolist(),
                                           chain.open_interest.tolist()):
        item = seen.setdefault(int(ordinal), [int(dte), 0.0])
        item[1] += float(open_interest) if math.isfinite(open_interest) else 0.0
    return sorted((date.fromordinal(ordinal), dte, total) for ordinal, (dte, total) in seen.items())


def choose_credit_expiry(expiries: Sequence[tuple], policy_value: IlevelPolicy) -> tuple[date, int] | None:
    """The most liquid listed expiry (largest total open interest: usually the standard monthly) with 7-45 DTE; a tie
    goes to the one nearest the target DTE."""
    band = [item for item in expiries if policy_value.credit_min_dte <= item[1] <= policy_value.credit_max_dte]
    if not band:
        return None
    best = max(band, key=lambda item: (item[2] if len(item) > 2 else 0.0,
                                       -abs(item[1] - policy_value.credit_target_dte)))
    return best[0], best[1]


def choose_butterfly_expiry(expiries: Sequence[tuple], policy_value: IlevelPolicy) -> tuple[date, int] | None:
    band = [item for item in expiries if 0 <= item[1] <= policy_value.butterfly_max_dte]
    if not band:
        return None
    best = min(band, key=lambda item: item[1])
    return best[0], best[1]


def ex0dte_walls(chain) -> dict:
    """Call / put walls without today's expiry (the stable-walls diagnostic `*_best_ex0dte`), with their gamma."""
    from .advanced_options_levels_stable import best_on_side, strike_gamma

    profile = strike_gamma(chain).without_0dte()
    out = {}
    for side in ("call", "put"):
        text = best_on_side(profile, side)
        strike = None if text is None else profile.strike(text)
        out[side] = strike
        out[f"{side}_gex"] = None if text is None else int(round(profile.value(side, text)))
    return out


def chain_term(chain) -> dict:
    """7d / 30d ATM IV from the capture's chain: per expiry the mean IV of the call and put at the strike nearest spot,
    interpolated in total variance between the bracketing expiries (no extrapolation)."""
    import numpy as np

    spot = float(chain.spot)
    points = []
    for ordinal in sorted(set(chain.expiry.tolist())):
        mask = (chain.expiry == ordinal) & np.isfinite(chain.volatility) & (chain.volatility > 0)
        if not mask.any():
            continue
        strikes = chain.strike[mask]
        nearest = strikes[np.argmin(np.abs(strikes - spot))]
        ivs = chain.volatility[mask & (chain.strike == nearest)]
        dte = int(chain.calendar_dte[chain.expiry == ordinal][0])
        if dte >= 1 and ivs.size:
            points.append((dte, float(np.mean(ivs))))

    def at(days: int) -> float | None:
        below = [item for item in points if item[0] <= days]
        above = [item for item in points if item[0] >= days]
        if not below or not above:
            return None
        (d1, v1), (d2, v2) = below[-1], above[0]
        if d1 == d2:
            return v1
        variance = v1 * v1 * d1 + (v2 * v2 * d2 - v1 * v1 * d1) * (days - d1) / (d2 - d1)
        return math.sqrt(variance / days) if variance > 0 else None

    front, back = at(7), at(30)
    return {"iv7": _round(front), "iv30": _round(back), "basis": "CHAIN_NEAREST_STRIKE"}


def term_state(iv7: float | None, iv30: float | None, policy_value: IlevelPolicy) -> tuple[str, float | None]:
    if iv7 is None or not iv30:
        return "UNKNOWN", None
    ratio = iv7 / iv30
    return ("INVERTED" if ratio >= policy_value.inverted_ratio else "NORMAL"), round(ratio, 4)


def atm_iv(rows: Sequence[object], spot: float) -> float | None:
    """Mean IV of the call and put at the listed strike nearest spot (one expiry's rows)."""
    usable = [row for row in rows if row.iv is not None and row.iv > 0]
    if not usable:
        return None
    nearest = min({row.strike for row in usable}, key=lambda strike: (abs(strike - spot), strike))
    ivs = [float(row.iv) for row in usable if row.strike == nearest]
    return sum(ivs) / len(ivs)


def _leg_problem(row, *, at: datetime, policy_value: IlevelPolicy, short_dated: bool = False) -> str | None:
    from .advanced_options_spread_legs import quote_problem, spread_pct_of_mid

    problem = quote_problem(bid=row.bid, ask=row.ask, quote_at=row.quote_at, observed_at=row.observed_at, cutoff=at,
                            max_quote_age_s=policy_value.max_quote_age_s)
    if problem is not None:
        return problem
    minimum_oi = policy_value.butterfly_leg_min_open_interest if short_dated else policy_value.leg_min_open_interest
    minimum_volume = policy_value.butterfly_leg_min_day_volume if short_dated else policy_value.leg_min_day_volume
    if (row.open_interest or 0) < minimum_oi:
        return "OPEN_INTEREST_BELOW"
    if (row.day_volume or 0) < minimum_volume:
        return "VOLUME_BELOW"
    spread = spread_pct_of_mid(row.bid, row.ask)
    if spread is None or spread > policy_value.leg_max_spread_pct_of_mid:
        return "SPREAD_WIDE"
    return None


def _leg(row) -> dict:
    return {"contract": row.contract_ticker, "strike": row.strike, "bid": row.bid, "ask": row.ask,
            "delta": _round(row.delta), "iv": _round(row.iv), "oi": row.open_interest, "volume": row.day_volume}


def _credit_structure(short, long, *, put: bool, level: float, spot: float, at: datetime,
                      policy_value: IlevelPolicy) -> tuple[dict, list[str]]:
    """A priced credit vertical and the pricing limits it fails ([] = within policy) (pure)."""
    from .advanced_options_spread_legs import leg_greeks, package_greeks, years_to_expiry

    width = abs(short.strike - long.strike)
    natural = short.bid - long.ask
    mid = (short.bid + short.ask) / 2.0 - (long.bid + long.ask) / 2.0
    combined = (short.ask - short.bid) + (long.ask - long.bid)
    failed = []
    if not mid > 0 or mid < policy_value.min_credit_fraction * width:
        failed.append("ILV_CREDIT_BELOW_FRACTION")
    if natural < policy_value.min_natural_credit:
        failed.append("ILV_NATURAL_CREDIT_BELOW")
    if not mid > 0 or combined > policy_value.max_combined_spread_fraction * mid:
        failed.append("ILV_COMBINED_SPREAD_WIDE")
    years = years_to_expiry(short.expiration, at)
    call = not put
    short_greeks = leg_greeks(call, spot=spot, strike=short.strike, years=years, iv=short.iv)
    long_greeks = leg_greeks(call, spot=spot, strike=long.strike, years=years, iv=long.iv)
    return {
        "status": "OK", "structure": "PUT_CREDIT_VERTICAL" if put else "CALL_CREDIT_VERTICAL",
        "expiry": short.expiration.isoformat(), "short_leg": _leg(short), "long_leg": _leg(long),
        "width": round(width, 4), "width_fraction": round(width / spot, 5),
        "natural_credit": round(natural, 4), "mid_credit": round(mid, 4),
        "credit_to_width": round(mid / width, 4) if width else None, "max_loss": round(width - natural, 4),
        "capital_at_risk": round((width - natural) * policy_value.multiplier, 2),
        "breakeven": round(short.strike - natural if put else short.strike + natural, 4),
        "pop_proxy": round(1.0 - abs(float(short.delta)), 4),
        "max_loss_proxy": None if long.delta is None else round(abs(float(long.delta)), 4),
        "combined_spread_of_mid_credit": round(combined / mid, 4) if mid > 0 else None,
        "short_vs_level_pct": round((short.strike - level) / spot * 100.0, 3),
        "greeks": package_greeks(((-1, short_greeks), (1, long_greeks))),
    }, failed


def credit_vertical(rows: Sequence[object], *, side: str, level: float | None, spot: float, at: datetime,
                    policy_value: IlevelPolicy) -> dict:
    """One credit vertical (side 'put': short put at / below the level; 'call': short call at / above it) (pure).
    Shorts are tried nearest the level first (the most credit), each with the wing nearest `wing_fraction` x spot
    further out. The first pair within every limit is returned; else the first pair whose legs both qualify, with the
    pricing limits it fails in `limits_failed` (the verdict is then REJECTED, the prices visible); else
    {"status": UNAVAILABLE, "reason"}. `rows`: one expiry's rows."""
    if level is None:
        return {"status": UNAVAILABLE, "reason": "ILV_NO_WALL_ON_SIDE"}
    put = side == "put"
    typed = sorted((row for row in rows if row.call_put == ("P" if put else "C")), key=lambda row: row.strike,
                   reverse=put)
    low, high = policy_value.short_abs_delta
    beyond = [row for row in typed if (row.strike <= level if put else row.strike >= level)]
    if not beyond:
        return {"status": UNAVAILABLE, "reason": "ILV_NO_STRIKE_BEYOND_LEVEL"}
    reasons = Counter()
    in_band_reason = None
    fallback = None
    for short in beyond:  # nearest the level first: the most credit
        if short.delta is None:
            reasons["SHORT_DELTA_UNAVAILABLE"] += 1
            continue
        if abs(float(short.delta)) > high:
            reasons["SHORT_DELTA_ABOVE"] += 1
            continue
        if abs(float(short.delta)) < low:
            reasons["SHORT_DELTA_BELOW"] += 1
            break  # further out only gets smaller
        problem = _leg_problem(short, at=at, policy_value=policy_value)
        if problem is not None:
            reasons[f"SHORT_{problem}"] += 1
            in_band_reason = in_band_reason or f"SHORT_{problem}"
            continue
        target = short.strike - policy_value.wing_fraction * spot if put else short.strike + policy_value.wing_fraction * spot
        wings = [row for row in typed if (row.strike < short.strike if put else row.strike > short.strike)
                 and policy_value.min_width_fraction <= abs(row.strike - short.strike) / spot
                 <= policy_value.max_width_fraction]
        wings.sort(key=lambda row: (abs(row.strike - target), row.strike))
        wing_reason = None
        for long in wings:
            problem = _leg_problem(long, at=at, policy_value=policy_value)
            if problem is not None:
                wing_reason = wing_reason or f"LONG_{problem}"
                continue
            structure, failed = _credit_structure(short, long, put=put, level=level, spot=spot, at=at,
                                                  policy_value=policy_value)
            if not failed:
                return structure
            if fallback is None:
                fallback = {**structure, "limits_failed": failed}
            wing_reason = wing_reason or failed[0].replace("ILV_", "")
        first = wing_reason or "NO_WING_WITHIN_WIDTH"
        reasons[first] += 1
        in_band_reason = in_band_reason or first
    if fallback is not None:
        return fallback
    # The reason: the first failure of a short inside the delta band (nearest the level), else why none was in band.
    if in_band_reason is None:
        in_band_reason = ("SHORT_DELTA_BELOW" if reasons.get("SHORT_DELTA_BELOW") else "SHORT_DELTA_ABOVE"
                          if reasons.get("SHORT_DELTA_ABOVE") else "SHORT_DELTA_UNAVAILABLE"
                          if reasons.get("SHORT_DELTA_UNAVAILABLE") else "NO_SHORT")
    return {"status": UNAVAILABLE, "reason": "ILV_" + in_band_reason}


def butterfly(rows: Sequence[object], *, body: float, spot: float, at: datetime, policy_value: IlevelPolicy) -> dict:
    """Call butterfly long K-w / short 2 K / long K+w at the natural (wings at the ask, body at the bid) (pure)."""
    from .advanced_options_spread_legs import leg_greeks, package_greeks, years_to_expiry

    calls = {row.strike: row for row in rows if row.call_put == "C"}
    if not calls:
        return {"status": UNAVAILABLE, "reason": "ILV_BF_NO_CALLS"}
    center = min(calls, key=lambda strike: (abs(strike - body), strike))
    wing = policy_value.butterfly_wing_fraction * spot
    lower = [strike for strike in calls if strike < center]
    upper = [strike for strike in calls if strike > center]
    if not lower or not upper:
        return {"status": UNAVAILABLE, "reason": "ILV_BF_NO_WINGS"}
    low = min(lower, key=lambda strike: (abs(center - strike - wing), -strike))
    width = center - low
    high = center + width
    if high not in calls:
        return {"status": UNAVAILABLE, "reason": "ILV_BF_NO_SYMMETRIC_WING"}
    legs = (calls[low], calls[center], calls[high])
    for row in legs:
        problem = _leg_problem(row, at=at, policy_value=policy_value, short_dated=True)
        if problem is not None:
            return {"status": UNAVAILABLE, "reason": f"ILV_BF_LEG_{problem}"}
    natural = legs[0].ask + legs[2].ask - 2 * legs[1].bid
    mid = sum((row.bid + row.ask) / 2.0 * quantity for row, quantity in zip(legs, (1, -2, 1)))
    if not natural > 0:
        return {"status": UNAVAILABLE, "reason": "ILV_BF_NON_POSITIVE_DEBIT"}
    max_profit = width - natural
    if max_profit <= 0 or max_profit / natural < policy_value.butterfly_min_reward_risk:
        return {"status": UNAVAILABLE, "reason": "ILV_BF_REWARD_RISK_BELOW"}
    years = years_to_expiry(legs[1].expiration, at)
    greeks = [leg_greeks(True, spot=spot, strike=row.strike, years=years, iv=row.iv) for row in legs]
    return {"status": "OK", "structure": "CALL_BUTTERFLY", "expiry": legs[1].expiration.isoformat(),
            "lower": _leg(legs[0]), "body": _leg(legs[1]), "upper": _leg(legs[2]), "width": round(width, 4),
            "natural_debit": round(natural, 4), "mid_debit": round(mid, 4), "max_profit": round(max_profit, 4),
            "max_loss": round(natural, 4), "reward_risk": round(max_profit / natural, 3),
            "breakevens": [round(low + natural, 4), round(high - natural, 4)],
            "greeks": package_greeks(((1, greeks[0]), (-2, greeks[1]), (1, greeks[2])))}


def condor(put_side: Mapping, call_side: Mapping, *, policy_value: IlevelPolicy) -> dict:
    """The iron condor from two priced credit verticals of one expiry (pure)."""
    if put_side.get("status") != "OK" or call_side.get("status") != "OK":
        return {"status": UNAVAILABLE, "reason": "ILV_CONDOR_SIDE_UNAVAILABLE"}
    if put_side.get("expiry") != call_side.get("expiry"):
        return {"status": UNAVAILABLE, "reason": "ILV_CONDOR_EXPIRY_MISMATCH"}
    width = max(put_side["width"], call_side["width"])
    natural = put_side["natural_credit"] + call_side["natural_credit"]
    mid = put_side["mid_credit"] + call_side["mid_credit"]
    greeks = {key: (None if put_side["greeks"][key] is None or call_side["greeks"][key] is None
                    else round(put_side["greeks"][key] + call_side["greeks"][key], 5))
              for key in ("delta", "gamma", "theta")}
    return {"status": "OK", "structure": "IRON_CONDOR", "expiry": put_side["expiry"],
            "put": {key: put_side[key] for key in ("short_leg", "long_leg", "width", "natural_credit", "mid_credit")},
            "call": {key: call_side[key] for key in ("short_leg", "long_leg", "width", "natural_credit", "mid_credit")},
            "natural_credit": round(natural, 4), "mid_credit": round(mid, 4), "max_loss": round(width - natural, 4),
            "capital_at_risk": round((width - natural) * policy_value.multiplier, 2),
            "breakevens": [round(put_side["short_leg"]["strike"] - natural, 4),
                           round(call_side["short_leg"]["strike"] + natural, 4)],
            "greeks": {**greeks, "basis": "BLACK_SCHOLES_ROW_IV"},
            "limits_failed": sorted({*(put_side.get("limits_failed") or ()), *(call_side.get("limits_failed") or ())})}


def _status(structure: Mapping, gates: Sequence[str]) -> tuple[str, list[str]]:
    if structure.get("status") != "OK":
        return UNAVAILABLE, [str(structure.get("reason"))]
    gates = [*gates, *(structure.get("limits_failed") or ())]
    return (REJECTED, list(gates)) if gates else (CANDIDATE, [])


def evaluate_name(name: str, *, levels: Mapping, walls: Mapping, spot: float, at: datetime, credit_rows: Sequence,
                  butterfly_rows: Sequence, credit_expiry: tuple | None, butterfly_expiry: tuple | None,
                  hv: Mapping | None, term: Mapping, trend_pct: float | None, minutes_to_close: float | None,
                  policy_value: IlevelPolicy) -> dict:
    """One name's context and its CR2 / CR3 / BF1 candidates (pure)."""
    regime = levels.get("regime_at_spot")
    flip = _f(levels.get("flip"))
    put_wall, call_wall = walls.get("put"), walls.get("call")
    between = put_wall is not None and call_wall is not None and put_wall < spot < call_wall
    iv = atm_iv(credit_rows, spot) if credit_rows else None
    hv20, hv30 = (hv or {}).get("20"), (hv or {}).get("30")
    realized = max(hv20, hv30) if hv20 and hv30 else None
    richness = None if iv is None or not realized else iv / realized
    state, ratio = term_state(term.get("iv7"), term.get("iv30"), policy_value)
    context = {
        "spot": round(spot, 4), "regime_at_spot": regime, "gex_sign": levels.get("gex_sign"), "flip": flip,
        "spot_vs_flip": levels.get("spot_vs_flip"), "walls_ex0dte": dict(walls),
        "walls_v1": {"call": levels.get("call_wall"), "put": levels.get("put_wall")},
        "peak_gamma_strike": levels.get("peak_gamma_strike"), "zero_dte_peak": levels.get("zero_dte_peak"),
        "between_walls": between, "trend_30m_pct": _round(trend_pct, 3),
        "credit_expiry": None if credit_expiry is None else {"expiry": str(credit_expiry[0]), "dte": credit_expiry[1]},
        "atm_iv": _round(iv), "hv20": _round(hv20), "hv30": _round(hv30), "richness": _round(richness, 3),
        "term": {**{key: term.get(key) for key in ("iv7", "iv30", "basis")}, "state": state, "ratio": ratio},
    }
    common = []
    if regime != "POSITIVE_GAMMA":
        common.append("REJECTED_NEGATIVE_GAMMA" if regime == "NEGATIVE_GAMMA" else "ILV_REGIME_UNKNOWN")
    if not between:
        common.append("ILV_SPOT_OUTSIDE_WALLS")
    invalidate = {"flip": flip, "spot_crosses_flip": "REGIME_CHANGE",
                  "defend_short_abs_delta": policy_value.defend_short_abs_delta}
    candidates = []
    sides = {}
    for side, level in (("put", put_wall), ("call", call_wall)):
        gates = list(common)
        if richness is None:
            gates.append("ILV_IV_RICHNESS_UNAVAILABLE")
        elif richness < policy_value.min_richness_cr2:
            gates.append("ILV_IV_NOT_RICH")
        if trend_pct is None:
            gates.append("ILV_TREND_UNKNOWN")
        elif side == "put" and trend_pct < -policy_value.hold_tolerance_pct:
            gates.append("ILV_TREND_AGAINST")
        elif side == "call" and trend_pct > policy_value.hold_tolerance_pct:
            gates.append("ILV_TREND_AGAINST")
        structure = (credit_vertical(credit_rows, side=side, level=level, spot=spot, at=at, policy_value=policy_value)
                     if credit_expiry is not None else {"status": UNAVAILABLE, "reason": "ILV_NO_EXPIRY_IN_DTE_BAND"})
        sides[side] = structure
        status, reasons = _status(structure, gates)
        entry = {**structure, "detector": CR2, "side": side.upper(), "direction": 1 if side == "put" else -1,
                 "status": status, "reasons": reasons, "level": level, "level_basis": "WALL_EX0DTE"}
        entry.pop("reason", None)
        if structure.get("status") == "OK":
            short = structure["short_leg"]["strike"]
            entry["invalidate"] = {**invalidate, "spot_through_wall": level, "spot_through_short": short}
            entry["exit_plan"] = {"take_profit_value": round(structure["natural_credit"]
                                                             * (1 - policy_value.take_profit_credit_fraction), 4),
                                  "stop_value": round(structure["natural_credit"]
                                                      * (1 + policy_value.stop_loss_credit_multiple), 4),
                                  "time_exit": "EXPIRY_SESSION_OPEN"}
        candidates.append(entry)
    # CR3: both sides on the same expiry, neutral, rich, term not inverted.
    gates = list(common)
    if richness is None:
        gates.append("ILV_IV_RICHNESS_UNAVAILABLE")
    elif richness < policy_value.min_richness_cr3:
        gates.append("ILV_IV_NOT_RICH")
    if state == "INVERTED":
        gates.append("ILV_TERM_INVERTED")
    if trend_pct is None:
        gates.append("ILV_TREND_UNKNOWN")
    elif abs(trend_pct) > policy_value.condor_max_trend_pct:
        gates.append("ILV_NOT_NEUTRAL")
    structure = condor(sides.get("put") or {}, sides.get("call") or {}, policy_value=policy_value)
    if structure.get("status") == "OK":
        delta = structure["greeks"].get("delta")
        if delta is None or abs(delta) > policy_value.condor_max_net_delta:
            gates.append("ILV_CONDOR_NET_DELTA")
        structure["invalidate"] = {**invalidate, "spot_through_put_wall": put_wall, "spot_through_call_wall": call_wall}
    status, reasons = _status(structure, gates)
    cr3 = {**structure, "detector": CR3, "status": status, "reasons": reasons, "level_basis": "WALLS_EX0DTE",
           "levels": [put_wall, call_wall]}
    cr3.pop("reason", None)
    candidates.append(cr3)
    # BF1: 0-2 DTE pin at the 0DTE gamma peak (else the all-expiry peak gamma strike).
    zero = levels.get("zero_dte_peak") or {}
    if butterfly_expiry is None:
        bf = {"detector": BF1, "status": UNAVAILABLE, "reasons": ["ILV_BF_NO_EXPIRY_0_2_DTE"]}
    else:
        if butterfly_expiry[1] == 0 and zero.get("strike") is not None:
            body, basis = _f(zero.get("strike")), "ZERO_DTE_PEAK"
        else:
            body, basis = _f(levels.get("peak_gamma_strike")), "PEAK_GAMMA_ALL"
        if body is None:
            bf = {"detector": BF1, "status": UNAVAILABLE, "reasons": ["ILV_BF_NO_PIN"], "level_basis": basis}
        else:
            bf_gates = [item for item in common if item != "ILV_SPOT_OUTSIDE_WALLS"]
            if abs(body - spot) / spot * 100.0 > policy_value.butterfly_pin_distance_pct:
                bf_gates.append("ILV_BF_PIN_FAR")
            if butterfly_expiry[1] == 0 and (minutes_to_close is None
                                             or minutes_to_close < policy_value.butterfly_min_minutes_to_close):
                bf_gates.append("ILV_BF_TOO_LATE")
            structure = butterfly(butterfly_rows, body=body, spot=spot, at=at, policy_value=policy_value)
            status, reasons = _status(structure, bf_gates)
            bf = {**structure, "detector": BF1, "status": status, "reasons": reasons, "level": body,
                  "level_basis": basis, "dte": butterfly_expiry[1]}
            bf.pop("reason", None)
    candidates.append(bf)
    return {"underlyer": name, "context": context, "candidates": candidates}


# ---- the recorder ----------------------------------------------------------------------------------------------------

class IlevelRecorder:
    """The scheduler's I-LEVEL recorder (one per process): it keeps the last levels / V-CRUSH observation, the window
    spots of the session (for the 30-minute move) and the session's HV."""

    def __init__(self, mode: IlevelMode | str = IlevelMode.RECORD, *, emit: Callable = _print_line,
                 fault: Callable[..., object] = emit_fault, policy_value: IlevelPolicy | None = None,
                 bounds: Callable[[date], tuple[datetime, datetime]] | None = None) -> None:
        self.mode = parse_ilevel_mode(mode)
        self._emit, self._fault = emit, fault
        self._policy = policy_value or IlevelPolicy()
        self._bounds = bounds
        self._levels: dict | None = None
        self._vcrush: dict | None = None
        self._session: date | None = None
        self._spots: dict[str, deque] = {}
        self._hv: dict = {}

    # observers (no SQL, never raise)
    def observe_levels(self, head, documents, chains, regime) -> None:
        try:
            self._levels = {"equity_cutoff": head.get("equity_cutoff"), "documents": dict(documents),
                            "chains": dict(chains), "regime": regime}
        except Exception:  # noqa: BLE001
            self._levels = None

    def observe_vcrush(self, equity_cutoff, names) -> None:
        try:
            cutoff = _moment(equity_cutoff)
            self._vcrush = {"equity_cutoff": None if cutoff is None else cutoff.isoformat(),
                            "names": {str(entry.get("underlyer")): entry for entry in names or ()}}
        except Exception:  # noqa: BLE001
            self._vcrush = None

    def start(self, *, active: bool = True) -> None:
        try:
            document, sha = policy()
            line = {"mode": self.mode.value, "setting": ILEVEL_SETTING, "version": VERSION, "model": MODEL,
                    "active": active, "applied": False, "policy": document, "policy_sha256": sha}
            if not active:
                line["reason"] = "LEVELS_OFF"
            self._emit(ILEVEL_SETTING_EVENT, line)
        except Exception:  # noqa: BLE001
            pass

    def record_window(self, provider, *, session_date: date, equity_cutoff: datetime, window_id: str | None,
                      breadth: Mapping[str, object] | None = None) -> dict | None:
        """RECORD: the window's line; a short summary for the cycle result. Never raises."""
        started = time.monotonic()
        try:
            return self._record(provider, session_date=session_date, equity_cutoff=_moment(equity_cutoff),
                                window_id=window_id, started=started)
        except Exception as error:  # noqa: BLE001 - recording never fails the cycle
            reason = _failure_reason(error)
            detail = f"{type(error).__name__}: {error}"[:300]
            self._safe_emit(ILEVEL_RECORD_FAILED_EVENT, {
                "mode": self.mode.value, "reason": reason, "error": detail, "session": str(session_date),
                "equity_cutoff": str(equity_cutoff), "window_id": window_id, "applied": False})
            try:
                self._fault(kind="OPTIONS_ILEVEL_RECORD_FAILED", severity="DEGRADED", recoverable=True,
                            action="SKIP_WINDOW", service=FAULT_SERVICE, key=reason,
                            message=f"options I-LEVEL record failed at {equity_cutoff}: {detail}"[:300],
                            context={"reason": reason, "session": str(session_date)})
            except Exception:  # noqa: BLE001
                pass
            return {"status": "FAILED", "reason": reason, "seconds": round(time.monotonic() - started, 3)}

    def _session_reset(self, session_date: date) -> None:
        if self._session != session_date:
            self._session, self._spots, self._hv = session_date, {}, {}

    def _trend(self, name: str, cutoff: datetime, spot: float) -> float | None:
        policy_value = self._policy
        history = self._spots.setdefault(name, deque(maxlen=24))
        want = cutoff - timedelta(minutes=policy_value.trend_minutes)
        slack = timedelta(minutes=policy_value.trend_slack_minutes)
        past = [(moment, value) for moment, value in history if abs(moment - want) <= slack]
        if history and history[-1][0] == cutoff:
            history.pop()
        history.append((cutoff, spot))
        if not past:
            return None
        moment, value = min(past, key=lambda item: abs(item[0] - want))
        return (spot / value - 1.0) * 100.0 if value else None

    def _minutes_to_close(self, session_date: date, at: datetime) -> float | None:
        try:
            if self._bounds is not None:
                _open, close = self._bounds(session_date)
            else:
                from options.calendar import OptionExchangeCalendar

                close = OptionExchangeCalendar().session_close(session_date)
            return (close - at).total_seconds() / 60.0
        except Exception:  # noqa: BLE001
            return None

    def _record(self, provider, *, session_date, equity_cutoff, window_id, started):
        from .advanced_options_os_expression_catalog import row_from_breadth
        from .advanced_options_vcrush import read_hv_cursor
        from .database_access_v2 import APP_ROLE

        policy_value = self._policy
        self._session_reset(session_date)
        _document, sha = policy()
        head = {"mode": self.mode.value, "session": str(session_date),
                "equity_cutoff": None if equity_cutoff is None else equity_cutoff.isoformat(), "window_id": window_id,
                "version": VERSION, "model": MODEL, "policy_sha256": sha, "applied": False,
                "execution_permission": False}
        observed = self._levels
        self._levels = None
        if observed is None or observed.get("equity_cutoff") != head["equity_cutoff"]:
            document = {**head, "status": "NO_LEVELS_THIS_WINDOW", "names": [],
                        "seconds": round(time.monotonic() - started, 3)}
            self._emit(ILEVEL_RECORD_EVENT, document)
            return {"status": document["status"]}
        vcrush = self._vcrush if (self._vcrush or {}).get("equity_cutoff") == head["equity_cutoff"] else None
        documents, chains = observed["documents"], observed["chains"]
        plan, bands, skipped = {}, [], {}
        for name in sorted(chains):
            levels = documents.get(name) or {}
            if not levels.get("available"):
                skipped[name] = str(levels.get("reason") or "LEVELS_UNAVAILABLE")
                continue
            chain = chains[name]
            spot = float(chain.spot)
            expiries = listed_expiries(chain)
            credit = choose_credit_expiry(expiries, policy_value)
            fly = choose_butterfly_expiry(expiries, policy_value)
            observed_at = _moment(chain.observed_at)
            plan[name] = {"chain": chain, "spot": spot, "credit": credit, "fly": fly, "observed_at": observed_at,
                          "levels": levels}
            band = policy_value.credit_strike_band
            if credit is not None:
                bands.append((name, observed_at, credit[0], spot * (1 - band), spot * (1 + band)))
            if fly is not None and (credit is None or fly[0] != credit[0]):
                fly_band = policy_value.butterfly_strike_band
                bands.append((name, observed_at, fly[0], spot * (1 - fly_band), spot * (1 + fly_band)))
        rows_by: dict[tuple[str, date], list] = {}
        read_seconds, row_count, hv_read = 0.0, 0, False
        if bands or not self._hv:
            read_started = time.monotonic()
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                cursor = unit.cursor
                cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
                if bands:
                    cursor.execute(LEGS_SQL, {
                        "names": [item[0] for item in bands], "observed": [item[1] for item in bands],
                        "expiries": [item[2] for item in bands], "low": [item[3] for item in bands],
                        "high": [item[4] for item in bands], "session": session_date, "limit": READ_ROW_LIMIT})
                    for raw in cursor.fetchall():
                        record = dict(raw) if isinstance(raw, Mapping) else dict(zip(LEG_COLUMNS, raw))
                        row_count += 1
                        parsed = row_from_breadth(record)
                        if parsed is not None:
                            rows_by.setdefault((parsed.underlying, parsed.expiration), []).append(parsed)
                if not self._hv and not (vcrush and any((entry.get("hv20") for entry in vcrush["names"].values()))):
                    cursor.execute("SAVEPOINT ilevel_hv")
                    try:
                        self._hv, _cutoff = read_hv_cursor(cursor, session_date=session_date)
                        cursor.execute("RELEASE SAVEPOINT ilevel_hv")
                        hv_read = True
                    except Exception:  # noqa: BLE001 - richness then UNAVAILABLE this window
                        cursor.execute("ROLLBACK TO SAVEPOINT ilevel_hv")
            read_seconds = time.monotonic() - read_started
        compute_started = time.monotonic()
        names_out, counts = [], Counter()
        for name, item in sorted(plan.items()):
            spot, levels = item["spot"], item["levels"]
            try:
                walls = ex0dte_walls(item["chain"])
                crush = (vcrush or {}).get("names", {}).get(name) or {}
                if crush.get("iv7") is not None or crush.get("iv30") is not None:
                    term = {"iv7": crush.get("iv7"), "iv30": crush.get("iv30"), "basis": "VCRUSH_A2"}
                else:
                    term = chain_term(item["chain"])
                hv = ({"20": crush.get("hv20"), "30": crush.get("hv30")} if crush.get("hv20") and crush.get("hv30")
                      else self._hv.get(name))
                at = item["observed_at"]
                credit_rows = rows_by.get((name, item["credit"][0]), []) if item["credit"] else []
                fly_rows = rows_by.get((name, item["fly"][0]), []) if item["fly"] else []
                entry = evaluate_name(
                    name, levels=levels, walls=walls, spot=spot, at=at, credit_rows=credit_rows,
                    butterfly_rows=fly_rows, credit_expiry=item["credit"], butterfly_expiry=item["fly"], hv=hv,
                    term=term, trend_pct=self._trend(name, equity_cutoff, spot),
                    minutes_to_close=self._minutes_to_close(session_date, at), policy_value=policy_value)
                if crush:
                    entry["context"]["vcrush"] = {key: crush.get(key) for key in ("verdict", "richness", "tenor")}
            except Exception as error:  # noqa: BLE001 - this name only
                entry = {"underlyer": name, "status": f"COMPUTE:{type(error).__name__}"[:80],
                         "error": f"{error}"[:160]}
            for candidate in entry.get("candidates", ()):
                counts[f"{candidate['detector']}:{candidate['status']}"] += 1
                for reason in candidate.get("reasons") or ():
                    counts[f"reason:{reason}"] += 1
            names_out.append(entry)
        regime = observed.get("regime") or {}
        document = {
            **head, "status": "OK", "names_n": len(plan), "skipped": skipped,
            "candidates": sorted(f"{entry['underlyer']}:{candidate['detector']}"
                                 + (f":{candidate['side']}" if candidate.get("side") else "")
                                 for entry in names_out for candidate in entry.get("candidates", ())
                                 if candidate["status"] == CANDIDATE),
            "counts": {key: value for key, value in sorted(counts.items()) if not key.startswith("reason:")},
            "reasons": {key.split(":", 1)[1]: value for key, value in sorted(counts.items())
                        if key.startswith("reason:")},
            "market_regime": {key: regime.get(key) for key in ("labels", "gamma_breadth")} if regime else None,
            "vcrush": vcrush is not None, "read": {"rows": row_count, "bands": len(bands), "hv_read": hv_read,
                                                   "seconds": round(read_seconds, 3)},
            "names": names_out,
        }
        document["compute_seconds"] = round(time.monotonic() - compute_started, 3)
        document["seconds"] = round(time.monotonic() - started, 3)
        self._emit(ILEVEL_RECORD_EVENT, bounded(document))
        return {"status": "RECORDED", "candidates": len(document["candidates"]), "seconds": document["seconds"]}

    def _safe_emit(self, event, document) -> None:
        try:
            self._emit(event, document)
        except Exception:  # noqa: BLE001
            pass


def _size(document) -> int:
    import json

    return len(json.dumps(document, sort_keys=True, default=str, separators=(",", ":")))


def bounded(document: dict, limit: int = 14_000) -> dict:
    """At most ~`limit` bytes, every CANDIDATE kept whole: first the other candidates keep only their verdict fields,
    then the names without a candidate keep a compact context, then those names are listed by name only."""
    if _size(document) <= limit:
        return document
    keep = ("detector", "side", "status", "reasons", "level", "level_basis", "structure", "natural_credit",
            "mid_credit", "natural_debit", "credit_to_width")
    for entry in document.get("names", ()):
        for candidate in entry.get("candidates", ()):
            if candidate.get("status") != CANDIDATE:
                for key in [key for key in candidate if key not in keep]:
                    candidate.pop(key, None)
    document["trimmed"] = "NON_CANDIDATE_STRUCTURES"
    if _size(document) <= limit:
        return document
    compact = ("spot", "regime_at_spot", "flip", "walls_ex0dte", "between_walls", "richness", "trend_30m_pct")
    for entry in document.get("names", ()):
        if not any(candidate.get("status") == CANDIDATE for candidate in entry.get("candidates", ())):
            context = entry.get("context") or {}
            entry["context"] = {key: context.get(key) for key in compact}
            entry["context"]["term"] = (context.get("term") or {}).get("state")
    document["trimmed"] = "NON_CANDIDATE_STRUCTURES_AND_CONTEXTS"
    if _size(document) <= limit:
        return document
    kept, dropped = [], []
    for entry in document.get("names", ()):
        if any(candidate.get("status") == CANDIDATE for candidate in entry.get("candidates", ())):
            kept.append(entry)
        else:
            dropped.append(entry.get("underlyer"))
    document["names"], document["names_dropped"] = kept, dropped
    return document


def start_ilevel(mode: IlevelMode | str | None = None, *, levels=None, vcrush=None, **kwargs) -> IlevelRecorder | None:
    """The scheduler's start: None for OFF (nothing attached, nothing logged). RECORD: the recorder attached to the
    levels recorder (and V-CRUSH when on), after its start line; None with an inactive start line when levels is OFF."""
    mode = ilevel_mode() if mode is None else parse_ilevel_mode(mode)
    if mode is IlevelMode.OFF:
        return None
    recorder = IlevelRecorder(mode, **kwargs)
    if levels is None:
        recorder.start(active=False)
        return None
    levels.attach_observer(recorder.observe_levels)
    if vcrush is not None:
        vcrush.attach_observer(recorder.observe_vcrush)
    recorder.start(active=True)
    return recorder


__all__ = [
    "BF1", "CANDIDATE", "CR2", "CR3", "ILEVEL_RECORD_EVENT", "ILEVEL_RECORD_FAILED_EVENT", "ILEVEL_SETTING",
    "ILEVEL_SETTING_EVENT", "IlevelMode", "IlevelPolicy", "IlevelRecorder", "LEGS_SQL", "MODEL", "POLICY_REASONS",
    "REJECTED", "UNAVAILABLE", "atm_iv", "bounded", "butterfly", "chain_term", "choose_butterfly_expiry",
    "choose_credit_expiry", "condor", "credit_vertical", "evaluate_name", "ex0dte_walls", "ilevel_mode",
    "listed_expiries", "parse_ilevel_mode", "policy", "start_ilevel", "term_state",
]
