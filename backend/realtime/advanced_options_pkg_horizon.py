"""G106 FU4 (Nov 19 2026): every option package the Options window builds or records, evaluated at the setup's horizon,
RECORD only.

Why (G106_DETECTOR_QUALITY_REVIEW_20261118 section 5): the debit-vertical builder is first-fit, priced at cutoff
midpoints, exits at the session close and never asks whether the expiry payoff is reachable over the intended hold (the
100 / 104 call spread for a 60-minute target with 7 days left is worth far less than its $4 width at the target). This
module records, for each package, what entering at the quotes would cost and what the package would be worth at the
setup's target, invalidation and time exit, so the expression can be judged on net outcomes, not on expiry maximums.

`REALTIME_V3_PKG_HORIZON` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no note, no line, no state (today, byte for byte) |
| RECORD | the native input load keeps the window's in-memory inputs it already has (O1 event quotes, cutoff marks, spots,
           valuation inputs, the OS v2 5-minute bars); the O1 / O3 / OS1 / OS2 executors note their invocations and
           evaluations (references, no work in the lane); after the window has run (`build_and_run_p8_serial_window`),
           one `PKG_HORIZON_RECORD {json}` line per window (sorted keys, < 15 kB, trimmed deterministically) |
Anything else (any case accepted for the two) and the window service refuses to start (`prepare_pkg_horizon`). No new
database read: everything is in memory. Recording never fails, delays or changes the window: no decision, identity,
hash, package or write depends on it; any error becomes one `PKG_HORIZON_RECORD_FAILED {json}` line.

Packages covered (role): the O1 lane's packages (PACKAGE: today's single contract or, REALTIME_V3_O1_DEBIT_VERTICAL=ON,
the debit vertical) and the debit verticals the O1 rule built but did not use (O1DV_RECORD); F0DTE alerts riding the O1
lane (PACKAGE, lane F0DTE); OS1 / OS2 packages (v1 pairing with the O1 event's package, or the v2 ON package) and the D7
OS debit verticals (OSDV_RECORD); O3 credit verticals. Packages with the same lane, role and legs in one window are one
item (the counts say how many events and with which evaluation status).

Policy `pkg-horizon-v1` (`options/policies/pkg_horizon_v1.json`, its sha256 on every line) documents every seed:
horizon 60 min (F0DTE: its own time exit); setup levels (O1: OA2 target, O1 episode invalidation 150 bp; OS: the
signal's target and stop; O3: structural invalidation + seeded target; F0DTE: seeded); seeded move = ATR5M (the
window's 5-minute bars, scaled by sqrt(h / 5)) else IMPLIED_MOVE (spot x anchor IV x sqrt(h)); IV shifts +/- 2 vol
points; leg age 5 s and cross-leg skew 1 s flags.

Line (per item, prices per share, P/L arrays [IV -2, IV, IV +2]):
  {"lane": "O1", "role": "PACKAGE", "kind": "DEBIT_VERTICAL", "u": "NVDA", "dir": 1, "ev": "<first event id>",
   "n": {"SELECTED": 1}, "mult": 100, "spot": 180.12,
   "legs": [{"t": "NVDA261130C00185000", "side": "B", "bid": 2.4, "ask": 2.45, "age_ms": 312, "iv": 0.4821, "q": "M"},
            ...],
   "skew_ms": 120, "cons": -1.55, "mid": -1.5, "cost": 0.05, "cost_usd": 5.0, "pkg": -1.5,
   "lv": {"t": 182.3, "s": 177.42, "tb": "OA2_1SD_TO_EXIT", "sb": "O1EP_150BP", "move": null, "mb": null},
   "h": {"at": "...", "min": 60.0, "b": "SEED_60M"},
   "pl": {"T": [..], "S": [..], "X": [..], "E": -0.21},
   "rr": {"h": 0.84, "x": 2.1, "xmax": 1.58}, "flags": ["LEG_AGE"], "reason": null}
"""
from __future__ import annotations

import json
import math
import os
import sys
import threading
import time
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time as clock_time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

UTC = timezone.utc
EXCHANGE_TIME_ZONE = ZoneInfo("America/New_York")

PKG_HORIZON_SETTING = "REALTIME_V3_PKG_HORIZON"
PKG_HORIZON_RECORD_EVENT = "PKG_HORIZON_RECORD"
PKG_HORIZON_RECORD_FAILED_EVENT = "PKG_HORIZON_RECORD_FAILED"
RECORD_CONTRACT = "pkg-horizon-record-v1"
PKG_HORIZON_POLICY_PATH = Path(__file__).parents[1] / "options" / "policies" / "pkg_horizon_v1.json"
# Docker splits a log line over 16 KiB: the item list is trimmed, the counts stay whole.
LINE_BYTE_LIMIT = 15000
_YEAR_SECONDS = 365.0 * 86400.0
# Notes / inputs waiting for their window's record; a window that never reaches it (an exception) leaves them to the
# next record, which drops them (counted), so both are capped.
_MAXIMUM_NOTES = 64
_MAXIMUM_INPUT_WINDOWS = 4

LANE_ORDER = ("F0DTE", "O1", "OS1", "OS2", "O3")
STATUS_ORDER = ("SELECTED", "OBSERVATION", "NOT_SELECTED", "UNEVALUATED")
ROLE_ORDER = ("PACKAGE", "O1DV_RECORD", "OSDV_RECORD")


class PkgHorizonMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def pkg_horizon_mode(environ: Mapping[str, str] | None = None) -> PkgHorizonMode:
    """`REALTIME_V3_PKG_HORIZON`; unset or blank is OFF. Anything but OFF or RECORD raises (never silently OFF)."""
    raw = (os.environ if environ is None else environ).get(PKG_HORIZON_SETTING)
    value = (raw or "").strip().upper() or PkgHorizonMode.OFF.value
    try:
        return PkgHorizonMode(value)
    except ValueError:
        raise ValueError(f"{PKG_HORIZON_SETTING} must be OFF or RECORD, not {raw!r}") from None


def _recording() -> bool:
    """True only under RECORD. The service refuses to start on an invalid value, so a window never raises here."""
    try:
        return pkg_horizon_mode() is PkgHorizonMode.RECORD
    except ValueError:
        return False


# ---- policy -----------------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class PkgHorizonPolicy:
    version: str
    horizon_minutes: int
    atr5m_minimum_true_ranges: int
    atr5m_maximum_bars: int
    target_move_multiple: float
    stop_move_multiple: float
    iv_shift: float  # volatility units (2 vol points = 0.02)
    minimum_iv: float
    maximum_leg_age_seconds: float
    maximum_cross_leg_skew_seconds: float
    fallback_rate: float
    fallback_dividend: float
    policy_sha256: str

    @classmethod
    def from_document(cls, document: Mapping[str, object]) -> "PkgHorizonPolicy":
        from .contracts import canonical_sha256

        seeds = document["seeds"]
        policy = cls(
            version=str(document["version"]),
            horizon_minutes=int(seeds["horizon_minutes"]),
            atr5m_minimum_true_ranges=int(seeds["atr5m_minimum_true_ranges"]),
            atr5m_maximum_bars=int(seeds["atr5m_maximum_bars"]),
            target_move_multiple=float(Decimal(str(seeds["target_move_multiple"]))),
            stop_move_multiple=float(Decimal(str(seeds["stop_move_multiple"]))),
            iv_shift=float(Decimal(str(seeds["iv_shift_vol_points"]))) / 100.0,
            minimum_iv=float(Decimal(str(seeds["minimum_iv"]))),
            maximum_leg_age_seconds=float(seeds["maximum_leg_age_seconds"]),
            maximum_cross_leg_skew_seconds=float(seeds["maximum_cross_leg_skew_seconds"]),
            fallback_rate=float(Decimal(str(seeds["fallback_risk_free_rate"]))),
            fallback_dividend=float(Decimal(str(seeds["fallback_dividend_yield"]))),
            policy_sha256=canonical_sha256(dict(document)),
        )
        if (
            not policy.version.strip() or policy.horizon_minutes <= 0 or policy.atr5m_minimum_true_ranges < 1
            or policy.atr5m_maximum_bars <= policy.atr5m_minimum_true_ranges or policy.target_move_multiple <= 0
            or policy.stop_move_multiple <= 0 or policy.iv_shift < 0 or policy.minimum_iv <= 0
            or policy.maximum_leg_age_seconds < 0 or policy.maximum_cross_leg_skew_seconds < 0
            or document.get("execution_permission") is not False
        ):
            raise ValueError("package horizon policy is invalid")
        return policy


@lru_cache(maxsize=1)
def pkg_horizon_policy() -> PkgHorizonPolicy:
    """The policy file, read once per process (the window service reads it at start under RECORD)."""
    return PkgHorizonPolicy.from_document(json.loads(PKG_HORIZON_POLICY_PATH.read_text(encoding="utf-8")))


def prepare_pkg_horizon(environ: Mapping[str, str] | None = None) -> PkgHorizonMode:
    """The window service's start check: the switch (raises when invalid); under RECORD the policy file is read and
    hashed here (a broken file stops the service at start, not a window) and the valuation modules load."""
    mode = pkg_horizon_mode(environ)
    if mode is PkgHorizonMode.RECORD:
        pkg_horizon_policy()
        from options.analytics import greeks  # noqa: F401
    return mode


# ---- the model (pure) -------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class HorizonLeg:
    """One leg with its valuation quote. side: +1 BUY, -1 SELL. Prices per share."""

    ticker: str
    side: int
    ratio: int
    call: bool
    strike: Decimal
    expiration: date
    multiplier: int
    bid: Decimal | None
    ask: Decimal | None
    mid: Decimal | None
    quote_time: datetime | None
    quote_source: str  # M = cutoff mark, E = event quote, S = O3 snapshot, F = F0DTE payload, P = package mark only
    package_mark: Decimal | None = None
    rate: float | None = None
    dividend: float | None = None

    @property
    def sided(self) -> bool:
        return (
            self.bid is not None and self.ask is not None and self.bid.is_finite() and self.ask.is_finite()
            and self.bid > 0 and self.ask >= self.bid
        )

    @property
    def value_mid(self) -> Decimal | None:
        if self.sided:
            return (self.bid + self.ask) / 2
        if self.mid is not None and self.mid.is_finite() and self.mid > 0:
            return self.mid
        return None


@dataclass(frozen=True, slots=True)
class SetupLevels:
    """The setup's own levels when its detector defines them; None = the seed. `oa2_target_sigma` (O1) = target from the
    expected move to the exit deadline at the anchor leg's IV; `stop_bp` (O1) = stop as a move against the direction."""

    target: Decimal | None = None
    stop: Decimal | None = None
    target_basis: str | None = None
    stop_basis: str | None = None
    horizon_at: datetime | None = None
    horizon_basis: str | None = None
    oa2_target_sigma: float | None = None
    stop_bp: int | None = None


@dataclass(frozen=True, slots=True)
class HorizonPackage:
    lane: str
    role: str
    underlyer: str
    direction: int
    legs: tuple[HorizonLeg, ...]
    spot: Decimal | None
    cutoff: datetime
    exit_deadline: datetime | None
    event_id: str
    setup: SetupLevels = SetupLevels()
    statuses: Mapping[str, int] = field(default_factory=dict)
    flags: tuple[str, ...] = ()

    @property
    def multiplier(self) -> int:
        return int(self.legs[0].multiplier) if self.legs else 100

    @property
    def kind(self) -> str:
        legs = self.legs
        if len(legs) == 1:
            return "SINGLE"
        if (
            len(legs) == 2 and {leg.side for leg in legs} == {1, -1} and legs[0].call == legs[1].call
            and legs[0].expiration == legs[1].expiration and legs[0].ratio == legs[1].ratio
        ):
            bought = next(leg for leg in legs if leg.side == 1)
            sold = next(leg for leg in legs if leg.side == -1)
            # A debit vertical buys the strike nearer the money (call: lower strike; put: higher).
            debit = bought.strike < sold.strike if bought.call else bought.strike > sold.strike
            return "DEBIT_VERTICAL" if debit else "CREDIT_VERTICAL"
        return f"LEGS_{len(legs)}"


def entry_prices(legs: Sequence[HorizonLeg]) -> tuple[Decimal | None, Decimal | None]:
    """(conservative, midpoint) entry per share, package convention SELL +, BUY - (a debit is negative).
    Conservative = sold bids - bought asks; None when a leg has no two-sided quote. Midpoint None when a leg has none."""
    conservative = Decimal(0)
    midpoint = Decimal(0)
    for leg in legs:
        mid = leg.value_mid
        if mid is None:
            midpoint = None
        elif midpoint is not None:
            midpoint += -leg.side * leg.ratio * mid
        if not leg.sided:
            conservative = None
        elif conservative is not None:
            conservative += leg.ratio * (leg.bid if leg.side == -1 else -leg.ask)
    return conservative, midpoint


# G102 R80 (Nov 22): the rule moved unchanged to `option_expiry_close` so every same-day expiry reader shares it (the
# expiry session's calendar close, early closes included, else 16:00 New York).
from .option_expiry_close import expiry_close  # noqa: E402


def years_to_expiry(expiration: date, at: datetime) -> float:
    """Calendar seconds from `at` to the expiry close / (365 x 86400); <= 0 once expired."""
    return (expiry_close(expiration) - at).total_seconds() / _YEAR_SECONDS


def intrinsic(call: bool, spot: float, strike: float) -> float:
    return max(spot - strike, 0.0) if call else max(strike - spot, 0.0)


def bs_value(call: bool, spot: float, strike: float, years: float, rate: float, dividend: float, iv: float) -> float:
    """Black-Scholes-Merton value per share (the platform's `price_and_greeks`); intrinsic once expired."""
    if years <= 0:
        return intrinsic(call, spot, strike)
    from options.analytics.greeks import price_and_greeks
    from options.domain import ContractType

    return price_and_greeks(ContractType.CALL if call else ContractType.PUT, spot=spot, strike=strike,
                            maturity=years, rate=rate, dividend=dividend, volatility=iv)[0]


def horizon_dividend(dividend: float, expiration: date, years: float, derived_on: date | None) -> float:
    """r205: the dividend yield to apply over `years` (calendar seconds to the expiry close). The reference state's
    equivalent yield is derived over whole days from its session date to the expiry / 365 (the valuation convention);
    applied unchanged over this model's longer T it overstated the dividend near expiry (one day left at the open:
    30.5 h against 24 h, +27 %). Rescaled so q*T (the dividends' log discount) is as derived. `derived_on` None
    (a policy fallback yield) applies the value unchanged."""
    if derived_on is None:
        return dividend
    from options.model_inputs import rescale_equivalent_dividend_yield

    return rescale_equivalent_dividend_yield(
        dividend, derived_years=(expiration - derived_on).days / 365.0, applied_years=years)


def solve_ivs(legs: Sequence[HorizonLeg], *, spot: Decimal, at: datetime, rates: Sequence[tuple[float, float]],
              derived_on: Sequence[date | None] | None = None) -> list[tuple[float | None, str | None]]:
    """Each leg's IV from its valuation midpoint at `at` (same time convention as the repricing), or the reason.
    `derived_on`: per leg, the session date its dividend yield was derived on (see `horizon_dividend`)."""
    from options.analytics.greeks import OptionValuationInput, solve_local_greeks
    from options.domain import ContractType

    results: list[tuple[float | None, str | None]] = [(None, None)] * len(legs)
    inputs, positions = [], []
    derived = list(derived_on) if derived_on is not None else [None] * len(legs)
    for index, (leg, (rate, dividend)) in enumerate(zip(legs, rates)):
        mid = leg.value_mid
        years = years_to_expiry(leg.expiration, at)
        if mid is None:
            results[index] = (None, "NO_MID")
            continue
        if years <= 0:
            results[index] = (None, "EXPIRED")
            continue
        inputs.append(OptionValuationInput(
            contract_type=ContractType.CALL if leg.call else ContractType.PUT, spot=Decimal(spot),
            strike=Decimal(leg.strike), model_mark=Decimal(mid), time_to_expiration_years=float(years),
            risk_free_rate=float(rate),
            dividend_yield=float(horizon_dividend(float(dividend), leg.expiration, float(years), derived[index])),
        ))
        positions.append(index)
    if inputs:
        for index, solved in zip(positions, solve_local_greeks(tuple(inputs))):
            if solved.converged and solved.local_iv is not None and math.isfinite(solved.local_iv):
                results[index] = (float(solved.local_iv), None)
            else:
                reason = solved.failure_reason.value if solved.failure_reason is not None else "NOT_CONVERGED"
                results[index] = (None, reason)
    return results


def atr_from_bars(bars: Sequence[tuple[Decimal, Decimal, Decimal]], *, maximum_bars: int,
                  minimum_true_ranges: int) -> tuple[float | None, int]:
    """Mean true range of the last `maximum_bars` (high, low, close) bars (time order), or None with fewer than
    `minimum_true_ranges` true ranges. The first bar of the slice only gives the previous close."""
    rows = [tuple(float(value) for value in row) for row in bars][-maximum_bars:]
    ranges = [
        max(high - low, abs(high - previous[2]), abs(low - previous[2]))
        for previous, (high, low, close) in zip(rows, rows[1:])
    ]
    if len(ranges) < minimum_true_ranges:
        return None, len(ranges)
    return sum(ranges) / len(ranges), len(ranges)


def _expiry_pl(legs: Sequence[HorizonLeg], level: float, entry: float) -> float:
    return sum(leg.side * leg.ratio * intrinsic(leg.call, level, float(leg.strike)) for leg in legs) + entry


def expiry_extremes(legs: Sequence[HorizonLeg], entry: float) -> tuple[float | None, float | None]:
    """(maximum profit, maximum loss as a positive number) of the expiry P/L over all spots; None when unbounded."""
    strikes = sorted({float(leg.strike) for leg in legs})
    points = [0.0, *strikes, strikes[-1] * 2.0 + 1.0]
    values = [_expiry_pl(legs, point, entry) for point in points]
    slope = sum(leg.side * leg.ratio for leg in legs if leg.call)  # above the highest strike
    maximum = None if slope > 0 else max(values)
    minimum = None if slope < 0 else min(values)
    return maximum, (None if minimum is None else -minimum)


def _r(value: float | None, places: int = 4) -> float | None:
    if value is None or not math.isfinite(value):
        return None
    return round(float(value), places)


def _ratio(reward: float | None, loss: float | None) -> float | None:
    """reward / -loss when the loss scenario loses, else None."""
    if reward is None or loss is None or loss >= 0:
        return None
    return round(reward / -loss, 3)


def evaluate_package(package: HorizonPackage, policy: PkgHorizonPolicy, *,
                     atr5m: float | None = None) -> dict:
    """The record item of one package (pure; raises only on programming errors, the caller guards)."""
    flags = list(package.flags)
    legs = package.legs
    conservative, midpoint = entry_prices(legs)
    multiplier = package.multiplier
    item: dict[str, object] = {
        "lane": package.lane, "role": package.role, "kind": package.kind, "u": package.underlyer,
        "dir": package.direction, "ev": package.event_id, "n": dict(sorted(package.statuses.items())),
        "mult": multiplier, "spot": None if package.spot is None else _r(float(package.spot)),
    }
    times = [leg.quote_time for leg in legs if leg.quote_time is not None]
    item["legs"] = [
        {
            "t": leg.ticker.removeprefix("O:"), "side": "B" if leg.side == 1 else "S",
            "bid": None if leg.bid is None else _r(float(leg.bid)), "ask": None if leg.ask is None else _r(float(leg.ask)),
            "age_ms": None if leg.quote_time is None else int((package.cutoff - leg.quote_time).total_seconds() * 1000),
            "q": leg.quote_source, "iv": None,
            **({"r": leg.ratio} if leg.ratio != 1 else {}),
        }
        for leg in legs
    ]
    item["skew_ms"] = int((max(times) - min(times)).total_seconds() * 1000) if len(times) == len(legs) and times else None
    if any(leg.quote_time is None or (package.cutoff - leg.quote_time).total_seconds() > policy.maximum_leg_age_seconds
           for leg in legs):
        flags.append("LEG_AGE")
    if item["skew_ms"] is not None and item["skew_ms"] > policy.maximum_cross_leg_skew_seconds * 1000:
        flags.append("LEG_SKEW")
    if any(leg.quote_time is not None and leg.quote_time > package.cutoff for leg in legs):
        flags.append("QUOTE_AFTER_CUTOFF")
    if conservative is None:
        flags.append("NO_QUOTE_SIDES")
    item["cons"] = None if conservative is None else _r(float(conservative))
    item["mid"] = None if midpoint is None else _r(float(midpoint))
    cost = None if conservative is None or midpoint is None else float(midpoint - conservative)
    item["cost"] = _r(cost)
    item["cost_usd"] = None if cost is None else _r(cost * multiplier, 2)
    package_marks = [leg.package_mark for leg in legs]
    item["pkg"] = (
        None if any(value is None for value in package_marks)
        else _r(float(sum(-leg.side * leg.ratio * leg.package_mark for leg in legs)))
    )
    item.update({"lv": None, "h": None, "pl": None, "rr": None, "reason": None})

    def done(reason: str | None = None) -> dict:
        item["reason"] = reason
        item["flags"] = sorted(set(flags))
        return item

    entry = conservative if conservative is not None else midpoint
    if entry is None:
        return done("NO_ENTRY_PRICE")
    entry_f = float(entry)
    if package.spot is None or not package.spot.is_finite() or package.spot <= 0:
        return done("SPOT_UNAVAILABLE")
    spot = float(package.spot)
    cutoff = package.cutoff
    # Horizon: the setup's own time exit, else the seed, capped at the package's exit and the earliest expiry close.
    earliest_close = min(expiry_close(leg.expiration) for leg in legs)
    if package.setup.horizon_at is not None:
        horizon_at, horizon_basis = package.setup.horizon_at, package.setup.horizon_basis or "SETUP_TIME_EXIT"
    else:
        horizon_at, horizon_basis = cutoff + timedelta(minutes=policy.horizon_minutes), f"SEED_{policy.horizon_minutes}M"
    caps = [(horizon_at, horizon_basis)]
    if package.exit_deadline is not None:
        caps.append((package.exit_deadline, "CAP_EXIT_DEADLINE"))
    caps.append((earliest_close, "CAP_EXPIRY_CLOSE"))
    horizon_at, horizon_basis = min(caps, key=lambda row: row[0])
    if horizon_at <= cutoff:
        return done("HORIZON_NOT_AFTER_CUTOFF")
    horizon_minutes = (horizon_at - cutoff).total_seconds() / 60.0
    item["h"] = {"at": horizon_at.isoformat(), "min": _r(horizon_minutes, 1), "b": horizon_basis}
    rates = []
    # r205: a reference dividend yield was derived over whole days from the session date (see `horizon_dividend`).
    session_date = cutoff.astimezone(EXCHANGE_TIME_ZONE).date()
    derived_on: list[date | None] = []
    for leg in legs:
        if leg.rate is None or leg.dividend is None:
            rates.append((policy.fallback_rate, policy.fallback_dividend))
            derived_on.append(None)
            flags.append("RATE_FALLBACK")
        else:
            rates.append((float(leg.rate), float(leg.dividend)))
            derived_on.append(session_date)
    solved = solve_ivs(legs, spot=package.spot, at=cutoff, rates=rates, derived_on=derived_on)
    ivs: list[float | None] = []
    for index, (leg, (iv, _reason)) in enumerate(zip(legs, solved)):
        if iv is None:
            partner = next((value for other, (value, _) in zip(legs, solved)
                            if value is not None and other.expiration == leg.expiration), None)
            if partner is not None:
                flags.append("IV_PARTNER")
                iv = partner
        ivs.append(iv)
        item["legs"][index]["iv"] = _r(iv)
    if any(iv is None for iv in ivs):
        reasons = sorted({reason for (value, reason) in solved if value is None and reason})
        return done("IV_UNAVAILABLE:" + ",".join(reasons))
    anchor_iv = ivs[0]
    horizon_years = (horizon_at - cutoff).total_seconds() / _YEAR_SECONDS
    # The seeded move: the window's 5-minute ATR scaled to the horizon, else the implied move.
    if atr5m is not None and atr5m > 0:
        move, move_basis = atr5m * math.sqrt(horizon_minutes / 5.0), "ATR5M"
    else:
        move, move_basis = spot * anchor_iv * math.sqrt(horizon_years), "IMPLIED_MOVE"
    setup = package.setup
    direction = package.direction
    used_move = False
    if setup.target is not None:
        target, target_basis = float(setup.target), setup.target_basis or "SETUP"
    elif setup.oa2_target_sigma is not None and package.exit_deadline is not None and package.exit_deadline > cutoff:
        exit_years = (package.exit_deadline - cutoff).total_seconds() / _YEAR_SECONDS
        target = spot * (1.0 + direction * setup.oa2_target_sigma * anchor_iv * math.sqrt(exit_years))
        target_basis = setup.target_basis or "OA2_1SD_TO_EXIT"
    else:
        target, target_basis, used_move = spot + direction * policy.target_move_multiple * move, "SEED_MOVE", True
    if setup.stop is not None:
        stop, stop_basis = float(setup.stop), setup.stop_basis or "SETUP"
    elif setup.stop_bp is not None:
        stop, stop_basis = spot * (1.0 - direction * setup.stop_bp / 10000.0), setup.stop_basis or f"BP_{setup.stop_bp}"
    else:
        stop, stop_basis, used_move = spot - direction * policy.stop_move_multiple * move, "SEED_MOVE", True
    item["lv"] = {"t": _r(target, 4), "s": _r(stop, 4), "tb": target_basis, "sb": stop_basis,
                  "move": _r(move, 4) if used_move else None, "mb": move_basis if used_move else None}
    if direction and (target - spot) * direction <= 0:
        flags.append("TARGET_NOT_AHEAD")
    if direction and (spot - stop) * direction <= 0:
        flags.append("STOP_ALREADY_THROUGH")
    if target <= 0 or stop <= 0:
        return done("LEVEL_NOT_POSITIVE")

    def position_value(level: float, at: datetime, shift: float) -> float:
        total = 0.0
        for leg, iv, (rate, dividend), derived in zip(legs, ivs, rates, derived_on):
            years = years_to_expiry(leg.expiration, at)
            total += leg.side * leg.ratio * bs_value(
                leg.call, level, float(leg.strike), years, rate,
                horizon_dividend(dividend, leg.expiration, years, derived), max(iv + shift, policy.minimum_iv))
        return total

    shifts = (-policy.iv_shift, 0.0, policy.iv_shift)
    pl = {
        name: [_r(position_value(level, horizon_at, shift) + entry_f) for shift in shifts]
        for name, level in (("T", target), ("S", stop), ("X", spot))
    }
    if package.exit_deadline is not None and package.exit_deadline > horizon_at:
        pl["E"] = _r(position_value(spot, package.exit_deadline, 0.0) + entry_f)
    else:
        pl["E"] = None
    item["pl"] = pl
    reward_x = _expiry_pl(legs, target, entry_f)
    loss_x = _expiry_pl(legs, stop, entry_f)
    maximum, maximum_loss = expiry_extremes(legs, entry_f)
    item["rr"] = {
        "h": _ratio(pl["T"][1], pl["S"][1]),
        "x": _ratio(reward_x, loss_x),
        "xmax": None if maximum is None or not maximum_loss or maximum_loss <= 0 else round(maximum / maximum_loss, 3),
    }
    return done()


# ---- the window's in-memory inputs (from the native input load) -------------------------------------------------------

@dataclass
class WindowInputs:
    cutoff: datetime
    event_quotes: dict[str, tuple[Decimal | None, Decimal | None, datetime | None]] = field(default_factory=dict)
    marks: dict[int, tuple[Decimal, Decimal, Decimal, datetime]] = field(default_factory=dict)
    spots: dict[str, Decimal] = field(default_factory=dict)
    valuation: dict[tuple[str, date], tuple[float, float]] = field(default_factory=dict)
    bars: dict[str, list[tuple[Decimal, Decimal, Decimal]]] = field(default_factory=dict)
    reasons: list[str] = field(default_factory=list)


_LOCK = threading.Lock()
_INPUTS: dict[str, WindowInputs] = {}
_NOTES: list[tuple] = []


def _window_inputs(cutoff: datetime) -> WindowInputs:
    key = cutoff.isoformat()
    inputs = _INPUTS.get(key)
    if inputs is None:
        inputs = _INPUTS[key] = WindowInputs(cutoff)
        for stale in sorted(_INPUTS)[:-_MAXIMUM_INPUT_WINDOWS]:
            del _INPUTS[stale]
    return inputs


def _decimal(value) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _merge_marks(inputs: WindowInputs, vertical_inputs) -> None:
    for instrument_id, mark in (getattr(vertical_inputs, "marks", None) or {}).items():
        inputs.marks[int(instrument_id)] = (mark.bid, mark.ask, mark.mark, mark.market_time)


def note_pkg_horizon_inputs(plan, rows: Iterable[Mapping[str, object]] = (), vertical_inputs=None) -> None:
    """The O1 load's hook (REALTIME_V3_PKG_HORIZON=RECORD; OFF: returns at once). Keeps what the window already holds in
    memory: each O1 event's recorded NBBO, the cutoff marks the debit-vertical inputs read, the spots of the rolling
    state and the reference state's rate / dividend inputs. No read; never raises."""
    if not _recording():
        return
    try:
        from .advanced_options_o1_debit_vertical import spots_from_rolling_state

        quotes = {
            str(row["event_id"]): (_decimal(row.get("quote_bid")), _decimal(row.get("quote_ask")),
                                   row.get("quote_time") or row.get("event_time"))
            for row in rows
        }
        spots = spots_from_rolling_state(plan.rolling_state)
        valuation = {
            (str(value.ticker).strip().upper(), value.expiration_date): (
                float(value.risk_free_rate), float(value.dividend_yield))
            for value in getattr(plan.reference_state, "valuation_inputs", ()) or ()
        }
        with _LOCK:
            inputs = _window_inputs(plan.cutoff)
            inputs.event_quotes.update(quotes)
            _merge_marks(inputs, vertical_inputs)
            inputs.spots.update(spots)
            inputs.valuation.update(valuation)
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        try:
            with _LOCK:
                _window_inputs(plan.cutoff).reasons.append(f"INPUTS:{type(error).__name__}"[:80])
        except Exception:  # noqa: BLE001
            pass


def note_pkg_horizon_bars(cutoff: datetime, intraday: Mapping[str, Sequence] | None, vertical_inputs=None) -> None:
    """The OS v2 read's hook (RECORD; OFF: returns at once): the session's 5-minute bars it read (ticker -> [(bar,
    created_at)]) for the ATR5M seed, and its cutoff marks. No read; never raises."""
    if not _recording():
        return
    try:
        bars = {}
        for ticker, rows in (intraday or {}).items():
            ordered = sorted((row[0] if isinstance(row, tuple) else row for row in rows), key=lambda bar: bar.bar_end)
            bars[str(ticker).strip().upper()] = [(bar.high_price, bar.low_price, bar.close_price) for bar in ordered]
        with _LOCK:
            inputs = _window_inputs(cutoff)
            inputs.bars.update(bars)
            _merge_marks(inputs, vertical_inputs)
    except Exception as error:  # noqa: BLE001
        try:
            with _LOCK:
                _window_inputs(cutoff).reasons.append(f"BARS:{type(error).__name__}"[:80])
        except Exception:  # noqa: BLE001
            pass


def note_pkg_horizon(lane: str, cutoff: datetime, invocations: Sequence[object], evaluations: Sequence[object] = (),
                     extra=None) -> None:
    """An executor's hook (RECORD; OFF: returns at once): references to the lane's invocations and evaluations (and the
    D7 OS vertical lane), evaluated after the window has run. No work in the lane; never raises."""
    if not _recording():
        return
    try:
        with _LOCK:
            _NOTES.append((str(lane), cutoff, tuple(invocations), tuple(evaluations), extra))
            if len(_NOTES) > _MAXIMUM_NOTES:
                del _NOTES[: len(_NOTES) - _MAXIMUM_NOTES]
    except Exception:  # noqa: BLE001
        pass


def _drain(cutoff: datetime) -> tuple[dict[str, tuple], int, WindowInputs]:
    """This window's notes (the last per lane), how many notes of other windows were dropped, and its inputs."""
    with _LOCK:
        notes = list(_NOTES)
        _NOTES.clear()
        inputs = _INPUTS.pop(cutoff.isoformat(), None) or WindowInputs(cutoff)
        for key in [key for key in _INPUTS if key < cutoff.isoformat()]:
            del _INPUTS[key]
    current = {}
    stale = 0
    for note in notes:
        if note[1] == cutoff:
            current[note[0]] = note
        else:
            stale += 1
    return current, stale, inputs


# ---- adapters: the lanes' objects -> HorizonPackage -------------------------------------------------------------------

def _side(value) -> int:
    return 1 if str(getattr(value, "value", value)).upper() == "BUY" else -1


def _call(value) -> bool:
    return str(getattr(value, "value", value)).upper() in ("CALL", "C")


def _leg_from_package_leg(leg, inputs: WindowInputs, *, underlyer: str, quote=None) -> HorizonLeg:
    """`quote` = (bid, ask, time, source) of the package's own quote; the window's cutoff mark wins when it has one."""
    mark = inputs.marks.get(int(leg.instrument_id))
    if mark is not None:
        bid, ask, mid, at = mark
        source = "M"
    elif quote is not None:
        bid, ask, at, source = quote
        mid = None
    else:
        bid = ask = None
        mid, at, source = leg.entry_mark, leg.entry_market_time, "P"
    rate = inputs.valuation.get((underlyer, leg.expiration_date))
    return HorizonLeg(
        ticker=str(leg.contract_ticker), side=_side(leg.side), ratio=int(leg.ratio), call=_call(leg.contract_type),
        strike=Decimal(leg.strike), expiration=leg.expiration_date, multiplier=int(leg.multiplier), bid=bid, ask=ask,
        mid=mid, quote_time=at, quote_source=source, package_mark=leg.entry_mark,
        rate=None if rate is None else rate[0], dividend=None if rate is None else rate[1],
    )


def _leg_from_contract(contract, mark, side: int, inputs: WindowInputs) -> HorizonLeg:
    """A debit-vertical leg (WatchedContract + its cutoff LegMark)."""
    rate = inputs.valuation.get((str(contract.underlying).strip().upper(), contract.expiration))
    return HorizonLeg(
        ticker=str(contract.contract_ticker), side=side, ratio=1, call=contract.call_put == "C",
        strike=Decimal(contract.strike), expiration=contract.expiration, multiplier=int(contract.multiplier),
        bid=mark.bid, ask=mark.ask, mid=mark.mark, quote_time=mark.market_time, quote_source="M",
        package_mark=mark.mark, rate=None if rate is None else rate[0], dividend=None if rate is None else rate[1],
    )


def _package_legs(package, inputs: WindowInputs, underlyer: str) -> tuple[HorizonLeg, ...]:
    event_quote = None
    if len(package.legs) == 1 and package.event_id is not None:
        bid, ask, at = inputs.event_quotes.get(str(package.event_id), (None, None, None))
        if bid is not None and ask is not None:
            event_quote = (bid, ask, at, "E")
    return tuple(_leg_from_package_leg(leg, inputs, underlyer=underlyer, quote=event_quote) for leg in package.legs)


def _o1_setup(policy_bp: int, target_sigma: float) -> SetupLevels:
    return SetupLevels(oa2_target_sigma=target_sigma, target_basis="OA2_1SD_TO_EXIT", stop_bp=policy_bp,
                       stop_basis=f"O1EP_{policy_bp}BP")


def _o1_levels() -> tuple[int, float]:
    """(the O1 episode invalidation in bp, the OA2 target sigma) of this process."""
    from .advanced_options_o1_episodes import o1_episode_policy
    from .option_alert_valuation import MODEL_EXIT_POLICY

    return int(o1_episode_policy().invalidation_adverse_move_bp), float(MODEL_EXIT_POLICY["target_sigma"])


def _status_map(evaluations) -> dict[str, str]:
    return {str(row.event_id): str(row.selection_status) for row in evaluations}


def packages_from_notes(notes: Mapping[str, tuple], inputs: WindowInputs) -> tuple[list[HorizonPackage], Counter]:
    """Every package of the window's notes as HorizonPackages (one per package and event; grouped later). A note that
    cannot be read is counted in the returned failures, the rest go on."""
    packages: list[HorizonPackage] = []
    failures: Counter = Counter()
    o1_bp, o1_sigma = None, None

    def spot_of(underlyer, fallback=None):
        value = inputs.spots.get(underlyer)
        return value if value is not None else fallback

    for lane in sorted(notes, key=lambda name: LANE_ORDER.index(name) if name in LANE_ORDER else 99):
        _, cutoff, invocations, evaluations, extra = notes[lane]
        statuses = _status_map(evaluations)
        for invocation in invocations:
            try:
                event_id = str(invocation.event_id)
                status = statuses.get(event_id, "UNEVALUATED")
                if lane == "O1":
                    if o1_bp is None:
                        o1_bp, o1_sigma = _o1_levels()
                    underlyer = str(invocation.source.underlyer).strip().upper()
                    direction = 1 if _call(invocation.source.contract_type) else -1
                    setup = _o1_setup(o1_bp, o1_sigma)
                    if invocation.package is not None:
                        packages.append(HorizonPackage(
                            lane="O1", role="PACKAGE", underlyer=underlyer, direction=direction,
                            legs=_package_legs(invocation.package, inputs, underlyer), spot=spot_of(underlyer),
                            cutoff=cutoff, exit_deadline=invocation.package.exit_deadline, event_id=event_id,
                            setup=setup, statuses={status: 1}))
                    outcome = getattr(invocation, "debit_vertical", None)
                    vertical = getattr(outcome, "vertical", None)
                    if vertical is not None and not outcome.used:
                        packages.append(_vertical_package("O1", "O1DV_RECORD", vertical, inputs, cutoff=cutoff,
                                                          event_id=event_id, direction=vertical.direction,
                                                          setup=setup, status=status, spot=spot_of(underlyer)))
                elif lane in ("OS1", "OS2"):
                    signal = invocation.signal
                    underlyer = str(signal.underlyer).strip().upper()
                    setup = SetupLevels(target=Decimal(signal.target), stop=Decimal(signal.stop),
                                        target_basis="OS_SIGNAL_TARGET", stop_basis="OS_SIGNAL_STOP")
                    if invocation.package is not None:
                        packages.append(HorizonPackage(
                            lane=lane, role="PACKAGE", underlyer=underlyer, direction=int(signal.direction),
                            legs=_package_legs(invocation.package, inputs, underlyer), spot=spot_of(underlyer),
                            cutoff=cutoff, exit_deadline=invocation.package.exit_deadline, event_id=event_id,
                            setup=setup, statuses={status: 1}))
                elif lane == "O3":
                    packages.append(_o3_package(invocation, inputs, cutoff=cutoff, status=status))
            except Exception as error:  # noqa: BLE001 - one invocation, the rest go on
                failures[f"{lane}:{type(error).__name__}"[:60]] += 1
        if lane in ("OS1", "OS2") and extra is not None:
            by_event = {str(row.event_id): row for row in invocations}
            for outcome in getattr(extra, "outcomes", ()) or ():
                try:
                    if outcome.vertical is None:
                        continue
                    invocation = by_event.get(str(outcome.event_id))
                    signal = None if invocation is None else invocation.signal
                    setup = SetupLevels() if signal is None else SetupLevels(
                        target=Decimal(signal.target), stop=Decimal(signal.stop),
                        target_basis="OS_SIGNAL_TARGET", stop_basis="OS_SIGNAL_STOP")
                    packages.append(_vertical_package(
                        lane, "OSDV_RECORD", outcome.vertical, inputs, cutoff=cutoff, event_id=str(outcome.event_id),
                        direction=int(outcome.direction), setup=setup,
                        status=statuses.get(str(outcome.event_id), "UNEVALUATED"),
                        spot=spot_of(str(outcome.underlyer).strip().upper())))
                except Exception as error:  # noqa: BLE001
                    failures[f"{lane}:OSDV:{type(error).__name__}"[:60]] += 1
        if lane == "O1":
            for evaluation in evaluations:
                try:
                    package = _f0dte_package(evaluation, inputs, cutoff=cutoff)
                    if package is not None:
                        packages.append(package)
                except Exception as error:  # noqa: BLE001
                    failures[f"F0DTE:{type(error).__name__}"[:60]] += 1
    return packages, failures


def _vertical_package(lane, role, vertical, inputs, *, cutoff, event_id, direction, setup, status, spot) -> HorizonPackage:
    legs = (_leg_from_contract(vertical.long, vertical.long_mark, 1, inputs),
            _leg_from_contract(vertical.short, vertical.short_mark, -1, inputs))
    close = expiry_close(cutoff.astimezone(EXCHANGE_TIME_ZONE).date())  # the O1 vertical exits at the session close
    return HorizonPackage(
        lane=lane, role=role, underlyer=str(vertical.long.underlying).strip().upper(), direction=int(direction),
        legs=legs, spot=spot if spot is not None else vertical.spot, cutoff=cutoff,
        exit_deadline=close if close > cutoff else None, event_id=event_id, setup=setup, statuses={status: 1})


def _o3_package(invocation, inputs: WindowInputs, *, cutoff, status) -> HorizonPackage:
    package = invocation.package
    snapshots = {int(row.contract_id): row for row in invocation.snapshots}
    candidate_legs = {int(row.contract_id): row for row in getattr(invocation.candidate, "legs", ())}
    underlyer = str(getattr(invocation.candidate, "underlyer", "")).strip().upper()
    legs = []
    spot = None
    for leg in package.legs:
        snapshot = snapshots.get(int(leg.contract_id))
        valued = candidate_legs.get(int(leg.contract_id))
        quote = None if snapshot is None else (snapshot.bid, snapshot.ask, snapshot.mark_market_data_time, "S")
        built = _leg_from_package_leg(leg, inputs, underlyer=underlyer, quote=quote)
        if built.rate is None and valued is not None:
            built = replace(built, rate=float(valued.risk_free_rate), dividend=float(valued.dividend_yield))
        if spot is None and snapshot is not None:
            spot = snapshot.spot
        legs.append(built)
    direction = int(getattr(invocation.decision, "direction", 0) or 0)
    if direction == 0:
        direction = 1 if "PUT" in str(getattr(invocation.candidate, "structure_type", "")) else -1
    return HorizonPackage(
        lane="O3", role="PACKAGE", underlyer=underlyer, direction=direction, legs=tuple(legs),
        spot=inputs.spots.get(underlyer, spot), cutoff=cutoff, exit_deadline=package.exit_deadline,
        event_id=str(invocation.event_id),
        setup=SetupLevels(stop=Decimal(invocation.structural_invalidation), stop_basis="O3_STRUCTURAL_INVALIDATION"),
        statuses={status: 1})


def _f0dte_package(evaluation, inputs: WindowInputs, *, cutoff) -> HorizonPackage | None:
    from .advanced_options_f0dte import is_f0dte_payload

    payload = evaluation.payload
    if not is_f0dte_payload(payload) or evaluation.package is None:
        return None
    package = evaluation.package
    underlyer = str(payload.get("underlyer") or evaluation.underlyer).strip().upper()
    (leg,) = package.legs
    bid, ask = _decimal(payload.get("bid")), _decimal(payload.get("ask"))
    built = _leg_from_package_leg(leg, inputs, underlyer=underlyer,
                                  quote=(bid, ask, leg.entry_market_time, "F") if bid is not None else None)
    spot = inputs.spots.get(underlyer, _decimal(payload.get("spot")))
    return HorizonPackage(
        lane="F0DTE", role="PACKAGE", underlyer=underlyer, direction=int(payload.get("direction") or 0),
        legs=(built,), spot=spot, cutoff=cutoff, exit_deadline=package.exit_deadline,
        event_id=str(evaluation.event_id),
        setup=SetupLevels(horizon_at=package.exit_deadline, horizon_basis="F0DTE_TIME_EXIT"),
        statuses={str(evaluation.selection_status): 1})


# ---- grouping, the document, the line ---------------------------------------------------------------------------------

def _group_key(package: HorizonPackage) -> tuple:
    return (package.lane, package.role, tuple((leg.ticker, leg.side, leg.ratio) for leg in package.legs))


def _status_rank(statuses: Mapping[str, int]) -> int:
    return min((STATUS_ORDER.index(name) if name in STATUS_ORDER else len(STATUS_ORDER) for name in statuses),
               default=len(STATUS_ORDER))


def group_packages(packages: Sequence[HorizonPackage]) -> list[HorizonPackage]:
    """One package per (lane, role, legs): the representative is the best-status member (a selected event's package
    first), then the one whose newest leg quote is the latest, then the smallest event id; the statuses add up."""
    groups: dict[tuple, list[HorizonPackage]] = {}
    for package in packages:
        groups.setdefault(_group_key(package), []).append(package)
    floor = datetime(1970, 1, 1, tzinfo=UTC)
    result = []
    for members in groups.values():
        chosen = sorted(members, key=lambda row: (
            _status_rank(row.statuses), -max((leg.quote_time or floor).timestamp() for leg in row.legs),
            row.event_id))[0]
        statuses: Counter = Counter()
        for row in members:
            statuses.update(row.statuses)
        result.append(HorizonPackage(**{**{name: getattr(chosen, name) for name in (
            "lane", "role", "underlyer", "direction", "legs", "spot", "cutoff", "exit_deadline", "event_id", "setup",
            "flags")}, "statuses": dict(statuses)}))
    return result


def _priority(item: Mapping[str, object]) -> tuple:
    return (_status_rank(item.get("n") or {}), ROLE_ORDER.index(item["role"]) if item["role"] in ROLE_ORDER else 9,
            LANE_ORDER.index(item["lane"]) if item["lane"] in LANE_ORDER else 9, str(item["u"]),
            tuple(leg["t"] for leg in item["legs"]), str(item["ev"]))


def _median(values: Sequence[float]) -> float | None:
    values = sorted(values)
    if not values:
        return None
    middle = len(values) // 2
    return values[middle] if len(values) % 2 else (values[middle - 1] + values[middle]) / 2


def summarize(items: Sequence[Mapping[str, object]]) -> dict:
    by_lane: Counter = Counter()
    reasons: Counter = Counter()
    flags: Counter = Counter()
    bases: Counter = Counter()
    costs, cost_pct = [], []
    overstated = Counter()
    for item in items:
        by_lane[f"{item['lane']}:{item['role']}:{item['kind']}"] += 1
        if item.get("reason"):
            reasons[str(item["reason"]).split(":", 1)[0]] += 1
        flags.update(item.get("flags") or ())
        if item.get("lv") and item["lv"].get("mb"):
            bases[item["lv"]["mb"]] += 1
        if item.get("cost_usd") is not None:
            costs.append(float(item["cost_usd"]))
            if item.get("mid"):
                cost_pct.append(100.0 * float(item["cost"]) / abs(float(item["mid"])))
        rr = item.get("rr") or {}
        if rr.get("h") is not None and rr.get("x") is not None:
            overstated["levels_both"] += 1
            overstated["levels_expiry_gt_horizon"] += int(rr["x"] > rr["h"])
        if rr.get("h") is not None and rr.get("xmax") is not None:
            overstated["max_both"] += 1
            overstated["max_expiry_gt_horizon"] += int(rr["xmax"] > rr["h"])
    return {
        "by_lane": dict(sorted(by_lane.items())), "unavailable": dict(sorted(reasons.items())),
        "flags": dict(sorted(flags.items())), "move_basis": dict(sorted(bases.items())),
        "cost_usd_median": _r(_median(costs), 2), "cost_usd_total": _r(sum(costs), 2) if costs else None,
        "cost_pct_of_mid_median": _r(_median(cost_pct), 2),
        "rr_overstated": dict(sorted(overstated.items())),
    }


def render_line(event: str, document: Mapping[str, object]) -> str:
    return f"{event} {json.dumps(document, sort_keys=True, default=str, separators=(',', ':'))}"


def fit_document(document: dict, *, limit: int = LINE_BYTE_LIMIT, event: str = PKG_HORIZON_RECORD_EVENT) -> dict:
    """Keep the line under `limit` bytes: items drop from the end of the priority order (selected first, then
    observations, the package before the recorded verticals); then the per-underlying block. Counts stay whole."""
    def size() -> int:
        return len(render_line(event, document).encode("utf-8"))

    items = list(document.get("items") or ())
    if size() > limit and items:
        low, high = 0, len(items)
        while low < high:  # the largest prefix that fits
            middle = (low + high + 1) // 2
            document["items"] = items[:middle]
            if size() <= limit:
                low = middle
            else:
                high = middle - 1
        document["items"] = items[:low]
        document["trimmed"] = len(items) - low
    document["listed"] = len(document.get("items") or ())
    if size() > limit:
        document["underlyings"] = {}
        document["trimmed_underlyings"] = True
    if size() > limit:
        document["summary"] = {"dropped": True}
    return document


def pkg_horizon_document(*, cutoff: datetime, window_id: str | None, policy: PkgHorizonPolicy,
                         items: Sequence[dict], notes: Mapping[str, tuple], stale_notes: int, inputs: WindowInputs,
                         atr: Mapping[str, tuple[float | None, int]], failures: Counter, packages: int,
                         seconds: float, o1_levels: tuple[int, float] | None) -> dict:
    ordered = sorted(items, key=_priority)
    underlyings = sorted({str(item["u"]) for item in items})
    document = {
        "contract": RECORD_CONTRACT, "mode": PkgHorizonMode.RECORD.value, "applied": False,
        "execution_permission": False, "policy": policy.version, "policy_sha256": policy.policy_sha256,
        "cutoff": cutoff.isoformat(), "window_id": window_id, "status": "OK" if items else "NO_PACKAGES",
        "notes": {lane: len(note[2]) for lane, note in sorted(notes.items())}, "stale_notes": stale_notes,
        "inputs": {"event_quotes": len(inputs.event_quotes), "marks": len(inputs.marks), "spots": len(inputs.spots),
                   "valuation": len(inputs.valuation), "bars": len(inputs.bars), "reasons": sorted(set(inputs.reasons))},
        "setup": None if o1_levels is None else {"o1_stop_bp": o1_levels[0], "o1_oa2_target_sigma": o1_levels[1]},
        "packages": packages, "items_total": len(ordered), "trimmed": 0,
        "adapter_failures": dict(sorted(failures.items())),
        "underlyings": {
            name: {"spot": None if inputs.spots.get(name) is None else _r(float(inputs.spots[name])),
                   "atr5m": _r((atr.get(name) or (None, 0))[0]), "tr": (atr.get(name) or (None, 0))[1]}
            for name in underlyings
        },
        "summary": summarize(ordered),
        "items": ordered,
        "seconds": round(seconds, 3),
    }
    return fit_document(document)


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(render_line(event, document), file=sys.stderr, flush=True)


def evaluate_window(notes: Mapping[str, tuple], inputs: WindowInputs, policy: PkgHorizonPolicy
                    ) -> tuple[list[dict], dict, Counter, int, tuple[int, float] | None]:
    """(items, per-underlying ATR, adapter failures, package count before grouping, O1 levels) of one window."""
    packages, failures = packages_from_notes(notes, inputs)
    atr = {
        name: atr_from_bars(bars, maximum_bars=policy.atr5m_maximum_bars,
                            minimum_true_ranges=policy.atr5m_minimum_true_ranges)
        for name, bars in inputs.bars.items()
    }
    items = []
    for package in group_packages(packages):
        try:
            items.append(evaluate_package(package, policy, atr5m=(atr.get(package.underlyer) or (None, 0))[0]))
        except Exception as error:  # noqa: BLE001 - one package, the rest go on
            failures[f"EVALUATE:{type(error).__name__}"[:60]] += 1
    o1_levels = None
    if "O1" in notes:
        try:
            o1_levels = _o1_levels()
        except Exception:  # noqa: BLE001
            o1_levels = None
    return items, atr, failures, len(packages), o1_levels


def record_pkg_horizon(*, cutoff: datetime, window_id: str | None = None,
                       emit: Callable[[str, Mapping], None] = _print_line) -> dict | None:
    """After the window's run (`build_and_run_p8_serial_window`): this window's PKG_HORIZON_RECORD line. OFF: None and
    nothing else. Never raises; any error is one PKG_HORIZON_RECORD_FAILED line."""
    started = time.monotonic()
    if not _recording():
        return None
    try:
        policy = pkg_horizon_policy()
        notes, stale, inputs = _drain(cutoff)
        items, atr, failures, count, o1_levels = evaluate_window(notes, inputs, policy)
        document = pkg_horizon_document(
            cutoff=cutoff, window_id=window_id, policy=policy, items=items, notes=notes, stale_notes=stale,
            inputs=inputs, atr=atr, failures=failures, packages=count, seconds=time.monotonic() - started,
            o1_levels=o1_levels)
        emit(PKG_HORIZON_RECORD_EVENT, document)
        return {"status": document["status"], "items": document["items_total"], "listed": document["listed"]}
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        try:
            emit(PKG_HORIZON_RECORD_FAILED_EVENT, {
                "contract": RECORD_CONTRACT, "mode": PkgHorizonMode.RECORD.value, "status": "RECORD_FAILED",
                "cutoff": None if cutoff is None else str(cutoff), "window_id": window_id,
                "reason": f"{type(error).__name__}: {error}"[:200], "seconds": round(time.monotonic() - started, 3)})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "HorizonLeg", "HorizonPackage", "LINE_BYTE_LIMIT", "PKG_HORIZON_POLICY_PATH", "PKG_HORIZON_RECORD_EVENT",
    "PKG_HORIZON_RECORD_FAILED_EVENT", "PKG_HORIZON_SETTING", "PkgHorizonMode", "PkgHorizonPolicy", "SetupLevels",
    "WindowInputs", "atr_from_bars", "bs_value", "entry_prices", "evaluate_package", "evaluate_window",
    "expiry_close", "expiry_extremes", "fit_document", "group_packages", "horizon_dividend", "note_pkg_horizon",
    "note_pkg_horizon_bars",
    "note_pkg_horizon_inputs", "packages_from_notes", "pkg_horizon_document", "pkg_horizon_mode",
    "pkg_horizon_policy", "prepare_pkg_horizon", "record_pkg_horizon", "render_line", "solve_ivs", "summarize",
    "years_to_expiry",
]
