"""G106 multi-leg helpers (Nov 23 2026) shared by the RECORD-only spread lanes (`advanced_options_os_chain_vertical`,
`advanced_options_ilevel`): leg quote checks at a decision cutoff, Black-Scholes greeks per leg from the row's implied
volatility, package greeks, and the OI x gamma wall of one side of a chain slice. Pure functions, no read, no switch.

Money is per share (multiply by the contract multiplier, 100, for dollars); greeks are per share of one package:
delta in shares-equivalent per share, gamma per $1, theta in $ per calendar day.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Iterable, Mapping, Sequence

UTC = timezone.utc
YEAR_SECONDS = 365.0 * 86400.0


def expiry_close(expiration: date) -> datetime:
    """The expiry session's close (the shared G102 R80 rule: early-close days at 13:00 New York)."""
    from .option_expiry_close import expiry_close as _close

    return _close(expiration)


def years_to_expiry(expiration: date, at: datetime) -> float:
    return max((expiry_close(expiration) - at).total_seconds(), 0.0) / YEAR_SECONDS


@dataclass(frozen=True)
class LegGreeks:
    price: float
    delta: float
    gamma: float
    theta: float  # $ per share per calendar day


def leg_greeks(call: bool, *, spot: float, strike: float, years: float, iv: float | None) -> LegGreeks | None:
    """Black-Scholes value and greeks (rate 0, no dividend: the comparison model of the DQ3 ranking). None without a
    usable IV or maturity."""
    if iv is None or not iv > 0 or not years > 0 or not spot > 0 or not strike > 0:
        return None
    from options.analytics.greeks import price_and_greeks
    from options.domain import ContractType

    try:
        price, delta, gamma, theta, _vega, _rho = price_and_greeks(
            ContractType.CALL if call else ContractType.PUT, spot=float(spot), strike=float(strike),
            maturity=float(years), rate=0.0, dividend=0.0, volatility=float(iv))
    except (ValueError, ArithmeticError):
        return None
    return LegGreeks(float(price), float(delta), float(gamma), float(theta))


def bs_value(call: bool, *, spot: float, strike: float, years: float, iv: float) -> float:
    if years <= 0:
        return max(spot - strike, 0.0) if call else max(strike - spot, 0.0)
    greeks = leg_greeks(call, spot=spot, strike=strike, years=years, iv=iv)
    if greeks is None:
        return max(spot - strike, 0.0) if call else max(strike - spot, 0.0)
    return greeks.price


def package_greeks(legs: Sequence[tuple[int, LegGreeks | None]]) -> dict:
    """Net delta / gamma / theta per share of the package from (signed quantity, leg greeks); None when a leg has none."""
    if any(greeks is None for _quantity, greeks in legs):
        return {"delta": None, "gamma": None, "theta": None, "basis": "UNAVAILABLE"}
    return {
        "delta": round(sum(quantity * greeks.delta for quantity, greeks in legs), 4),
        "gamma": round(sum(quantity * greeks.gamma for quantity, greeks in legs), 5),
        "theta": round(sum(quantity * greeks.theta for quantity, greeks in legs), 4),
        "basis": "BLACK_SCHOLES_ROW_IV",
    }


def quote_problem(*, bid, ask, quote_at: datetime | None, observed_at: datetime | None, cutoff: datetime,
                  max_quote_age_s: float) -> str | None:
    """Why a leg's chain quote is not usable at the cutoff (cutoff-safe: observed and quoted by the cutoff, fresh,
    two-sided, bid > 0, ask >= bid), or None."""
    if observed_at is None or observed_at > cutoff:
        return "OBSERVED_AFTER_CUTOFF"
    if bid is None or ask is None or not bid > 0 or ask < bid:
        return "NO_TWO_SIDED_QUOTE"
    if quote_at is None or quote_at > cutoff or (cutoff - quote_at).total_seconds() > max_quote_age_s:
        return "QUOTE_STALE"
    return None


def spread_pct_of_mid(bid: float, ask: float) -> float | None:
    mid = (bid + ask) / 2.0
    return None if not mid > 0 else (ask - bid) / mid * 100.0


def side_wall(rows: Iterable[Mapping[str, object]], *, call: bool, spot: float, at: datetime, session: date,
              min_dte: int = 1) -> dict | None:
    """The strike with the most open-interest-weighted gamma ($ per 1% move, the OV1 page's unit) of one type on its
    side of spot (calls above, puts below), over the rows' expiries with at least `min_dte` calendar days (today's
    expiry left out by default, as the ex-0DTE stable wall). Rows: mappings with strike, expiration, open_interest, iv.
    None when nothing on that side carries gamma."""
    totals: dict[float, float] = {}
    for row in rows:
        strike, expiration = row.get("strike"), row.get("expiration")
        open_interest, iv = row.get("open_interest"), row.get("iv")
        if strike is None or expiration is None or not open_interest or iv is None or not iv > 0:
            continue
        if (expiration - session).days < min_dte:
            continue
        if not (strike > spot if call else strike < spot):
            continue
        greeks = leg_greeks(call, spot=spot, strike=float(strike), years=years_to_expiry(expiration, at), iv=float(iv))
        if greeks is None or not math.isfinite(greeks.gamma):
            continue
        totals[float(strike)] = totals.get(float(strike), 0.0) + float(open_interest) * greeks.gamma * spot * spot

    if not totals:
        return None
    best = max(totals, key=lambda strike: (totals[strike], -abs(strike - spot)))
    whole = sum(totals.values())
    return {"strike": best, "pct": round((best - spot) / spot * 100.0, 3),
            "share": round(totals[best] / whole, 4) if whole else None,
            "gex_per_pct": int(round(totals[best] * 0.01 * 100))}


__all__ = [
    "LegGreeks", "bs_value", "expiry_close", "leg_greeks", "package_greeks", "quote_problem", "side_wall",
    "spread_pct_of_mid", "years_to_expiry",
]
