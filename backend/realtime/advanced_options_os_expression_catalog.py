"""G106 DQ2 + DQ3 (Nov 21 2026), step 1 of `docs/g106/G106_DQ2_DQ3_DESIGN_20261121.md`: the chain expression catalog and
the cost-aware OS expression ranking, as pure functions (no read, no switch, no window wiring yet).

DQ2 `expression_catalog` (policy `os_expression_catalog_v1`): one underlying's chain capture rows (the columns of
`rt.option_breadth_current` / the QR4 chain copies) at a decision cutoff -> the tradable rows, with counted elimination
stages and a sha over what was kept. Cutoff-safe: a row observed after the cutoff never counts; an NBBO older than
`max_quote_age_s` at the cutoff is not fresh.

DQ3 `rank_expressions` (policy `os_stock_only_expression_v2`): the stock-only expression of one OS signal from such
rows (or the watched contracts): suitability TIERS (|delta| and DTE bands) instead of a delta-distance race; inside the
best non-empty tier, the executable round-trip COST bucket (spread / ask + two fills' fees, DQ6 assumptions) first,
then the TARGET scenario's return on capital at risk, then the smallest FLAT loss, DTE distance and the ticker. The
scenarios (TARGET, STOP, FLAT, DELAYED, IV_DOWN at the signal's horizon; Black-Scholes at the row's IV, ask-in,
modelled bid-out = model value minus half the spread) are comparisons, not expected values. Up to `listed` candidates
across expiries are returned, each with why it lost.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

UTC = timezone.utc
EXCHANGE_TIME_ZONE = ZoneInfo("America/New_York")
CATALOG_POLICY_VERSION = "os_expression_catalog_v1"
RANKING_POLICY_VERSION = "os_stock_only_expression_v2"

STAGES = ("total", "in_band", "quoted", "fresh", "floor", "mid", "spread")
SCENARIOS = ("TARGET", "STOP", "FLAT", "DELAYED", "IV_DOWN")
LOST_TIER = "LOWER_SUITABILITY_TIER"
LOST_COST = "HIGHER_COST_BUCKET"
LOST_TARGET = "LOWER_TARGET_RETURN"
LOST_FLAT = "LARGER_FLAT_LOSS"
LOST_DTE = "DTE_FARTHER_FROM_PREFERRED"
LOST_TIE = "TICKER_ORDER"
LOST_NOT_PACKAGEABLE = "NOT_PACKAGEABLE"


def _sha(document) -> str:
    return hashlib.sha256(json.dumps(document, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def _float(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and number not in (float("inf"), float("-inf")) else None


def _stamp(value) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    text = str(value).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


@dataclass(frozen=True)
class CatalogRow:
    contract_ticker: str
    underlying: str
    call_put: str            # "C" / "P"
    expiration: date
    strike: float
    bid: float | None
    ask: float | None
    quote_at: datetime | None
    observed_at: datetime | None
    open_interest: int | None
    day_volume: int | None
    iv: float | None         # the platform's local IV, else the provider's
    delta: float | None      # the platform's local delta, else the provider's
    spot: float | None

    @property
    def mid(self) -> float | None:
        if self.bid is None or self.ask is None:
            return None
        return (self.bid + self.ask) / 2.0

    @property
    def spread_pct_of_mid(self) -> float | None:
        mid = self.mid
        return None if not mid else (self.ask - self.bid) / mid * 100.0


def row_from_breadth(row: Mapping[str, object]) -> CatalogRow | None:
    """One `rt.option_breadth_current` / QR4 chain-copy row, or None when it is not an option row."""
    kind = str(row.get("contract_type") or "").strip().lower()
    if kind not in ("call", "put"):
        return None
    try:
        expiration = date.fromisoformat(str(row.get("expiration_date"))[:10])
    except ValueError:
        return None
    strike = _float(row.get("strike_price"))
    if strike is None:
        return None
    integer = lambda value: None if _float(value) is None else int(_float(value))  # noqa: E731
    local_delta, local_iv = _float(row.get("local_delta")), _float(row.get("local_iv"))
    return CatalogRow(
        contract_ticker=str(row.get("contract_ticker")), underlying=str(row.get("underlying") or "").upper(),
        call_put="C" if kind == "call" else "P", expiration=expiration, strike=strike,
        bid=_float(row.get("bid")), ask=_float(row.get("ask")), quote_at=_stamp(row.get("quote_at")),
        observed_at=_stamp(row.get("observed_at")), open_interest=integer(row.get("open_interest")),
        day_volume=integer(row.get("day_volume")),
        iv=local_iv if local_iv is not None else _float(row.get("implied_volatility")),
        delta=local_delta if local_delta is not None else _float(row.get("delta")),
        spot=_float(row.get("spot")) or _float(row.get("underlying_price")),
    )


# --- DQ2: the catalog --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class CatalogPolicy:
    max_quote_age_s: int = 300
    maximum_dte: int = 45          # the OS arm's acceptable DTE band (1-45); 0DTE kept in the stages, never ranked
    strike_band: float = 0.15      # |delta| 0.30-0.60 at <= 45 DTE lies well inside +-15% of the spot
    minimum_open_interest: int = 100     # the O1 floor (prior OI) seeds
    minimum_day_volume: int = 500
    minimum_mid: float = 0.25
    maximum_spread_pct_of_mid: float = 10.0

    def identity(self) -> dict:
        return {"version": CATALOG_POLICY_VERSION, **asdict(self)}

    @property
    def sha256(self) -> str:
        return _sha(self.identity())


@dataclass(frozen=True)
class Catalog:
    underlying: str
    cutoff: datetime
    spot: float | None
    rows: tuple[CatalogRow, ...]
    stages: Mapping[str, int]
    catalog_sha256: str
    policy_sha256: str
    newest_observed_at: datetime | None = None
    after_cutoff: int = 0    # rows of the underlying observed after the cutoff (superseded captures): never used

    def record(self) -> dict:
        return {"policy": CATALOG_POLICY_VERSION, "policy_sha256": self.policy_sha256, "underlying": self.underlying,
                "cutoff": self.cutoff.isoformat(), "spot": self.spot, "kept": len(self.rows),
                "stages": dict(self.stages), "catalog_sha256": self.catalog_sha256, "after_cutoff": self.after_cutoff,
                "newest_observed_at": None if self.newest_observed_at is None else self.newest_observed_at.isoformat(),
                "newest_age_s": None if self.newest_observed_at is None else round(
                    (self.cutoff - self.newest_observed_at).total_seconds(), 1)}


def exchange_date(at: datetime) -> date:
    return at.astimezone(EXCHANGE_TIME_ZONE).date()


def expression_catalog(underlying: str, rows: Iterable[CatalogRow], *, cutoff: datetime, spot: float | None = None,
                       policy: CatalogPolicy = CatalogPolicy()) -> Catalog:
    """The tradable rows of one underlying at a decision cutoff (pure). `spot` defaults to the newest kept row's."""
    name = underlying.upper()
    newest: dict[str, CatalogRow] = {}  # one row per contract: the newest capture observed by the cutoff
    later: set[str] = set()
    for row in rows:
        if row.underlying != name or row.observed_at is None:
            continue
        if row.observed_at > cutoff:
            later.add(row.contract_ticker)
            continue
        seen = newest.get(row.contract_ticker)
        if seen is None or row.observed_at > seen.observed_at:
            newest[row.contract_ticker] = row
    candidates = list(newest.values())
    stages = Counter(total=len(candidates))
    if spot is None:
        latest = max(candidates, key=lambda row: row.observed_at, default=None)
        spot = None if latest is None else latest.spot
    session = exchange_date(cutoff)
    kept = []
    for row in candidates:
        dte = (row.expiration - session).days
        if not 0 <= dte <= policy.maximum_dte or not spot or abs(row.strike / spot - 1) > policy.strike_band:
            continue
        stages["in_band"] += 1
        if row.bid is None or row.ask is None or row.bid <= 0 or row.ask < row.bid:
            continue
        stages["quoted"] += 1
        if row.quote_at is None or (cutoff - row.quote_at).total_seconds() > policy.max_quote_age_s:
            continue
        stages["fresh"] += 1
        if (row.open_interest or 0) < policy.minimum_open_interest or (row.day_volume or 0) < policy.minimum_day_volume:
            continue
        stages["floor"] += 1
        if row.mid < policy.minimum_mid:
            continue
        stages["mid"] += 1
        if row.spread_pct_of_mid > policy.maximum_spread_pct_of_mid:
            continue
        stages["spread"] += 1
        kept.append(row)
    kept.sort(key=lambda row: row.contract_ticker)
    sha = _sha({"policy": policy.sha256, "underlying": name, "cutoff": cutoff.isoformat(),
                "rows": [(row.contract_ticker, row.observed_at, row.bid, row.ask, row.quote_at) for row in kept]})
    newest_seen = max((row.observed_at for row in candidates), default=None)
    return Catalog(name, cutoff, spot, tuple(kept), {stage: int(stages[stage]) for stage in STAGES}, sha,
                   policy.sha256, newest_seen, len(later - set(newest)))


# --- DQ3: the ranking --------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class RankingPolicy:
    preferred_abs_delta: tuple[float, float] = (0.35, 0.55)
    acceptable_abs_delta: tuple[float, float] = (0.30, 0.60)
    preferred_dte: tuple[int, int] = (7, 14)
    acceptable_dte: tuple[int, int] = (1, 45)
    cost_buckets_pct: tuple[float, ...] = (3.0, 6.0, 10.0)   # round-trip cost as % of the premium paid
    fee_per_contract: float = 0.65                            # DQ6 default, per contract per fill
    slippage_spread_fraction: float = 0.0
    horizon_minutes: int = 30                                 # the OS signal's validity
    delayed_factor: int = 2
    iv_down_points: float = 2.0
    multiplier: int = 100
    listed: int = 5
    maximum_tries: int = 5
    scenario_candidates: int = 24   # scenarios are priced for the first this-many by (tier, cost bucket, cost)

    def identity(self) -> dict:
        document = asdict(self)
        return {"version": RANKING_POLICY_VERSION, **{k: (list(v) if isinstance(v, tuple) else v)
                                                      for k, v in document.items()},
                "thresholds": "UNCALIBRATED_SEEDS", "scenarios": list(SCENARIOS),
                "rank": ["SUITABILITY_TIER", "COST_BUCKET", "TARGET_RETURN_ON_RISK_DESC", "FLAT_LOSS_ASC",
                         "DTE_DISTANCE_TO_PREFERRED", "TICKER"]}

    @property
    def sha256(self) -> str:
        return _sha(self.identity())


def _within(value, band) -> bool:
    return band[0] <= value <= band[1]


def suitability_tier(abs_delta: float, dte: int, policy: RankingPolicy) -> str | None:
    """A = delta and DTE preferred; B = one preferred and both acceptable; C = both acceptable only; None = outside."""
    if not (_within(abs_delta, policy.acceptable_abs_delta) and _within(dte, policy.acceptable_dte)):
        return None
    preferred = _within(abs_delta, policy.preferred_abs_delta) + _within(dte, policy.preferred_dte)
    return {2: "A", 1: "B", 0: "C"}[preferred]


def round_trip_cost_pct(bid: float, ask: float, policy: RankingPolicy) -> float:
    """Spread + slippage on both fills + two fills' fees, as % of the premium paid at the ask."""
    spread = ask - bid
    slippage = 2 * policy.slippage_spread_fraction * spread
    fees = 2 * policy.fee_per_contract / policy.multiplier
    return (spread + slippage + fees) / ask * 100.0


def cost_bucket(cost_pct: float, policy: RankingPolicy) -> int:
    for index, bound in enumerate(policy.cost_buckets_pct):
        if cost_pct <= bound:
            return index
    return len(policy.cost_buckets_pct)


def _expiry_close(expiration: date) -> datetime:
    # G102 R80 (Nov 22): the shared rule - the expiry session's calendar close (13:00 New York on an early-close day),
    # 16:00 New York on every regular session as before.
    from .option_expiry_close import expiry_close

    return expiry_close(expiration)


def _bs_value(call: bool, spot: float, strike: float, years: float, iv: float) -> float:
    if years <= 0:
        return max(spot - strike, 0.0) if call else max(strike - spot, 0.0)
    from options.analytics.greeks import price_and_greeks
    from options.domain import ContractType

    return price_and_greeks(ContractType.CALL if call else ContractType.PUT, spot=spot, strike=strike,
                            maturity=years, rate=0.0, dividend=0.0, volatility=iv)[0]


def scenario_returns(row: CatalogRow, *, spot: float, target: float, stop: float, cutoff: datetime,
                     policy: RankingPolicy) -> dict[str, float | None]:
    """Return on capital at risk per scenario (ask-in, modelled bid-out = model value - half the spread, fees and
    slippage on both fills). None when the row has no IV."""
    if row.iv is None or row.iv <= 0 or row.bid is None or row.ask is None:
        return {name: None for name in SCENARIOS}
    call = row.call_put == "C"
    half_spread = (row.ask - row.bid) / 2.0
    slip = policy.slippage_spread_fraction * (row.ask - row.bid)
    entry = row.ask + slip
    fees = 2 * policy.fee_per_contract / policy.multiplier
    risk = entry + fees
    close = _expiry_close(row.expiration)
    year = 365.0 * 86400.0

    def outcome(level: float, minutes: int, iv: float) -> float:
        at = cutoff + timedelta(minutes=minutes)
        value = _bs_value(call, level, row.strike, (close - at).total_seconds() / year, iv)
        exit_price = max(value - half_spread - slip, 0.0)
        return (exit_price - entry - fees) / risk * 100.0

    horizon = policy.horizon_minutes
    return {
        "TARGET": round(outcome(target, horizon, row.iv), 3),
        "STOP": round(outcome(stop, horizon, row.iv), 3),
        "FLAT": round(outcome(spot, horizon, row.iv), 3),
        "DELAYED": round(outcome(target, horizon * policy.delayed_factor, row.iv), 3),
        "IV_DOWN": round(outcome(target, horizon, max(row.iv - policy.iv_down_points / 100.0, 0.01)), 3),
    }


def _dte_distance(dte: int, policy: RankingPolicy) -> int:
    low, high = policy.preferred_dte
    return 0 if low <= dte <= high else min(abs(dte - low), abs(dte - high))


def rank_expressions(direction: int, rows: Sequence[CatalogRow], *, spot: float, target: float, stop: float,
                     cutoff: datetime, policy: RankingPolicy = RankingPolicy(),
                     delta_of: Callable[[CatalogRow], float | None] | None = None,
                     packageable: Callable[[str], bool] = lambda ticker: True) -> dict:
    """The stock-only expression of one OS signal (pure). `rows` = tradable rows (a catalog, or the watched contracts
    as CatalogRow); `delta_of` overrides the row's delta (the watched arm's solver). Status: NO_CANDIDATES (none of the
    signal's type), NONE_SUITABLE (no tier), TOP / NEXT (the first / a lower ranked one is packageable),
    NONE_PACKAGEABLE / BUDGET_EXHAUSTED."""
    want = "C" if direction == 1 else "P"
    typed = [row for row in rows if row.call_put == want]
    session = exchange_date(cutoff)
    reasons: Counter[str] = Counter()
    scored = []
    for row in typed:
        delta = delta_of(row) if delta_of is not None else row.delta
        if delta is None:
            reasons["DELTA_UNAVAILABLE"] += 1
            continue
        dte = (row.expiration - session).days
        tier = suitability_tier(abs(delta), dte, policy)
        if tier is None:
            reasons["OUTSIDE_SUITABILITY_BANDS"] += 1
            continue
        cost = round_trip_cost_pct(row.bid, row.ask, policy)
        scored.append({"row": row, "delta": round(float(delta), 4), "dte": dte, "tier": tier,
                       "cost_pct": round(cost, 3), "cost_bucket": cost_bucket(cost, policy)})
    # Price the scenarios only for the first `scenario_candidates` by (tier, cost bucket, cost): bounded CPU per signal.
    # The rest keep no scenarios and rank after the priced ones of their tier and bucket (an approximation recorded in
    # the policy hash; the tier and the cost bucket still order everything).
    scored.sort(key=lambda item: (item["tier"], item["cost_bucket"], item["cost_pct"], item["row"].contract_ticker))
    for index, item in enumerate(scored):
        scenarios = (scenario_returns(item["row"], spot=spot, target=target, stop=stop, cutoff=cutoff, policy=policy)
                     if index < policy.scenario_candidates else {name: None for name in SCENARIOS})
        item["scenarios"] = scenarios
        item["key"] = (item["tier"], item["cost_bucket"],
                       -(scenarios["TARGET"] if scenarios["TARGET"] is not None else float("-inf")),
                       -(scenarios["FLAT"] if scenarios["FLAT"] is not None else float("-inf")),
                       _dte_distance(item["dte"], policy), item["row"].contract_ticker)
    scored.sort(key=lambda item: item["key"])
    found, losers = None, []
    for rank, item in enumerate(scored[:policy.maximum_tries], 1):
        if packageable(item["row"].contract_ticker):
            found = (rank, item)
            break
        losers.append({"contract": item["row"].contract_ticker, "rank": rank, "lost": LOST_NOT_PACKAGEABLE})
    if not typed:
        status = "NO_CANDIDATES"
    elif not scored:
        status = "NONE_SUITABLE"
    elif found is not None:
        status = "TOP" if found[0] == 1 else "NEXT"
    else:
        status = "NONE_PACKAGEABLE" if len(losers) == len(scored) else "BUDGET_EXHAUSTED"

    def brief(item, winner=None) -> dict:
        row = item["row"]
        entry = {"contract": row.contract_ticker, "expiration": row.expiration.isoformat(), "strike": row.strike,
                 "dte": item["dte"], "delta": item["delta"], "tier": item["tier"], "bid": row.bid, "ask": row.ask,
                 "spread_pct_of_mid": None if row.spread_pct_of_mid is None else round(row.spread_pct_of_mid, 3),
                 "cost_pct": item["cost_pct"], "cost_bucket": item["cost_bucket"], "scenarios": item["scenarios"],
                 "quote_age_s": None if row.quote_at is None else round((cutoff - row.quote_at).total_seconds(), 1)}
        if winner is not None and item is not winner:
            entry["lost"] = _why_lost(item, winner)
        return entry

    winner = None if found is None else found[1]
    return {
        "policy": RANKING_POLICY_VERSION, "policy_sha256": policy.sha256, "status": status,
        "contract": None if winner is None else winner["row"].contract_ticker,
        "candidates": len(typed), "suitable": len(scored), "tried": len(losers) + (found is not None),
        "tiers": dict(Counter(item["tier"] for item in scored)), "reasons": dict(sorted(reasons.items())),
        "chosen": None if winner is None else {**brief(winner), "rank": found[0]},
        "ranked": [brief(item, winner) for item in scored[:policy.listed]], "losers": losers,
    }


def _why_lost(item: Mapping, winner: Mapping) -> str:
    for index, reason in enumerate((LOST_TIER, LOST_COST, LOST_TARGET, LOST_FLAT, LOST_DTE, LOST_TIE)):
        if item["key"][index] != winner["key"][index]:
            return reason
    return LOST_TIE


def row_from_stock_arm(contract, *, delta: float | None = None, iv: float | None = None,
                       quote_at: datetime | None = None, spot: float | None = None) -> CatalogRow:
    """A watched contract of the stock arm (`StockArmContract`) as a CatalogRow (the v2 ranking on the watched set)."""
    as_float = lambda value: None if value is None else float(value)  # noqa: E731
    return CatalogRow(
        contract_ticker=str(contract.contract_ticker), underlying=str(contract.underlying).upper(),
        call_put=str(contract.call_put), expiration=contract.expiration, strike=float(contract.strike),
        bid=as_float(contract.bid), ask=as_float(contract.ask), quote_at=quote_at or getattr(contract, "quote_time", None),
        observed_at=None, open_interest=getattr(contract, "open_interest", None),
        day_volume=getattr(contract, "day_volume", None), iv=iv, delta=delta, spot=spot)


__all__ = [
    "CATALOG_POLICY_VERSION", "Catalog", "CatalogPolicy", "CatalogRow", "RANKING_POLICY_VERSION", "RankingPolicy",
    "SCENARIOS", "STAGES", "cost_bucket", "expression_catalog", "rank_expressions", "round_trip_cost_pct",
    "row_from_breadth", "row_from_stock_arm", "scenario_returns", "suitability_tier",
]
