"""G106 RB broad selector v2 (Nov 25 2026): which chain contracts outside the bound set become candidates for targeted
trade requests. Criteria: docs/g106/G106_FILTER_PROPOSAL_20261125.md (sections 1, 2, 5, 6), corrected by the legacy
baseline findings (evidence/rb-baseline-20261125/README.md). Handover: rollout/rest-breadth-20261125/
HANDOVER-SELECTOR-TO-76.md.

A selection is a reason to FETCH, never evidence for an alert: the detectors keep their own gates.

Policy: `options/policies/options_broad_selector_v2.json`, typed and range-checked here, read once per process (the
scheduler reads it at start; a broken file stops the service there, never a window). Its canonical sha256 is on every
line. A change of any number is a new version.

Profiles: BROAD ETF (SPY, QQQ, IWM, DIA) and STOCK, each 0DTE (expiry = session date, any weekday) or other. A sector
ETF uses the stock profiles and carries an ETF tag.

Routes (one candidate per contract, every ON route that matched is kept in its sources). V5 / P5 = the newest
interval's volume / estimated premium (change state OK only); V15 / P15 = the trailing 15 minutes:
- BROAD_JUMP: V5 or P5 at the profile's absolute level; a premium-only pass also needs a minimum V5.
- RELATIVE_ACTIVITY: the profile's minimum activity now AND V15 or P15 at or above the baseline bucket's test level
  (p99 by default; the baseline is in 15-minute steps and its percentiles are never divided for a 5-minute test).
- UNUSUAL_PARTICIPATION: open interest, day volume and day volume over open interest at their minimums AND the
  profile's minimum activity now. Off as a qualifier for both 0DTE profiles.
- LARGE_DAY: day volume at the profile's level AND the minimum activity now. Off for 0DTE.
"Minimum activity now" on the last two stops a contract with a big morning total from being selected all afternoon.
A premium estimated from the quote midpoint or the last trade never passes a premium test on its own.
Each route has a mode: OFF (not computed), RECORD (computed, counted and listed, adds no candidate and no request),
ON.

Unknown stays unknown: a change that is not OK matches nothing; missing or zero open interest disables the ratio route
only; a trailing window that does not span 780-1,020 s is INTERVAL_UNAVAILABLE; a bucket with fewer than 10 sessions,
or a name without history, is BASELINE_UNAVAILABLE. None of these is a zero.

Caps: three pools for fresh discoveries, ETF 0DTE / ETF other / STOCK (stock 0DTE at most a part of its pool), with a
per-underlying limit. Inside a pool the slots go round-robin by underlying, and inside an underlying calls and puts
take turns, each by rank. Slots a pool does not use may be borrowed by the others after that first pass. Candidates
whose only ON route is RELATIVE_ACTIVITY are taken first, up to a small number in all. Monitored legs, quote-only
top-ups and retained candidates are additional to the pools, as before.
"""
from __future__ import annotations

import json
import math
import os
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Collection, Mapping, Sequence

from .contracts import canonical_sha256
from .options_broad_scan import (
    CAPABILITY_CHAIN, CAPABILITY_STREAM_QUOTES, CAPABILITY_STREAM_TRADES, DELTA_OK, EXCHANGE_TIME_ZONE, PREMIUM_LAST,
    PREMIUM_MID, PREMIUM_UNAVAILABLE, PREMIUM_VWAP, SOURCE_BROAD_JUMP, SOURCE_LARGE_DAY, SOURCE_MONITORED,
    SOURCE_RELATIVE, SOURCE_RETAINED, SOURCE_STOCK_SIGNAL, SOURCE_TOP_UP, SOURCE_UNUSUAL, Candidate, ContractChange,
    Selection, dte_group, quote_suitability, session_open,
)

SELECTOR_SETTING = "REALTIME_V3_OPTIONS_BROAD_SELECTOR"
SELECTOR_V1, SELECTOR_V2 = "V1", "V2"
POLICY_DIRECTORY = Path(__file__).parents[1] / "options" / "policies"
POLICY_PATH = POLICY_DIRECTORY / "options_broad_selector_v2.json"

PROFILES = ("ETF_0DTE", "ETF_OTHER", "STOCK_0DTE", "STOCK_OTHER")
POOLS = ("ETF_0DTE", "ETF_OTHER", "STOCK")
ROUTES = (SOURCE_BROAD_JUMP, SOURCE_RELATIVE, SOURCE_UNUSUAL, SOURCE_LARGE_DAY)
MODES = ("OFF", "RECORD", "ON")
TESTS = ("P99", "P95")
LOOKUPS = ("DELTA", "MONEYNESS", "POOLED")
TRAIL_INTERVAL_UNAVAILABLE = "INTERVAL_UNAVAILABLE"
TRAIL_BEFORE_FIRST_WINDOW = "FIRST_15_MINUTES"
TRAIL_VOLUME_UNKNOWN = "VOLUME_UNKNOWN"
BASELINE_UNAVAILABLE = "BASELINE_UNAVAILABLE"
LISTED = 12
_DELTA_EDGES = ((0.10, "<.10"), (0.25, ".10-.25"), (0.40, ".25-.40"), (0.60, ".40-.60"), (0.80, ".60-.80"))
_MONEYNESS_EDGES = ((-0.03, "ITM>3%"), (-0.01, "ITM1-3%"), (0.01, "ATM+-1%"), (0.03, "OTM1-3%"), (0.07, "OTM3-7%"))


# ---- the switch -------------------------------------------------------------------------------------------------------

def selector_version(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_OPTIONS_BROAD_SELECTOR`: unset, blank or V1 = the selector as it was (`options_broad_scan.
    select_candidates`); V2 = this module with its policy file. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(SELECTOR_SETTING)
    value = (raw or "").strip().upper() or SELECTOR_V1
    if value not in (SELECTOR_V1, SELECTOR_V2):
        raise ValueError(f"{SELECTOR_SETTING} must be V1 or V2, not {raw!r}")
    return value


# ---- the policy -------------------------------------------------------------------------------------------------------

def _whole(document: Mapping, name: str, low: int, high: int, where: str) -> int:
    value = document.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"broad selector policy: {where}.{name} must be a whole number in [{low}, {high}], not {value!r}")
    return value


@dataclass(frozen=True, slots=True)
class ProfilePolicy:
    name: str
    absolute_volume: int
    absolute_premium: int
    premium_only_volume: int
    minimum_volume: int
    minimum_premium: int
    ratio: tuple[int, int, int] | None       # (min open interest, min day volume, min day volume / open interest)
    large_day_volume: int | None


@dataclass(frozen=True, slots=True)
class PoolPolicy:
    name: str
    slots: int
    per_underlying: int
    zero_dte_max: int | None


@dataclass(frozen=True, slots=True)
class SelectorPolicy:
    version: str
    sha256: str
    broad_etf: frozenset
    sector_etf: frozenset
    profiles: Mapping[str, ProfilePolicy]
    routes: Mapping[str, str]
    qualifying_bases: frozenset
    test: str
    median_multiple: float | None
    minimum_sessions: int
    trailing_seconds: int
    span_seconds: tuple[int, int]
    off_before_session_seconds: int
    baseline_file: str
    baseline_file_sha256: str
    lookup: tuple[str, ...]
    pools: Mapping[str, PoolPolicy]
    borrow: bool
    relative_only_reserve: int
    document: Mapping

    @classmethod
    def from_document(cls, document: Mapping) -> "SelectorPolicy":
        if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
            raise ValueError("broad selector policy: a document with a version is required")
        if document.get("applied") is not False:
            raise ValueError("broad selector policy: applied must be false (a selection is a fetch reason)")
        classes = document.get("instrument_classes") or {}
        broad, sector = (frozenset(str(name).upper() for name in classes.get(key) or ())
                         for key in ("broad_etf", "sector_etf"))
        if not broad or broad & sector:
            raise ValueError("broad selector policy: broad_etf must be non-empty and apart from sector_etf")
        profiles = {}
        raw_profiles = document.get("profiles") or {}
        if set(raw_profiles) != set(PROFILES):
            raise ValueError(f"broad selector policy: profiles must be exactly {PROFILES}")
        for name in PROFILES:
            raw = raw_profiles[name]
            absolute, minimum = raw.get("absolute") or {}, raw.get("minimum_activity") or {}
            ratio, large = raw.get("ratio"), raw.get("large_day")
            profile = ProfilePolicy(
                name,
                _whole(absolute, "min_volume", 1, 1_000_000, f"{name}.absolute"),
                _whole(absolute, "min_premium", 1, 1_000_000_000, f"{name}.absolute"),
                _whole(absolute, "premium_only_min_volume", 1, 1_000_000, f"{name}.absolute"),
                _whole(minimum, "min_volume", 1, 1_000_000, f"{name}.minimum_activity"),
                _whole(minimum, "min_premium", 1, 1_000_000_000, f"{name}.minimum_activity"),
                None if ratio is None else (
                    _whole(ratio, "min_open_interest", 1, 10_000_000, f"{name}.ratio"),
                    _whole(ratio, "min_day_volume", 1, 10_000_000, f"{name}.ratio"),
                    _whole(ratio, "min_volume_oi_ratio", 1, 1_000, f"{name}.ratio")),
                None if large is None else _whole(large, "min_day_volume", 1, 100_000_000, f"{name}.large_day"),
            )
            if profile.minimum_volume > profile.absolute_volume or profile.minimum_premium > profile.absolute_premium:
                raise ValueError(f"broad selector policy: {name} minimum activity is above its absolute level")
            if name.endswith("_0DTE") and (profile.ratio is not None or profile.large_day_volume is not None):
                raise ValueError(f"broad selector policy: {name} has no ratio and no large-day route")
            profiles[name] = profile
        routes = {str(name): str(mode) for name, mode in (document.get("routes") or {}).items()}
        if set(routes) != set(ROUTES) or any(mode not in MODES for mode in routes.values()):
            raise ValueError(f"broad selector policy: routes must give each of {ROUTES} one of {MODES}")
        bases = frozenset((document.get("premium") or {}).get("qualifying_bases") or ())
        if not bases or not bases <= {PREMIUM_VWAP, PREMIUM_MID, PREMIUM_LAST}:
            raise ValueError("broad selector policy: premium.qualifying_bases is invalid")
        relative = document.get("relative") or {}
        test = str(relative.get("test") or "")
        multiple = relative.get("median_multiple")
        if test not in TESTS or (multiple is not None and not (isinstance(multiple, (int, float)) and 1 <= multiple <= 100)):
            raise ValueError(f"broad selector policy: relative.test must be one of {TESTS}, median_multiple null or 1-100")
        if test == "P95" and multiple is None:
            raise ValueError("broad selector policy: the P95 test needs a median_multiple")
        span = relative.get("span_seconds") or ()
        trailing = _whole(relative, "trailing_seconds", 300, 3600, "relative")
        if len(span) != 2 or not 60 <= int(span[0]) <= trailing <= int(span[1]) <= 7200:
            raise ValueError("broad selector policy: relative.span_seconds must hold trailing_seconds")
        lookup = tuple(str(item) for item in relative.get("lookup") or ())
        if not lookup or any(item not in LOOKUPS for item in lookup) or len(set(lookup)) != len(lookup):
            raise ValueError(f"broad selector policy: relative.lookup must be an order of {LOOKUPS}")
        file_sha = str(relative.get("baseline_sha256") or "")
        name = str(relative.get("baseline_file") or "")
        if len(file_sha) != 64 or not name or "/" in name or "\\" in name:
            raise ValueError("broad selector policy: relative.baseline_file and its sha256 are required")
        pools = {}
        raw_pools = document.get("pools") or {}
        if set(raw_pools) != set(POOLS):
            raise ValueError(f"broad selector policy: pools must be exactly {POOLS}")
        for pool in POOLS:
            raw = raw_pools[pool]
            slots = _whole(raw, "slots", 0, 500, f"pools.{pool}")
            maximum = raw.get("zero_dte_max")
            pools[pool] = PoolPolicy(pool, slots, _whole(raw, "per_underlying", 1, 500, f"pools.{pool}"),
                                     None if maximum is None else _whole(raw, "zero_dte_max", 0, slots, f"pools.{pool}"))
        allocation = document.get("allocation") or {}
        reserve = _whole(allocation, "relative_only_reserve", 0, sum(pool.slots for pool in pools.values()),
                         "allocation")
        if not isinstance(allocation.get("borrow_unused_slots"), bool):
            raise ValueError("broad selector policy: allocation.borrow_unused_slots must be true or false")
        return cls(
            version=str(document["version"]), sha256=canonical_sha256(dict(document)), broad_etf=broad,
            sector_etf=sector, profiles=profiles, routes=routes, qualifying_bases=bases, test=test,
            median_multiple=None if multiple is None else float(multiple),
            minimum_sessions=_whole(relative, "minimum_sessions", 1, 250, "relative"), trailing_seconds=trailing,
            span_seconds=(int(span[0]), int(span[1])),
            off_before_session_seconds=_whole(relative, "off_before_session_seconds", 0, 7200, "relative"),
            baseline_file=name, baseline_file_sha256=file_sha, lookup=lookup, pools=pools,
            borrow=bool(allocation["borrow_unused_slots"]), relative_only_reserve=reserve, document=document,
        )

    @property
    def fresh_budget(self) -> int:
        return sum(pool.slots for pool in self.pools.values())

    def instrument_class(self, underlying: str) -> str:
        return "ETF" if underlying.upper() in self.broad_etf else "STOCK"

    def profile_of(self, underlying: str, dte: int) -> ProfilePolicy:
        return self.profiles[f"{self.instrument_class(underlying)}_{'0DTE' if dte <= 0 else 'OTHER'}"]


def load_policy(path: Path | str = POLICY_PATH) -> SelectorPolicy:
    return SelectorPolicy.from_document(json.loads(Path(path).read_text(encoding="utf-8")))


@lru_cache(maxsize=1)
def selector_policy() -> SelectorPolicy:
    """The policy file, read once per process."""
    return load_policy()


# ---- the baseline -----------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Bucket:
    kind: str          # DELTA, MONEYNESS or POOLED
    sessions: int
    v15_median: float
    v15_p95: float
    v15_p99: float
    p15_median: float
    p15_p95: float
    p15_p99: float
    scale: float = 1.0  # POOLED: the name's median daily option volume over its class's median


def delta_bin(delta: float | None) -> str | None:
    if delta is None:
        return None
    size = abs(float(delta))
    if size > 1.001:
        return None
    for edge, label in _DELTA_EDGES:
        if size <= edge:
            return label
    return ">=.80"


def moneyness_bin(contract_type: str, strike, underlying_price) -> str | None:
    """The out-of-the-money distance bin (log strike over spot, signed so that positive is out of the money)."""
    try:
        strike, spot = float(strike), float(underlying_price)
    except (TypeError, ValueError):
        return None
    if strike <= 0 or spot <= 0:
        return None
    distance = math.log(strike / spot) * (1 if contract_type.upper() == "CALL" else -1)
    for edge, label in _MONEYNESS_EDGES:
        if distance <= edge:
            return label
    return "OTM>7%"


def slot_of(moment: datetime) -> str:
    """The baseline's 30-minute New York slot."""
    local = moment.astimezone(EXCHANGE_TIME_ZONE)
    return f"{local.hour:02d}:{(local.minute // 30) * 30:02d}"


class Baseline:
    """The relative-activity baseline file: per bucket the median, p95 and p99 of volume and premium per 15 minutes."""

    def __init__(self, document: Mapping, *, file_sha256: str) -> None:
        self.version = str(document.get("version") or "")
        self.file_sha256 = file_sha256
        self.content_sha256 = str(document.get("content_sha256") or "")
        self._tables: dict[str, dict[tuple, tuple]] = {}
        for kind, name in (("DELTA", "buckets_delta"), ("MONEYNESS", "buckets_moneyness"), ("POOLED", "pooled_by_profile")):
            table = document.get(name) or {}
            columns = list(table.get("columns") or ())
            keys = len(table.get("key") or ())
            wanted = [columns.index(column) for column in
                      ("sessions", "v15_median", "v15_p95", "v15_p99", "p15_median", "p15_p95", "p15_p99")]
            self._tables[kind] = {tuple(row[:keys]): tuple(row[index] for index in wanted)
                                  for row in table.get("rows") or ()}
        self.name_volume = {str(name).upper(): float(value)
                            for name, value in (document.get("name_median_daily_traded_volume") or {}).items()}
        etf = {str(name).upper() for name in (document.get("method") or {}).get("etf_names") or ()}
        self._class_median = {}
        for label, members in (("ETF", [v for n, v in self.name_volume.items() if n in etf]),
                               ("STOCK", [v for n, v in self.name_volume.items() if n not in etf])):
            ordered = sorted(members)
            if ordered:
                middle = len(ordered) // 2
                self._class_median[label] = (ordered[middle] if len(ordered) % 2
                                             else (ordered[middle - 1] + ordered[middle]) / 2)

    def __len__(self) -> int:
        return sum(len(table) for table in self._tables.values())

    def bucket(self, *, underlying: str, instrument_class: str, profile: str, contract_type: str, slot: str,
               group: str, delta: float | None, strike, underlying_price, lookup: Sequence[str],
               minimum_sessions: int) -> Bucket | None:
        """The first bucket in `lookup` order with enough sessions, or None (BASELINE_UNAVAILABLE)."""
        kind_type = contract_type.upper()
        underlying = underlying.upper()
        for kind in lookup:
            if kind == "DELTA":
                label = delta_bin(delta)
                row = None if label is None else self._tables["DELTA"].get((underlying, kind_type, slot, group, label))
                scale = 1.0
            elif kind == "MONEYNESS":
                label = moneyness_bin(kind_type, strike, underlying_price)
                row = None if label is None else self._tables["MONEYNESS"].get(
                    (underlying, kind_type, slot, group, label))
                scale = 1.0
            else:
                # Pooled rows are per profile; they are only used for a name whose own option volume is known, so
                # the pooled level can be scaled to it. A name without history has no scale: unavailable.
                volume, median = self.name_volume.get(underlying), self._class_median.get(instrument_class)
                if not volume or not median:
                    continue
                label = delta_bin(delta) or "NONE"
                row = self._tables["POOLED"].get((profile, kind_type, slot, group, label))
                scale = volume / median
            if row is not None and int(row[0]) >= minimum_sessions:
                return Bucket(kind, int(row[0]), *(float(value) for value in row[1:]), scale=scale)
        return None


def load_baseline(policy: SelectorPolicy, directory: Path | str = POLICY_DIRECTORY) -> Baseline:
    """The baseline file the policy names; its content must have the sha256 the policy pins (the canonical hash of
    the parsed document, so a line-ending change of the file does not matter)."""
    document = json.loads((Path(directory) / policy.baseline_file).read_text(encoding="utf-8"))
    digest = canonical_sha256(document)
    if digest != policy.baseline_file_sha256:
        raise ValueError(f"broad selector baseline {policy.baseline_file}: sha256 {digest} is not the policy's")
    return Baseline(document, file_sha256=digest)


@lru_cache(maxsize=1)
def selector_baseline() -> Baseline:
    return load_baseline(selector_policy())


def prepare_selector(environ: Mapping[str, str] | None = None) -> str:
    """The scheduler's start check: the switch (raises when invalid); under V2 the policy and the baseline are read and
    checked here."""
    version = selector_version(environ)
    if version == SELECTOR_V2:
        selector_policy()
        selector_baseline()
    return version


# ---- the trailing window ----------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class TrailPoint:
    """A contract's day block as of one capture: today's volume (None = unknown) and its VWAP."""
    at: datetime
    volume: int | None
    vwap: Decimal | None


@dataclass(frozen=True, slots=True)
class Trailing:
    state: str                      # OK, INTERVAL_UNAVAILABLE, FIRST_15_MINUTES or VOLUME_UNKNOWN
    seconds: float | None = None
    volume: float | None = None     # scaled to the trailing length
    premium: float | None = None
    premium_basis: str = PREMIUM_UNAVAILABLE


class Trail:
    """Per contract the last few capture states, enough to look back the trailing length."""

    def __init__(self, keep: int = 6) -> None:
        self._keep = keep
        self._points: dict[str, deque] = {}

    def reset(self) -> None:
        self._points = {}

    def add(self, contract_ticker: str, point: TrailPoint) -> None:
        points = self._points.get(contract_ticker)
        if points is None:
            points = self._points[contract_ticker] = deque(maxlen=self._keep)
        if points and point.at <= points[-1].at:
            if point.at == points[-1].at:
                return
            ordered = sorted([*points, point], key=lambda item: item.at)
            points.clear()
            points.extend(ordered[-self._keep:])
            return
        points.append(point)

    def points(self, contract_ticker: str) -> tuple:
        return tuple(self._points.get(contract_ticker) or ())

    def __len__(self) -> int:
        return len(self._points)


def trailing_activity(points: Sequence[TrailPoint], *, policy: SelectorPolicy, session_date: date,
                      mid=None, last=None) -> Trailing:
    """The volume and estimated premium over the trailing window ending at the newest point, scaled to the trailing
    length. The window must start at a capture `span_seconds` back; otherwise it is unavailable, never zero."""
    if not points:
        return Trailing(TRAIL_INTERVAL_UNAVAILABLE)
    now = points[-1]
    if (now.at - session_open(session_date)).total_seconds() < policy.off_before_session_seconds:
        return Trailing(TRAIL_BEFORE_FIRST_WINDOW)
    low, high = policy.span_seconds
    start = None
    for point in points[:-1]:
        seconds = (now.at - point.at).total_seconds()
        if low <= seconds <= high and (
            start is None or abs(seconds - policy.trailing_seconds) < abs(
                (now.at - start.at).total_seconds() - policy.trailing_seconds)):
            start = point
    if start is None:
        return Trailing(TRAIL_INTERVAL_UNAVAILABLE)
    seconds = (now.at - start.at).total_seconds()
    if now.volume is None or start.volume is None or now.volume < start.volume:
        return Trailing(TRAIL_VOLUME_UNKNOWN, seconds)
    scale = policy.trailing_seconds / seconds
    volume = now.volume - start.volume
    premium, basis = 0.0, PREMIUM_UNAVAILABLE
    if volume:
        premium = None
        if now.vwap is not None and now.vwap > 0 and (not start.volume or (start.vwap is not None and start.vwap > 0)):
            estimate = (Decimal(now.volume) * now.vwap - Decimal(start.volume) * (start.vwap or Decimal(0))) * 100
            if estimate > 0:
                premium, basis = float(estimate), PREMIUM_VWAP
        if premium is None:
            price, basis = (mid, PREMIUM_MID) if mid is not None else (
                (last, PREMIUM_LAST) if last else (None, PREMIUM_UNAVAILABLE))
            premium = None if price is None else float(Decimal(volume) * price * 100)
    return Trailing("OK", seconds, volume * scale, None if premium is None else premium * scale, basis)


# ---- the routes (pure) ------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class RouteMatch:
    """What one contract's change matched. `routes`: every route whose rule passed (whatever its mode)."""
    change: ContractChange
    profile: str
    pool: str
    dte: int
    routes: tuple[str, ...]
    strength: float
    relative: Mapping | None


def _passes(volume, premium, basis, min_volume: int, min_premium: int, policy: SelectorPolicy,
            premium_only_volume: int = 0) -> bool:
    if volume is not None and volume >= min_volume:
        return True
    return (premium is not None and basis in policy.qualifying_bases and premium >= min_premium
            and (volume or 0) >= premium_only_volume)


def relative_test(volume: float | None, premium: float | None, premium_basis: str, bucket: Bucket,
                  policy: SelectorPolicy) -> tuple[bool, float]:
    """(passed, the larger of activity over its test level). Volume and premium are tested apart; either complete
    test qualifies."""
    def one(value, median, p95, p99) -> tuple[bool, float]:
        if value is None:
            return False, 0.0
        level = (p99 if policy.test == "P99" else p95) * bucket.scale
        passed = level > 0 and value >= level
        if policy.median_multiple is not None:
            passed = passed and value >= policy.median_multiple * median * bucket.scale
        return passed, (value / level if level > 0 else 0.0)

    by_volume = one(volume, bucket.v15_median, bucket.v15_p95, bucket.v15_p99)
    by_premium = one(premium if premium_basis in policy.qualifying_bases else None, bucket.p15_median, bucket.p15_p95,
                     bucket.p15_p99)
    return by_volume[0] or by_premium[0], max(by_volume[1] if by_volume[0] else 0.0,
                                              by_premium[1] if by_premium[0] else 0.0)


def match_routes(change: ContractChange, *, policy: SelectorPolicy, baseline: Baseline | None, session_date: date,
                 trailing: Trailing | None, counts: dict | None = None) -> RouteMatch | None:
    """The routes this change passes, or None when it passes none. A route whose mode is OFF is not computed."""
    observation = change.observation
    dte = (observation.expiration_date - session_date).days
    profile = policy.profile_of(observation.underlying, dte)
    if change.state != DELTA_OK or not change.volume:
        return None
    volume, premium, basis = change.volume, change.estimated_premium, change.premium_basis
    premium = None if premium is None else float(premium)
    routes: list[str] = []
    strength = 0.0
    relative = None

    def count(name: str) -> None:
        if counts is not None:
            counts[name] = counts.get(name, 0) + 1

    if policy.routes[SOURCE_BROAD_JUMP] != "OFF" and _passes(
            volume, premium, basis, profile.absolute_volume, profile.absolute_premium, policy,
            profile.premium_only_volume):
        routes.append(SOURCE_BROAD_JUMP)
        strength = max(strength, volume / profile.absolute_volume,
                       (premium / profile.absolute_premium) if premium is not None
                       and basis in policy.qualifying_bases else 0.0)
    active = _passes(volume, premium, basis, profile.minimum_volume, profile.minimum_premium, policy)
    if active:
        count("minimum_activity")
        day_volume = change.day_volume if change.day_volume_state == "SNAPSHOT" else None
        if policy.routes[SOURCE_UNUSUAL] != "OFF" and profile.ratio is not None and day_volume is not None:
            min_oi, min_day, min_ratio = profile.ratio
            open_interest = observation.open_interest or 0     # missing or zero: the ratio route is off, not infinite
            if open_interest >= min_oi and day_volume >= min_day and day_volume >= min_ratio * open_interest:
                routes.append(SOURCE_UNUSUAL)
                strength = max(strength, day_volume / (min_ratio * open_interest))
        if (policy.routes[SOURCE_LARGE_DAY] != "OFF" and profile.large_day_volume is not None
                and day_volume is not None and day_volume >= profile.large_day_volume):
            routes.append(SOURCE_LARGE_DAY)
            strength = max(strength, day_volume / profile.large_day_volume)
        if policy.routes[SOURCE_RELATIVE] != "OFF":
            if trailing is None or trailing.state != "OK":
                count(TRAIL_INTERVAL_UNAVAILABLE if trailing is None else trailing.state)
            else:
                bucket = None if baseline is None else baseline.bucket(
                    underlying=observation.underlying, instrument_class=policy.instrument_class(observation.underlying),
                    profile=profile.name, contract_type=observation.contract_type,
                    slot=slot_of(observation.observed_at - timedelta(seconds=(trailing.seconds or 0) / 2)),
                    group=dte_group(dte), delta=getattr(observation, "delta", None),
                    strike=observation.strike_price, underlying_price=observation.underlying_price,
                    lookup=policy.lookup, minimum_sessions=policy.minimum_sessions)
                if bucket is None:
                    count(BASELINE_UNAVAILABLE)
                else:
                    count(f"BASELINE_{bucket.kind}")
                    passed, ratio = relative_test(trailing.volume, trailing.premium, trailing.premium_basis, bucket,
                                                  policy)
                    relative = {
                        "bucket": bucket.kind, "sessions": bucket.sessions, "scale": round(bucket.scale, 4),
                        "test": policy.test, "v15": round(trailing.volume or 0, 1),
                        "p15": None if trailing.premium is None else round(trailing.premium, 2),
                        "p15_basis": trailing.premium_basis, "seconds": trailing.seconds,
                        "v15_level": round((bucket.v15_p99 if policy.test == "P99" else bucket.v15_p95) * bucket.scale, 1),
                        "v15_median": round(bucket.v15_median * bucket.scale, 1), "passed": passed,
                    }
                    if passed:
                        routes.append(SOURCE_RELATIVE)
                        strength = max(strength, ratio)
    if not routes:
        return None
    pool = profile.name if profile.name.startswith("ETF") else "STOCK"
    return RouteMatch(change, profile.name, pool, dte, tuple(routes), strength, relative)


# ---- the selector -----------------------------------------------------------------------------------------------------

def _rank(match: RouteMatch, suitable: bool) -> tuple:
    change = match.change
    return (not suitable, -match.strength, -(change.estimated_premium or Decimal(0)), -(change.volume or 0),
            change.observation.contract_ticker)


def _interleave(items: list) -> list:
    """Calls and puts in turn, each side in rank order, starting with the side of the best item."""
    sides = {"call": [item for item in items if item[0].change.observation.contract_type == "call"],
             "put": [item for item in items if item[0].change.observation.contract_type != "call"]}
    order = ["call", "put"] if not items or items[0][0].change.observation.contract_type == "call" else ["put", "call"]
    mixed = []
    while sides["call"] or sides["put"]:
        for side in order:
            if sides[side]:
                mixed.append(sides[side].pop(0))
    return mixed


def allocate(items: Sequence[tuple], policy: SelectorPolicy) -> tuple[list, dict]:
    """Fresh candidates under the pools. `items`: (match, suitable, reason, relative_only) for every contract with at
    least one ON route. Returns the selected items and the per-pool measurement."""
    ranked = sorted(items, key=lambda item: _rank(item[0], item[1]))
    selected: list = []
    taken: set[str] = set()
    used = {pool: 0 for pool in POOLS}
    per_name: dict[tuple[str, str], int] = {}
    zero_dte_used = {pool: 0 for pool in POOLS}
    stats = {pool: {"triggered": 0, "selected": 0, "reserved_used": 0, "borrowed": 0, "discarded": 0}
             for pool in POOLS}
    for item in ranked:
        stats[item[0].pool]["triggered"] += 1

    def fits(item, *, own_pool: bool) -> bool:
        match = item[0]
        pool = policy.pools[match.pool]
        if per_name.get((match.pool, match.change.observation.underlying), 0) >= pool.per_underlying:
            return False
        if match.dte <= 0 and pool.zero_dte_max is not None and zero_dte_used[match.pool] >= pool.zero_dte_max:
            return False
        return not own_pool or used[match.pool] < pool.slots

    def take(item, kind: str) -> None:
        match = item[0]
        ticker = match.change.observation.contract_ticker
        taken.add(ticker)
        selected.append(item)
        key = (match.pool, match.change.observation.underlying)
        per_name[key] = per_name.get(key, 0) + 1
        zero_dte_used[match.pool] += int(match.dte <= 0)
        stats[match.pool]["selected"] += 1
        if kind == "borrowed":
            stats[match.pool]["borrowed"] += 1
        else:
            used[match.pool] += 1
            if kind == "reserved":
                stats[match.pool]["reserved_used"] += 1

    def round_robin(candidates: list, kind: str, limit: int | None = None) -> None:
        by_name: dict[str, list] = {}
        for item in candidates:
            by_name.setdefault(item[0].change.observation.underlying, []).append(item)
        queues = [_interleave(group) for _name, group in sorted(
            by_name.items(), key=lambda entry: _rank(entry[1][0][0], entry[1][0][1]))]
        count = 0
        while any(queues) and (limit is None or count < limit):
            progressed = False
            for queue in queues:
                while queue:
                    item = queue.pop(0)
                    if item[0].change.observation.contract_ticker in taken:
                        continue
                    if fits(item, own_pool=kind != "borrowed"):
                        take(item, kind)
                        count += 1
                        progressed = True
                        break
                if limit is not None and count >= limit:
                    break
            if not progressed:
                break

    # 1. Relative-only candidates first, a small number in all, round-robin across the pools' names.
    if policy.relative_only_reserve:
        round_robin([item for item in ranked if item[3]], "reserved", policy.relative_only_reserve)
    # 2. Each pool's own slots, round-robin by underlying.
    for pool in POOLS:
        round_robin([item for item in ranked if item[0].pool == pool and not item[3]], "own")
    # 3. Slots a pool left unused go to the best remaining candidates of any pool (their per-name limits still hold).
    if policy.borrow:
        free = sum(policy.pools[pool].slots - used[pool] for pool in POOLS)
        if free > 0:
            round_robin([item for item in ranked if not item[3]], "borrowed", free)
    for item in ranked:
        if item[0].change.observation.contract_ticker not in taken:
            stats[item[0].pool]["discarded"] += 1
    return selected, stats


def select_candidates_v2(
    changes: Sequence[ContractChange],
    *,
    session_date: date,
    policy: SelectorPolicy,
    baseline: Baseline | None,
    trailing: Mapping[str, Trailing] | None = None,
    bound_quote: Collection[str] = (),
    bound_trade: Collection[str] = (),
    monitored: Collection[str] = (),
    stock_signal: Collection[str] = (),
    retained: Mapping[str, int] | None = None,
    retention_windows: int = 6,
    incomplete_underlyings: Collection[str] = (),
    relative_compare=None,
) -> Selection:
    """This window's candidates under the v2 policy. Same contract as `options_broad_scan.select_candidates`:
    `retained` in, the next window's `retained` out; monitored legs, stock-signal contracts, quote-only top-ups and
    retained candidates are added outside the pools. `relative_compare` (G106 RB8 RECORD, W11; None = OFF: nothing
    is collected and the measurement has no new key): called once with every (change, trailing) the route could
    evaluate, its result goes to `measurement["relative_baseline_compare"]`; it never changes a candidate."""
    bound_quote, bound_trade = frozenset(bound_quote), frozenset(bound_trade)
    bound = bound_quote | bound_trade
    monitored, stock_signal = frozenset(monitored), frozenset(stock_signal)
    retained = dict(retained or {})
    trailing = trailing or {}
    incomplete = frozenset(incomplete_underlyings)
    by_ticker = {change.observation.contract_ticker: change for change in changes}
    on = {name for name, mode in policy.routes.items() if mode == "ON"}
    recorded = {name for name, mode in policy.routes.items() if mode == "RECORD"}

    states: dict[str, int] = {}
    outside = {pool: {"contracts": 0, "traded": 0, "volume": 0, "premium": Decimal(0), "unknown": 0,
                      "partial_capture": False} for pool in POOLS}
    route_counts = {name: {"matched": 0, "would_add": 0, "top": []} for name in ROUTES}
    relative_counts: dict[str, int] = {}
    items: list = []
    record_only: list = []
    compared: list | None = None if relative_compare is None else []
    for change in changes:
        states[change.state] = states.get(change.state, 0) + 1
        observation = change.observation
        ticker = observation.contract_ticker
        if ticker in bound:
            continue
        dte = (observation.expiration_date - session_date).days
        profile = policy.profile_of(observation.underlying, dte)
        pool = profile.name if profile.name.startswith("ETF") else "STOCK"
        totals = outside[pool]
        totals["contracts"] += 1
        totals["partial_capture"] = totals["partial_capture"] or observation.underlying in incomplete
        if change.state != DELTA_OK:
            totals["unknown"] += 1
            continue
        if not change.volume:
            continue
        totals["traded"] += 1
        totals["volume"] += change.volume
        totals["premium"] += change.estimated_premium or Decimal(0)
        if compared is not None and policy.routes[SOURCE_RELATIVE] != "OFF":
            trail = trailing.get(ticker)
            if trail is not None and trail.state == "OK":
                compared.append((change, trail))
        match = match_routes(change, policy=policy, baseline=baseline, session_date=session_date,
                             trailing=trailing.get(ticker), counts=relative_counts)
        if match is None:
            continue
        for route in match.routes:
            route_counts[route]["matched"] += 1
        live = tuple(route for route in match.routes if route in on)
        if live:
            suitable, reason = quote_suitability(observation)
            items.append((match, suitable, reason, live == (SOURCE_RELATIVE,)))
        elif any(route in recorded for route in match.routes):
            record_only.append(match)
    # What the RECORD routes would have added: contracts no ON route selected.
    for match in sorted(record_only, key=lambda item: (-item.strength, item.change.observation.contract_ticker)):
        for route in match.routes:
            if route in recorded:
                entry = route_counts[route]
                entry["would_add"] += 1
                if len(entry["top"]) < LISTED:
                    entry["top"].append([match.change.observation.contract_ticker, match.profile,
                                         round(match.strength, 2), match.change.volume,
                                         None if match.relative is None else match.relative.get("v15"),
                                         None if match.relative is None else match.relative.get("v15_level")])

    selected, pool_stats = allocate(items, policy)

    def capabilities(ticker: str) -> tuple[str, ...]:
        return tuple(name for name, has in (
            (CAPABILITY_CHAIN, True), (CAPABILITY_STREAM_QUOTES, ticker in bound_quote),
            (CAPABILITY_STREAM_TRADES, ticker in bound_trade),
        ) if has)

    candidates: dict[str, Candidate] = {}

    def add(ticker: str, source: str, *, rank=None, suitable=None, reason=None, left=None, selector=None) -> None:
        change = by_ticker.get(ticker)
        if change is None or ticker in bound_trade:
            return  # not in this window's chain, or its trades are streamed
        existing = candidates.get(ticker)
        if existing is not None:
            if source not in existing.sources:
                candidates[ticker] = Candidate(
                    ticker, change, existing.sources + (source,), existing.capabilities, existing.dte, existing.group,
                    existing.suitable, existing.unsuitable_reason,
                    existing.rank if rank is None else rank, existing.retained_windows_left,
                    existing.selector if selector is None else selector,
                )
            return
        if suitable is None:
            suitable, reason = quote_suitability(change.observation)
        dte = (change.observation.expiration_date - session_date).days
        candidates[ticker] = Candidate(ticker, change, (source,), capabilities(ticker), dte, dte_group(dte), suitable,
                                       reason, rank, left, selector)

    next_retained: dict[str, int] = {}
    ordered_selected = sorted(selected, key=lambda item: _rank(item[0], item[1]))
    for rank, (match, suitable, reason, _relative_only) in enumerate(ordered_selected, start=1):
        ticker = match.change.observation.contract_ticker
        tag = "ETF" if (policy.instrument_class(match.change.observation.underlying) == "ETF"
                        or match.change.observation.underlying.upper() in policy.sector_etf) else "STOCK"
        selector = {"policy": policy.version, "profile": match.profile, "pool": match.pool, "instrument_tag": tag,
                    "strength": round(match.strength, 3), "routes_matched": list(match.routes),
                    "relative": match.relative}
        for route in match.routes:
            if route in on:
                add(ticker, route, rank=rank, suitable=suitable, reason=reason, selector=selector)
        next_retained[ticker] = retention_windows
    for ticker, left in sorted(retained.items()):
        if ticker in next_retained or left <= 0 or ticker in bound:
            continue
        if ticker in by_ticker:
            add(ticker, SOURCE_RETAINED, left=left - 1)
        if left - 1 > 0:
            next_retained[ticker] = left - 1  # a capture that missed the contract does not end its residence
    for ticker in sorted(monitored):
        add(ticker, SOURCE_MONITORED)
    for ticker in sorted(stock_signal):
        add(ticker, SOURCE_STOCK_SIGNAL)
    for ticker in sorted(bound_quote - bound_trade):
        add(ticker, SOURCE_TOP_UP)

    def share(part, whole) -> float | None:
        return None if not whole else round(float(Decimal(part) / Decimal(whole)), 4)

    def totals(group) -> dict:
        return {"contracts": len(group), "volume": sum(item[0].change.volume or 0 for item in group),
                "premium": sum((item[0].change.estimated_premium or Decimal(0) for item in group), Decimal(0))}

    pools_line = {}
    for pool in POOLS:
        before = totals([item for item in items if item[0].pool == pool])
        after = totals([item for item in selected if item[0].pool == pool])
        totals_outside = outside[pool]
        pools_line[pool] = {
            **pool_stats[pool], "slots": policy.pools[pool].slots,
            "outside": {**totals_outside, "premium": str(totals_outside["premium"])},
            "triggered_volume_share": share(before["volume"], totals_outside["volume"]),
            "triggered_premium_share": share(before["premium"], totals_outside["premium"]),
            "selected_volume_share": share(after["volume"], totals_outside["volume"]),
            "selected_premium_share": share(after["premium"], totals_outside["premium"]),
        }
    all_outside = {key: sum(outside[pool][key] for pool in POOLS)
                   for key in ("contracts", "traded", "volume", "unknown")}
    all_premium = sum((outside[pool]["premium"] for pool in POOLS), Decimal(0))
    before, after = totals(items), totals(selected)
    by_source: dict[str, int] = {}
    for candidate in candidates.values():
        for source in candidate.sources:
            by_source[source] = by_source.get(source, 0) + 1
    measurement = {
        "selector": {"version": policy.version, "sha256": policy.sha256, "routes": dict(sorted(policy.routes.items())),
                     "relative_test": policy.test,
                     "baseline": None if baseline is None else {"version": baseline.version,
                                                                "file_sha256": baseline.file_sha256}},
        "chain_contracts": len(changes), "change_states": dict(sorted(states.items())),
        "outside": {**all_outside, "premium": str(all_premium)},
        "triggered": {**before, "premium": str(before["premium"]),
                      "volume_share": share(before["volume"], all_outside["volume"]),
                      "premium_share": share(before["premium"], all_premium)},
        "selected_after_caps": {**after, "premium": str(after["premium"]),
                                "volume_share": share(after["volume"], all_outside["volume"]),
                                "premium_share": share(after["premium"], all_premium),
                                "zero_dte": sum(1 for item in selected if item[0].dte <= 0),
                                "other": sum(1 for item in selected if item[0].dte > 0)},
        "pools": pools_line,
        "routes": {name: {**entry, "mode": policy.routes[name]} for name, entry in route_counts.items()},
        "relative_inputs": dict(sorted(relative_counts.items())),
        "candidates": len(candidates), "by_source": dict(sorted(by_source.items())),
        "retained_next": len(next_retained),
        "bound": {"quote": len(bound_quote), "trade": len(bound_trade),
                  "quote_only": len(bound_quote - bound_trade),
                  "quote_only_in_chain": sum(1 for ticker in bound_quote - bound_trade if ticker in by_ticker)},
    }
    if compared is not None:
        try:
            measurement["relative_baseline_compare"] = relative_compare(
                compared, policy=policy, legacy=baseline, session_date=session_date)
        except Exception as error:  # noqa: BLE001 - a RECORD comparison never changes the selection
            measurement["relative_baseline_compare"] = {"mode": "RECORD", "status": "FAILED",
                                                        "error": f"{type(error).__name__}: {error}"[:160]}
    ordered = sorted(candidates.values(), key=lambda candidate: candidate.priority)
    return Selection(ordered, measurement, next_retained)


__all__ = [
    "BASELINE_UNAVAILABLE", "Baseline", "Bucket", "POLICY_PATH", "PoolPolicy", "ProfilePolicy", "RouteMatch",
    "SELECTOR_SETTING", "SELECTOR_V1", "SELECTOR_V2", "SelectorPolicy", "Trail", "TrailPoint", "Trailing", "allocate",
    "delta_bin", "load_baseline", "load_policy", "match_routes", "moneyness_bin", "prepare_selector",
    "relative_test", "select_candidates_v2", "selector_baseline", "selector_policy", "selector_version", "slot_of",
    "trailing_activity",
]
