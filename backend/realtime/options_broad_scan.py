"""G106 RB1 / RB2 (Nov 24 2026): versioned chain observations and the broad candidate selector, RECORD only, in the
Options scheduler. Design: docs/g106/G106_REST_BREADTH_DESIGN_20261124.md.

The stream carries ~600 of ~28,000 in-scope contracts; on Nov 24 80-84 % of the chain's 5-minute volume traded outside
them. The chain capture the scheduler already makes at every window sees all of them, but `rt.option_breadth_current`
keeps only the newest row per contract and drops the day block's VWAP and update time. This module:

1. RB1, history. Each capture's rows are compared with the contract's previous observation of the session (in memory).
   A row is appended to `rt.option_breadth_observations` when the contract is first seen or its day block changed (day
   volume or `day.last_updated`); an unchanged contract's state at a later capture is its newest earlier row. No second
   chain fetch: the capture hands its rows over (`advanced_options_breadth.capture_options_breadth(observer=...)`).
2. RB2, selector. Per contract the change between two observations: volume = the day-volume difference; estimated
   premium = (volume x VWAP now - volume x VWAP before) x 100, else the volume change at the quote midpoint, else at the
   last trade. It is an estimate (rounded VWAP, corrections, snapshot timing), and it is labelled with its basis. A
   change is only used when both ends are dated today and at most `maximum_seconds` apart; otherwise the contract's
   change is UNKNOWN with a reason, never zero.
   Candidates are the union of:
   - BROAD_JUMP: outside the bound set, change >= 500 contracts or >= $250k estimated premium;
   - UNUSUAL_PARTICIPATION: outside the bound set, open interest >= 500, day volume >= 3 x open interest, traded this
     interval (U-SCAN's day rule plus current activity);
   - STOCK_SIGNAL: contracts handed in for a live OS1 / OS2 stock signal. G106 RB9 (Nov 25): the scheduler computes
     the live signals itself and chooses their expression contracts (`options_signal_route`, switch
     REALTIME_V3_OPTIONS_SIGNAL_ROUTE); only ON hands them in, OFF and RECORD leave the selection as it was;
   - MONITORED: legs of packages created this session;
   - QUOTE_ONLY_TOP_UP: bound contracts whose trades the stream is not delivering. The slot set cannot say which
     contracts stream trades under the subscription cap (only the gateway knows), so this is inferred: the flow role's
     newest streamed print for the contract is missing or more than 120 s behind the chain's last trade. Each window
     logs the inferred count; the exact set should come from the acquisition once it publishes it;
   - RETAINED: a broad candidate of an earlier window, kept `retention.windows` windows after its last trigger so a
     30-minute recency rule can be evaluated on it.
   The broad candidates are ranked inside each underlying and DTE group (suitable quotes first, then estimated premium,
   volume, ticker) and capped per group, per underlying and overall (0DTE apart). DTE 3-4 is a group like the others:
   discovery does not inherit the retained-flow policy's excluded band. Every window logs what the caps cost: the
   outside volume and premium, the share triggered and the share still selected after the caps.

A candidate carries its data capabilities (CHAIN_SNAPSHOT, STREAM_QUOTES, STREAM_TRADES; REST_TRADES is added by the
targeted pass). Nothing here creates a stream membership.

The Options scheduler always runs the scan (permanent since switch batch 2, Nov 27 2026; was
`REALTIME_V3_OPTIONS_BROAD_SCAN=RECORD`, whose RECORD and ON ran the same capture; the key is ignored now, whatever its
value): observations stored, one `OPTIONS_BROAD_SCAN_RECORD` line per window (`mode` stays "RECORD"), and the candidates
go to the targeted trade pass (`options_rest_trades`), which always runs as well. A window-role lane reads the activity
rows for decisions under its own switch (`REALTIME_V3_OS_ACTIVITY_INPUT`, `advanced_options_activity_input`). It needs
migration 057: without its tables the recorder logs `OPTIONS_BROAD_SCAN_UNAVAILABLE` once and does nothing. Recording
never fails the window or the cycle.
The session's first capture, within 450 s of the open, treats a first sight as a change from zero. After a scheduler
restart the history is seeded from the stored observations, so the first window is not blind.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Callable, Collection, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

from .contracts import canonical_sha256
from .fault_journal import emit_fault

UTC = timezone.utc
EXCHANGE_TIME_ZONE = ZoneInfo("America/New_York")

# The retired key's name, kept only as the label the start line has always carried (it is not read).
BROAD_SCAN_SETTING = "REALTIME_V3_OPTIONS_BROAD_SCAN"
BROAD_SCAN_SETTING_EVENT = "OPTIONS_BROAD_SCAN_SETTING"
BROAD_SCAN_RECORD_EVENT = "OPTIONS_BROAD_SCAN_RECORD"
BROAD_SCAN_FAILED_EVENT = "OPTIONS_BROAD_SCAN_RECORD_FAILED"
BROAD_SCAN_UNAVAILABLE_EVENT = "OPTIONS_BROAD_SCAN_UNAVAILABLE"
FAULT_SERVICE = "options-scheduler"
VERSION = "options-broad-scan-record-v1"
STATEMENT_TIMEOUT = "20s"
LISTED = 30

SOURCE_BROAD_JUMP = "BROAD_JUMP"
SOURCE_UNUSUAL = "UNUSUAL_PARTICIPATION"
SOURCE_STOCK_SIGNAL = "STOCK_SIGNAL"
SOURCE_MONITORED = "MONITORED"
SOURCE_TOP_UP = "QUOTE_ONLY_TOP_UP"
SOURCE_RETAINED = "RETAINED"
# Selector v2 routes (`options_broad_selector`).
SOURCE_RELATIVE = "RELATIVE_ACTIVITY"
SOURCE_LARGE_DAY = "LARGE_DAY"
V1_SOURCES = (SOURCE_MONITORED, SOURCE_STOCK_SIGNAL, SOURCE_TOP_UP, SOURCE_BROAD_JUMP, SOURCE_UNUSUAL,
              SOURCE_RETAINED)
# The order requests are spent in when a window cannot fetch every candidate: required work before discoveries.
SOURCE_PRIORITY = (SOURCE_MONITORED, SOURCE_STOCK_SIGNAL, SOURCE_TOP_UP, SOURCE_BROAD_JUMP, SOURCE_UNUSUAL,
                   SOURCE_LARGE_DAY, SOURCE_RELATIVE, SOURCE_RETAINED)
FRESH_SOURCES = frozenset({SOURCE_BROAD_JUMP, SOURCE_UNUSUAL, SOURCE_LARGE_DAY, SOURCE_RELATIVE})

CAPABILITY_CHAIN = "CHAIN_SNAPSHOT"
CAPABILITY_STREAM_QUOTES = "STREAM_QUOTES"
CAPABILITY_STREAM_TRADES = "STREAM_TRADES"
CAPABILITY_REST_TRADES = "REST_TRADES"

DELTA_OK = "OK"
DELTA_FIRST_SEEN = "FIRST_SEEN"
DELTA_LONG_INTERVAL = "LONG_INTERVAL"
DELTA_STALE_DAY_BLOCK = "STALE_DAY_BLOCK"
DELTA_VOLUME_UNKNOWN = "VOLUME_UNKNOWN"
DELTA_VOLUME_DECREASED = "VOLUME_DECREASED"

PREMIUM_VWAP = "VWAP_DIFFERENCE"
PREMIUM_MID = "QUOTE_MIDPOINT"
PREMIUM_LAST = "LAST_TRADE"
PREMIUM_UNAVAILABLE = "UNAVAILABLE"

POLICY: dict[str, object] = {
    "version": "options-broad-selector-v1",
    "applied": False,
    "interval": {"nominal_seconds": 300, "maximum_seconds": 450},
    # The session's first capture has no previous observation: within 450 s of the open a first sight is a change
    # from zero at the open, so the opening window is not blind.
    "first_capture": {"open_new_york": "09:30", "first_sight_is_change_from_zero_within_seconds": 450},
    "change": {
        "volume": "day volume now - day volume before; a stale (previous-session) block before counts as 0",
        "estimated_premium": "(volume x vwap now - volume x vwap before) x 100, else change x quote midpoint x 100, "
                             "else change x last trade x 100",
        "estimate": True,
        "stale_day_block": "day.last_updated (else the last trade) on a New York date before the session",
    },
    "trigger": {"min_volume": 500, "min_estimated_premium": 250_000},
    # The interval minimum keeps one-lot prints on an already unusual contract from crowding out the jumps (Nov 24
    # 19:02-19:12: 240-252 such contracts per window with a minimum of 1).
    "unusual": {"min_open_interest": 500, "min_volume_oi_ratio": 3, "min_volume_change": 100,
                "min_estimated_premium": 25_000},
    "dte_groups": [[0, 0], [1, 2], [3, 4], [5, 21], [22, 60]],
    "suitability": {"bid_above": 0, "max_spread_fraction_of_mid": 0.25, "max_quote_age_seconds": 120,
                    "min_open_interest": 100},
    "rank": ["suitable first", "estimated premium desc", "volume change desc", "contract_ticker asc"],
    # 0DTE is capped apart from the rest (Nov 24: SPY / QQQ had 20-27 0DTE jumps per window; 3 per group kept
    # 28-29 % of the outside volume against 66-69 % triggered).
    "caps": {"per_underlying_dte_group": 3, "per_underlying": 8, "other_overall": 60,
             "zero_dte_per_underlying": 7, "zero_dte_overall": 20},
    "retention": {"windows": 6},
    "sources": list(V1_SOURCES),
    "bound_trade_members": "not REST candidates: their trades are streamed",
    # Streamed = the stream's newest print is not more than this behind the chain's last trade for the contract.
    "streamed_trades": {"stream_behind_chain_seconds": 120},
}
POLICY_SHA256 = canonical_sha256(POLICY)

_INTERVAL = POLICY["interval"]
_TRIGGER = POLICY["trigger"]
_UNUSUAL = POLICY["unusual"]
_SUITABLE = POLICY["suitability"]
_CAPS = POLICY["caps"]
_RETENTION_WINDOWS = int(POLICY["retention"]["windows"])
_FIRST_CAPTURE_SECONDS = int(POLICY["first_capture"]["first_sight_is_change_from_zero_within_seconds"])
_STREAM_BEHIND_SECONDS = int(POLICY["streamed_trades"]["stream_behind_chain_seconds"])
_DTE_GROUPS = tuple((int(low), int(high)) for low, high in POLICY["dte_groups"])
_CENT = Decimal("0.01")


# ---- the mode on the lines --------------------------------------------------------------------------------------------

class BroadScanMode(str, Enum):
    """The `mode` the scan's lines carry: always RECORD (the scan is permanent since switch batch 2; it was
    REALTIME_V3_OPTIONS_BROAD_SCAN=RECORD, and that key is no longer read)."""

    RECORD = "RECORD"


# ---- observations and changes -----------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Observation:
    contract_ticker: str
    underlying: str
    contract_type: str
    expiration_date: date
    strike_price: Decimal
    day_volume: int | None
    day_vwap: Decimal | None
    day_last_updated: datetime | None
    open_interest: int | None
    last_trade_price: Decimal | None
    last_trade_at: datetime | None
    bid: Decimal | None
    ask: Decimal | None
    quote_at: datetime | None
    underlying_price: Decimal | None
    observed_at: datetime
    capture_id: str
    capture_state: str
    equity_cutoff: datetime
    # The provider's delta and implied volatility at this capture (for the relative baseline's delta buckets). They
    # change at every capture and are not part of the day block: a row is still stored only when the day block changes.
    delta: float | None = None
    implied_volatility: float | None = None

    @property
    def day_block(self) -> tuple:
        return (self.day_volume, self.day_last_updated)

    @property
    def mid(self) -> Decimal | None:
        if self.bid is None or self.ask is None or self.ask < self.bid or self.ask <= 0:
            return None
        return (self.bid + self.ask) / 2


def observation_from_row(row, *, capture_id, capture_state: str, observed_at: datetime,
                         equity_cutoff: datetime) -> Observation:
    """A capture's `BreadthRow` as an observation."""
    return Observation(
        contract_ticker=row.contract_ticker, underlying=row.underlying, contract_type=row.contract_type,
        expiration_date=row.expiration_date, strike_price=row.strike_price, day_volume=row.day_volume,
        day_vwap=getattr(row, "day_vwap", None), day_last_updated=getattr(row, "day_last_updated", None),
        open_interest=row.open_interest, last_trade_price=row.last_trade_price, last_trade_at=row.last_trade_at,
        bid=row.bid, ask=row.ask, quote_at=row.quote_at, underlying_price=row.underlying_price,
        observed_at=observed_at, capture_id=str(capture_id), capture_state=capture_state, equity_cutoff=equity_cutoff,
        delta=getattr(row, "delta", None), implied_volatility=getattr(row, "implied_volatility", None),
    )


def day_block_is_stale(observation: Observation, session_date: date) -> bool | None:
    """True when the day block is a previous session's (the provider does not clear it at the open, G106 OP11); None
    when nothing dates it."""
    at = observation.day_last_updated or observation.last_trade_at
    if at is None:
        return None
    return at.astimezone(EXCHANGE_TIME_ZONE).date() < session_date


def session_day_volume(observation: Observation, session_date: date) -> tuple[int | None, str]:
    """(today's day volume, state): SNAPSHOT, STALE_PRIOR_SESSION (volume 0 today so far) or UNKNOWN."""
    if observation.day_volume is None:
        # The chain sends an empty day block for a contract that has not traded; a last trade dated today without a
        # day block is a contradiction and stays unknown.
        traded_today = (
            observation.last_trade_at is not None
            and observation.last_trade_at.astimezone(EXCHANGE_TIME_ZONE).date() >= session_date
        )
        return (None, "UNKNOWN") if traded_today else (0, "SNAPSHOT")
    stale = day_block_is_stale(observation, session_date)
    if stale is None:
        return None, "UNKNOWN"
    return (0, "STALE_PRIOR_SESSION") if stale else (int(observation.day_volume), "SNAPSHOT")


@dataclass(frozen=True, slots=True)
class ContractChange:
    observation: Observation
    previous: Observation | None
    state: str
    interval_seconds: float | None
    volume: int | None
    estimated_premium: Decimal | None
    premium_basis: str
    day_volume: int | None
    day_volume_state: str

    @property
    def traded(self) -> bool | None:
        """True / False when the change is known, None when it is not."""
        return None if self.state != DELTA_OK else bool(self.volume)


def session_open(session_date: date) -> datetime:
    return datetime(session_date.year, session_date.month, session_date.day, 9, 30,
                    tzinfo=EXCHANGE_TIME_ZONE).astimezone(UTC)


def contract_change(current: Observation, previous: Observation | None, session_date: date, *,
                    first_capture: bool = False) -> ContractChange:
    """The change between a contract's previous observation and this one. Unknown stays unknown. `first_capture`: no
    capture of the session came before this one; a first sight shortly after the open is then a change from zero."""
    day_volume, day_state = session_day_volume(current, session_date)
    if previous is None and first_capture and day_state != "UNKNOWN":
        age = (current.observed_at - session_open(session_date)).total_seconds()
        if 0 <= age <= _FIRST_CAPTURE_SECONDS:
            volume = int(day_volume or 0)
            premium, basis = Decimal(0), PREMIUM_UNAVAILABLE
            if volume:
                price, basis = (current.day_vwap, PREMIUM_VWAP) if current.day_vwap else (
                    (current.mid, PREMIUM_MID) if current.mid is not None else (
                        (current.last_trade_price, PREMIUM_LAST) if current.last_trade_price
                        else (None, PREMIUM_UNAVAILABLE)))
                premium = None if price is None else (Decimal(volume) * price * 100).quantize(_CENT)
            return ContractChange(current, None, DELTA_OK, age, volume, premium, basis, day_volume, day_state)

    def unknown(state: str, *, volume=None, interval=None) -> ContractChange:
        return ContractChange(current, previous, state, interval, volume, None, PREMIUM_UNAVAILABLE, day_volume,
                              day_state)

    if previous is None:
        return unknown(DELTA_FIRST_SEEN)
    interval = (current.observed_at - previous.observed_at).total_seconds()
    if day_state == "UNKNOWN":
        return unknown(DELTA_VOLUME_UNKNOWN, interval=interval)
    if day_state == "STALE_PRIOR_SESSION":
        # Yesterday's block is still shown: no trade yet today as of this capture.
        return ContractChange(current, previous, DELTA_OK if interval <= _INTERVAL["maximum_seconds"]
                              else DELTA_LONG_INTERVAL, interval, 0, Decimal(0), PREMIUM_UNAVAILABLE, 0, day_state)
    before, before_state = session_day_volume(previous, session_date)
    if before_state == "UNKNOWN":
        return unknown(DELTA_VOLUME_UNKNOWN, interval=interval)
    volume = int(day_volume) - int(before)
    if volume < 0:
        return unknown(DELTA_VOLUME_DECREASED, volume=volume, interval=interval)
    if interval > _INTERVAL["maximum_seconds"]:
        return unknown(DELTA_LONG_INTERVAL, volume=volume, interval=interval)
    premium, basis = Decimal(0), PREMIUM_UNAVAILABLE
    if volume:
        premium, basis = None, PREMIUM_UNAVAILABLE
        vwap_now = current.day_vwap
        vwap_before = previous.day_vwap if before_state == "SNAPSHOT" and before else Decimal(0)
        if vwap_now is not None and vwap_now > 0 and (not before or (vwap_before is not None and vwap_before > 0)):
            estimate = (Decimal(day_volume) * vwap_now - Decimal(before) * (vwap_before or Decimal(0))) * 100
            if estimate > 0:
                premium, basis = estimate, PREMIUM_VWAP
        if premium is None:
            price, basis = (current.mid, PREMIUM_MID) if current.mid is not None else (
                (current.last_trade_price, PREMIUM_LAST) if current.last_trade_price else (None, PREMIUM_UNAVAILABLE))
            premium = None if price is None else Decimal(volume) * price * 100
        if premium is not None:
            premium = premium.quantize(_CENT)
    return ContractChange(current, previous, DELTA_OK, interval, volume, premium, basis, day_volume, day_state)


class ChainHistory:
    """The session's newest observation per contract (in memory). `observe` returns the rows to store and every
    contract's change against its previous observation."""

    def __init__(self, trail=None) -> None:
        self.session_date: date | None = None
        self._last: dict[str, Observation] = {}
        self.captures = 0
        # Selector v2 only (`options_broad_selector.Trail`): each contract's last few capture states, for the
        # trailing 15 minutes. None = not kept.
        self.trail = trail

    def reset(self, session_date: date) -> None:
        self.session_date, self._last, self.captures = session_date, {}, 0
        if self.trail is not None:
            self.trail.reset()

    def _track(self, observation: Observation, session_date: date) -> None:
        if self.trail is not None:
            from .options_broad_selector import TrailPoint

            volume, state = session_day_volume(observation, session_date)
            self.trail.add(observation.contract_ticker, TrailPoint(
                observation.observed_at, None if state == "UNKNOWN" else volume, observation.day_vwap))

    def seed(self, observations: Iterable[Observation], session_date: date) -> int:
        """A restart: the session's stored observations become the previous ones (never over a newer one)."""
        if self.session_date != session_date:
            self.reset(session_date)
        count = 0
        for item in observations:
            known = self._last.get(item.contract_ticker)
            if known is None or known.observed_at < item.observed_at:
                self._last[item.contract_ticker] = item
                self._track(item, session_date)
                count += 1
        self.captures += 1 if count else 0
        return count

    def __len__(self) -> int:
        return len(self._last)

    def latest(self, contract_ticker: str) -> Observation | None:
        return self._last.get(contract_ticker)

    def observe(self, observations: Iterable[Observation], session_date: date
                ) -> tuple[list[Observation], list[ContractChange]]:
        if self.session_date != session_date:
            self.reset(session_date)
        store, changes = [], []
        first = not self.captures
        self.captures += 1
        for current in observations:
            previous = self._last.get(current.contract_ticker)
            if previous is not None and current.observed_at <= previous.observed_at:
                continue  # an older or repeated capture never replaces a newer observation
            changes.append(contract_change(current, previous, session_date, first_capture=first))
            if previous is None or previous.day_block != current.day_block:
                store.append(current)
            self._last[current.contract_ticker] = current
            self._track(current, session_date)
        return store, changes


# ---- the selector (pure) ----------------------------------------------------------------------------------------------

def dte_group(dte: int) -> str:
    for low, high in _DTE_GROUPS:
        if low <= dte <= high:
            return str(low) if low == high else f"{low}-{high}"
    return "OTHER"


def quote_suitability(observation: Observation) -> tuple[bool, str | None]:
    """(suitable, reason when not): a two-sided, fresh, reasonably tight quote and some open interest. Used to rank,
    never to exclude."""
    mid = observation.mid
    if observation.bid is None or observation.ask is None or mid is None or not observation.bid > _SUITABLE["bid_above"]:
        return False, "NO_TWO_SIDED_QUOTE"
    if float((observation.ask - observation.bid) / mid) > _SUITABLE["max_spread_fraction_of_mid"]:
        return False, "SPREAD_WIDE"
    if observation.quote_at is None or (
        (observation.observed_at - observation.quote_at).total_seconds() > _SUITABLE["max_quote_age_seconds"]
    ):
        return False, "QUOTE_OLD"
    if (observation.open_interest or 0) < _SUITABLE["min_open_interest"]:
        return False, "OPEN_INTEREST_LOW"
    return True, None


@dataclass(frozen=True, slots=True)
class Candidate:
    contract_ticker: str
    change: ContractChange
    sources: tuple[str, ...]
    capabilities: tuple[str, ...]
    dte: int
    group: str
    suitable: bool
    unsuitable_reason: str | None
    rank: int | None = None
    retained_windows_left: int | None = None
    # Selector v2: the profile, pool, strength, matched routes and the relative test's inputs (None under v1).
    selector: Mapping | None = None

    @property
    def observation(self) -> Observation:
        return self.change.observation

    @property
    def priority(self) -> tuple:
        """Request order: the best source first, then estimated premium, volume change, ticker."""
        best = min(SOURCE_PRIORITY.index(source) for source in self.sources)
        return (best, -(self.change.estimated_premium or Decimal(0)), -(self.change.volume or 0), self.contract_ticker)


@dataclass(slots=True)
class Selection:
    candidates: list[Candidate]
    measurement: dict
    retained: dict[str, int]


def _rank_key(change: ContractChange, suitable: bool) -> tuple:
    return (not suitable, -(change.estimated_premium or Decimal(0)), -(change.volume or 0),
            change.observation.contract_ticker)


def select_candidates(
    changes: Sequence[ContractChange],
    *,
    session_date: date,
    bound_quote: Collection[str] = (),
    bound_trade: Collection[str] = (),
    monitored: Collection[str] = (),
    stock_signal: Collection[str] = (),
    retained: Mapping[str, int] | None = None,
) -> Selection:
    """This window's candidates from the chain changes. `retained`: broad candidates of earlier windows and the
    windows they have left; the returned `retained` is the next window's."""
    bound_quote, bound_trade = frozenset(bound_quote), frozenset(bound_trade)
    bound = bound_quote | bound_trade
    monitored, stock_signal = frozenset(monitored), frozenset(stock_signal)
    retained = dict(retained or {})
    by_ticker = {change.observation.contract_ticker: change for change in changes}

    def capabilities(ticker: str) -> tuple[str, ...]:
        return tuple(name for name, has in (
            (CAPABILITY_CHAIN, True), (CAPABILITY_STREAM_QUOTES, ticker in bound_quote),
            (CAPABILITY_STREAM_TRADES, ticker in bound_trade),
        ) if has)

    states: dict[str, int] = {}
    outside = {"contracts": 0, "traded": 0, "volume": 0, "premium": Decimal(0), "unknown": 0}
    triggered: list[tuple[ContractChange, tuple[str, ...], bool, str | None]] = []
    for change in changes:
        states[change.state] = states.get(change.state, 0) + 1
        ticker = change.observation.contract_ticker
        if ticker in bound:
            continue
        outside["contracts"] += 1
        if change.state != DELTA_OK:
            outside["unknown"] += 1
            continue
        if not change.volume:
            continue
        outside["traded"] += 1
        outside["volume"] += change.volume
        outside["premium"] += change.estimated_premium or Decimal(0)
        sources = []
        if change.volume >= _TRIGGER["min_volume"] or (
            change.estimated_premium is not None and change.estimated_premium >= _TRIGGER["min_estimated_premium"]
        ):
            sources.append(SOURCE_BROAD_JUMP)
        open_interest = change.observation.open_interest or 0
        if (
            open_interest >= _UNUSUAL["min_open_interest"]
            and (change.volume >= _UNUSUAL["min_volume_change"] or (
                change.estimated_premium is not None
                and change.estimated_premium >= _UNUSUAL["min_estimated_premium"]))
            and (change.day_volume or 0) >= _UNUSUAL["min_volume_oi_ratio"] * open_interest
        ):
            sources.append(SOURCE_UNUSUAL)
        if sources:
            suitable, reason = quote_suitability(change.observation)
            triggered.append((change, tuple(sources), suitable, reason))

    # Rank inside each underlying and DTE group, then the caps.
    groups: dict[tuple[str, str], list] = {}
    for item in triggered:
        observation = item[0].observation
        key = (observation.underlying, dte_group((observation.expiration_date - session_date).days))
        groups.setdefault(key, []).append(item)
    per_name: dict[str, list] = {}
    kept: list = []
    for (underlying, group), items in groups.items():
        items.sort(key=lambda item: _rank_key(item[0], item[2]))
        if group == "0":  # 0DTE has its own per-name and overall caps
            kept.extend(items[: _CAPS["zero_dte_per_underlying"]])
        else:
            per_name.setdefault(underlying, []).extend(items[: _CAPS["per_underlying_dte_group"]])
    for underlying, items in per_name.items():
        items.sort(key=lambda item: _rank_key(item[0], item[2]))
        kept.extend(items[: _CAPS["per_underlying"]])
    kept.sort(key=lambda item: _rank_key(item[0], item[2]))
    selected: list = []
    counts = {"zero": 0, "other": 0}
    for item in kept:
        zero = (item[0].observation.expiration_date - session_date).days <= 0
        bucket, cap = ("zero", _CAPS["zero_dte_overall"]) if zero else ("other", _CAPS["other_overall"])
        if counts[bucket] < cap:
            counts[bucket] += 1
            selected.append(item)

    def totals(items) -> dict:
        return {"contracts": len(items), "volume": sum(item[0].volume or 0 for item in items),
                "premium": sum((item[0].estimated_premium or Decimal(0) for item in items), Decimal(0))}

    candidates: dict[str, Candidate] = {}

    def add(ticker: str, source: str, *, rank=None, suitable=None, reason=None, left=None) -> None:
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
                )
            return
        if suitable is None:
            suitable, reason = quote_suitability(change.observation)
        dte = (change.observation.expiration_date - session_date).days
        candidates[ticker] = Candidate(ticker, change, (source,), capabilities(ticker), dte, dte_group(dte), suitable,
                                       reason, rank, left)

    next_retained: dict[str, int] = {}
    for rank, (change, sources, suitable, reason) in enumerate(selected, start=1):
        ticker = change.observation.contract_ticker
        for source in sources:
            add(ticker, source, rank=rank, suitable=suitable, reason=reason)
        next_retained[ticker] = _RETENTION_WINDOWS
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

    before, after = totals(triggered), totals(selected)
    by_source: dict[str, int] = {}
    for candidate in candidates.values():
        for source in candidate.sources:
            by_source[source] = by_source.get(source, 0) + 1
    measurement = {
        "chain_contracts": len(changes), "change_states": dict(sorted(states.items())),
        "outside": {**outside, "premium": str(outside["premium"])},
        "triggered": {**before, "premium": str(before["premium"]),
                      "volume_share": share(before["volume"], outside["volume"]),
                      "premium_share": share(before["premium"], outside["premium"])},
        "selected_after_caps": {**after, "premium": str(after["premium"]),
                                "volume_share": share(after["volume"], outside["volume"]),
                                "premium_share": share(after["premium"], outside["premium"]),
                                "zero_dte": counts["zero"], "other": counts["other"]},
        "candidates": len(candidates), "by_source": dict(sorted(by_source.items())),
        "retained_next": len(next_retained),
        "bound": {"quote": len(bound_quote), "trade": len(bound_trade),
                  "quote_only": len(bound_quote - bound_trade),
                  "quote_only_in_chain": sum(1 for ticker in bound_quote - bound_trade if ticker in by_ticker)},
    }
    ordered = sorted(candidates.values(), key=lambda candidate: candidate.priority)
    return Selection(ordered, measurement, next_retained)


# ---- storage and reads ------------------------------------------------------------------------------------------------

OBSERVATION_COLUMNS = (
    "session_date,contract_ticker,observed_at,capture_id,capture_state,equity_cutoff,underlying,contract_type,"
    "expiration_date,strike_price,day_volume,day_vwap,day_last_updated,open_interest,last_trade_price,last_trade_at,"
    "bid,ask,quote_at,underlying_price,received_at,delta,implied_volatility"
)
TABLES = ("rt.option_breadth_observations", "rt.option_rest_trade_batches", "rt.option_rest_trades",
          "rt.option_contract_activity", "rt.option_activity_selections")
# The newest batch's candidates with what keeps a broad candidate resident (a restart).
RETAINED_SQL = (
    "SELECT activity.contract_ticker,activity.sources,activity.detail->>'retained_windows_left' AS left_windows,"
    "batch.equity_cutoff FROM rt.option_contract_activity AS activity "
    "JOIN rt.option_rest_trade_batches AS batch ON batch.session_date=activity.session_date "
    "AND batch.batch_id=activity.batch_id "
    "WHERE activity.session_date=%s AND batch.batch_sequence=("
    "SELECT max(batch_sequence) FROM rt.option_rest_trade_batches WHERE session_date=%s AND equity_cutoff<%s)"
)
MEMBERS_SQL = (
    "SELECT contract.contract_ticker,member.channel FROM rt.slot_set_current AS current "
    "JOIN rt.slot_set_members AS member ON member.cohort_id=current.cohort_id AND member.version=current.version "
    "JOIN rt.instruments AS instrument ON instrument.instrument_id=member.instrument_id "
    "JOIN ref.option_contracts AS contract ON contract.contract_id=instrument.contract_id "
    "WHERE current.cohort_id=%s"
)
# The slot set gives every bound contract a T and a Q member; which contracts really stream trades under the
# subscription cap is known only inside the gateway process. So the trade capability is observed: the flow role writes
# a volume checkpoint at a contract's first streamed print.
STREAMED_TRADES_SQL = (
    "SELECT contract_ticker,last_event_time FROM rt.option_volume_checkpoints "
    "WHERE cohort_id=%s AND session_date=%s AND last_event_time IS NOT NULL"
)
SEED_SQL = (
    "SELECT DISTINCT ON (contract_ticker) contract_ticker,underlying,contract_type,expiration_date,strike_price,"
    "day_volume,day_vwap,day_last_updated,open_interest,last_trade_price,last_trade_at,bid,ask,quote_at,"
    "underlying_price,observed_at,capture_id::text,capture_state,equity_cutoff,"
    "delta::double precision,implied_volatility::double precision "
    "FROM rt.option_breadth_observations WHERE session_date=%s AND observed_at<%s "
    "ORDER BY contract_ticker,observed_at DESC"
)
SEED_CAPTURES_SQL = (
    "SELECT underlying,max(observed_at) AS seen_at FROM rt.option_breadth_captures "
    "WHERE session_date=%s AND state='COMPLETE' AND observed_at<%s GROUP BY underlying"
)
MONITORED_SQL = (
    "SELECT DISTINCT leg.contract_ticker FROM rt.option_packages AS package "
    "JOIN rt.option_package_legs AS leg USING (candidate_id) "
    "WHERE package.created_at>=%s AND package.created_at<%s"
)


def ensure_session_partitions_cursor(cursor, session_date: date) -> int:
    """Ask for the session's partitions of the five relations (they are kept 14 days in daily partitions; the
    maintenance loop creates them ahead, this makes the first write of a session independent of it). The function
    is the owner's (SECURITY DEFINER) and creates only what is missing."""
    created = 0
    for name in TABLES:
        cursor.execute("SELECT rt.ensure_partitions(%s, %s)", (name, session_date))
        row = cursor.fetchone()
        created += int((next(iter(row.values())) if isinstance(row, Mapping) else row[0]) or 0)
    return created


def read_retained_cursor(cursor, *, session_date: date, equity_cutoff: datetime,
                         window_seconds: int = 300) -> dict[str, int]:
    """The broad candidates still resident at `equity_cutoff`, rebuilt from the newest committed batch before it (a
    restart): a candidate that triggered there has the full residence, a retained one what it had left, both less
    the windows that passed without a batch."""
    cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
    cursor.execute(RETAINED_SQL, (session_date, session_date, equity_cutoff))
    retained: dict[str, int] = {}
    for row in cursor.fetchall():
        ticker, sources, left, batch_cutoff = (
            (row["contract_ticker"], row["sources"], row["left_windows"], row["equity_cutoff"])
            if isinstance(row, Mapping) else row)
        missed = max(0, int((equity_cutoff - batch_cutoff).total_seconds() // window_seconds) - 1)
        if FRESH_SOURCES.intersection(sources):
            remaining = _RETENTION_WINDOWS
        elif SOURCE_RETAINED in sources and left is not None:
            remaining = int(left)
        else:
            continue
        if remaining - missed > 0:
            retained[str(ticker)] = remaining - missed
    return retained


TRAIL_CAPTURES_SQL = (
    "SELECT underlying,observed_at FROM rt.option_breadth_captures WHERE session_date=%s AND state='COMPLETE' "
    "AND observed_at<%s AND observed_at>=%s ORDER BY underlying,observed_at DESC"
)
# A contract's row is stored only when its day block changes, so its newest row at or before a capture of its
# underlying is its state at that capture.
TRAIL_STATE_SQL = (
    "SELECT DISTINCT ON (o.contract_ticker) o.contract_ticker,c.at,o.day_volume,o.day_vwap,o.day_last_updated,"
    "o.last_trade_at FROM rt.option_breadth_observations AS o "
    "JOIN (VALUES %s) AS c(underlying,at) ON c.underlying=o.underlying "
    "WHERE o.session_date={session} AND o.observed_at<=c.at ORDER BY o.contract_ticker,o.observed_at DESC"
)


def read_trail_cursor(cursor, *, session_date: date, before: datetime, lookback_seconds: int = 1100,
                      rounds: int = 4) -> dict[str, list]:
    """Each contract's state at its underlying's last few COMPLETE captures before `before` (a restart): the trailing
    15 minutes are then known in the first window, not three windows later. Returns ticker -> [(at, today's volume or
    None, vwap)] oldest first."""
    from types import SimpleNamespace

    from psycopg2.extras import execute_values

    cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
    cursor.execute(TRAIL_CAPTURES_SQL, (session_date, before, before - timedelta(seconds=lookback_seconds)))
    by_round: list[list[tuple]] = [[] for _ in range(rounds)]
    seen: dict[str, int] = {}
    for row in cursor.fetchall():
        underlying, at = (row["underlying"], row["observed_at"]) if isinstance(row, Mapping) else (row[0], row[1])
        index = seen.get(str(underlying), 0)
        if index < rounds:
            by_round[index].append((str(underlying), at))
            seen[str(underlying)] = index + 1
    session = cursor.mogrify("%s", (session_date,)).decode()
    trail: dict[str, list] = {}
    for captures in reversed(by_round):  # oldest round first
        if not captures:
            continue
        rows = execute_values(cursor, TRAIL_STATE_SQL.format(session=session), captures,
                              template="(%s,%s::timestamptz)", fetch=True)
        for row in rows or ():
            ticker, at, day_volume, vwap, updated, last_trade_at = (
                tuple(row.values()) if isinstance(row, Mapping) else tuple(row))
            volume, state = session_day_volume(
                SimpleNamespace(day_volume=day_volume, day_last_updated=updated, last_trade_at=last_trade_at),
                session_date)
            trail.setdefault(str(ticker), []).append((at, None if state == "UNKNOWN" else volume, vwap))
    return trail


def tables_available_cursor(cursor) -> list[str]:
    """The migration 057 relations that are missing (empty = RECORD can run)."""
    cursor.execute("SELECT name FROM unnest(%s::text[]) AS name WHERE to_regclass(name) IS NULL", (list(TABLES),))
    return [str(row[0] if not isinstance(row, Mapping) else row["name"]) for row in cursor.fetchall()]


def persist_observations_cursor(cursor, observations: Sequence[Observation], *, session_date: date,
                                received_at: datetime) -> int:
    if not observations:
        return 0
    from psycopg2.extras import execute_values

    execute_values(
        cursor,
        f"INSERT INTO rt.option_breadth_observations ({OBSERVATION_COLUMNS}) VALUES %s "
        "ON CONFLICT (session_date,contract_ticker,observed_at) DO NOTHING",
        [
            (session_date, item.contract_ticker, item.observed_at, item.capture_id, item.capture_state,
             item.equity_cutoff, item.underlying, item.contract_type, item.expiration_date, item.strike_price,
             item.day_volume, item.day_vwap, item.day_last_updated, item.open_interest, item.last_trade_price,
             item.last_trade_at, item.bid, item.ask, item.quote_at, item.underlying_price,
             max(received_at, item.observed_at), item.delta, item.implied_volatility)
            for item in observations
        ],
        page_size=1000,
    )
    return len(observations)


def _first(row, name: str, index: int = 0):
    return row[name] if isinstance(row, Mapping) else row[index]


def read_seed_cursor(cursor, *, session_date: date, before: datetime) -> list[Observation]:
    """The session's newest stored observation per contract, for a restart. A row is stored only when the day block
    changed, so its contract was last seen, unchanged, at its underlying's newest COMPLETE capture: that time becomes
    the seed's observation time."""
    cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
    cursor.execute(SEED_CAPTURES_SQL, (session_date, before))
    seen = {}
    for row in cursor.fetchall():
        underlying, at = (row["underlying"], row["seen_at"]) if isinstance(row, Mapping) else (row[0], row[1])
        seen[str(underlying)] = at
    cursor.execute(SEED_SQL, (session_date, before))
    names = Observation.__slots__
    seeded = []
    for row in cursor.fetchall():
        values = dict(zip(names, row.values() if isinstance(row, Mapping) else row))
        newest = seen.get(str(values["underlying"]))
        if newest is not None and newest > values["observed_at"]:
            values["observed_at"] = newest
        seeded.append(Observation(**values))
    return seeded


def streamed_contracts(stream_times: Mapping[str, datetime], latest: Callable[[str], Observation | None]) -> set[str]:
    """Bound contracts whose trades the stream is delivering: the stream's newest print is not behind the chain's
    last trade by more than the policy allows. A contract the stream has never printed, or one it stopped printing
    while the chain keeps trading, is not in the set (it becomes a QUOTE_ONLY_TOP_UP)."""
    streamed = set()
    for ticker, stream_at in stream_times.items():
        observation = latest(ticker)
        chain_at = None if observation is None else observation.last_trade_at
        if chain_at is None or stream_at >= chain_at - timedelta(seconds=_STREAM_BEHIND_SECONDS):
            streamed.add(ticker)
    return streamed


def read_bound_sets_cursor(cursor, *, cohort_id, session_date: date
                           ) -> tuple[set[str], dict[str, datetime], set[str]]:
    """(bound contracts, the stream's newest print time per bound contract that has one, monitored legs)."""
    cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
    cursor.execute(MEMBERS_SQL, (str(cohort_id),))
    quote = {str(_first(row, "contract_ticker", 0)).strip().upper() for row in cursor.fetchall()}
    cursor.execute(STREAMED_TRADES_SQL, (str(cohort_id), session_date))
    trade = {}
    for row in cursor.fetchall():
        ticker = str(_first(row, "contract_ticker", 0)).strip().upper()
        if ticker in quote:
            trade[ticker] = row["last_event_time"] if isinstance(row, Mapping) else row[1]
    day_start = datetime(session_date.year, session_date.month, session_date.day, tzinfo=UTC)
    cursor.execute(MONITORED_SQL, (day_start, day_start + timedelta(days=1)))
    monitored = {str(_first(row, "contract_ticker", 0)).strip().upper() for row in cursor.fetchall()}
    return quote, trade, monitored


# ---- the recorder -----------------------------------------------------------------------------------------------------

def _print_line(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_slot_rotation import _print_line as print_line

    print_line(event, document)


def _candidate_line(candidate: Candidate) -> list:
    change = candidate.change
    return [
        candidate.contract_ticker, candidate.dte, "+".join(candidate.sources), change.state, change.volume,
        None if change.estimated_premium is None else str(change.estimated_premium), change.premium_basis,
        change.day_volume, candidate.observation.open_interest, candidate.suitable, candidate.unsuitable_reason,
        candidate.rank,
    ]


CANDIDATE_COLUMNS = ("contract", "dte", "sources", "change", "volume", "premium", "basis", "day_volume", "oi",
                     "suitable", "why", "rank")


@dataclass(slots=True)
class _WindowBuffer:
    equity_cutoff: datetime | None = None
    observations: list = field(default_factory=list)
    captures: dict = field(default_factory=dict)


class BroadScanRecorder:
    """The scheduler's broad scan: one per process. `observe_capture` is the chain capture's observer; `record_window`
    runs after the capture and the other RECORD lanes."""

    def __init__(
        self,
        *,
        rest_trades=None,
        emit: Callable[[str, Mapping[str, object]], None] = _print_line,
        fault: Callable[..., object] = emit_fault,
        selector: str = "V1",
        selector_policy=None,
        selector_baseline=None,
        signal_route=None,
        relative_compare=None,
    ) -> None:
        self.mode = BroadScanMode.RECORD
        self.rest_trades = rest_trades
        # G106 RB9: the STOCK_SIGNAL route (`options_signal_route.start_signal_route`); None when its switch is OFF,
        # and then nothing below changes (no read, no line, the selector call as before).
        self.signal_route = signal_route
        self._emit, self._fault = emit, fault
        # REALTIME_V3_OPTIONS_BROAD_SELECTOR: V1 = `select_candidates` below, exactly as before; V2 =
        # `options_broad_selector.select_candidates_v2` with its policy file and baseline.
        self.selector = selector
        self._selector_policy, self._selector_baseline = selector_policy, selector_baseline
        # G106 RB8 (W11): the own-baseline RECORD comparison (`options_relative_baseline`); None when
        # REALTIME_V3_OPTIONS_RELATIVE_BASELINE is OFF, and then the selector call and every line are as before.
        self._relative_compare = relative_compare
        trail = None
        if selector != "V1":
            from .options_broad_selector import Trail

            trail = Trail()
        self.history = ChainHistory(trail)
        self._buffer = _WindowBuffer()
        self._retained: dict[str, int] = {}
        self._session: date | None = None
        self._available: bool | None = None

    def start(self) -> None:
        # The start line keeps its RECORD form (the pass policy, the selector and the trade pass it announces).
        document = {
            "mode": self.mode.value, "setting": BROAD_SCAN_SETTING, "version": VERSION, "applied": False,
            "policy": POLICY, "policy_sha256": POLICY_SHA256,
            "rest_trades": None if self.rest_trades is None else self.rest_trades.mode.value,
            "selector": self.selector,
            "selector_policy": None if self._selector_policy is None else self._selector_policy.document,
            "selector_policy_sha256": None if self._selector_policy is None else self._selector_policy.sha256,
            "selector_baseline": None if self._selector_baseline is None else {
                "version": self._selector_baseline.version, "file_sha256": self._selector_baseline.file_sha256,
                "content_sha256": self._selector_baseline.content_sha256, "buckets": len(self._selector_baseline)},
        }
        if self._relative_compare is not None:  # RB8 RECORD only: OFF adds nothing to the start line
            document["relative_baseline_compare"] = self._relative_compare.start_document()
        self._safe_emit(BROAD_SCAN_SETTING_EVENT, document)

    # -- the capture's observer ---------------------------------------------------------------------------------------
    def observe_capture(self, captured, *, capture_id, started_at, observed_at, equity_cutoff) -> None:
        """Called by the chain capture after each underlying is stored. Memory only; never raises."""
        try:
            if self._buffer.equity_cutoff != equity_cutoff:
                self._buffer = _WindowBuffer(equity_cutoff=equity_cutoff)
            self._buffer.captures[captured.underlying] = {"state": captured.state, "capture_id": str(capture_id),
                                                          "contracts": len(captured.rows)}
            if captured.state not in ("COMPLETE", "PARTIAL") or not captured.rows:
                return
            self._buffer.observations.extend(
                observation_from_row(row, capture_id=capture_id, capture_state=captured.state,
                                     observed_at=observed_at, equity_cutoff=equity_cutoff)
                for row in captured.rows)
        except Exception as error:  # noqa: BLE001 - the capture never fails here
            self._buffer.captures[getattr(captured, "underlying", "?")] = {
                "state": "OBSERVER_FAILED", "reason": f"{type(error).__name__}: {error}"[:160]}

    # -- the window ---------------------------------------------------------------------------------------------------
    def record_window(self, provider, *, session_date: date, equity_cutoff: datetime, window_id: str | None,
                      cohort_id, clock: Callable[[], datetime], rest_context: Mapping[str, object] | None = None,
                      signal_context: Mapping[str, object] | None = None,
                      ) -> dict[str, object] | None:
        """Store the window's observations, select, log, and hand the candidates to the targeted trade pass.
        `signal_context`: what the RB9 signal route reads with (given only when that route is on). Never raises."""
        started = time.monotonic()
        try:
            return self._record(provider, session_date=session_date, equity_cutoff=equity_cutoff,
                                window_id=window_id, cohort_id=cohort_id, clock=clock,
                                rest_context=rest_context, started=started, signal_context=signal_context)
        except Exception as error:  # noqa: BLE001 - recording never fails the cycle
            detail = f"{type(error).__name__}: {error}"[:300]
            self._safe_emit(BROAD_SCAN_FAILED_EVENT, {
                "mode": self.mode.value, "error": detail, "session": str(session_date),
                "equity_cutoff": str(equity_cutoff), "window_id": window_id, "applied": False})
            self._safe_fault(
                kind="OPTIONS_BROAD_SCAN_RECORD_FAILED", severity="DEGRADED", recoverable=True, action="SKIP_WINDOW",
                service=FAULT_SERVICE, key=type(error).__name__,
                message=f"options broad scan record failed at {equity_cutoff}: {detail}"[:300],
                context={"session": str(session_date), "equity_cutoff": str(equity_cutoff)},
            )
            return {"status": "FAILED", "mode": self.mode.value, "reason": detail[:160],
                    "seconds": round(time.monotonic() - started, 3)}
        finally:
            self._buffer = _WindowBuffer()

    def _record(self, provider, *, session_date, equity_cutoff, window_id, cohort_id, clock, rest_context, started,
                signal_context=None):
        from .database_access_v2 import APP_ROLE

        if self._available is None:
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                missing = tables_available_cursor(unit.cursor)
            self._available = not missing
            if missing:
                self._safe_emit(BROAD_SCAN_UNAVAILABLE_EVENT, {
                    "mode": self.mode.value, "reason": "MIGRATION_057_NOT_APPLIED", "missing": missing})
        if not self._available:
            return {"status": "UNAVAILABLE", "mode": self.mode.value, "reason": "MIGRATION_057_NOT_APPLIED"}
        restored = None
        if self._session != session_date:
            self._session, self._retained = session_date, {}
            # The first window of the session in this process. The session's partitions (independent of the
            # maintenance loop), and after a restart the broad candidates still resident, from the newest committed
            # batch: without them a candidate that no longer triggers would be dropped before its residence ends.
            try:
                with provider.transaction(APP_ROLE) as unit:
                    ensure_session_partitions_cursor(unit.cursor, session_date)
            except Exception:  # noqa: BLE001 - a missing partition then fails the insert, which is reported
                pass
            try:
                with provider.transaction(APP_ROLE, read_only=True) as unit:
                    self._retained = read_retained_cursor(unit.cursor, session_date=session_date,
                                                          equity_cutoff=equity_cutoff)
                restored = len(self._retained)
            except Exception as error:  # noqa: BLE001 - the scan runs without them
                restored = f"FAILED:{type(error).__name__}"
        buffer = self._buffer if self._buffer.equity_cutoff == equity_cutoff else _WindowBuffer(equity_cutoff)
        seeded = None
        trail_restored = None
        if self.history.session_date != session_date and buffer.observations:
            # The first window of the session in this process: after a restart the stored observations are the
            # previous ones, so the window is not blind.
            earliest = min(item.observed_at for item in buffer.observations)
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                seeded = self.history.seed(
                    read_seed_cursor(unit.cursor, session_date=session_date, before=earliest), session_date)
            if self.history.trail is not None and seeded:
                # Selector v2 after a restart: the states at the last few captures, for the trailing 15 minutes.
                try:
                    from .options_broad_selector import TrailPoint

                    with provider.transaction(APP_ROLE, read_only=True) as unit:
                        states = read_trail_cursor(unit.cursor, session_date=session_date, before=earliest)
                    for ticker, points in states.items():
                        for at, volume, vwap in points:
                            self.history.trail.add(ticker, TrailPoint(at, volume, vwap))
                    trail_restored = len(states)
                except Exception as error:  # noqa: BLE001 - the relative route is unavailable for three windows
                    trail_restored = f"FAILED:{type(error).__name__}"
        to_store, changes = self.history.observe(buffer.observations, session_date)
        with provider.transaction(APP_ROLE) as unit:
            stored = persist_observations_cursor(unit.cursor, to_store, session_date=session_date,
                                                 received_at=clock())
        with provider.transaction(APP_ROLE, read_only=True) as unit:
            quote, stream_times, monitored = read_bound_sets_cursor(unit.cursor, cohort_id=cohort_id,
                                                                    session_date=session_date)
        trade = streamed_contracts(stream_times, self.history.latest)
        # G106 RB9: the live OS1 / OS2 signals and their expression contracts (never raises). Only ON hands the
        # contracts to the selector; OFF (no route) and RECORD call it exactly as before.
        route = None
        signal_request = {}
        if self.signal_route is not None:
            route = self.signal_route.prepare(provider, session_date=session_date, equity_cutoff=equity_cutoff,
                                              changes=changes, bound_quote=quote, bound_trade=trade,
                                              context=signal_context)
            if route.mode.value == "ON":
                signal_request = {"stock_signal": route.stock_signal}
        if self.selector == "V1":
            selection = select_candidates(
                changes, session_date=session_date, bound_quote=quote, bound_trade=trade, monitored=monitored,
                retained=self._retained, **signal_request,
            )
        else:
            from .options_broad_selector import select_candidates_v2, trailing_activity

            policy = self._selector_policy
            bound = quote | trade
            trailing = {}
            for change in changes:
                ticker = change.observation.contract_ticker
                if ticker not in bound and change.state == DELTA_OK and change.volume:
                    trailing[ticker] = trailing_activity(
                        self.history.trail.points(ticker), policy=policy, session_date=session_date,
                        mid=change.observation.mid, last=change.observation.last_trade_price)
            selection = select_candidates_v2(
                changes, session_date=session_date, policy=policy, baseline=self._selector_baseline,
                trailing=trailing, bound_quote=quote, bound_trade=trade, monitored=monitored,
                retained=self._retained, retention_windows=_RETENTION_WINDOWS,
                incomplete_underlyings={name for name, item in buffer.captures.items()
                                        if item.get("state") != "COMPLETE"},
                **signal_request,
                **({} if self._relative_compare is None else {"relative_compare": self._relative_compare}),
            )
            if trail_restored is not None:
                selection.measurement["trail_restored"] = trail_restored
        selection.measurement["bound"].update(
            stream_printed=len(stream_times), stream_behind_chain=len(stream_times) - len(trade))
        if seeded is not None:
            selection.measurement["seeded_from_store"] = seeded
        if restored is not None:
            selection.measurement["retained_restored"] = restored
        self._retained = selection.retained
        document = {
            "mode": self.mode.value, "session": str(session_date), "equity_cutoff": equity_cutoff.isoformat(),
            "window_id": window_id, "version": VERSION, "policy_sha256": POLICY_SHA256, "applied": False,
            "selector_version": self.selector,
            "captures": {state: sum(1 for item in buffer.captures.values() if item.get("state") == state)
                         for state in sorted({str(item.get("state")) for item in buffer.captures.values()})},
            "observations_stored": stored, "history_contracts": len(self.history), **selection.measurement,
            "columns": list(CANDIDATE_COLUMNS),
            "listed": [_candidate_line(candidate) for candidate in selection.candidates
                       if candidate.rank is not None][:LISTED],
            # How long after the Equity cutoff this window's scan ran (cycle timing against the next window).
            "cutoff_age_seconds": round((clock() - equity_cutoff).total_seconds(), 1),
            "seconds": round(time.monotonic() - started, 3),
        }
        self._emit(BROAD_SCAN_RECORD_EVENT, document)
        result = {
            "status": "RECORDED", "mode": self.mode.value, "applied": False, "observations_stored": stored,
            "candidates": len(selection.candidates),
            "selected_after_caps": selection.measurement["selected_after_caps"]["contracts"],
            "seconds": document["seconds"],
        }
        if route is not None:
            result["signal_route"] = self.signal_route.finish(
                route, selection=selection, window_id=window_id, changes=changes,
                coverage=getattr(self.rest_trades, "coverage", None))
        if self.rest_trades is not None and rest_context is not None:
            result["rest_trades"] = self.rest_trades.run_window(
                provider, session_date=session_date, equity_cutoff=equity_cutoff, window_id=window_id,
                candidates=selection.candidates, clock=clock, **rest_context,
            )
        return result

    def _safe_emit(self, event, document) -> None:
        try:
            self._emit(event, document)
        except Exception:  # noqa: BLE001
            pass

    def _safe_fault(self, **kwargs) -> None:
        try:
            self._fault(**kwargs)
        except Exception:  # noqa: BLE001
            pass


def start_broad_scan(**kwargs) -> BroadScanRecorder:
    """The scheduler's start: the recorder, after its start line (always: the scan is permanent since switch batch 2;
    a REALTIME_V3_OPTIONS_BROAD_SCAN value still set is ignored)."""
    if "selector" not in kwargs:
        from .options_broad_selector import SELECTOR_V2, prepare_selector, selector_baseline, selector_policy

        kwargs["selector"] = prepare_selector()
        if kwargs["selector"] == SELECTOR_V2:
            kwargs.setdefault("selector_policy", selector_policy())
            kwargs.setdefault("selector_baseline", selector_baseline())
            # G106 RB8 (W11): REALTIME_V3_OPTIONS_RELATIVE_BASELINE; OFF = None (nothing read, nothing passed).
            from .options_relative_baseline import start_relative_baseline_compare

            compare = start_relative_baseline_compare()
            if compare is not None:
                kwargs.setdefault("relative_compare", compare)
        else:
            # Validated whatever the selector (an invalid value or ON stops the service at start); V1 has no route.
            from .options_relative_baseline import relative_baseline_mode

            relative_baseline_mode()
    recorder = BroadScanRecorder(**kwargs)
    recorder.start()
    return recorder


__all__ = [
    "BROAD_SCAN_RECORD_EVENT", "BROAD_SCAN_SETTING", "BroadScanMode", "BroadScanRecorder", "Candidate",
    "ChainHistory", "ContractChange", "Observation", "POLICY", "POLICY_SHA256", "Selection",
    "contract_change", "observation_from_row", "select_candidates", "start_broad_scan",
]
