"""G106 G-SQUEEZE (Nov 23 2026): a 5-minute gamma-squeeze detector on the Options window, RECORD only.

What it observes (user, Nov 23, built as a strategy detector, record-only first): aggressive buying of short-dated
out-of-the-money calls (0-5 calendar DTE, strike above spot within `max_otm_pct`), bought at the ask in multi-print
clusters with premium far above the contract's own baseline, while the stock is moving up and spot is at or through the
call wall of the dealer gamma profile. Dealers who sold those calls hedge by buying stock as it rises toward and through
the strikes: the squeeze. The spec's < 50 ms version is not realistic on this stack (docs/g106/G106_PLAN_20261112.md:
the window runs every 5 minutes on a session journal); this is the 5-minute variant on the streamed (watched) contracts.

Per window (cutoff c, window (c - 5 min, c]), in two stages so the window's time stays small:
1. in memory: every watched 0-5 DTE OTM call; its 5-minute volume estimate = cumulative volume of the window's rolling
   state minus that of the previous window's rolling checkpoint (one read of that checkpoint per window, the row F0DTE
   reads for its spot); pre-filter: estimate >= the floor and >= `prefilter_multiple` x the contract's average 5-minute
   volume since the open; the top `max_journal_contracts` by estimated premium go to stage 2;
2. the session journal (F0DTE's read: every print and quote of the contract in the window, a print placed against the
   quote before its millisecond, the flow role's aggression and condition rules) gives the exact tally: prints, volume,
   premium at the ask / bid, and the exchanges of the volume-eligible single-leg prints (sweep-like: >= 2 exchanges
   inside one second).
A contract is a BOUGHT cluster when: window volume >= max(`surge_multiple` x its average 5-minute volume before the
window, the floor); window premium >= the floor; bought (at-ask premium >= `aggressor_dominance` x at-bid premium and >=
the minimum); >= `min_prints` prints. Per name with a cluster: the stock move over the 5 minutes (rolling spot now vs
the previous checkpoint's) and the gamma context of the window's chain capture (the alert-context lane's read and the
levels recorder's `levels_document`: call wall, gamma flip, GEX sign, regime at spot, 0DTE gamma share), for at most
`max_context_names` names (by bought premium). Verdict per name: SQUEEZE_SETUP (cluster, stock up >=
`min_stock_move_bp`, spot within `near_wall_pct` below the call wall or at most `broken_wall_pct` through it) or
SQUEEZE_FLOW (the cluster without every confirmation, with the reasons). The page's dealer convention
(DEALER_LONG_CALLS_SHORT_PUTS) labels most names NEGATIVE_GAMMA (88% of Nov 20's records), so the GEX sign is recorded,
never used: the squeeze premise is that dealers are short the calls the clusters bought, which the convention cannot
see. Fields: the free float and the short
interest as the window's reference state holds them (today both UNAVAILABLE: no stored free float for the 16 names, no
short-interest source; no new provider request in v1). Strategy expression (a candidate, never a package): long the top
bought call at the cutoff ask; a call debit vertical selling the watched call of the same expiry at the call wall (or
the next watched strike above) at the cutoff bid.

`REALTIME_V3_GSQUEEZE` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, no line (byte for byte today) |
| RECORD | after the window's run: one read of the previous rolling checkpoint, the journal read of at most
           `max_journal_contracts` contracts (time budget), the capture read of at most `max_context_names` names; one
           `GSQUEEZE_RECORD {json}` line per window (< 15,000 bytes); nothing is written, nothing reads it |
ON is refused (no consumer exists), like any other value: the window service refuses to start. Never fails the window:
any error is one `GSQUEEZE_RECORD_FAILED {json}` line.
"""
from __future__ import annotations

import json
import math
import os
import sqlite3
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence
from uuid import UUID

from .contracts import canonical_sha256

UTC = timezone.utc

GSQUEEZE_SETTING = "REALTIME_V3_GSQUEEZE"
GSQUEEZE_SETTING_EVENT = "GSQUEEZE_SETTING"
GSQUEEZE_RECORD_EVENT = "GSQUEEZE_RECORD"
GSQUEEZE_RECORD_FAILED_EVENT = "GSQUEEZE_RECORD_FAILED"
VERSION = "gsqueeze-record-v1"
LINE_BYTE_LIMIT = 15_000
STATEMENT_TIMEOUT_MS = 2000
SQUEEZE_SETUP, SQUEEZE_FLOW = "SQUEEZE_SETUP", "SQUEEZE_FLOW"
AMPLIFYING, NOT_AT_WALL, UNAVAILABLE = "AT_CALL_WALL", "NOT_AT_CALL_WALL", "UNAVAILABLE"
_LISTED_CONTRACTS = 16


@dataclass(frozen=True)
class GsqueezePolicy:
    """The lane's thresholds; each value's reason is in `POLICY_REASONS` and DESIGN.md (strategy-detectors-20261123)."""

    version: str = VERSION
    window_minutes: int = 5
    skip_first_minutes: int = 15
    max_dte: int = 5
    max_otm_pct: float = 10.0
    prefilter_multiple: float = 4.0
    prefilter_premium_fraction: float = 0.5
    surge_multiple: float = 5.0
    min_window_volume_index: int = 500
    min_window_volume_stock: int = 200
    min_window_premium_index: int = 100_000
    min_window_premium_stock: int = 50_000
    aggressor_dominance: float = 2.0
    min_bought_premium_index: int = 50_000
    min_bought_premium_stock: int = 25_000
    min_prints: int = 5
    sweep_span_ms: int = 1000
    sweep_min_exchanges: int = 2
    max_journal_contracts: int = 6
    journal_budget_seconds: float = 0.5
    min_stock_move_bp: float = 10.0
    near_wall_pct: float = 2.0
    broken_wall_pct: float = 1.0
    max_context_names: int = 2
    index_underlyings: tuple = ("IWM", "QQQ", "SPY")
    applied: bool = False
    execution_permission: bool = False

    def is_index(self, underlyer: str) -> bool:
        return underlyer.upper() in self.index_underlyings


POLICY_REASONS = {
    "max_dte": "the user's spec: 0-5 DTE calls (dealer gamma of a short-dated strike is the largest per contract)",
    "max_otm_pct": "a squeeze buys strikes the stock can reach; farther wings are lottery tickets, not hedge pressure",
    "prefilter_multiple": "stage 1 only bounds the journal read: 4x vs the final 5x leaves 20% for the estimate's error",
    "prefilter_premium_fraction": "stage 1 drops a marked contract whose estimated premium is under half the floor",
    "surge_multiple": "aggressive buying: 5x the contract's own 5-minute average (F0DTE uses 3x for a 0DTE burst)",
    "min_window_premium": "F0DTE's floors ($100k index ETFs / $50k single stocks): less moves no dealer",
    "aggressor_dominance": "F0DTE's 2x at-ask over at-bid (1.5x doubled F0DTE's count and thinned its outcome, Nov 18)",
    "min_prints": "a multi-print cluster, not one negotiated block",
    "sweep_span_ms": "a sweep splits one order across exchanges within milliseconds; 1 s tolerates feed timing",
    "max_journal_contracts": "bounds the journal read: a near-the-money 0DTE contract is 5-18k events in 5 minutes",
    "journal_budget_seconds": "the window's cost bound; contracts are read best first, the rest are BUDGET",
    "min_stock_move_bp": "the stock must be moving up over the same 5 minutes (10 bp is above the quote noise)",
    "near_wall_pct": "dealer hedging concentrates at the call wall; within 2% the stock is pressing on it",
    "broken_wall_pct": "just through the wall (<= 1%) is the acceleration phase of a squeeze",
    "max_context_names": "the capture read and levels cost ~0.1 s per name; at most 2 per window",
}


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    document = {**asdict(GsqueezePolicy()), "reasons": POLICY_REASONS,
                "prints": "session journal, F0DTE fold (quote before the print's millisecond, aggression_v1)",
                "gamma_context": "alert-context capture read + levels_document (OV1 page, weight oi, scope all)",
                "convention_use": "GEX sign recorded, not used (DEALER_LONG_CALLS_SHORT_PUTS cannot see a squeeze)",
                "verdicts": {SQUEEZE_SETUP: "cluster + stock up + at/through the call wall",
                             SQUEEZE_FLOW: "the cluster without every confirmation"}}
    return document, canonical_sha256(document)


class GsqueezeMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_gsqueeze_mode(raw: object) -> GsqueezeMode:
    if isinstance(raw, GsqueezeMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{GSQUEEZE_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or GsqueezeMode.OFF.value
    if value == "ON":
        raise ValueError(f"{GSQUEEZE_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: G-SQUEEZE is a "
                         "record-only strategy detector, nothing acts on it)")
    try:
        return GsqueezeMode(value)
    except ValueError:
        raise ValueError(f"{GSQUEEZE_SETTING} must be OFF or RECORD, not {raw!r}") from None


def gsqueeze_mode(environ: Mapping[str, str] | None = None) -> GsqueezeMode:
    """`REALTIME_V3_GSQUEEZE`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_gsqueeze_mode((os.environ if environ is None else environ).get(GSQUEEZE_SETTING))


def prepare_gsqueeze(environ: Mapping[str, str] | None = None) -> GsqueezeMode:
    """The window service's start check (raises when invalid); RECORD logs its setting line and loads the modules the
    first window would otherwise load."""
    mode = gsqueeze_mode(environ)
    if mode is GsqueezeMode.RECORD:
        try:
            from options.analytics import gamma_exposure  # noqa: F401

            from . import advanced_options_alert_context, advanced_options_f0dte, options_exposure_read  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


def log_gsqueeze_setting(mode: GsqueezeMode) -> None:
    if mode is GsqueezeMode.OFF:
        return
    try:
        document, sha = policy()
        _emit(GSQUEEZE_SETTING_EVENT, {"mode": mode.value, "setting": GSQUEEZE_SETTING, "version": VERSION,
                                       "applied": False, "policy": document, "policy_sha256": sha})
    except Exception:  # noqa: BLE001
        pass


# ---- inputs ----------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class WatchedCall:
    instrument_id: int
    contract_id: int
    catalog_version_id: int
    contract_ticker: str
    underlyer: str
    strike: Decimal
    expiration_date: date
    multiplier: int = 100


@dataclass
class ExchangeStats:
    prints: int = 0
    exchanges: int = 0
    max_exchanges_in_span: int = 0


def _f(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _round(value, digits=4):
    return None if value is None else round(float(value), digits)


def _tick_spots(ticks: Iterable) -> dict[str, Decimal]:
    """underlyer -> spot from rolling underlying ticks (objects, F0DTE's `_tick_price`) or their stored JSON."""
    from .advanced_options_f0dte import _tick_price

    spots: dict[str, Decimal] = {}
    for tick in ticks or ():
        if isinstance(tick, Mapping):
            evidence = tick.get("evidence") or {}
            if evidence.get("ticker") and evidence.get("price") is not None:
                spots[str(evidence["ticker"]).upper()] = Decimal(str(evidence["price"]))
            continue
        price = _tick_price(tick)
        if price is not None:
            spots[str(tick.ticker).upper()] = price
    return spots


def _volumes(rows: Iterable) -> tuple[dict[str, int], set[str]]:
    """ticker -> cumulative volume, and the tickers whose baseline is not complete, from rolling contract volumes
    (objects or their stored JSON)."""
    from .option_flow.volume import COMPLETE_BASELINES

    complete = {str(getattr(item, "value", item)) for item in COMPLETE_BASELINES}
    volumes: dict[str, int] = {}
    incomplete: set[str] = set()
    for row in rows or ():
        if isinstance(row, Mapping):
            checkpoint = row.get("checkpoint") or {}
            ticker, volume, completeness = (checkpoint.get("contract_ticker"), checkpoint.get("cumulative_volume"),
                                            row.get("completeness"))
        else:
            ticker, volume, completeness = (row.checkpoint.contract_ticker, row.checkpoint.cumulative_volume,
                                            row.completeness)
        if ticker is None or volume is None:
            continue
        ticker = str(ticker).upper()
        volumes[ticker] = int(volume)
        if str(getattr(completeness, "value", completeness)) not in complete:
            incomplete.add(ticker)
    return volumes, incomplete


# ---- stage 1 (pure) --------------------------------------------------------------------------------------------------

def stage_one(calls: Sequence[WatchedCall], *, session_date: date, session_open: datetime, cutoff: datetime,
              spot: Mapping[str, Decimal], volumes: Mapping[str, int], previous: Mapping[str, int] | None,
              gap_seconds: float | None, incomplete: set[str], mids: Mapping[int, float],
              policy_value: GsqueezePolicy) -> tuple[list[dict], dict]:
    """(the contracts for the journal, ranked and capped; counts). Each candidate: the call, its estimated window
    volume and the average 5-minute volume before the window."""
    window = timedelta(minutes=policy_value.window_minutes)
    prior_windows = max(int((cutoff - window - session_open) / window), 1)
    counts = {"calls_in_scope": 0, "no_spot": 0, "baseline_incomplete": 0, "no_previous": 0, "below_floor": 0,
              "below_multiple": 0, "below_premium": 0, "passed": 0}
    passed = []
    scale = 1.0 if not gap_seconds or gap_seconds <= 0 else policy_value.window_minutes * 60.0 / gap_seconds
    for call in calls:
        dte = (call.expiration_date - session_date).days
        price = spot.get(call.underlyer)
        if not 0 <= dte <= policy_value.max_dte:
            continue
        if price is None:
            counts["no_spot"] += 1
            continue
        otm = (float(call.strike) / float(price) - 1.0) * 100.0
        if not 0.0 < otm <= policy_value.max_otm_pct:
            continue
        counts["calls_in_scope"] += 1
        if call.contract_ticker in incomplete or call.contract_ticker not in volumes:
            counts["baseline_incomplete"] += 1
            continue
        if previous is None or call.contract_ticker not in previous:
            counts["no_previous"] += 1
            continue
        now = volumes[call.contract_ticker]
        estimate = max(now - previous[call.contract_ticker], 0) * scale
        average = max(now - estimate, 0) / prior_windows
        floor = (policy_value.min_window_volume_index if policy_value.is_index(call.underlyer)
                 else policy_value.min_window_volume_stock)
        if estimate < floor:
            counts["below_floor"] += 1
            continue
        if estimate < policy_value.prefilter_multiple * average:
            counts["below_multiple"] += 1
            continue
        mid = mids.get(call.instrument_id)
        premium_floor = (policy_value.min_window_premium_index if policy_value.is_index(call.underlyer)
                         else policy_value.min_window_premium_stock)
        if mid and estimate * mid * call.multiplier < policy_value.prefilter_premium_fraction * premium_floor:
            counts["below_premium"] += 1
            continue
        counts["passed"] += 1
        passed.append({"call": call, "dte": dte, "otm_pct": round(otm, 3), "estimate": round(estimate, 1),
                       "average_before": round(average, 1), "day_volume": now, "spot": price,
                       "est_premium": estimate * (mids.get(call.instrument_id) or 0.0) * call.multiplier})
    passed.sort(key=lambda item: (-item["est_premium"], -item["estimate"], item["call"].contract_ticker))
    counts["journal"] = min(len(passed), policy_value.max_journal_contracts)
    return passed[: policy_value.max_journal_contracts], {**counts, "prior_windows": prior_windows}


# ---- stage 2: the journal (F0DTE's fold, plus the exchanges of the prints) -------------------------------------------

_EVENTS_SQL = (
    "SELECT event_offset,event_kind,source_timestamp,price_text,size_text,bid_text,ask_text,conditions_json,exchange "
    "FROM normalized_events INDEXED BY idx_normalized_event_instrument_time "
    "WHERE instrument_id=? AND source_timestamp>? AND source_timestamp<=? {barrier}"
    "ORDER BY source_timestamp,event_offset"
)
_QUOTE_LOOKBACK_MS = 60_000


class SqueezePrintsUnavailable(RuntimeError):
    pass


def exchange_stats(prints: Sequence[tuple[int, int]], *, span_ms: int) -> ExchangeStats:
    """(ms, exchange) of the window's eligible single-leg prints -> distinct exchanges and the most distinct exchanges
    inside any `span_ms` (pure)."""
    ordered = sorted(prints)
    best = 0
    start = 0
    seen: dict[int, int] = {}
    for end, (ms, exchange) in enumerate(ordered):
        seen[exchange] = seen.get(exchange, 0) + 1
        while ordered[start][0] < ms - span_ms:
            old = ordered[start][1]
            seen[old] -= 1
            if not seen[old]:
                del seen[old]
            start += 1
        best = max(best, len(seen))
    return ExchangeStats(prints=len(ordered), exchanges=len({exchange for _ms, exchange in ordered}),
                         max_exchanges_in_span=best)


def read_squeeze_tallies(path: str | Path, *, calls: Sequence[WatchedCall], window_start: datetime,
                         window_end: datetime, barrier_offset: int | None, journal_generation: UUID | None,
                         semantics=None, policy_value: GsqueezePolicy,
                         connect: Callable[..., sqlite3.Connection] | None = None) -> tuple[dict, dict, dict]:
    """Per contract: the F0DTE tally of (window_start, window_end] and the exchange stats; read stats. Raises
    SqueezePrintsUnavailable when the journal cannot be read (missing, other generation, over budget)."""
    from .advanced_options_f0dte import F0DTE_POLICY, JournalEvent, _decimal, _verdict, fold_contract_events

    started = time.perf_counter()
    journal = Path(path)
    if connect is None:
        from .journal import _connect

        if not journal.is_file():
            raise SqueezePrintsUnavailable("JOURNAL_FILE_MISSING")
        connect = lambda: _connect(journal, timeout_seconds=5.0, read_only=True)  # noqa: E731
    over_budget = False

    def _budget() -> int:
        nonlocal over_budget
        over_budget = time.perf_counter() - started > policy_value.journal_budget_seconds
        return 1 if over_budget else 0

    start_ms, end_ms = int(window_start.timestamp() * 1000), int(window_end.timestamp() * 1000)
    statement = _EVENTS_SQL.format(barrier="" if barrier_offset is None else "AND event_offset<=? ")
    tallies, stats = {}, {}
    skipped: list[str] = []
    events_read = 0
    connection = None
    try:
        connection = connect()
        connection.set_progress_handler(_budget, 10_000)
        row = connection.execute("SELECT journal_generation FROM journal_metadata WHERE singleton=1").fetchone()
        if journal_generation is not None and (row is None or UUID(str(row[0])) != journal_generation):
            raise SqueezePrintsUnavailable("JOURNAL_GENERATION_MISMATCH")
        for call in calls:
            if time.perf_counter() - started > policy_value.journal_budget_seconds:
                skipped.append(call.contract_ticker)
                continue
            parameters = (call.instrument_id, start_ms - _QUOTE_LOOKBACK_MS, end_ms) + (
                () if barrier_offset is None else (barrier_offset,))
            events, prints = [], []
            try:
                rows = list(connection.execute(statement, parameters))
            except sqlite3.OperationalError:
                if not over_budget:
                    raise
                skipped.append(call.contract_ticker)  # interrupted by the budget: this contract and the rest
                continue
            for offset, kind, ms, price, size, bid, ask, conditions, exchange in rows:
                events_read += 1
                if kind == "Q":
                    events.append(JournalEvent(offset=offset, kind="Q", ms=ms, bid=_decimal(bid), ask=_decimal(ask)))
                elif kind == "T":
                    size_value = _decimal(size)
                    codes = tuple(int(code) for code in json.loads(conditions or "[]"))
                    events.append(JournalEvent(offset=offset, kind="T", ms=ms, price=_decimal(price),
                                               size=None if size_value is None else int(size_value), conditions=codes))
                    eligible, multi_leg, _negotiated = _verdict(semantics, codes)
                    if start_ms < ms <= end_ms and eligible and not multi_leg and exchange is not None and size_value:
                        prints.append((int(ms), int(exchange)))
            tallies[call.contract_ticker] = fold_contract_events(
                events, windows=((start_ms, end_ms),), multiplier=call.multiplier, semantics=semantics,
                policy=F0DTE_POLICY)[0]
            stats[call.contract_ticker] = exchange_stats(prints, span_ms=policy_value.sweep_span_ms)
    except SqueezePrintsUnavailable:
        raise
    except (sqlite3.Error, OSError, ValueError, KeyError, TypeError) as error:
        if over_budget:
            budget = policy_value.journal_budget_seconds
            raise SqueezePrintsUnavailable(f"READ_TIME_BUDGET_EXCEEDED:{budget}s") from error
        raise SqueezePrintsUnavailable(f"{type(error).__name__}:{error}"[:200]) from error
    finally:
        if connection is not None:
            try:
                connection.set_progress_handler(None, 0)
                connection.close()
            except Exception:  # noqa: BLE001
                pass
    return tallies, stats, {"events_read": events_read, "read_ms": round((time.perf_counter() - started) * 1000, 1),
                            "budget_skipped": skipped}


# ---- the rule (pure) -------------------------------------------------------------------------------------------------

def classify_aggressor(tally, *, index: bool, policy_value: GsqueezePolicy) -> str:
    """BOUGHT / SOLD / UNCLEAR from the at-ask and at-bid premium (F0DTE's rule with this lane's numbers)."""
    if tally is None or tally.inputs_reason is not None:
        return "UNCLEAR"
    minimum = policy_value.min_bought_premium_index if index else policy_value.min_bought_premium_stock
    ask, bid = float(tally.ask_premium), float(tally.bid_premium)
    for side, mine, other in (("BOUGHT", ask, bid), ("SOLD", bid, ask)):
        if mine > other and mine >= policy_value.aggressor_dominance * other and mine >= minimum and mine > 0:
            return side
    return "UNCLEAR"


def evaluate_contracts(candidates: Sequence[dict], tallies: Mapping, stats: Mapping, *,
                       prints_reason: str | None, prior_windows: int, policy_value: GsqueezePolicy,
                       skipped: Iterable[str] = ()) -> list[dict]:
    """Each stage-2 contract with its tally, verdict (BOUGHT_CLUSTER or REJECTED) and reasons."""
    out = []
    skipped = frozenset(skipped)
    for item in candidates:
        call = item["call"]
        index = policy_value.is_index(call.underlyer)
        tally = None if prints_reason is not None else tallies.get(call.contract_ticker)
        exchanges = stats.get(call.contract_ticker) or ExchangeStats()
        reasons = []
        entry = {
            "contract": call.contract_ticker, "underlyer": call.underlyer, "strike": float(call.strike),
            "expiry": str(call.expiration_date), "dte": item["dte"], "otm_pct": item["otm_pct"],
            "estimate": item["estimate"], "day_volume": item["day_volume"],
        }
        if tally is None or tally.inputs_reason is not None:
            reason = "GSQ_JOURNAL_BUDGET" if call.contract_ticker in skipped else "GSQ_PRINTS_UNAVAILABLE"
            entry.update({"verdict": "REJECTED", "reasons": [reason]})
            out.append(entry)
            continue
        average = max(item["day_volume"] - tally.volume, 0) / max(prior_windows, 1)
        floor = policy_value.min_window_volume_index if index else policy_value.min_window_volume_stock
        threshold = max(math.ceil(policy_value.surge_multiple * average), floor)
        premium_floor = policy_value.min_window_premium_index if index else policy_value.min_window_premium_stock
        aggressor = classify_aggressor(tally, index=index, policy_value=policy_value)
        if tally.trades == 0:
            reasons.append("GSQ_NO_PRINTS")
        if tally.volume < threshold:
            reasons.append("GSQ_SURGE_BELOW")
        if float(tally.premium) < premium_floor:
            reasons.append("GSQ_PREMIUM_BELOW")
        if aggressor != "BOUGHT":
            reasons.append("GSQ_SOLD" if aggressor == "SOLD" else "GSQ_AGGRESSOR_UNCLEAR")
        if tally.trades < policy_value.min_prints:
            reasons.append("GSQ_FEW_PRINTS")
        entry.update({
            "prints": tally.trades, "volume": tally.volume, "average_before": round(average, 1),
            "surge": None if not average else round(tally.volume / average, 2), "threshold": threshold,
            "premium": int(round(float(tally.premium))), "ask_premium": int(round(float(tally.ask_premium))),
            "bid_premium": int(round(float(tally.bid_premium))), "aggressor": aggressor,
            "exchanges": exchanges.exchanges, "max_exchanges_1s": exchanges.max_exchanges_in_span,
            "sweep_like": exchanges.max_exchanges_in_span >= policy_value.sweep_min_exchanges,
            "last_price": None if tally.last_price is None else float(tally.last_price),
            "verdict": "REJECTED" if reasons else "BOUGHT_CLUSTER", "reasons": reasons,
        })
        out.append(entry)
    out.sort(key=lambda entry: (entry["verdict"] != "BOUGHT_CLUSTER", -(entry.get("ask_premium") or 0),
                                entry["contract"]))
    return out


def gamma_context(levels: Mapping | None, *, policy_value: GsqueezePolicy, strikes: Sequence[float] = ()) -> dict:
    """The squeeze's view of one capture's levels (`levels_document`): pressure on the call wall (pure)."""
    if not levels or not levels.get("available"):
        return {"state": UNAVAILABLE, "reason": None if not levels else levels.get("reason")}
    wall, wall_pct = levels.get("call_wall"), levels.get("call_wall_pct")
    spot = _f(levels.get("spot"))
    near = wall_pct is not None and 0.0 <= float(wall_pct) <= policy_value.near_wall_pct
    broken = wall_pct is not None and -policy_value.broken_wall_pct <= float(wall_pct) < 0.0
    at_wall = [strike for strike in strikes if wall is not None and spot
               and abs(float(strike) - float(wall)) / spot * 100.0 <= 1.0]
    return {
        "state": AMPLIFYING if (near or broken) else NOT_AT_WALL,
        "call_wall": wall, "call_wall_pct": wall_pct, "pressing": near, "through": broken,
        "bought_at_wall": bool(at_wall), "flip": levels.get("flip"), "flip_pct": levels.get("flip_pct"),
        "spot_vs_flip": levels.get("spot_vs_flip"), "gex_sign": levels.get("gex_sign"),
        "regime_at_spot": levels.get("regime_at_spot"), "zero_dte_share": levels.get("zero_dte_share"),
        "peak_gamma_strike": levels.get("peak_gamma_strike"), "observed_at": levels.get("observed_at"),
    }


def metric_field(metrics: Iterable, ticker: str, kind: str) -> dict:
    """A reference-state equity metric of a name: value (or None) and availability / reasons."""
    for metric in metrics or ():
        metric_kind = getattr(getattr(metric, "metric_kind", None), "value", getattr(metric, "metric_kind", None))
        if str(getattr(metric, "ticker", "")).upper() == ticker and metric_kind == kind:
            raw = getattr(metric, "availability", None)
            availability = getattr(raw, "value", raw)
            value = getattr(metric, "value", None)
            return {"availability": availability, "value": None if value is None else float(value),
                    "reasons": list(getattr(metric, "reason_codes", ()) or ())}
    return {"availability": "NOT_IN_REFERENCE_STATE", "value": None, "reasons": []}


def evaluate_names(contracts: Sequence[dict], *, spot: Mapping[str, Decimal], spot_before: Mapping[str, Decimal],
                   contexts: Mapping[str, dict], policy_value: GsqueezePolicy) -> list[dict]:
    """Per name with a BOUGHT cluster: the confirmations and the verdict (pure)."""
    names: dict[str, list[dict]] = {}
    for entry in contracts:
        if entry["verdict"] == "BOUGHT_CLUSTER":
            names.setdefault(entry["underlyer"], []).append(entry)
    out = []
    for name, clusters in names.items():
        now, before = spot.get(name), spot_before.get(name)
        move = None if now is None or before is None or not before else float((now - before) / before * 10_000)
        context = contexts.get(name) or {"state": UNAVAILABLE, "reason": "CONTEXT_NOT_READ"}
        reasons = []
        if move is None:
            reasons.append("GSQ_STOCK_MOVE_UNKNOWN")
        elif move < policy_value.min_stock_move_bp:
            reasons.append("GSQ_STOCK_NOT_UP")
        if context["state"] == UNAVAILABLE:
            reasons.append("GSQ_GAMMA_CONTEXT_UNAVAILABLE")
        elif context["state"] != AMPLIFYING:
            reasons.append("GSQ_NOT_AT_CALL_WALL")
        out.append({
            "underlyer": name, "verdict": SQUEEZE_FLOW if reasons else SQUEEZE_SETUP, "reasons": reasons,
            "clusters": len(clusters), "bought_premium": sum(entry["ask_premium"] for entry in clusters),
            "sweep_like": sum(1 for entry in clusters if entry["sweep_like"]),
            "contracts": [entry["contract"] for entry in clusters],
            "spot": None if now is None else float(now), "spot_before": None if before is None else float(before),
            "move_5m_bp": _round(move, 1), "gamma": context,
        })
    out.sort(key=lambda entry: (entry["verdict"] != SQUEEZE_SETUP, -entry["bought_premium"], entry["underlyer"]))
    return out


def structure(name_entry: Mapping, clusters: Sequence[dict], calls: Sequence[WatchedCall],
              quotes: Mapping[int, tuple[float, float]]) -> dict:
    """Long the top bought call at the cutoff ask; a call debit vertical selling the watched call of the same expiry at
    the call wall (or the next watched strike above the long). Unpriced legs are UNAVAILABLE (pure)."""
    top = next((entry for entry in clusters if entry["underlyer"] == name_entry["underlyer"]
                and entry["verdict"] == "BOUGHT_CLUSTER"), None)
    if top is None:
        return {"status": "UNAVAILABLE", "reason": "NO_CLUSTER"}
    by_ticker = {call.contract_ticker: call for call in calls}
    long = by_ticker.get(top["contract"])
    quote = None if long is None else quotes.get(long.instrument_id)
    result: dict[str, object] = {"long_call": top["contract"], "strike": top["strike"], "expiry": top["expiry"],
                                 "price_basis": "CUTOFF_MARKS"}
    if quote is None:
        return {**result, "status": "UNAVAILABLE", "reason": "LONG_UNMARKED"}
    result["long_ask"] = quote[1]
    wall = (name_entry.get("gamma") or {}).get("call_wall")
    same = sorted((call for call in calls if call.underlyer == long.underlyer
                   and call.expiration_date == long.expiration_date and call.strike > long.strike),
                  key=lambda call: call.strike)
    short = None
    if wall is not None and float(wall) > float(long.strike):
        short = next((call for call in same if float(call.strike) >= float(wall)), None)
    if short is None and same:
        short = same[0]
    if short is None:
        return {**result, "status": "OK", "debit_vertical": {"status": "UNAVAILABLE", "reason": "NO_WATCHED_SHORT"}}
    short_quote = quotes.get(short.instrument_id)
    if short_quote is None or not short_quote[0] > 0:
        return {**result, "status": "OK", "debit_vertical": {"status": "UNAVAILABLE", "reason": "SHORT_UNMARKED",
                                                             "short": short.contract_ticker}}
    width = float(short.strike - long.strike)
    debit = quote[1] - short_quote[0]
    return {**result, "status": "OK", "debit_vertical": {
        "status": "OK" if 0 < debit < width else "NOT_A_DEBIT", "short": short.contract_ticker,
        "short_strike": float(short.strike), "short_bid": short_quote[0], "width": round(width, 4),
        "debit": round(debit, 4), "max_gain": round(width - debit, 4),
        "short_at_wall": wall is not None and float(short.strike) >= float(wall)}}


# ---- the window's line -----------------------------------------------------------------------------------------------

def _emit(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_levels import render_line

    print(render_line(event, document, LINE_BYTE_LIMIT), file=sys.stderr, flush=True)


def squeeze_document(*, session_date: date, cutoff: datetime, window_id: str | None, status: str,
                     counts: Mapping | None = None, contracts: Sequence[dict] = (), names: Sequence[dict] = (),
                     read_stats: Mapping | None = None, prints_reason: str | None = None,
                     previous: Mapping | None = None, fields: Mapping | None = None, seconds: Mapping | None = None
                     ) -> dict:
    _document, sha = policy()
    return {
        "contract": VERSION, "mode": GsqueezeMode.RECORD.value, "applied": False, "execution_permission": False,
        "session": str(session_date), "cutoff": cutoff.isoformat(), "window_id": window_id, "status": status,
        "policy_sha256": sha, "previous_checkpoint": dict(previous or {}), "stage1": dict(counts or {}),
        "journal": {"contracts": len(contracts), "reason": prints_reason, **dict(read_stats or {})},
        "setups": [entry["underlyer"] for entry in names if entry["verdict"] == SQUEEZE_SETUP],
        "flows": [entry["underlyer"] for entry in names if entry["verdict"] == SQUEEZE_FLOW],
        "clusters": sum(1 for entry in contracts if entry["verdict"] == "BOUGHT_CLUSTER"),
        "names": list(names), "contracts": list(contracts)[:_LISTED_CONTRACTS],
        "fields": dict(fields or {}), "short_interest": "SHORT_INTEREST_UNAVAILABLE",
        **dict(seconds or {}),
    }


# ---- the window hook -------------------------------------------------------------------------------------------------

_PREVIOUS_SQL = (
    "SELECT state_document->'contract_volumes' AS volumes,state_document->'underlying_ticks' AS ticks,committed_at "
    "FROM rt.advanced_options_rolling_checkpoints WHERE cohort_id=%s AND session_date=%s AND committed_at<%s "
    "AND committed_at>=%s AND state_id<>%s ORDER BY committed_at DESC LIMIT 1"
)
_NO_STATE = "00000000-0000-0000-0000-000000000000"


def _json(value):
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def read_previous(provider, *, cohort_id, session_date: date, cutoff: datetime, committed_at: datetime | None,
                  state_id, window: timedelta) -> dict | None:
    """The previous window's rolling checkpoint: its contract volumes and spots, and when it was committed."""
    from .database_access_v2 import APP_ROLE

    before = committed_at if committed_at is not None else cutoff - window + timedelta(seconds=1)
    with provider.transaction(APP_ROLE, read_only=True, dict_cursor=True) as unit:
        unit.cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT_MS}ms'")
        unit.cursor.execute(_PREVIOUS_SQL, (str(cohort_id), session_date, before, cutoff - 3 * window,
                                            str(state_id or _NO_STATE)))
        row = unit.cursor.fetchone()
    if row is None:
        return None
    volumes, _incomplete = _volumes(_json(row["volumes"]) or ())
    return {"volumes": volumes, "spots": _tick_spots(_json(row["ticks"]) or ()), "committed_at": row["committed_at"]}


def read_contexts(provider, *, session_date: date, equity_cutoff: datetime, names: Sequence[str]) -> dict[str, dict]:
    """name -> levels document of the window's capture (the alert-context lane's read + the levels recorder's
    computation)."""
    from .advanced_options_alert_context import read_captures_cursor
    from .advanced_options_levels import levels_document
    from .database_access_v2 import APP_ROLE

    if not names:
        return {}
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        reads = read_captures_cursor(unit.cursor, session_date=session_date, equity_cutoff=equity_cutoff,
                                     underlyings=names)
    out = {}
    for name, read in reads.items():
        if read.chain is None:
            out[name] = {"available": False, "reason": read.reason}
            continue
        try:
            out[name] = levels_document(read.chain)
        except Exception as error:  # noqa: BLE001 - this name only
            out[name] = {"available": False, "reason": f"COMPUTE:{type(error).__name__}"[:80]}
    return out


@lru_cache(maxsize=4)
def _session_bounds(session_date: date) -> tuple[datetime, datetime]:
    from options.calendar import OptionExchangeCalendar

    calendar = OptionExchangeCalendar()
    return calendar.session_open(session_date), calendar.session_close(session_date)


def _watched_calls(binding) -> list[WatchedCall]:
    calls = []
    for row in binding.enrollment.activity_selection.contracts:
        if str(row.call_put).upper() != "C":
            continue
        calls.append(WatchedCall(
            instrument_id=int(row.instrument_id), contract_id=int(row.contract_id),
            catalog_version_id=int(row.catalog_version_id), contract_ticker=str(row.contract_ticker).upper(),
            underlyer=str(row.underlyer).upper(), strike=Decimal(str(row.strike)),
            expiration_date=row.expiration_date, multiplier=int(Decimal(str(row.multiplier)))))
    return calls


def run_window(*, session_date: date, cutoff: datetime, window_id: str | None, calls: Sequence[WatchedCall],
               spot: Mapping[str, Decimal], volumes: Mapping[str, int], incomplete: set[str],
               quotes: Mapping[int, tuple[float, float]], previous: Mapping | None, committed_at: datetime | None,
               read_tallies: Callable[..., tuple], read_context: Callable[[Sequence[str]], Mapping[str, dict]],
               metrics: Iterable = (), session_bounds: tuple[datetime, datetime] | None = None,
               policy_value: GsqueezePolicy | None = None, clock: Callable[[], float] = time.monotonic) -> dict:
    """One window's evaluation from its inputs (the hook's and the replay's common path). `read_tallies(candidates)`
    -> (tallies, stats, read_stats) or raises SqueezePrintsUnavailable; `read_context(names)` -> name -> levels."""
    policy_value = policy_value or GsqueezePolicy()
    started = clock()
    session_open, session_close = session_bounds or _session_bounds(session_date)
    window = timedelta(minutes=policy_value.window_minutes)
    if not session_open + timedelta(minutes=policy_value.skip_first_minutes) <= cutoff <= session_close:
        return squeeze_document(session_date=session_date, cutoff=cutoff, window_id=window_id, status="OUTSIDE_TIME",
                                seconds={"seconds": round(clock() - started, 3)})
    gap = None
    if previous is not None and committed_at is not None and previous.get("committed_at") is not None:
        gap = (committed_at - previous["committed_at"]).total_seconds()
    mids = {key: (bid + ask) / 2 for key, (bid, ask) in quotes.items()}
    candidates, counts = stage_one(
        calls, session_date=session_date, session_open=session_open, cutoff=cutoff, spot=spot, volumes=volumes,
        previous=None if previous is None else previous.get("volumes"), gap_seconds=gap, incomplete=incomplete,
        mids=mids, policy_value=policy_value)
    stage_seconds = clock() - started
    tallies, stats, read_stats, prints_reason = {}, {}, {}, None
    journal_started = clock()
    if candidates:
        try:
            tallies, stats, read_stats = read_tallies([item["call"] for item in candidates])
        except SqueezePrintsUnavailable as error:
            prints_reason = str(error)[:200]
    journal_seconds = clock() - journal_started
    contracts = evaluate_contracts(candidates, tallies, stats, prints_reason=prints_reason,
                                   prior_windows=counts["prior_windows"], policy_value=policy_value,
                                   skipped=read_stats.get("budget_skipped") or ())
    flagged: dict[str, float] = {}
    for entry in contracts:
        if entry["verdict"] == "BOUGHT_CLUSTER":
            flagged[entry["underlyer"]] = flagged.get(entry["underlyer"], 0) + entry["ask_premium"]
    context_names = sorted(flagged, key=lambda name: (-flagged[name], name))[: policy_value.max_context_names]
    context_started = clock()
    contexts: dict[str, dict] = {}
    if context_names:
        try:
            levels = read_context(context_names)
        except Exception as error:  # noqa: BLE001 - the window is still recorded, without gamma context
            levels = {name: {"available": False, "reason": f"READ:{type(error).__name__}"[:80]}
                      for name in context_names}
        for name in context_names:
            strikes = [entry["strike"] for entry in contracts
                       if entry["underlyer"] == name and entry["verdict"] == "BOUGHT_CLUSTER"]
            contexts[name] = gamma_context(levels.get(name), policy_value=policy_value, strikes=strikes)
    for name in flagged:
        contexts.setdefault(name, {"state": UNAVAILABLE, "reason": "CONTEXT_CAP"})
    context_seconds = clock() - context_started
    names = evaluate_names(contracts, spot=spot, spot_before={} if previous is None else previous.get("spots", {}),
                           contexts=contexts, policy_value=policy_value)
    fields = {}
    for entry in names:
        entry["structure"] = structure(entry, contracts, calls, quotes)
        fields[entry["underlyer"]] = {
            "free_float": metric_field(metrics, entry["underlyer"], "TOTAL_FLOAT"),
            "short_interest": metric_field(metrics, entry["underlyer"], "SHORT_INTEREST_PERCENT"),
        }
    previous_fields = None if previous is None else {
        "committed_at": None if previous.get("committed_at") is None else str(previous["committed_at"]),
        "gap_s": None if gap is None else round(gap, 1)}
    return squeeze_document(
        session_date=session_date, cutoff=cutoff, window_id=window_id,
        status="OK" if previous is not None else "NO_PREVIOUS_CHECKPOINT", counts=counts, contracts=contracts,
        names=names, read_stats=read_stats, prints_reason=prints_reason, previous=previous_fields, fields=fields,
        seconds={"stage1_ms": round(stage_seconds * 1000, 1), "journal_ms": round(journal_seconds * 1000, 1),
                 "context_ms": round(context_seconds * 1000, 1), "seconds": round(clock() - started, 3)})


def record_gsqueeze(*, provider, binding, rolling, marks, reference, flow_environment, barrier_offset: int | None,
                    cutoff: datetime, window_id: str | None = None, environ: Mapping[str, str] | None = None,
                    emit: Callable[[str, Mapping], None] = _emit) -> dict | None:
    """After the window's run (`build_and_run_p8_serial_window`). OFF: None at once (no read, no line). Never raises."""
    try:
        if gsqueeze_mode(environ) is GsqueezeMode.OFF:
            return None
    except Exception:  # noqa: BLE001 - the service refuses to start on an invalid value; never fail a window here
        return None
    started = time.monotonic()
    session_date = None
    try:
        from .advanced_options_f0dte import _semantics

        policy_value = GsqueezePolicy()
        control = binding.enrollment.control_plane
        session_date = control.session_date
        calls = _watched_calls(binding)
        spot = _tick_spots(getattr(rolling, "underlying_ticks", ()) or ())
        volumes, incomplete = _volumes(getattr(rolling, "contract_volumes", ()) or ())
        quotes = {int(mark.instrument_id): (float(mark.bid), float(mark.ask)) for mark in marks or ()}
        committed_at = getattr(rolling, "committed_at", None)
        window = timedelta(minutes=policy_value.window_minutes)
        previous = read_previous(provider, cohort_id=control.cohort_id, session_date=session_date, cutoff=cutoff,
                                 committed_at=committed_at, state_id=getattr(rolling, "state_id", None),
                                 window=window)
        source = getattr(flow_environment, "options_flow_source", None)
        registration = getattr(source, "registration", None)

        def read_tallies(selected):
            if source is None or getattr(source, "path", None) is None:
                raise SqueezePrintsUnavailable("JOURNAL_SOURCE_UNAVAILABLE")
            return read_squeeze_tallies(
                source.path, calls=selected, window_start=cutoff - window, window_end=cutoff,
                barrier_offset=barrier_offset, journal_generation=getattr(registration, "journal_generation", None),
                semantics=_semantics(flow_environment), policy_value=policy_value)

        equity_cutoff = getattr(getattr(binding, "equity_input", None), "equity_cutoff", None) or cutoff
        document = run_window(
            session_date=session_date, cutoff=cutoff, window_id=window_id, calls=calls, spot=spot, volumes=volumes,
            incomplete=incomplete, quotes=quotes, previous=previous, committed_at=committed_at,
            read_tallies=read_tallies,
            read_context=lambda names: read_contexts(provider, session_date=session_date, equity_cutoff=equity_cutoff,
                                                     names=names),
            metrics=getattr(reference, "equity_metrics", ()) or (), policy_value=policy_value)
        document["total_seconds"] = round(time.monotonic() - started, 3)
        emit(GSQUEEZE_RECORD_EVENT, document)
        return {"status": document["status"], "setups": document["setups"], "flows": document["flows"]}
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        try:
            emit(GSQUEEZE_RECORD_FAILED_EVENT, {
                "contract": VERSION, "mode": GsqueezeMode.RECORD.value, "status": "RECORD_FAILED",
                "session": None if session_date is None else str(session_date), "cutoff": str(cutoff),
                "window_id": window_id, "reason": f"{type(error).__name__}: {error}"[:200],
                "seconds": round(time.monotonic() - started, 3)})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "AMPLIFYING", "GSQUEEZE_RECORD_EVENT", "GSQUEEZE_RECORD_FAILED_EVENT", "GSQUEEZE_SETTING",
    "GSQUEEZE_SETTING_EVENT", "GsqueezeMode", "GsqueezePolicy", "NOT_AT_WALL", "POLICY_REASONS", "SQUEEZE_FLOW",
    "SQUEEZE_SETUP", "SqueezePrintsUnavailable", "UNAVAILABLE", "WatchedCall", "classify_aggressor",
    "evaluate_contracts", "evaluate_names", "exchange_stats", "gamma_context", "gsqueeze_mode", "log_gsqueeze_setting",
    "metric_field", "parse_gsqueeze_mode", "policy", "prepare_gsqueeze", "read_contexts", "read_previous",
    "read_squeeze_tallies", "record_gsqueeze", "run_window", "squeeze_document", "stage_one", "structure",
]
