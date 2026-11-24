"""G106 F-SWEEP (D3) and F-BLOCK (D4) (Nov 23 2026): sweep-like print clusters and large single prints on the streamed
Options contracts, RECORD only, on the Options window (discovery catalog model SWEEP_LIKE_CLUSTER).

F-SWEEP (D3), an observation, never an alert: a burst of single-leg prints on one contract, split across several
exchanges within about a second and printed at or through the ask (bought) or at or through the bid (sold), with premium
far above the contract's own baseline. G-SQUEEZE (`advanced_options_gsqueeze`) already finds such clusters on 0-5 DTE
out-of-the-money calls; this lane generalizes its cluster logic to calls AND puts, every DTE in the streamed (watched)
set, strikes within `strike_band_pct` of spot on either side, and requires the multi-exchange signature (G-SQUEEZE only
flags it).
F-BLOCK (D4), an observation, never an alert: one large volume-eligible single-leg print (not multi-leg, not a cross or
floor print) at or through the ask or the bid, placed against the quote stamped before its millisecond (F0DTE's fold
semantics), at least `block_min_size_*` contracts and `block_min_premium_*` of premium (index ETFs vs single stocks).
Both come from ONE journal pass per contract (`read_contract_tallies`: G-SQUEEZE's SQL, budget and F0DTE fold, plus the
largest print per side from the same events). G-SQUEEZE's module is imported, never changed.

Per window (cutoff c, window (c - 5 min, c]), in two stages so the window's time stays small:
1. in memory: every watched contract (call or put) within the strike band; its 5-minute volume estimate = cumulative
   volume of the window's rolling state minus that of the previous window's rolling checkpoint (one read of that
   checkpoint per window, G-SQUEEZE's `read_previous`); baseline = average 5-minute volume since the open. A contract
   passes on the SWEEP rule (estimate >= the floor and >= `prefilter_multiple` x the baseline) or on the BLOCK rule (the
   excess over the baseline >= the block size floor: one big print shows as a volume jump; and the window >=
   `block_only_min_ratio` x the baseline); a marked contract must also reach `prefilter_premium_fraction` of the matching
   premium floor. The top `max_journal_contracts` by estimated premium go to stage 2, sweep-rule passes first; block-only
   passes take at most `max_block_only_contracts` of the slots left, read last under `block_only_budget_seconds`;
2. the session journal: per contract one indexed read of the window's events (+ 60 s of quotes before it), within
   `journal_budget_seconds`: the F0DTE tally (prints, volume, premium at or through the ask / bid), the exchanges of the
   volume-eligible single-leg prints (the most distinct exchanges inside `sweep_span_ms`) and the largest eligible
   single-leg, non-negotiated print at or through each side of the quote.
A contract is a SWEEP_CLUSTER when: >= `sweep_min_exchanges` distinct exchanges inside `sweep_span_ms`; the aggressor
side is BOUGHT (at-ask premium >= `aggressor_dominance` x at-bid premium and >= the side minimum) or SOLD (the mirror);
window premium >= the floor; window volume >= max(`surge_multiple` x its average 5-minute volume before the window, the
floor); >= `min_prints` prints. A side's largest print is a BLOCK when its size and premium reach the tier's floors.
Side and implied direction: CALL_BOUGHT / PUT_SOLD = BULLISH, PUT_BOUGHT / CALL_SOLD = BEARISH (a sold option is the
writer's view; the counterparty is not observable). Per name with a cluster: the bullish and bearish premium, the
name's flow direction (BULLISH / BEARISH / MIXED: the larger side >= `direction_dominance` x the other), the stock's
5-minute move (rolling spot now vs the previous checkpoint's) and whether it agrees (`stock_agrees`: moved >=
`min_stock_move_bp` in the flow's direction); each block carries the same move and agreement for its own direction.
Clusters and blocks carry the window's cutoff bid / ask when the window marked the contract (for an outcome follow-up).

The sweep's exchange count covers every volume-eligible single-leg print of the contract in the window (either side);
the side comes from the premium. Observation only: no alert, no package, no candidate structure, nothing written,
nothing reads it.

`REALTIME_V3_SWEEP_CLUSTER` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, no line (byte for byte today) |
| RECORD | after the window's run (after G-SQUEEZE): one read of the previous rolling checkpoint, the journal read of at
           most `max_journal_contracts` contracts within `journal_budget_seconds`; one `SWEEP_CLUSTER_RECORD {json}`
           line per window (< 15,000 bytes) with both detectors; nothing is written, nothing reads it |
ON is refused (no consumer exists), like any other value: the window service refuses to start. Never fails the window:
any error is one `SWEEP_CLUSTER_RECORD_FAILED {json}` line.
"""
from __future__ import annotations

import json
import math
import os
import sqlite3
import sys
import time
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence
from uuid import UUID

from .contracts import canonical_sha256

UTC = timezone.utc

SWEEP_CLUSTER_SETTING = "REALTIME_V3_SWEEP_CLUSTER"
SWEEP_CLUSTER_SETTING_EVENT = "SWEEP_CLUSTER_SETTING"
SWEEP_CLUSTER_RECORD_EVENT = "SWEEP_CLUSTER_RECORD"
SWEEP_CLUSTER_RECORD_FAILED_EVENT = "SWEEP_CLUSTER_RECORD_FAILED"
VERSION = "sweep-cluster-record-v1"
F_SWEEP = "F-SWEEP (D3)"
F_BLOCK = "F-BLOCK (D4)"
DETECTORS = (F_SWEEP, F_BLOCK)
LINE_BYTE_LIMIT = 15_000
SWEEP_CLUSTER = "SWEEP_CLUSTER"
BLOCK = "BLOCK"
REJECTED = "REJECTED"
BULLISH, BEARISH, MIXED = "BULLISH", "BEARISH", "MIXED"
SIDES = ("CALL_BOUGHT", "CALL_SOLD", "PUT_BOUGHT", "PUT_SOLD")
ASK, BID = "ASK", "BID"
_DIRECTION = {"CALL_BOUGHT": 1, "PUT_SOLD": 1, "PUT_BOUGHT": -1, "CALL_SOLD": -1}
_LISTED_CONTRACTS = 16
_LISTED_BLOCKS = 16


@dataclass(frozen=True)
class SweepClusterPolicy:
    """The lane's thresholds; each value's reason is in `POLICY_REASONS` and DESIGN_SWEEP_CLUSTER.md. The attribute
    names G-SQUEEZE's shared functions read (`aggressor_dominance`, `min_bought_premium_*`, `sweep_span_ms`,
    `journal_budget_seconds`) mean the same here; `min_bought_premium_*` is the minimum of the dominant side, bought or
    sold."""

    version: str = VERSION
    window_minutes: int = 5
    skip_first_minutes: int = 15
    strike_band_pct: float = 10.0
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
    sweep_min_exchanges: int = 3
    block_min_size_index: int = 250
    block_min_size_stock: int = 200
    block_min_premium_index: int = 250_000
    block_min_premium_stock: int = 100_000
    block_only_min_ratio: float = 2.0
    max_block_only_contracts: int = 2
    block_only_budget_seconds: float = 0.15
    max_journal_contracts: int = 8
    journal_budget_seconds: float = 0.5
    direction_dominance: float = 2.0
    min_stock_move_bp: float = 5.0
    index_underlyings: tuple = ("IWM", "QQQ", "SPY")
    applied: bool = False
    execution_permission: bool = False

    def is_index(self, underlyer: str) -> bool:
        return underlyer.upper() in self.index_underlyings

    def block_floors(self, underlyer: str) -> tuple[int, int]:
        if self.is_index(underlyer):
            return self.block_min_size_index, self.block_min_premium_index
        return self.block_min_size_stock, self.block_min_premium_stock


POLICY_REASONS = {
    "strike_band_pct": "the streamed set holds strikes near spot; beyond +/-10% a print is a lottery ticket or deep-ITM "
                       "stock replacement, not directional urgency",
    "skip_first_minutes": "G-SQUEEZE's: the first windows have no baseline (the average needs earlier windows)",
    "prefilter_multiple": "stage 1 only bounds the journal read: 4x vs the final 5x leaves 20% for the estimate's error",
    "prefilter_premium_fraction": "stage 1 drops a marked contract whose estimated premium is under half the floor",
    "surge_multiple": "G-SQUEEZE's 5x the contract's own 5-minute average: a burst, not the contract's normal tape",
    "min_window_volume": "G-SQUEEZE's floors (500 index ETFs / 200 single stocks): smaller bursts are retail noise",
    "min_window_premium": "F0DTE's / G-SQUEEZE's floors ($100k index ETFs / $50k single stocks)",
    "aggressor_dominance": "F0DTE's 2x one side over the other (1.5x doubled F0DTE's count and thinned its outcome)",
    "min_bought_premium": "G-SQUEEZE's minimum of the dominant side ($50k index / $25k stock), bought or sold",
    "min_prints": "a multi-print cluster, not one negotiated block",
    "sweep_span_ms": "a sweep splits one order across exchanges within milliseconds; 1 s tolerates feed timing",
    "sweep_min_exchanges": "3 distinct exchanges inside 1 s: 2 happens by chance on a busy contract; G-SQUEEZE's "
                           "Nov 18-20 bought clusters had 2-20 (8 of 10 had >= 5)",
    "block_min_size": "250 contracts on SPY / QQQ / IWM, 200 on single stocks: the Nov 18-20 replay's largest one-side "
                      "electronic print per read contract-window had size p90 249 (index, n 345) / 230 (stock, n 424)",
    "block_min_premium": "$250k index / $100k stock: premium p95 of those prints was $180k (index) / $100k (stock), "
                         "p99 $562k / $699k; the floor keeps cheap 0DTE and wing prints out (size alone is not money)",
    "block_stage_one": "a block passes stage 1 on its excess over the baseline (one print of N contracts adds N), so a "
                       "liquid contract's normal tape does not pass on size alone; sweep-rule passes are read first, "
                       "block-only passes take the slots and budget left (F-BLOCK never displaces F-SWEEP)",
    "block_only_min_ratio": "a block-only pass also needs the window at >= 2x the contract's baseline: on Nov 18-20 the "
                            "block-only reads found 7 blocks in 468 reads; the 3 lost at 2x sat on contracts trading "
                            "1.3-1.4x their baseline (NVDA / MU 0-1 DTE, where a 1,000-lot is normal flow)",
    "max_block_only_contracts": "at most 2 block-only reads per window: without it they filled the cap every window and "
                                "the warm median went from ~10 ms to 0.27 s (the budget) for 7 blocks in 3 sessions",
    "block_only_budget_seconds": "block-only reads start only while the window's read is under 0.15 s and stop at "
                                 "0.15 s: they add at most 0.15 s to a cheap window and nothing to a busy one (245 "
                                 "block-only reads found 6 blocks on Nov 18-20; the sweep-rule reads found 37)",
    "max_journal_contracts": "calls and puts of every DTE pass stage 1 more often than G-SQUEEZE's 0-5 DTE calls; 8 "
                             "read best first, the budget is the real bound",
    "journal_budget_seconds": "the window's cost bound (G-SQUEEZE's 0.5 s); contracts not read in time are BUDGET",
    "direction_dominance": "a name's flow is BULLISH / BEARISH only when one side's premium is 2x the other",
    "min_stock_move_bp": "the stock agrees with the flow when it moved >= 5 bp its way over the same 5 minutes",
}


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    document = {**asdict(SweepClusterPolicy()), "reasons": POLICY_REASONS, "detectors": list(DETECTORS),
                "prints": "session journal, one pass per contract: G-SQUEEZE's SQL and budget, F0DTE fold (quote "
                          "before the print's millisecond, aggression_v1, eligibility / multi-leg / negotiated rules)",
                "exchanges": "volume-eligible single-leg prints of the window, either side",
                "block_prints": "volume-eligible, single-leg, not cross / floor, quote not stale, at or through the "
                                "ask / bid; the largest per side",
                "sides": {"CALL_BOUGHT": BULLISH, "PUT_SOLD": BULLISH, "PUT_BOUGHT": BEARISH, "CALL_SOLD": BEARISH},
                "verdicts": {SWEEP_CLUSTER: "F-SWEEP: every condition", BLOCK: "F-BLOCK: size and premium floors",
                             REJECTED: "else (reasons listed)"}}
    return document, canonical_sha256(document)


class SweepClusterMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_sweep_cluster_mode(raw: object) -> SweepClusterMode:
    if isinstance(raw, SweepClusterMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{SWEEP_CLUSTER_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or SweepClusterMode.OFF.value
    if value == "ON":
        raise ValueError(f"{SWEEP_CLUSTER_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: F-SWEEP / F-BLOCK "
                         "are record-only observations, nothing acts on them)")
    try:
        return SweepClusterMode(value)
    except ValueError:
        raise ValueError(f"{SWEEP_CLUSTER_SETTING} must be OFF or RECORD, not {raw!r}") from None


def sweep_cluster_mode(environ: Mapping[str, str] | None = None) -> SweepClusterMode:
    """`REALTIME_V3_SWEEP_CLUSTER`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_sweep_cluster_mode((os.environ if environ is None else environ).get(SWEEP_CLUSTER_SETTING))


def prepare_sweep_cluster(environ: Mapping[str, str] | None = None) -> SweepClusterMode:
    """The window service's start check (raises when invalid); RECORD loads the modules the first window would
    otherwise load."""
    mode = sweep_cluster_mode(environ)
    if mode is SweepClusterMode.RECORD:
        try:
            from . import advanced_options_f0dte, advanced_options_gsqueeze  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


def log_sweep_cluster_setting(mode: SweepClusterMode) -> None:
    if mode is SweepClusterMode.OFF:
        return
    try:
        document, sha = policy()
        _emit(SWEEP_CLUSTER_SETTING_EVENT, {"mode": mode.value, "setting": SWEEP_CLUSTER_SETTING, "version": VERSION,
                                            "detectors": list(DETECTORS), "applied": False, "policy": document,
                                            "policy_sha256": sha})
    except Exception:  # noqa: BLE001
        pass


# ---- inputs ----------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class WatchedContract:
    """A streamed contract (call or put). Carries the attributes G-SQUEEZE's journal read uses."""

    instrument_id: int
    contract_id: int
    catalog_version_id: int
    contract_ticker: str
    underlyer: str
    call_put: str  # "C" / "P"
    strike: Decimal
    expiration_date: date
    multiplier: int = 100


def _round(value, digits=4):
    return None if value is None else round(float(value), digits)


def _watched_contracts(binding) -> list[WatchedContract]:
    contracts = []
    for row in binding.enrollment.activity_selection.contracts:
        kind = str(row.call_put).upper()
        if kind not in ("C", "P"):
            continue
        contracts.append(WatchedContract(
            instrument_id=int(row.instrument_id), contract_id=int(row.contract_id),
            catalog_version_id=int(row.catalog_version_id), contract_ticker=str(row.contract_ticker).upper(),
            underlyer=str(row.underlyer).upper(), call_put=kind, strike=Decimal(str(row.strike)),
            expiration_date=row.expiration_date, multiplier=int(Decimal(str(row.multiplier)))))
    return contracts


# ---- stage 1 (pure) --------------------------------------------------------------------------------------------------

def stage_one(contracts: Sequence[WatchedContract], *, session_date: date, session_open: datetime, cutoff: datetime,
              spot: Mapping[str, Decimal], volumes: Mapping[str, int], previous: Mapping[str, int] | None,
              gap_seconds: float | None, incomplete: set[str], mids: Mapping[int, float],
              policy_value: SweepClusterPolicy) -> tuple[list[dict], dict]:
    """(the contracts for the journal, ranked and capped; counts). Each candidate: the contract, its estimated window
    volume, the average 5-minute volume before the window and the rule(s) it passed on (SWEEP / BLOCK)."""
    window = timedelta(minutes=policy_value.window_minutes)
    prior_windows = max(int((cutoff - window - session_open) / window), 1)
    counts = {"in_scope": 0, "in_scope_calls": 0, "in_scope_puts": 0, "expired": 0, "no_spot": 0, "outside_band": 0,
              "baseline_incomplete": 0, "no_previous": 0, "below_floor": 0, "below_multiple": 0, "below_premium": 0,
              "passed": 0, "passed_calls": 0, "passed_puts": 0, "passed_sweep_rule": 0, "passed_block_rule": 0}
    passed = []
    scale = 1.0 if not gap_seconds or gap_seconds <= 0 else policy_value.window_minutes * 60.0 / gap_seconds
    for contract in contracts:
        dte = (contract.expiration_date - session_date).days
        if dte < 0:
            counts["expired"] += 1
            continue
        price = spot.get(contract.underlyer)
        if price is None or not price:
            counts["no_spot"] += 1
            continue
        moneyness = (float(contract.strike) / float(price) - 1.0) * 100.0
        if abs(moneyness) > policy_value.strike_band_pct:
            counts["outside_band"] += 1
            continue
        call = contract.call_put == "C"
        counts["in_scope"] += 1
        counts["in_scope_calls" if call else "in_scope_puts"] += 1
        if contract.contract_ticker in incomplete or contract.contract_ticker not in volumes:
            counts["baseline_incomplete"] += 1
            continue
        if previous is None or contract.contract_ticker not in previous:
            counts["no_previous"] += 1
            continue
        now = volumes[contract.contract_ticker]
        estimate = max(now - previous[contract.contract_ticker], 0) * scale
        average = max(now - estimate, 0) / prior_windows
        index = policy_value.is_index(contract.underlyer)
        floor = policy_value.min_window_volume_index if index else policy_value.min_window_volume_stock
        block_size, block_premium = policy_value.block_floors(contract.underlyer)
        sweep_rule = estimate >= floor and estimate >= policy_value.prefilter_multiple * average
        block_rule = estimate - average >= block_size and estimate >= policy_value.block_only_min_ratio * average
        if not sweep_rule and not block_rule:
            counts["below_floor" if estimate < min(floor, block_size) else "below_multiple"] += 1
            continue
        mid = mids.get(contract.instrument_id)
        premium_floor = policy_value.min_window_premium_index if index else policy_value.min_window_premium_stock
        if mid:
            unit = mid * contract.multiplier
            sweep_rule = sweep_rule and estimate * unit >= policy_value.prefilter_premium_fraction * premium_floor
            block_rule = block_rule and (estimate - average) * unit >= (
                policy_value.prefilter_premium_fraction * block_premium)
            if not sweep_rule and not block_rule:
                counts["below_premium"] += 1
                continue
        rules = [name for name, ok in (("SWEEP", sweep_rule), ("BLOCK", block_rule)) if ok]
        counts["passed"] += 1
        counts["passed_calls" if call else "passed_puts"] += 1
        counts["passed_sweep_rule"] += sweep_rule
        counts["passed_block_rule"] += block_rule
        # OTM % in the option's own sense: > 0 out of the money (call strike above spot, put strike below spot).
        otm = moneyness if call else -moneyness
        passed.append({"contract": contract, "dte": dte, "otm_pct": round(otm, 3), "estimate": round(estimate, 1),
                       "average_before": round(average, 1), "day_volume": now, "spot": price, "rules": rules,
                       "est_premium": estimate * (mid or 0.0) * contract.multiplier})
    # F-SWEEP first: sweep-rule passes by estimated premium, then the block-only passes (they take what is left of the
    # cap and the journal budget, so adding F-BLOCK never displaces an F-SWEEP read).
    passed.sort(key=lambda item: ("SWEEP" not in item["rules"], -item["est_premium"], -item["estimate"],
                                  item["contract"].contract_ticker))
    sweeps = [item for item in passed if "SWEEP" in item["rules"]][: policy_value.max_journal_contracts]
    block_only = [item for item in passed if "SWEEP" not in item["rules"]][
        : min(policy_value.max_block_only_contracts, policy_value.max_journal_contracts - len(sweeps))]
    chosen = sweeps + block_only
    counts["journal"] = len(chosen)
    counts["journal_block_only"] = len(block_only)
    return chosen, {**counts, "prior_windows": prior_windows}


# ---- stage 2: one journal pass per contract (G-SQUEEZE's read + the largest print per side) --------------------------

def largest_prints(events: Sequence, exchanges: Mapping[int, int | None], *, start_ms: int, end_ms: int,
                   multiplier: int, semantics, stale_quote_ms: int) -> dict:
    """{ASK: print, BID: print}: the largest (by premium, then size) volume-eligible, single-leg, not cross / floor print
    of (start_ms, end_ms] at or through the ask / the bid, each placed against the last quote stamped BEFORE its
    millisecond (F0DTE's fold rule); unquoted or stale-quoted prints are not placed. `events` are F0DTE JournalEvents in
    (time, offset) order, `exchanges` their exchange by offset (pure)."""
    from .advanced_options_f0dte import _verdict

    best: dict[str, dict] = {}
    quote = pending = None
    pending_ms = None
    for event in events:
        if pending is not None and event.ms != pending_ms:
            quote, pending, pending_ms = pending, None, None
        if event.kind == "Q":
            if event.bid is not None and event.ask is not None:
                pending, pending_ms = (event.bid, event.ask, event.ms), event.ms
            continue
        if event.kind != "T" or event.price is None or not event.size or not start_ms < event.ms <= end_ms:
            continue
        eligible, multi_leg, negotiated = _verdict(semantics, event.conditions)
        if not eligible or multi_leg or negotiated or quote is None:
            continue
        bid, ask, quoted_ms = quote
        if ask <= 0 or bid >= ask or event.ms - quoted_ms > stale_quote_ms:
            continue
        if event.price >= ask:
            side = ASK
        elif bid > 0 and event.price <= bid:
            side = BID
        else:
            continue
        premium = float(event.price) * int(event.size) * multiplier
        held = best.get(side)
        if held is None or (premium, int(event.size)) > (held["premium"], held["size"]):
            best[side] = {"size": int(event.size), "price": float(event.price), "premium": round(premium, 2),
                          "ms": int(event.ms), "bid": float(bid), "ask": float(ask),
                          "quote_age_ms": int(event.ms - quoted_ms),
                          "through": bool(event.price > ask if side == ASK else event.price < bid),
                          "exchange": exchanges.get(event.offset)}
    return best


def read_contract_tallies(path: str | Path, *, contracts: Sequence[WatchedContract], window_start: datetime,
                          window_end: datetime, barrier_offset: int | None, journal_generation: UUID | None,
                          semantics=None, policy_value: SweepClusterPolicy,
                          connect: Callable[..., sqlite3.Connection] | None = None,
                          block_only: Iterable[str] = ()) -> tuple[dict, dict, dict, dict]:
    """Per contract, from ONE indexed read of its events: the F0DTE tally of (window_start, window_end], the exchange
    stats (F-SWEEP) and the largest print per side (F-BLOCK); read stats. G-SQUEEZE's `read_squeeze_tallies` loop (same
    SQL, quote lookback, generation check and time budget) with the block scan added; the `block_only` contracts (read
    last) run under `block_only_budget_seconds` instead. Raises G-SQUEEZE's SqueezePrintsUnavailable when the journal
    cannot be read (missing, other generation, over the full budget)."""
    from .advanced_options_f0dte import F0DTE_POLICY, JournalEvent, _decimal, _verdict, fold_contract_events
    from .advanced_options_gsqueeze import _EVENTS_SQL, _QUOTE_LOOKBACK_MS, SqueezePrintsUnavailable, exchange_stats

    started = time.perf_counter()
    journal = Path(path)
    if connect is None:
        from .journal import _connect

        if not journal.is_file():
            raise SqueezePrintsUnavailable("JOURNAL_FILE_MISSING")
        connect = lambda: _connect(journal, timeout_seconds=5.0, read_only=True)  # noqa: E731
    over_budget = False
    limit = policy_value.journal_budget_seconds
    block_only = frozenset(block_only)

    def _budget() -> int:
        nonlocal over_budget
        over_budget = time.perf_counter() - started > limit
        return 1 if over_budget else 0

    start_ms, end_ms = int(window_start.timestamp() * 1000), int(window_end.timestamp() * 1000)
    statement = _EVENTS_SQL.format(barrier="" if barrier_offset is None else "AND event_offset<=? ")
    tallies, stats, blocks = {}, {}, {}
    skipped: list[str] = []
    events_read = 0
    connection = None
    try:
        connection = connect()
        connection.set_progress_handler(_budget, 10_000)
        row = connection.execute("SELECT journal_generation FROM journal_metadata WHERE singleton=1").fetchone()
        if journal_generation is not None and (row is None or UUID(str(row[0])) != journal_generation):
            raise SqueezePrintsUnavailable("JOURNAL_GENERATION_MISMATCH")
        for contract in contracts:
            if contract.contract_ticker in block_only:
                limit = min(policy_value.block_only_budget_seconds, policy_value.journal_budget_seconds)
            if time.perf_counter() - started > limit:
                skipped.append(contract.contract_ticker)
                continue
            parameters = (contract.instrument_id, start_ms - _QUOTE_LOOKBACK_MS, end_ms) + (
                () if barrier_offset is None else (barrier_offset,))
            events, prints, exchanges = [], [], {}
            try:
                rows = list(connection.execute(statement, parameters))
            except sqlite3.OperationalError:
                if not over_budget:
                    raise
                skipped.append(contract.contract_ticker)  # interrupted by the budget: this contract and the rest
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
                    exchanges[offset] = None if exchange is None else int(exchange)
                    eligible, multi_leg, _negotiated = _verdict(semantics, codes)
                    if start_ms < ms <= end_ms and eligible and not multi_leg and exchange is not None and size_value:
                        prints.append((int(ms), int(exchange)))
            tallies[contract.contract_ticker] = fold_contract_events(
                events, windows=((start_ms, end_ms),), multiplier=contract.multiplier, semantics=semantics,
                policy=F0DTE_POLICY)[0]
            stats[contract.contract_ticker] = exchange_stats(prints, span_ms=policy_value.sweep_span_ms)
            blocks[contract.contract_ticker] = largest_prints(
                events, exchanges, start_ms=start_ms, end_ms=end_ms, multiplier=contract.multiplier,
                semantics=semantics, stale_quote_ms=F0DTE_POLICY.stale_quote_ms)
    except SqueezePrintsUnavailable:
        raise
    except (sqlite3.Error, OSError, ValueError, KeyError, TypeError) as error:
        if over_budget:
            raise SqueezePrintsUnavailable(f"READ_TIME_BUDGET_EXCEEDED:{limit}s") from error
        raise SqueezePrintsUnavailable(f"{type(error).__name__}:{error}"[:200]) from error
    finally:
        if connection is not None:
            try:
                connection.set_progress_handler(None, 0)
                connection.close()
            except Exception:  # noqa: BLE001
                pass
    return tallies, stats, blocks, {"events_read": events_read,
                                    "read_ms": round((time.perf_counter() - started) * 1000, 1),
                                    "budget_skipped": skipped}


# ---- the rules (pure) ------------------------------------------------------------------------------------------------

def side_of(call_put: str, aggressor: str) -> str | None:
    if aggressor not in ("BOUGHT", "SOLD"):
        return None
    return f"{'CALL' if call_put == 'C' else 'PUT'}_{aggressor}"


def _direction(side: str | None) -> str | None:
    return None if side is None else (BULLISH if _DIRECTION[side] > 0 else BEARISH)


def evaluate_contracts(candidates: Sequence[dict], tallies: Mapping, stats: Mapping, *, prints_reason: str | None,
                       prior_windows: int, quotes: Mapping[int, tuple[float, float]],
                       policy_value: SweepClusterPolicy, skipped: Iterable[str] = ()) -> list[dict]:
    """F-SWEEP: each stage-2 contract with its tally, side, verdict (SWEEP_CLUSTER or REJECTED) and reasons."""
    from .advanced_options_gsqueeze import ExchangeStats, classify_aggressor

    out = []
    skipped = frozenset(skipped)
    for item in candidates:
        contract = item["contract"]
        index = policy_value.is_index(contract.underlyer)
        tally = None if prints_reason is not None else tallies.get(contract.contract_ticker)
        exchanges = stats.get(contract.contract_ticker) or ExchangeStats()
        entry = {
            "detector": F_SWEEP, "contract": contract.contract_ticker, "underlyer": contract.underlyer,
            "type": contract.call_put, "strike": float(contract.strike), "expiry": str(contract.expiration_date),
            "dte": item["dte"], "otm_pct": item["otm_pct"], "estimate": item["estimate"],
            "day_volume": item["day_volume"], "stage1": item.get("rules", ["SWEEP"]),
        }
        if tally is None or tally.inputs_reason is not None:
            reason = "SWC_JOURNAL_BUDGET" if contract.contract_ticker in skipped else "SWC_PRINTS_UNAVAILABLE"
            entry.update({"verdict": REJECTED, "reasons": [reason]})
            out.append(entry)
            continue
        reasons = []
        average = max(item["day_volume"] - tally.volume, 0) / max(prior_windows, 1)
        floor = policy_value.min_window_volume_index if index else policy_value.min_window_volume_stock
        threshold = max(math.ceil(policy_value.surge_multiple * average), floor)
        premium_floor = policy_value.min_window_premium_index if index else policy_value.min_window_premium_stock
        aggressor = classify_aggressor(tally, index=index, policy_value=policy_value)
        side = side_of(contract.call_put, aggressor)
        if tally.trades == 0:
            reasons.append("SWC_NO_PRINTS")
        if exchanges.max_exchanges_in_span < policy_value.sweep_min_exchanges:
            reasons.append("SWC_NOT_MULTI_EXCHANGE")
        if aggressor not in ("BOUGHT", "SOLD"):
            reasons.append("SWC_AGGRESSOR_UNCLEAR")
        if tally.volume < threshold:
            reasons.append("SWC_SURGE_BELOW")
        if float(tally.premium) < premium_floor:
            reasons.append("SWC_PREMIUM_BELOW")
        if tally.trades < policy_value.min_prints:
            reasons.append("SWC_FEW_PRINTS")
        quote = quotes.get(contract.instrument_id)
        entry.update({
            "prints": tally.trades, "volume": tally.volume, "average_before": round(average, 1),
            "surge": None if not average else round(tally.volume / average, 2), "threshold": threshold,
            "premium": int(round(float(tally.premium))), "ask_premium": int(round(float(tally.ask_premium))),
            "bid_premium": int(round(float(tally.bid_premium))),
            "inside_premium": int(round(float(tally.inside_premium))), "aggressor": aggressor, "side": side,
            "direction": _direction(side),
            "exchanges": exchanges.exchanges, "max_exchanges_1s": exchanges.max_exchanges_in_span,
            "last_price": None if tally.last_price is None else float(tally.last_price),
            "cutoff_bid": None if quote is None else _round(quote[0]),
            "cutoff_ask": None if quote is None else _round(quote[1]),
            "verdict": REJECTED if reasons else SWEEP_CLUSTER, "reasons": reasons,
        })
        out.append(entry)
    out.sort(key=lambda entry: (entry["verdict"] != SWEEP_CLUSTER,
                                -max(entry.get("ask_premium") or 0, entry.get("bid_premium") or 0), entry["contract"]))
    return out


def evaluate_blocks(candidates: Sequence[dict], blocks: Mapping, tallies: Mapping, *, cutoff: datetime,
                    quotes: Mapping[int, tuple[float, float]], spot: Mapping[str, Decimal],
                    spot_before: Mapping[str, Decimal], policy_value: SweepClusterPolicy) -> tuple[list[dict], dict]:
    """F-BLOCK: every read contract's largest print per side against the tier's floors -> (blocks, counts) (pure)."""
    out, counts = [], {"sides_with_print": 0, "below_size": 0, "below_premium": 0, "blocks": 0}
    for item in candidates:
        contract = item["contract"]
        sides = blocks.get(contract.contract_ticker)
        if not sides:
            continue
        size_floor, premium_floor = policy_value.block_floors(contract.underlyer)
        tally = tallies.get(contract.contract_ticker)
        for quote_side in (ASK, BID):
            found = sides.get(quote_side)
            if found is None:
                continue
            counts["sides_with_print"] += 1
            if found["size"] < size_floor:
                counts["below_size"] += 1
                continue
            if found["premium"] < premium_floor:
                counts["below_premium"] += 1
                continue
            side = side_of(contract.call_put, "BOUGHT" if quote_side == ASK else "SOLD")
            direction = _direction(side)
            name = contract.underlyer
            now, before = spot.get(name), spot_before.get(name)
            move = None if now is None or before is None or not before else float((now - before) / before * 10_000)
            sign = 1 if direction == BULLISH else -1
            quote = quotes.get(contract.instrument_id)
            counts["blocks"] += 1
            out.append({
                "detector": F_BLOCK, "contract": contract.contract_ticker, "underlyer": name,
                "type": contract.call_put, "strike": float(contract.strike), "expiry": str(contract.expiration_date),
                "dte": item["dte"], "otm_pct": item["otm_pct"], "side": side, "direction": direction,
                "at_quote": quote_side, "size": found["size"], "price": found["price"],
                "premium": int(round(found["premium"])), "through": found["through"],
                "print_bid": found["bid"], "print_ask": found["ask"], "quote_age_ms": found["quote_age_ms"],
                "exchange": found["exchange"],
                "at": datetime.fromtimestamp(found["ms"] / 1000, tz=UTC).isoformat(),
                "share_of_window_volume": None if tally is None or not tally.volume else round(
                    found["size"] / tally.volume, 3),
                "stage1": item.get("rules", []), "move_5m_bp": _round(move, 1),
                "stock_agrees": None if move is None else sign * move >= policy_value.min_stock_move_bp,
                "cutoff_bid": None if quote is None else _round(quote[0]),
                "cutoff_ask": None if quote is None else _round(quote[1]),
                "verdict": BLOCK,
            })
    out.sort(key=lambda entry: (-entry["premium"], entry["contract"], entry["at_quote"]))
    return out, counts


def evaluate_names(contracts: Sequence[dict], *, spot: Mapping[str, Decimal], spot_before: Mapping[str, Decimal],
                   policy_value: SweepClusterPolicy) -> list[dict]:
    """F-SWEEP per name with a SWEEP_CLUSTER: the bullish / bearish premium, the flow direction and the stock's move
    (pure)."""
    names: dict[str, list[dict]] = {}
    for entry in contracts:
        if entry["verdict"] == SWEEP_CLUSTER:
            names.setdefault(entry["underlyer"], []).append(entry)
    out = []
    for name, clusters in names.items():
        bullish = sum(_side_premium(entry) for entry in clusters if entry["direction"] == BULLISH)
        bearish = sum(_side_premium(entry) for entry in clusters if entry["direction"] == BEARISH)
        if bullish and bullish >= policy_value.direction_dominance * bearish:
            direction = BULLISH
        elif bearish and bearish >= policy_value.direction_dominance * bullish:
            direction = BEARISH
        else:
            direction = MIXED
        now, before = spot.get(name), spot_before.get(name)
        move = None if now is None or before is None or not before else float((now - before) / before * 10_000)
        sign = 1 if direction == BULLISH else -1 if direction == BEARISH else 0
        agrees = None if move is None or not sign else sign * move >= policy_value.min_stock_move_bp
        by_side: dict[str, int] = {}
        for entry in clusters:
            by_side[entry["side"]] = by_side.get(entry["side"], 0) + 1
        out.append({
            "underlyer": name, "direction": direction, "clusters": len(clusters), "by_side": by_side,
            "bullish_premium": int(bullish), "bearish_premium": int(bearish),
            "contracts": [entry["contract"] for entry in clusters],
            "spot": None if now is None else float(now), "spot_before": None if before is None else float(before),
            "move_5m_bp": _round(move, 1), "stock_agrees": agrees,
        })
    out.sort(key=lambda entry: (-(entry["bullish_premium"] + entry["bearish_premium"]), entry["underlyer"]))
    return out


def _side_premium(entry: Mapping) -> int:
    return int(entry.get("ask_premium") or 0) if entry.get("aggressor") == "BOUGHT" else int(
        entry.get("bid_premium") or 0)


# ---- the window's line -----------------------------------------------------------------------------------------------

def _emit(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_levels import render_line

    print(render_line(event, document, LINE_BYTE_LIMIT), file=sys.stderr, flush=True)


def sweep_document(*, session_date: date, cutoff: datetime, window_id: str | None, status: str,
                   counts: Mapping | None = None, contracts: Sequence[dict] = (), names: Sequence[dict] = (),
                   blocks: Sequence[dict] = (), block_counts: Mapping | None = None,
                   read_stats: Mapping | None = None, prints_reason: str | None = None,
                   previous: Mapping | None = None, seconds: Mapping | None = None) -> dict:
    _document, sha = policy()
    clusters = [entry for entry in contracts if entry["verdict"] == SWEEP_CLUSTER]
    rejected: dict[str, int] = {}
    for entry in contracts:
        for reason in entry.get("reasons") or ():
            rejected[reason] = rejected.get(reason, 0) + 1
    return {
        "contract": VERSION, "detectors": list(DETECTORS), "mode": SweepClusterMode.RECORD.value, "applied": False,
        "execution_permission": False, "session": str(session_date), "cutoff": cutoff.isoformat(),
        "window_id": window_id, "status": status, "policy_sha256": sha, "previous_checkpoint": dict(previous or {}),
        "stage1": dict(counts or {}),
        "journal": {"contracts": len(contracts), "reason": prints_reason, **dict(read_stats or {})},
        "clusters": len(clusters),
        "by_side": {side: sum(1 for entry in clusters if entry["side"] == side) for side in SIDES},
        "bullish": sorted(entry["underlyer"] for entry in names if entry["direction"] == BULLISH),
        "bearish": sorted(entry["underlyer"] for entry in names if entry["direction"] == BEARISH),
        "mixed": sorted(entry["underlyer"] for entry in names if entry["direction"] == MIXED),
        "rejected": dict(sorted(rejected.items())),
        "block_count": len(blocks),
        "block_by_side": {side: sum(1 for entry in blocks if entry["side"] == side) for side in SIDES},
        "block_stats": dict(block_counts or {}),
        "names": list(names), "contracts": list(contracts)[:_LISTED_CONTRACTS], "blocks": list(blocks)[:_LISTED_BLOCKS],
        **dict(seconds or {}),
    }


# ---- the window hook -------------------------------------------------------------------------------------------------

def _session_bounds(session_date: date) -> tuple[datetime, datetime]:
    """The session's open and close: G-SQUEEZE's cached calendar lookup (one cache for both lanes; the first lookup of
    a session costs ~0.2 s of calendar work, measured in the replay)."""
    from .advanced_options_gsqueeze import _session_bounds as cached

    return cached(session_date)


def run_window(*, session_date: date, cutoff: datetime, window_id: str | None, contracts: Sequence[WatchedContract],
               spot: Mapping[str, Decimal], volumes: Mapping[str, int], incomplete: set[str],
               quotes: Mapping[int, tuple[float, float]], previous: Mapping | None, committed_at: datetime | None,
               read_tallies: Callable[..., tuple], session_bounds: tuple[datetime, datetime] | None = None,
               policy_value: SweepClusterPolicy | None = None, clock: Callable[[], float] = time.monotonic) -> dict:
    """One window's evaluation from its inputs (the hook's and the replay's common path). `read_tallies(contracts,
    block_only=tickers)` -> (tallies, stats, blocks, read_stats) or raises G-SQUEEZE's SqueezePrintsUnavailable."""
    from .advanced_options_gsqueeze import SqueezePrintsUnavailable

    policy_value = policy_value or SweepClusterPolicy()
    started = clock()
    session_open, session_close = session_bounds or _session_bounds(session_date)
    if not session_open + timedelta(minutes=policy_value.skip_first_minutes) <= cutoff <= session_close:
        return sweep_document(session_date=session_date, cutoff=cutoff, window_id=window_id, status="OUTSIDE_TIME",
                              seconds={"seconds": round(clock() - started, 3)})
    gap = None
    if previous is not None and committed_at is not None and previous.get("committed_at") is not None:
        gap = (committed_at - previous["committed_at"]).total_seconds()
    mids = {key: (bid + ask) / 2 for key, (bid, ask) in quotes.items()}
    candidates, counts = stage_one(
        contracts, session_date=session_date, session_open=session_open, cutoff=cutoff, spot=spot, volumes=volumes,
        previous=None if previous is None else previous.get("volumes"), gap_seconds=gap, incomplete=incomplete,
        mids=mids, policy_value=policy_value)
    stage_seconds = clock() - started
    tallies, stats, blocks, read_stats, prints_reason = {}, {}, {}, {}, None
    journal_started = clock()
    if candidates:
        try:
            tallies, stats, blocks, read_stats = read_tallies(
                [item["contract"] for item in candidates],
                block_only=[item["contract"].contract_ticker for item in candidates if "SWEEP" not in item["rules"]])
        except SqueezePrintsUnavailable as error:
            prints_reason = str(error)[:200]
    journal_seconds = clock() - journal_started
    evaluated = evaluate_contracts(candidates, tallies, stats, prints_reason=prints_reason,
                                   prior_windows=counts["prior_windows"], quotes=quotes, policy_value=policy_value,
                                   skipped=read_stats.get("budget_skipped") or ())
    spot_before = {} if previous is None else previous.get("spots", {})
    names = evaluate_names(evaluated, spot=spot, spot_before=spot_before, policy_value=policy_value)
    found, block_counts = evaluate_blocks(candidates, blocks if prints_reason is None else {}, tallies, cutoff=cutoff,
                                          quotes=quotes, spot=spot, spot_before=spot_before,
                                          policy_value=policy_value)
    previous_fields = None if previous is None else {
        "committed_at": None if previous.get("committed_at") is None else str(previous["committed_at"]),
        "gap_s": None if gap is None else round(gap, 1)}
    return sweep_document(
        session_date=session_date, cutoff=cutoff, window_id=window_id,
        status="OK" if previous is not None else "NO_PREVIOUS_CHECKPOINT", counts=counts, contracts=evaluated,
        names=names, blocks=found, block_counts=block_counts, read_stats=read_stats, prints_reason=prints_reason,
        previous=previous_fields,
        seconds={"stage1_ms": round(stage_seconds * 1000, 1), "journal_ms": round(journal_seconds * 1000, 1),
                 "seconds": round(clock() - started, 3)})


def record_sweep_clusters(*, provider, binding, rolling, marks, reference, flow_environment,
                          barrier_offset: int | None, cutoff: datetime, window_id: str | None = None,
                          environ: Mapping[str, str] | None = None,
                          emit: Callable[[str, Mapping], None] = _emit) -> dict | None:
    """After the window's run (`build_and_run_p8_serial_window`, after G-SQUEEZE). OFF: None at once (no read, no
    line). `reference` is accepted for the hook's symmetry with G-SQUEEZE and not read. Never raises."""
    try:
        if sweep_cluster_mode(environ) is SweepClusterMode.OFF:
            return None
    except Exception:  # noqa: BLE001 - the service refuses to start on an invalid value; never fail a window here
        return None
    started = time.monotonic()
    session_date = None
    try:
        from .advanced_options_f0dte import _semantics
        from .advanced_options_gsqueeze import SqueezePrintsUnavailable, _tick_spots, _volumes, read_previous

        policy_value = SweepClusterPolicy()
        control = binding.enrollment.control_plane
        session_date = control.session_date
        contracts = _watched_contracts(binding)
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

        def read_tallies(selected, block_only=()):
            if source is None or getattr(source, "path", None) is None:
                raise SqueezePrintsUnavailable("JOURNAL_SOURCE_UNAVAILABLE")
            return read_contract_tallies(
                source.path, contracts=selected, window_start=cutoff - window, window_end=cutoff,
                barrier_offset=barrier_offset, journal_generation=getattr(registration, "journal_generation", None),
                semantics=_semantics(flow_environment), policy_value=policy_value, block_only=block_only)

        document = run_window(
            session_date=session_date, cutoff=cutoff, window_id=window_id, contracts=contracts, spot=spot,
            volumes=volumes, incomplete=incomplete, quotes=quotes, previous=previous, committed_at=committed_at,
            read_tallies=read_tallies, policy_value=policy_value)
        document["total_seconds"] = round(time.monotonic() - started, 3)
        emit(SWEEP_CLUSTER_RECORD_EVENT, document)
        return {"status": document["status"], "clusters": document["clusters"], "by_side": document["by_side"],
                "blocks": document["block_count"]}
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        try:
            emit(SWEEP_CLUSTER_RECORD_FAILED_EVENT, {
                "contract": VERSION, "detectors": list(DETECTORS), "mode": SweepClusterMode.RECORD.value,
                "status": "RECORD_FAILED", "session": None if session_date is None else str(session_date),
                "cutoff": str(cutoff), "window_id": window_id, "reason": f"{type(error).__name__}: {error}"[:200],
                "seconds": round(time.monotonic() - started, 3)})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "ASK", "BEARISH", "BID", "BLOCK", "BULLISH", "DETECTORS", "F_BLOCK", "F_SWEEP", "MIXED", "POLICY_REASONS",
    "REJECTED", "SIDES", "SWEEP_CLUSTER", "SWEEP_CLUSTER_RECORD_EVENT", "SWEEP_CLUSTER_RECORD_FAILED_EVENT",
    "SWEEP_CLUSTER_SETTING", "SWEEP_CLUSTER_SETTING_EVENT", "SweepClusterMode", "SweepClusterPolicy", "WatchedContract",
    "evaluate_blocks", "evaluate_contracts", "evaluate_names", "largest_prints", "log_sweep_cluster_setting",
    "parse_sweep_cluster_mode", "policy", "prepare_sweep_cluster", "read_contract_tallies", "record_sweep_clusters",
    "run_window", "side_of", "stage_one", "sweep_cluster_mode", "sweep_document",
]
