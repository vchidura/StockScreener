"""OS1/OS2 stock-only arm (G106 follow-up FU3, Nov 19 2026): RECORD first, ON-capable.

Why: OS1 / OS2 make stock signals (Nov 18: 45 distinct on AMZN, AVGO, MSTR, IWM) but no alerts. v1 pairs only in the
signal's first window; the v2 confirmation (REALTIME_V3_OS_PARTICIPATION, AL5) needs option participation on a watched
contract (day volume / prior OI >= 3, the liquidity floor, a print within 30 minutes) and confirmed 0 of 45 on Nov 18.
The G106 quality review (Nov 18, section 1 and the OS1/OS2 rows) says a stock-led signal can be expressed through a
liquid, freshly quoted option even when that option printed no large block: drop the mandatory unusual activity in a
separately versioned stock-only arm and keep flow as incremental context.

The expression rule (`os_stock_only_expression_v1`, named SEEDS, uncalibrated): among the WATCHED contracts of the
signal's underlying and type (call for a bullish signal, put for a bearish one) with a quote at the window's cutoff
mark:
- the O1 liquidity floor of the window (prior OI >= 100 and day volume >= 500 by default; env-configurable as v2's
  floor; OI from the window's reference state, day volume from its rolling state, as the O1 debit vertical reads them);
- DTE 1-45 (calendar days from the cutoff's exchange date);
- |delta| 0.30-0.60 (the legacy long-premium band), the local Black-Scholes delta at the cutoff mid (O3's solver and
  maturity convention; spot = the window's underlying tick, else the signal's last 5m close);
- spread (ask - bid) <= 10% of the mid, and mid >= $0.25;
rank by |delta| distance to 0.45, then spread / mid, then the DTE distance to 7-14 days, then the ticker; the first
ranked contract that is packageable (a usable cutoff mark, the loader's `marked()`) wins, at most STOCK_ARM_MAX_TRIES
(5) tries (like the expression refill). Flow is not required: the flow20 measures already computed are carried as
context only.

Switches on `realtime-v3-options-p8-window` (both act only where v2 runs, i.e. REALTIME_V3_OS_PARTICIPATION RECORD / ON,
because the arm reuses v2's live signals and its single read; it adds no SQL):
- `REALTIME_V3_OS_STOCK_ARM`: OFF (default, unset, blank) = nothing (no work, no line); RECORD = one
  `OS_STOCK_ARM_RECORD {json}` line per OS lane per window (< 15 kB, trimmed if needed) with, for every live OS signal,
  the expression the rule picks and why (or NONE + the reasons), whether today's v2 path confirmed it and the flow20
  measures; outcomes, packages, alerts and identities unchanged; anything else: the window service refuses to start.
- `REALTIME_V3_OS_PARTICIPATION_CONFIRMATION=STOCK_ONLY` (third value next to RATIO | FLOW20): the stock-only arm
  becomes the v2 confirmation and its policy document (`OS_STOCK_ARM_POLICY_SHA256`) is stamped into the v2 policy
  (so the v2 policy hash, the invocations' policy and the OS lane identities carry it). With
  REALTIME_V3_OS_PARTICIPATION=ON the existing v2 ON path packages the expression contract at the cutoff mark. One
  package per signal: the event id is the signal's (contract-free, `os_participation_event_id(detector, signal,
  "STOCK_ONLY")`), a stored package is reused with its contract in later windows of the signal's validity, and a stored
  package whose leg is unmarked at a window gets no second package (AL2). Implemented and tested; NOT to be switched on
  before RECORD evidence.

Chain comparison: the window does not read `rt.option_breadth_current` (only the alert-context recorder does, after the
window, under its own switch), so no chain read is added here; the full-chain arm is compared offline in the rehearsal.
Recording never raises into the window.
"""
from __future__ import annotations

import json
import os
import sys
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

from options.dual_origin import activity_liquidity_floor_reasons

from .contracts import canonical_sha256

OS_STOCK_ARM_SETTING = "REALTIME_V3_OS_STOCK_ARM"
OS_STOCK_ARM_RECORD_EVENT = "OS_STOCK_ARM_RECORD"
OS_STOCK_ARM_POLICY_VERSION = "os_stock_only_expression_v1"
STOCK_ONLY = "STOCK_ONLY"
STOCK_ONLY_EVENT_KEY = "STOCK_ONLY"  # in place of the contract in the v2 event id: one event per signal
STOCK_ARM_MAX_TRIES = 5
STOCK_ARM_MAX_LINE_BYTES = 15_000
STOCK_ARM_RANKED_LISTED = 3
EXCHANGE_TIME_ZONE = ZoneInfo("America/New_York")

STOCK_ARM_SEEDS = {
    "minimum_dte": 1, "maximum_dte": 45,
    "minimum_abs_delta": "0.30", "maximum_abs_delta": "0.60", "target_abs_delta": "0.45",
    "maximum_spread_pct_of_mid": 10, "minimum_mid": "0.25",
    "preferred_dte_low": 7, "preferred_dte_high": 14,
}
OS_STOCK_ARM_POLICY_DOCUMENT = {
    "version": OS_STOCK_ARM_POLICY_VERSION,
    "thresholds": "UNCALIBRATED_SEEDS",
    "signal": "OS1_OS2_LIVE_SIGNAL_THROUGH_ITS_VALIDITY_AS_V2",
    "confirmation": "NONE_THE_STOCK_SIGNAL_ALONE_FLOW20_RECORDED_AS_CONTEXT",
    "eligible": "WATCHED_CONTRACTS_OF_THE_SIGNAL_UNDERLYING_AND_TYPE_WITH_A_CUTOFF_QUOTE",
    "liquidity": "O1_LIQUIDITY_FLOOR_OF_THE_WINDOW_PRIOR_OI_REFERENCE_STATE_DAY_VOLUME_ROLLING_STATE",
    "dte": "CALENDAR_DAYS_FROM_THE_CUTOFF_EXCHANGE_DATE",
    "delta": "LOCAL_BLACK_SCHOLES_AT_THE_CUTOFF_MID_O3_SOLVER_SPOT_UNDERLYING_TICK_ELSE_SIGNAL_LAST_5M_CLOSE",
    "delta_inputs": "REFERENCE_VALUATION_INPUT_ELSE_SAME_UNDERLYING_NEAREST_EXPIRY_ELSE_ZERO_RATE_AND_DIVIDEND",
    "spread": "ASK_MINUS_BID_OVER_MID",
    "rank": ["ABS_DELTA_DISTANCE_TO_TARGET_4DP", "SPREAD_OVER_MID_PCT_4DP", "DTE_DISTANCE_TO_PREFERRED_BAND", "TICKER"],
    "expression": "FIRST_RANKED_CONTRACT_WITH_A_USABLE_CUTOFF_MARK",
    "maximum_tries": STOCK_ARM_MAX_TRIES,
    "package": "SINGLE_CONTRACT_BUY_AT_CUTOFF_MARK_ONE_EVENT_PER_SIGNAL_STORED_PACKAGE_REUSED",
    **STOCK_ARM_SEEDS,
}
OS_STOCK_ARM_POLICY_SHA256 = canonical_sha256(OS_STOCK_ARM_POLICY_DOCUMENT)

SA_NO_QUOTE = "SA_NO_CUTOFF_QUOTE"
SA_BELOW_FLOOR = "SA_BELOW_LIQUIDITY_FLOOR"
SA_DTE = "SA_DTE_OUTSIDE_BAND"
SA_MID = "SA_MID_BELOW_MINIMUM"
SA_SPREAD = "SA_SPREAD_ABOVE_MAXIMUM"
SA_DELTA_UNAVAILABLE = "SA_DELTA_UNAVAILABLE"
SA_DELTA = "SA_DELTA_OUTSIDE_BAND"
SA_NOT_PACKAGEABLE = "SA_NOT_PACKAGEABLE"
REASON_STOCK_ONLY_NO_EXPRESSION = "OSP_STOCK_ONLY_NO_EXPRESSION"


class OSStockArmMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def os_stock_arm_mode(environ: Mapping[str, str] | None = None) -> OSStockArmMode:
    """`REALTIME_V3_OS_STOCK_ARM`; unset or blank is OFF. Anything but OFF or RECORD raises (the window refuses
    start)."""
    raw = (os.environ if environ is None else environ).get(OS_STOCK_ARM_SETTING)
    value = (raw or "").strip().upper() or OSStockArmMode.OFF.value
    try:
        return OSStockArmMode(value)
    except ValueError:
        raise ValueError(f"{OS_STOCK_ARM_SETTING} must be OFF or RECORD, not {raw!r}") from None


def stock_only_confirmation_document() -> dict:
    """What `REALTIME_V3_OS_PARTICIPATION_CONFIRMATION=STOCK_ONLY` stamps into the v2 policy document."""
    return {"basis": STOCK_ONLY, "stock_arm_policy_sha256": OS_STOCK_ARM_POLICY_SHA256, **OS_STOCK_ARM_POLICY_DOCUMENT}


# --- the rule (pure) --------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class StockArmContract:
    """One watched contract at the cutoff: its terms, cutoff quote and day activity (`source` = the WatchedContract)."""

    contract_ticker: str
    underlying: str
    call_put: str
    expiration: date
    strike: Decimal
    dte: int
    bid: Decimal | None
    ask: Decimal | None
    open_interest: int | None
    day_volume: int | None
    quote_time: datetime | None = None
    source: object = field(default=None, compare=False)

    @property
    def mid(self) -> Decimal | None:
        if self.bid is None or self.ask is None or not self.bid.is_finite() or not self.ask.is_finite():
            return None
        if self.bid <= 0 or self.ask < self.bid:
            return None
        return (self.bid + self.ask) / 2

    @property
    def spread_pct(self) -> float | None:
        mid = self.mid
        return None if mid is None else float((self.ask - self.bid) / mid * 100)


def _dte_distance(dte: int, seeds: Mapping[str, object]) -> int:
    low, high = int(seeds["preferred_dte_low"]), int(seeds["preferred_dte_high"])
    return low - dte if dte < low else dte - high if dte > high else 0


def _brief(row: StockArmContract, delta: float | None) -> dict:
    return {"contract": row.contract_ticker, "dte": row.dte, "strike": str(row.strike),
            "delta": None if delta is None else round(delta, 4),
            "mid": None if row.mid is None else str(row.mid),
            "spread_pct": None if row.spread_pct is None else round(row.spread_pct, 2),
            "open_interest": row.open_interest, "day_volume": row.day_volume}


def select_stock_expression(
    direction: int,
    rows: Sequence[StockArmContract],
    *,
    floor,
    delta_of: Callable[[StockArmContract], float | None],
    packageable: Callable[[str], bool],
    seeds: Mapping[str, object] = STOCK_ARM_SEEDS,
    maximum_tries: int = STOCK_ARM_MAX_TRIES,
) -> dict:
    """The stock-only expression of one signal (pure). `rows` = the watched contracts of the signal's underlying (any
    type); `delta_of` is called only for contracts that pass every cheaper filter. Status: NO_CANDIDATES (no watched
    contract of the type), NONE_ELIGIBLE, TOP (the first ranked is packageable), NEXT (a lower-ranked one is),
    NONE_PACKAGEABLE (all tried), BUDGET_EXHAUSTED (tries used up). Reasons count every failed filter per contract
    (the delta filters only for contracts that passed the others)."""
    want = "C" if direction == 1 else "P"
    typed = [row for row in rows if row.call_put == want]
    reasons: Counter[str] = Counter()
    minimum_mid = Decimal(str(seeds["minimum_mid"]))
    low_delta, high_delta = float(seeds["minimum_abs_delta"]), float(seeds["maximum_abs_delta"])
    target = float(seeds["target_abs_delta"])
    eligible = []
    for row in typed:
        why = []
        mid = row.mid
        if mid is None:
            why.append(SA_NO_QUOTE)
        if activity_liquidity_floor_reasons(row.open_interest, row.day_volume, floor):
            why.append(SA_BELOW_FLOOR)
        if not int(seeds["minimum_dte"]) <= row.dte <= int(seeds["maximum_dte"]):
            why.append(SA_DTE)
        if mid is not None and mid < minimum_mid:
            why.append(SA_MID)
        if mid is not None and row.spread_pct > float(seeds["maximum_spread_pct_of_mid"]):
            why.append(SA_SPREAD)
        if why:
            reasons.update(why)
            continue
        delta = delta_of(row)
        if delta is None:
            reasons[SA_DELTA_UNAVAILABLE] += 1
            continue
        if not low_delta <= abs(delta) <= high_delta:
            reasons[SA_DELTA] += 1
            continue
        eligible.append((row, delta))
    eligible.sort(key=lambda item: (round(abs(abs(item[1]) - target), 4), round(item[0].spread_pct, 4),
                                    _dte_distance(item[0].dte, seeds), item[0].contract_ticker))
    found, losers = None, []
    for rank, (row, delta) in enumerate(eligible[:maximum_tries], 1):
        if packageable(row.contract_ticker):
            found = (rank, row, delta)
            break
        losers.append({"contract": row.contract_ticker, "rank": rank, "reason": SA_NOT_PACKAGEABLE})
    tried = len(losers) + (found is not None)
    if not typed:
        status = "NO_CANDIDATES"
    elif not eligible:
        status = "NONE_ELIGIBLE"
    elif found is not None:
        status = "TOP" if found[0] == 1 else "NEXT"
    else:
        status = "NONE_PACKAGEABLE" if tried == len(eligible) else "BUDGET_EXHAUSTED"
    chosen = None if found is None else {**_brief(found[1], found[2]), "rank": found[0]}
    ranked = [_brief(row, delta) for row, delta in eligible[:STOCK_ARM_RANKED_LISTED]]
    return {
        "status": status, "contract": None if found is None else found[1].contract_ticker,
        "candidates": len(typed), "eligible": len(eligible), "tried": tried,
        "reasons": dict(sorted(reasons.items())), "chosen": chosen, "ranked": ranked, "losers": losers,
    }


# --- the outcome under STOCK_ONLY and the one-package-per-signal rule -------------------------------------------------

def stock_only_outcome(outcome, expression: Mapping[str, object]):
    """v2's outcome with the stock-only decision: the expression contract confirms (packageable by construction), else
    unconfirmed with REASON_STOCK_ONLY_NO_EXPRESSION. Alternative and flow20 stay as recorded; the refill does not
    apply."""
    contract = expression.get("contract")
    return replace(
        outcome, confirmed_contract=contract,
        reasons=() if contract else (REASON_STOCK_ONLY_NO_EXPRESSION,),
        best={"basis": STOCK_ONLY, "policy_sha256": OS_STOCK_ARM_POLICY_SHA256, "status": expression.get("status"),
              **(expression.get("chosen") or {})},
        packageable=bool(contract), refill=None,
    )


def sticky_stock_outcome(outcome, stored):
    """ON, STOCK_ONLY: a package already stored for the signal's event (reused or unmarked at this window) keeps its
    contract, so one signal never gets a second package on another contract."""
    if stored is None or not getattr(stored, "legs", None):
        return outcome
    ticker = str(stored.legs[0].contract_ticker)
    if outcome.confirmed_contract == ticker:
        return outcome
    return replace(outcome, confirmed_contract=ticker, reasons=(), packageable=True,
                   best={**(outcome.best or {}), "stored_contract": ticker,
                         "expression_now": outcome.confirmed_contract})


# --- the window's inputs (all in memory: v2's read) -------------------------------------------------------------------

def _decimal(value) -> Decimal | None:
    try:
        number = Decimal(str(value))
    except (ArithmeticError, ValueError, TypeError):
        return None
    return number if number.is_finite() and number > 0 else None


@dataclass
class StockArmLane:
    """What the arm recorded for one lane in one window (carried on the v2 lane record, never hashed)."""

    mode: OSStockArmMode
    applied: bool
    entries: tuple = ()
    spots: Mapping[str, str] = field(default_factory=dict)
    inputs_status: str = "OK"


class StockArmWindow:
    """The arm in one window: the watched contracts, their cutoff quotes and day activity, spots and valuation inputs
    (from v2's read and the plan, no SQL); deltas memoised per contract."""

    def __init__(self, *, mode: OSStockArmMode, applied: bool, cutoff: datetime, floor, contracts=(), quotes=None,
                 spots=None, valuations=None, packageable: Callable[[str], bool] = lambda ticker: False,
                 inputs_status: str = "OK"):
        self.mode, self.applied, self.cutoff, self.floor = mode, applied, cutoff, floor
        self.quotes = quotes or {}
        self.spots = {str(key).upper(): value for key, value in (spots or {}).items()}
        self.valuations = valuations or {}
        self.packageable = packageable
        self.inputs_status = inputs_status
        self.lanes: dict[str, StockArmLane] = {}
        self._deltas: dict[tuple[str, str], tuple[float | None, str]] = {}
        session = cutoff.astimezone(EXCHANGE_TIME_ZONE).date()
        by_underlying: dict[str, list[StockArmContract]] = {}
        for contract in contracts or ():
            quote = self.quotes.get(contract.instrument_id)
            by_underlying.setdefault(str(contract.underlying).upper(), []).append(StockArmContract(
                contract_ticker=str(contract.contract_ticker), underlying=str(contract.underlying).upper(),
                call_put=str(contract.call_put), expiration=contract.expiration, strike=Decimal(contract.strike),
                dte=(contract.expiration - session).days,
                bid=None if quote is None else quote.bid, ask=None if quote is None else quote.ask,
                open_interest=None if quote is None else quote.open_interest,
                day_volume=None if quote is None else quote.day_volume,
                quote_time=None if quote is None else quote.market_time, source=contract,
            ))
        self.by_underlying = by_underlying

    def _valuation(self, underlying: str, expiration: date):
        exact = self.valuations.get((underlying, expiration))
        if exact is not None:
            return exact, "REFERENCE"
        same = sorted((abs((key[1] - expiration).days), key[1]) for key in self.valuations if key[0] == underlying)
        if same:
            return self.valuations[(underlying, same[0][1])], "NEAREST_EXPIRY"
        from .advanced_options_o3_producer import ValuationInput

        return ValuationInput(Decimal(0), Decimal(0), "STOCK_ARM_ZERO_RATE_AND_DIVIDEND"), "ZERO_RATE"

    def delta(self, row: StockArmContract, spot: Decimal | None) -> float | None:
        key = (row.contract_ticker, str(spot))
        if key not in self._deltas:
            value, basis = None, "NO_SPOT"
            if spot is not None and row.mid is not None:
                from .advanced_options_o3_producer import value_leg

                try:
                    valuation, basis = self._valuation(row.underlying, row.expiration)
                    valued = value_leg(row.source, row.mid, spot=spot, at=row.quote_time or self.cutoff,
                                       valuation=valuation)
                except Exception as error:  # noqa: BLE001 - this contract has no delta; the others still count
                    valued = f"ERROR:{type(error).__name__}"
                if isinstance(valued, str):
                    basis = valued
                else:
                    value = float(valued.local_delta)
            self._deltas[key] = (value, basis)
        return self._deltas[key][0]

    def spot(self, underlying: str, signal=None) -> tuple[Decimal | None, str]:
        spot = _decimal(self.spots.get(underlying))
        if spot is not None:
            return spot, "UNDERLYING_TICK"
        try:
            spot = _decimal(signal.bars[-1].close) if signal is not None else None
        except Exception:  # noqa: BLE001
            spot = None
        return spot, "SIGNAL_LAST_5M_CLOSE" if spot is not None else "NONE"

    def expression(self, view, signal=None) -> dict:
        underlying = str(view.underlyer).upper()
        spot, source = self.spot(underlying, signal)
        result = select_stock_expression(
            view.direction, self.by_underlying.get(underlying, ()), floor=self.floor,
            delta_of=lambda row: self.delta(row, spot), packageable=self.packageable)
        result["spot"] = None if spot is None else str(spot)
        result["spot_source"] = source
        if result.get("chosen"):  # REFERENCE / NEAREST_EXPIRY / ZERO_RATE: the delta's valuation inputs
            result["chosen"]["delta_basis"] = self._deltas.get((result["contract"], str(spot)), (None, None))[1]
        return result

    def apply(self, detector: str, live: Sequence, outcomes: Sequence) -> tuple:
        """Per live signal: the expression; STOCK_ONLY: the outcomes decided by it (else the outcomes unchanged, the
        same objects). RECORD: the lane's entries kept for the record line. Never raises."""
        by_id = {str(signal.signal_id): signal for signal, _ in live}
        result, entries = [], []
        for outcome in outcomes:
            try:
                expression = self.expression(outcome.signal, by_id.get(outcome.signal.signal_id))
            except Exception as error:  # noqa: BLE001 - the arm never fails the window
                expression = {"status": "ERROR", "contract": None, "error": f"{type(error).__name__}: {error}"[:160]}
            entries.append(stock_arm_entry(outcome, expression))
            result.append(stock_only_outcome(outcome, expression) if self.applied else outcome)
        if self.mode is OSStockArmMode.RECORD:
            spots = {item["underlyer"]: f"{item['expression'].get('spot')}:{item['expression'].get('spot_source')}"
                     for item in entries if item["expression"].get("spot") is not None}
            self.lanes[detector] = StockArmLane(self.mode, self.applied, tuple(entries), spots, self.inputs_status)
        return tuple(result)

    def lane(self, detector: str) -> StockArmLane | None:
        if self.mode is not OSStockArmMode.RECORD:
            return None
        return self.lanes.get(detector) or StockArmLane(self.mode, self.applied, inputs_status=self.inputs_status)


def stock_arm_window(plan, vertical, marked: Callable[[str], object], policy, mode: OSStockArmMode | None = None,
                     inputs_status: str = "OK") -> StockArmWindow | None:
    """The arm for this window, or None when it has nothing to do (REALTIME_V3_OS_STOCK_ARM OFF and the confirmation is
    not STOCK_ONLY: today, no work). Valuation inputs come from the plan's reference state (no read)."""
    mode = os_stock_arm_mode() if mode is None else mode
    applied = getattr(policy, "confirmation", None) == STOCK_ONLY
    if mode is OSStockArmMode.OFF and not applied:
        return None
    try:
        from .advanced_options_o3_producer import valuation_inputs_from_plan

        valuations = valuation_inputs_from_plan(plan)
    except Exception:  # noqa: BLE001 - delta falls back to the zero-rate inputs
        valuations = {}
    common = dict(mode=mode, applied=applied, cutoff=plan.cutoff, floor=policy.floor,
                  packageable=lambda ticker: marked(ticker) is not None)
    try:
        return StockArmWindow(
            contracts=getattr(vertical, "contracts", ()) or (), quotes=getattr(vertical, "quotes", None),
            spots=getattr(vertical, "spots", None), valuations=valuations, inputs_status=inputs_status, **common)
    except Exception as error:  # noqa: BLE001 - never fails the window: no contracts, the reason on the line
        return StockArmWindow(inputs_status=f"STOCK_ARM_INPUTS_FAILED:{type(error).__name__}", **common)


def attach_stock_arm(lane, stock: StockArmWindow | None):
    """The lane with the arm's record on its v2 record (never hashed); unchanged when the arm records nothing."""
    record = getattr(lane, "record", None)
    if stock is None or record is None:
        return lane
    entry = stock.lane(record.detector)
    if entry is None:
        return lane
    return replace(lane, record=replace(record, stock_arm=entry))


# --- record -----------------------------------------------------------------------------------------------------------

def stock_arm_entry(outcome, expression: Mapping[str, object]) -> dict:
    """One live signal: the expression, today's v2 verdict (before any STOCK_ONLY decision) and flow20 as context."""
    signal = outcome.signal
    flow = outcome.flow20 or {}
    return {
        "signal_id": signal.signal_id, "underlyer": signal.underlyer, "direction": signal.direction,
        "first_window": signal.first_window, "signal_market_time": signal.market_time.isoformat(),
        "valid_until": signal.valid_until.isoformat(),
        "expression": dict(expression),
        "v2": {"outcome": "CONFIRMED" if outcome.confirmed_contract else "UNMATCHED",
               "contract": outcome.confirmed_contract, "packageable": outcome.packageable,
               "reasons": list(outcome.reasons)},
        "flow20": None if not flow else {
            "net_premium": flow.get("net_premium"), "imbalance": flow.get("imbalance"),
            "coverage": flow.get("coverage"), "classified_premium": flow.get("classified_premium"),
            "prints": flow.get("prints"), "confirmed": flow.get("confirmed"),
            "strict_confirmed": (flow.get("strict") or {}).get("confirmed"),
        },
    }


def _size(document) -> int:
    return len(json.dumps(document, sort_keys=True, default=str).encode())


def bounded_stock_arm_document(document: dict, limit: int = STOCK_ARM_MAX_LINE_BYTES) -> dict:
    """The line within `limit` bytes: drop the ranked lists and losers, then the reasons, then trailing signals."""
    if _size(document) <= limit:
        return document
    document = {**document, "trimmed": []}
    signals = [dict(item, expression=dict(item["expression"])) for item in document["signals"]]
    document["signals"] = signals
    for keys, step in ((("ranked", "losers"), "RANKED_AND_LOSERS"), (("reasons",), "REASONS")):
        for item in signals:
            for key in keys:
                item["expression"].pop(key, None)
        document["trimmed"].append(step)
        if _size(document) <= limit:
            return document
    dropped = 0
    while signals and _size(document) > limit:
        signals.pop()
        dropped += 1
    document["trimmed"].append(f"SIGNALS_DROPPED:{dropped}")
    return document


def os_stock_arm_document(record) -> dict:
    """The OS_STOCK_ARM_RECORD document of one lane (`record` = the v2 lane record carrying `stock_arm`)."""
    lane: StockArmLane = record.stock_arm
    policy = record.policy
    entries = list(lane.entries)
    statuses = Counter(str(item["expression"].get("status")) for item in entries)
    expressed = [item for item in entries if item["expression"].get("contract")]
    document = {
        "contract": "os-stock-arm-record-v1", "mode": lane.mode.value, "applied": lane.applied,
        "v2_mode": record.mode.value, "detector": record.detector, "status": record.status,
        "lane_reasons": list(record.reasons),
        "cutoff": None if record.cutoff is None else record.cutoff.isoformat(),
        "policy": OS_STOCK_ARM_POLICY_VERSION, "policy_sha256": OS_STOCK_ARM_POLICY_SHA256,
        "confirmation": None if policy is None else policy.confirmation,
        "v2_policy_sha256": None if policy is None else policy.policy_sha256,
        "floor": None if policy is None else {"minimum_prior_open_interest": policy.minimum_prior_open_interest,
                                              "minimum_day_volume": policy.minimum_day_volume},
        "chain": "NOT_READ_IN_WINDOW", "inputs_status": lane.inputs_status,
        "spots": dict(lane.spots),
        "counts": {
            "signals": len(entries), "first_window": sum(bool(item["first_window"]) for item in entries),
            "expressed": len(expressed),
            "expressed_first_window": sum(bool(item["first_window"]) for item in expressed),
            "v2_confirmed": sum(item["v2"]["outcome"] == "CONFIRMED" for item in entries),
            "flow20_confirmed": sum(bool((item["flow20"] or {}).get("confirmed")) for item in entries),
            "expressed_and_flow20": sum(bool((item["flow20"] or {}).get("confirmed")) for item in expressed),
            "statuses": dict(sorted(statuses.items())),
        },
        "signals": entries,
    }
    return bounded_stock_arm_document(document)


def log_os_stock_arm(record) -> None:
    """One OS_STOCK_ARM_RECORD line for the lane when it carries the arm's record (REALTIME_V3_OS_STOCK_ARM=RECORD).
    Never raises."""
    if record is None or getattr(record, "stock_arm", None) is None:
        return
    try:
        document = os_stock_arm_document(record)
        print(f"{OS_STOCK_ARM_RECORD_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)
    except Exception as error:  # noqa: BLE001
        try:
            print(f"{OS_STOCK_ARM_RECORD_EVENT} " + json.dumps({
                "contract": "os-stock-arm-record-v1", "detector": getattr(record, "detector", None),
                "status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200],
            }, sort_keys=True), file=sys.stderr, flush=True)
        except Exception:  # noqa: BLE001
            pass


__all__ = [
    "OS_STOCK_ARM_POLICY_DOCUMENT", "OS_STOCK_ARM_POLICY_SHA256", "OS_STOCK_ARM_POLICY_VERSION",
    "OS_STOCK_ARM_RECORD_EVENT", "OS_STOCK_ARM_SETTING", "OSStockArmMode", "REASON_STOCK_ONLY_NO_EXPRESSION",
    "STOCK_ARM_MAX_LINE_BYTES", "STOCK_ARM_MAX_TRIES", "STOCK_ARM_SEEDS", "STOCK_ONLY", "STOCK_ONLY_EVENT_KEY",
    "StockArmContract", "StockArmLane", "StockArmWindow", "attach_stock_arm", "bounded_stock_arm_document",
    "log_os_stock_arm", "os_stock_arm_document", "os_stock_arm_mode", "select_stock_expression", "stock_arm_entry",
    "stock_arm_window", "stock_only_confirmation_document", "stock_only_outcome", "sticky_stock_outcome",
]
