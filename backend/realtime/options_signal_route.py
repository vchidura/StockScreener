"""G106 RB9 (Nov 25 2026): the STOCK_SIGNAL route of the Options scheduler's broad scan. Design:
docs/g106/G106_REST_BREADTH_DESIGN_20261124.md (RB), docs/g106/G106_FILTER_PROPOSAL_20261125.md ("Signal-driven and
monitored routes", the OS1 / OS2 row of section 4).

The selectors (`options_broad_scan.select_candidates`, `options_broad_selector.select_candidates_v2`) accept
`stock_signal` contracts and add them outside the pools with source STOCK_SIGNAL, ahead of quote-only top-ups and
discoveries in the request order. Until this module nothing passed any: the OS1 / OS2 signals exist only inside the
Options window role. This module computes the same live signals in the scheduler, at each capture, and chooses the
expression contracts each would request.

Signals. The window role's OS inputs, reproduced with one guarded read-only transaction:
- the 15 prior daily bars of the OS equity context: 1d RAW_UNADJUSTED RTH, `load_equity_history_cursor` over the history
  binding's source cohort, checked at the Equity cutoff, complete only when the 15 sessions and their coordinates are
  all there (`advanced_options_equity_input.load_advanced_options_equity_context_cursor`). They do not change inside a
  session, so they are read once per session and history source; a name still missing is read again at the next window,
  within a time budget (on the scheduler the history statement is the slow one of G102 R112 unless
  REALTIME_V3_EQUITY_HISTORY_BY_INSTRUMENT is ON);
- the session's last 9 final LIVE_OBSERVED 5m bars known by the Equity receipt's `known_by`, ending by the Equity cutoff
  (`advanced_options_native_loader._os_participation_inputs`).
Then `advanced_options_os_participation.live_signals` (the detector as of the cutoff and the earlier 5m boundaries of its
30-minute validity), as the window does with the Options cutoff as the decision time. No look-ahead: only bars that end
by the Equity cutoff and were observed by the receipt's known-by time are used.

Contracts. Per underlyer and side (a bullish signal asks for calls, a bearish one for puts; signals of one name and
direction share one expression) from this window's chain capture: the recorder's newest observation per contract, with
the provider's delta (RB1). Numbers in `options/policies/options_signal_route_v1.json`, pinned by its content hash
(research seeds): DTE 1-45 exchange sessions with 7-21 preferred while the nearest expiry is kept; abs delta 0.30-0.65
(no delta = skipped, never estimated); bid > 0, ask > bid, spread at most 15 % of mid; 2 strikes per expiry, 3 expiries,
6 per signal, 24 per window. Protective legs for spreads are not in v1.

`REALTIME_V3_OPTIONS_SIGNAL_ROUTE`, read by the Options scheduler at start:
| OFF (default, unset, blank) | nothing: no read, no line, no key in any document; the selector call is the one before |
| RECORD | signals and contracts computed, one `OPTIONS_SIGNAL_ROUTE_RECORD` line per window; selection unchanged |
| ON | the same, and the chosen contracts are passed as `stock_signal` to the selector, so the trade pass fetches them |
Any other value stops the scheduler at start (the broad scan it runs inside always runs since switch batch 2); so does
a policy file whose content is not the pinned one. Never fails a capture, a window or a cycle: a failed read or
computation requests nothing and says why on the line.

G106 W3 (Dec 2 2026): the route aligned with r200. Since Nov 30 the window keeps only the OS1 signals whose bar is a
setup of `os_setup_quality_v1` (plus the window's one-bar held-gap OS1 signals) and drops every OS2 signal
(`advanced_options_os_setup_quality.apply_setup_rule`); the route above still routed every OS1 / OS2 signal, and on
Dec 1 the window cap cut 2,907 of 5,031 chosen contracts (37 %) for signals the window never keeps.
`REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT`, read by the Options scheduler at start (only while the route runs):
| OFF (default, unset, blank) | the route as above, byte for byte |
| RECORD | the route as above, and the KEPT route beside it on the same line (`kept_route`): the window's own setup rule
           on the session's 5m closes (one more read, the window's, under its own 2 s timeout), OS2 dropped, the kept
           OS1 signals and held gaps routed, what the cap cuts and which contracts would be requested |
| ON | the kept route IS the route: its signals, expressions and requested contracts (so the trade pass fetches only
       kept-signal contracts when the route is ON; with the route at RECORD it stays a line) |
Any other value stops the scheduler at start. A failed setup read leaves the kept route without signals (ON: nothing
requested) and says why. The window role sends the same kept-signal contracts to X5 (G106 W1,
`options_rest_cutoff_mark`, source SIGNAL_ROUTE), from its own chain rows.

r207 route (Dec 4 2026) - the kept route under crowding. Dec 3 14:35-14:55 the kept route cut 35-52 contracts where the
route cut 0-35: the window keeps a one-bar OS1 signal for every held gap of the first 5m bar (11 of 25 names on Dec 3,
valid 30 min), the route's own detector cannot form one (it needs two bars), so the kept route had 11-14 expressions
where the route had 0-13. The cut is order-free: sum of the expressions' unstreamed chosen contracts minus the window
cap, so a kept route can exceed the route's cut by exactly the contracts of the expressions only held gaps make; with
no such expression it never cuts more (the kept signals are a subset). What the order decided: round-robin over each
expression's chosen list (nearest expiry's two strikes first) gave each of 12+ expressions its nearest expiry's two
strikes and no preferred-band (7-21 session) expiry, while the window's X5 feed asks one strike per expiry.
`REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT_FIT` (Options scheduler; read only while the kept route runs):
| OFF (default, unset, blank) | the kept route exactly as above |
| RECORD | the kept block adds `fit`: the same kept expressions requested EXPIRY FIRST (each expression's best strike of
           each chosen expiry before any second strike, round-robin across expressions as before), its coverage
           (expressions and expiries with a request, expressions with a preferred-band request) beside the chosen
           order's, and the bound check: kept cut <= route cut + the unstreamed chosen contracts of the held-gap-only
           expressions (and <= the route's cut when there is none) |
| ON | the fitted plan IS the kept route's plan (what the kept route requests; the trade pass fetches it only when the
       kept route and the route are ON) |
Anything else, or RECORD / ON with the kept route OFF, stops the scheduler at start.
"""
from __future__ import annotations

import json
import math
import os
import time
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Callable, Collection, Iterable, Mapping, Sequence

from .contracts import canonical_sha256
from .fault_journal import emit_fault

UTC = timezone.utc
SIGNAL_ROUTE_SETTING = "REALTIME_V3_OPTIONS_SIGNAL_ROUTE"
SIGNAL_ROUTE_KEPT_SETTING = "REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT"
KEPT_VERSION = "options-signal-route-kept-v1"
SIGNAL_ROUTE_KEPT_FIT_SETTING = "REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT_FIT"
KEPT_FIT_VERSION = "options-signal-route-kept-fit-v1"
KEPT_LISTED = 40
SIGNAL_ROUTE_SETTING_EVENT = "OPTIONS_SIGNAL_ROUTE_SETTING"
SIGNAL_ROUTE_RECORD_EVENT = "OPTIONS_SIGNAL_ROUTE_RECORD"
SIGNAL_ROUTE_FAILED_EVENT = "OPTIONS_SIGNAL_ROUTE_RECORD_FAILED"
FAULT_SERVICE = "options-scheduler"
VERSION = "options-signal-route-record-v1"
POLICY_PATH = Path(__file__).parents[1] / "options" / "policies" / "options_signal_route_v1.json"
# The canonical sha256 of the policy file's parsed content (a line-ending change does not matter). A changed number is
# a new version: change the file and this pin together.
POLICY_SHA256 = "c65b4ade0ca101dcde622e9cfe8976a6ecce929ada563cbd9c4ce3671968d893"
DETECTORS = ("OS1", "OS2")
DAILY_SESSIONS = 15          # the OS equity context's history requirement
DAILY_MODES = ("HISTORICAL_RECONSTRUCTED", "LIVE_OBSERVED")

STATUS_OK = "OK"
STATUS_NO_CONTEXT = "NO_CONTEXT"
STATUS_READ_FAILED = "READ_FAILED"
STATUS_FAILED = "FAILED"

REJECT_DTE = "DTE_OUT_OF_RANGE"
REJECT_DTE_UNAVAILABLE = "DTE_UNAVAILABLE"
REJECT_DELTA_MISSING = "DELTA_MISSING"
REJECT_DELTA_SIGN = "DELTA_SIGN_MISMATCH"
REJECT_DELTA_BAND = "DELTA_OUT_OF_BAND"
REJECT_NO_BID = "NO_BID"
REJECT_NO_ASK = "NO_ASK_ABOVE_BID"
REJECT_SPREAD = "SPREAD_WIDE"

PICK_NEAREST, PICK_PREFERRED, PICK_FILL = "NEAREST", "PREFERRED", "FILL"
CAPABILITY_STREAM_TRADES, CAPABILITY_STREAM_QUOTES, CAPABILITY_CHAIN = "STREAM_TRADES", "STREAM_QUOTES", "CHAIN_ONLY"


# ---- the switch -------------------------------------------------------------------------------------------------------

class SignalRouteMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def parse_signal_route_mode(raw: object) -> SignalRouteMode:
    if isinstance(raw, SignalRouteMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{SIGNAL_ROUTE_SETTING} must be OFF, RECORD or ON, not {raw!r}")
    value = (raw or "").strip().upper() or SignalRouteMode.OFF.value
    try:
        return SignalRouteMode(value)
    except ValueError:
        raise ValueError(f"{SIGNAL_ROUTE_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def signal_route_kept_mode(environ: Mapping[str, str] | None = None) -> SignalRouteMode:
    """`REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT` (G106 W3); unset or blank is OFF; anything but OFF, RECORD or ON
    raises."""
    raw = (os.environ if environ is None else environ).get(SIGNAL_ROUTE_KEPT_SETTING)
    value = (raw or "").strip().upper() or SignalRouteMode.OFF.value
    try:
        return SignalRouteMode(value)
    except ValueError:
        raise ValueError(f"{SIGNAL_ROUTE_KEPT_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def signal_route_kept_fit_mode(environ: Mapping[str, str] | None = None) -> SignalRouteMode:
    """`REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT_FIT` (r207 route); unset or blank is OFF; anything but OFF, RECORD or ON
    raises."""
    raw = (os.environ if environ is None else environ).get(SIGNAL_ROUTE_KEPT_FIT_SETTING)
    value = (raw or "").strip().upper() or SignalRouteMode.OFF.value
    try:
        return SignalRouteMode(value)
    except ValueError:
        raise ValueError(f"{SIGNAL_ROUTE_KEPT_FIT_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def signal_route_mode(environ: Mapping[str, str] | None = None) -> SignalRouteMode:
    """`REALTIME_V3_OPTIONS_SIGNAL_ROUTE`; unset or blank is OFF; anything but OFF, RECORD or ON raises. The route runs
    inside the broad scan, which always runs (switch batch 2)."""
    environment = os.environ if environ is None else environ
    return parse_signal_route_mode(environment.get(SIGNAL_ROUTE_SETTING))


# ---- the policy -------------------------------------------------------------------------------------------------------

def _whole(document: Mapping, name: str, low: int, high: int, where: str) -> int:
    value = document.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"signal route policy: {where}.{name} must be a whole number in [{low}, {high}], not {value!r}")
    return value


def _real(document: Mapping, name: str, low: float, high: float, where: str) -> float:
    value = document.get(name)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not (
            low <= value <= high):
        raise ValueError(f"signal route policy: {where}.{name} must be a number in [{low}, {high}], not {value!r}")
    return float(value)


@dataclass(frozen=True, slots=True)
class SignalRoutePolicy:
    version: str
    sha256: str
    dte_minimum: int
    dte_maximum: int
    preferred: tuple[int, int]
    keep_nearest_expiry: bool
    delta_minimum: float
    delta_maximum: float
    delta_target: float
    bid_above: Decimal
    max_spread_fraction: float
    strikes_per_expiry: int
    expiries_per_signal: int
    per_signal_cap: int
    per_window_cap: int
    statement_timeout_seconds: int
    daily_read_budget_seconds: float
    document: Mapping

    @classmethod
    def from_document(cls, document: Mapping) -> "SignalRoutePolicy":
        if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
            raise ValueError("signal route policy: a document with a version is required")
        if document.get("applied") is not False:
            raise ValueError("signal route policy: applied must be false (a request is a fetch reason)")
        if list(document.get("detectors") or ()) != list(DETECTORS):
            raise ValueError(f"signal route policy: detectors must be {list(DETECTORS)}")
        if dict(document.get("side") or {}) != {"bullish": "call", "bearish": "put"}:
            raise ValueError("signal route policy: side must map bullish to call and bearish to put")
        dte = document.get("dte") or {}
        if dte.get("basis") != "XNYS_SESSIONS":
            raise ValueError("signal route policy: dte.basis must be XNYS_SESSIONS")
        minimum = _whole(dte, "minimum", 0, 60, "dte")
        maximum = _whole(dte, "maximum", minimum, 120, "dte")
        preferred = dte.get("preferred") or ()
        if (len(preferred) != 2 or any(isinstance(v, bool) or not isinstance(v, int) for v in preferred)
                or not minimum <= preferred[0] <= preferred[1] <= maximum):
            raise ValueError("signal route policy: dte.preferred must be [low, high] inside [minimum, maximum]")
        if not isinstance(dte.get("keep_nearest_expiry"), bool):
            raise ValueError("signal route policy: dte.keep_nearest_expiry must be true or false")
        delta = document.get("delta") or {}
        low = _real(delta, "abs_minimum", 0.0, 1.0, "delta")
        high = _real(delta, "abs_maximum", low, 1.0, "delta")
        target = _real(delta, "target_abs", low, high, "delta")
        if not low < high:
            raise ValueError("signal route policy: delta.abs_minimum must be below delta.abs_maximum")
        quote = document.get("quote") or {}
        bid_above = _real(quote, "bid_above", 0.0, 1000.0, "quote")
        if quote.get("ask_above_bid") is not True:
            raise ValueError("signal route policy: quote.ask_above_bid must be true")
        spread = _real(quote, "max_spread_fraction_of_mid", 0.0, 1.0, "quote")
        if spread <= 0:
            raise ValueError("signal route policy: quote.max_spread_fraction_of_mid must be above 0")
        selection = document.get("selection") or {}
        strikes = _whole(selection, "strikes_per_expiry", 1, 10, "selection")
        expiries = _whole(selection, "expiries_per_signal", 1, 10, "selection")
        per_signal = _whole(selection, "per_signal_cap", 1, strikes * expiries, "selection")
        per_window = _whole(selection, "per_window_cap", 1, 200, "selection")
        read = document.get("read") or {}
        return cls(
            version=str(document["version"]), sha256=canonical_sha256(dict(document)), dte_minimum=minimum,
            dte_maximum=maximum, preferred=(int(preferred[0]), int(preferred[1])),
            keep_nearest_expiry=bool(dte["keep_nearest_expiry"]), delta_minimum=low, delta_maximum=high,
            delta_target=target, bid_above=Decimal(str(bid_above)), max_spread_fraction=spread,
            strikes_per_expiry=strikes, expiries_per_signal=expiries, per_signal_cap=per_signal,
            per_window_cap=per_window,
            statement_timeout_seconds=_whole(read, "statement_timeout_seconds", 1, 60, "read"),
            daily_read_budget_seconds=_real(read, "daily_read_budget_seconds", 1.0, 120.0, "read"),
            document=document,
        )


def load_policy(path: Path | str = POLICY_PATH, *, pinned: str | None = POLICY_SHA256) -> SignalRoutePolicy:
    """The policy file; its parsed content must hash to `pinned` (None: any content, for tests)."""
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    digest = canonical_sha256(document)
    if pinned is not None and digest != pinned:
        raise ValueError(f"signal route policy {Path(path).name}: sha256 {digest} is not the pinned {pinned}")
    return SignalRoutePolicy.from_document(document)


@lru_cache(maxsize=1)
def signal_route_policy() -> SignalRoutePolicy:
    """The policy file, read once per process."""
    return load_policy()


def prepare_signal_route(environ: Mapping[str, str] | None = None) -> SignalRouteMode:
    """The scheduler's start check: the switch (raises when invalid); RECORD / ON also read
    and check the policy file here, so a broken file stops the service at start, never a window."""
    mode = signal_route_mode(environ)
    if mode is not SignalRouteMode.OFF:
        signal_route_policy()
        kept = signal_route_kept_mode(environ)  # G106 W3: an invalid value stops the scheduler here
        fit = signal_route_kept_fit_mode(environ)  # r207 route: so does an invalid fit value, or a fit without the kept
        if fit is not SignalRouteMode.OFF and kept is SignalRouteMode.OFF:
            raise ValueError(f"{SIGNAL_ROUTE_KEPT_FIT_SETTING}={fit.value} needs {SIGNAL_ROUTE_KEPT_SETTING} at "
                             "RECORD or ON (it orders the kept route)")
    return mode


# ---- DTE in exchange sessions ------------------------------------------------------------------------------------------

class TradingDte:
    """Exchange sessions after the session date up to and including the expiry (XNYS); the expiry day is 0, a past
    expiry negative (calendar days). None when the calendar cannot say."""

    def __init__(self, calendar=None) -> None:
        self._calendar = calendar
        self._memo: dict[tuple[date, date], int | None] = {}

    def calendar(self):
        if self._calendar is None:
            from options.calendar import OptionExchangeCalendar

            self._calendar = OptionExchangeCalendar("XNYS")
        return self._calendar

    def __call__(self, session_date: date, expiration_date: date) -> int | None:
        key = (session_date, expiration_date)
        if key not in self._memo:
            try:
                self._memo[key] = ((expiration_date - session_date).days if expiration_date <= session_date
                                   else int(self.calendar().sessions_between(session_date, expiration_date)))
            except Exception:  # noqa: BLE001 - an expiry the calendar cannot place is DTE_UNAVAILABLE
                self._memo[key] = None
        return self._memo[key]


# ---- the contract choice (pure) ---------------------------------------------------------------------------------------

def side_of(direction: int) -> str:
    if direction == 1:
        return "call"
    if direction == -1:
        return "put"
    raise ValueError(f"a stock signal direction is 1 or -1, not {direction!r}")


@dataclass(frozen=True, slots=True)
class ContractPick:
    contract_ticker: str
    expiration_date: date
    dte: int
    dte_calendar: int
    delta: float
    bid: Decimal
    ask: Decimal
    spread_fraction: float
    open_interest: int | None
    quote_age_seconds: float | None
    pick: str = ""


def check_contract(observation, *, side: str, session_date: date, policy: SignalRoutePolicy,
                   dte_of: Callable[[date, date], int | None]) -> tuple[str | None, ContractPick | None]:
    """(the first reason it is rejected, None) or (None, the contract as a pick). Checked in this order: DTE, delta,
    quote."""
    dte = dte_of(session_date, observation.expiration_date)
    if dte is None:
        return REJECT_DTE_UNAVAILABLE, None
    if not policy.dte_minimum <= dte <= policy.dte_maximum:
        return REJECT_DTE, None
    raw = getattr(observation, "delta", None)
    try:
        delta = None if raw is None else float(raw)
    except (TypeError, ValueError):
        delta = None
    if delta is None or not math.isfinite(delta):
        return REJECT_DELTA_MISSING, None
    if (side == "call" and delta < 0) or (side == "put" and delta > 0):
        return REJECT_DELTA_SIGN, None
    if not policy.delta_minimum <= abs(delta) <= policy.delta_maximum:
        return REJECT_DELTA_BAND, None
    bid, ask = observation.bid, observation.ask
    if bid is None or not bid > policy.bid_above:
        return REJECT_NO_BID, None
    if ask is None or not ask > bid:
        return REJECT_NO_ASK, None
    spread = float((ask - bid) / ((ask + bid) / 2))
    if spread > policy.max_spread_fraction:
        return REJECT_SPREAD, None
    quote_at = getattr(observation, "quote_at", None)
    age = None if quote_at is None else round((observation.observed_at - quote_at).total_seconds(), 1)
    return None, ContractPick(
        observation.contract_ticker, observation.expiration_date, int(dte),
        (observation.expiration_date - session_date).days, delta, bid, ask, spread, observation.open_interest, age)


@dataclass(slots=True)
class Expression:
    """One underlyer and side: what was considered, why the rest was rejected, and the contracts chosen."""
    underlyer: str
    side: str
    considered: int
    eligible: int
    expiries: int
    rejected: dict[str, int]
    chosen: list[ContractPick]


def choose_expression(observations: Iterable, *, underlyer: str, side: str, session_date: date,
                      policy: SignalRoutePolicy, dte_of: Callable[[date, date], int | None]) -> Expression:
    """The expression contracts one signal asks for. Expiries: the nearest eligible one (kept even outside the
    preferred band), then preferred-band expiries nearest first, then the others nearest first; inside an expiry the
    absolute delta nearest the target, then the tighter spread, then the ticker."""
    name = underlyer.upper()
    by_expiry: dict[date, list[ContractPick]] = {}
    rejected: dict[str, int] = {}
    considered = 0
    for observation in observations:
        if str(observation.underlying).upper() != name or str(observation.contract_type).lower() != side:
            continue
        considered += 1
        reason, pick = check_contract(observation, side=side, session_date=session_date, policy=policy, dte_of=dte_of)
        if reason is not None:
            rejected[reason] = rejected.get(reason, 0) + 1
            continue
        by_expiry.setdefault(pick.expiration_date, []).append(pick)
    for picks in by_expiry.values():
        picks.sort(key=lambda item: (abs(abs(item.delta) - policy.delta_target), item.spread_fraction,
                                     item.contract_ticker))
    expiries = sorted(by_expiry)
    order: list[tuple[date, str]] = []
    if policy.keep_nearest_expiry and expiries:
        order.append((expiries[0], PICK_NEAREST))
    low, high = policy.preferred
    for label, wanted in ((PICK_PREFERRED, lambda dte: low <= dte <= high), (PICK_FILL, lambda dte: True)):
        for expiry in expiries:
            if all(expiry != taken for taken, _ in order) and wanted(by_expiry[expiry][0].dte):
                order.append((expiry, label))
    chosen: list[ContractPick] = []
    for expiry, label in order[: policy.expiries_per_signal]:
        for pick in by_expiry[expiry][: policy.strikes_per_expiry]:
            if len(chosen) < policy.per_signal_cap:
                chosen.append(replace(pick, pick=label))
    return Expression(name, side, considered, sum(len(picks) for picks in by_expiry.values()), len(expiries),
                      dict(sorted(rejected.items())), chosen)


# ---- the signals (pure) -----------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class RouteSignal:
    detector: str
    underlyer: str
    direction: int
    signal_id: str
    market_time: datetime
    valid_until: datetime
    first_window: bool
    trigger: Decimal
    stop: Decimal
    target: Decimal
    prior_close: Decimal
    threshold: Decimal
    levels: Mapping | None


def route_signals(bars_by_ticker: Mapping[str, Sequence], *, security_ids: Mapping[str, object],
                  equity_cutoff: datetime, known_by: datetime, decision_at: datetime, session_close: datetime,
                  ) -> tuple[list[RouteSignal], dict[str, str]]:
    """The OS1 / OS2 signals alive at `decision_at` per underlyer, as the window role computes them
    (`live_signals`). No look-ahead: a bar that ends after the Equity cutoff or was observed after `known_by` is
    dropped before the detector sees it. Returns (signals, {ticker: why no signal could be computed})."""
    from .advanced_options_os_participation import live_signals, signal_levels

    signals: list[RouteSignal] = []
    failures: dict[str, str] = {}
    for ticker in sorted(bars_by_ticker):
        security_id = security_ids.get(ticker)
        if security_id is None:
            failures[ticker] = "NO_SECURITY_ID"
            continue
        usable = tuple(item for item in bars_by_ticker[ticker]
                       if item[0].bar_end <= equity_cutoff and item[0].system_observed_at <= known_by)
        try:
            found = live_signals(security_id=security_id, underlyer=ticker, bars=usable, equity_cutoff=equity_cutoff,
                                 decision_at=decision_at, session_close=session_close)
        except Exception as error:  # noqa: BLE001 - one name without signals, never the window
            failures[ticker] = f"SIGNAL_FAILED:{type(error).__name__}"
            continue
        for signal, first_window in found:
            if signal.detector_id not in DETECTORS:
                continue
            signals.append(RouteSignal(
                signal.detector_id, signal.underlyer, int(signal.direction), str(signal.signal_id),
                signal.market_time, signal.valid_until, bool(first_window), signal.trigger_price, signal.stop,
                signal.target, signal.prior_close, signal.threshold, signal_levels(signal)))
    signals.sort(key=lambda item: (item.underlyer, item.detector, item.market_time, item.signal_id))
    return signals, failures


# ---- the window plan (pure) -------------------------------------------------------------------------------------------

@dataclass(slots=True)
class ExpressionRequest:
    underlyer: str
    direction: int
    signals: list[RouteSignal]
    expression: Expression

    @property
    def key(self) -> str:
        return f"{self.underlyer}:{'C' if self.direction == 1 else 'P'}"


@dataclass(slots=True)
class WindowPlan:
    signals: list[RouteSignal]
    expressions: list[ExpressionRequest]
    requested: tuple[str, ...]
    cut_by_window_cap: int
    stream_trades: tuple[str, ...]
    capability: dict[str, str]


def expiry_first(picks: Sequence[ContractPick]) -> list[ContractPick]:
    """r207 route: an expression's chosen contracts with every chosen expiry's best strike first (in the expression's
    expiry order: nearest, preferred, fill), then every expiry's second strike, and so on."""
    expiry_rank: dict[date, int] = {}
    depth: dict[date, int] = {}
    keyed = []
    for index, pick in enumerate(picks):
        expiry_rank.setdefault(pick.expiration_date, len(expiry_rank))
        depth[pick.expiration_date] = depth.get(pick.expiration_date, -1) + 1
        keyed.append((depth[pick.expiration_date], expiry_rank[pick.expiration_date], index, pick))
    return [pick for *_key, pick in sorted(keyed, key=lambda item: item[:3])]


def plan_window(signals: Sequence[RouteSignal], observations: Sequence, *, session_date: date,
                policy: SignalRoutePolicy, dte_of: Callable[[date, date], int | None],
                bound_quote: Collection[str] = (), bound_trade: Collection[str] = (),
                fit: bool = False) -> WindowPlan:
    """One expression per underlyer and side for the window's live signals, and the contracts the window requests:
    expressions with a signal found as of this cutoff first, then the newest signal, then underlyer and side; slots taken
    round-robin up to the window cap. A contract whose trades are streamed needs no request and takes no slot.
    `fit` (r207 route, the kept route's fit only): each expression's queue is expiry first (`expiry_first`)."""
    bound_quote, bound_trade = frozenset(bound_quote), frozenset(bound_trade)
    by_underlyer: dict[str, list] = {}
    for observation in observations:
        by_underlyer.setdefault(str(observation.underlying).upper(), []).append(observation)
    groups: dict[tuple[str, int], list[RouteSignal]] = {}
    for signal in signals:
        groups.setdefault((signal.underlyer.upper(), signal.direction), []).append(signal)
    requests = [
        ExpressionRequest(underlyer, direction, members, choose_expression(
            by_underlyer.get(underlyer, ()), underlyer=underlyer, side=side_of(direction), session_date=session_date,
            policy=policy, dte_of=dte_of))
        for (underlyer, direction), members in groups.items()
    ]
    requests.sort(key=lambda item: (not any(signal.first_window for signal in item.signals),
                                    -max(signal.market_time for signal in item.signals).timestamp(),
                                    item.underlyer, -item.direction))
    capability: dict[str, str] = {}
    queues: list[list[str]] = []
    streamed: list[str] = []
    for request in requests:
        queue = []
        for pick in (expiry_first(request.expression.chosen) if fit else request.expression.chosen):
            ticker = pick.contract_ticker
            capability[ticker] = (CAPABILITY_STREAM_TRADES if ticker in bound_trade else
                                  CAPABILITY_STREAM_QUOTES if ticker in bound_quote else CAPABILITY_CHAIN)
            if ticker in bound_trade:
                streamed.append(ticker)
            else:
                queue.append(ticker)
        queues.append(queue)
    requested: list[str] = []
    while len(requested) < policy.per_window_cap and any(queues):
        for queue in queues:
            if queue and len(requested) < policy.per_window_cap:
                requested.append(queue.pop(0))
    return WindowPlan(list(signals), requests, tuple(requested), sum(len(queue) for queue in queues),
                      tuple(streamed), capability)


# ---- the kept route (G106 W3, pure) -------------------------------------------------------------------------------------

@dataclass(slots=True)
class KeptRoute:
    """The route of the signals the window keeps: OS1 at a setup of os_setup_quality_v1, the held gaps, no OS2."""
    detected: dict
    dropped: dict
    held_gaps: int
    signals: list[RouteSignal]
    plan: WindowPlan | None
    status: str = STATUS_OK
    reason: str | None = None
    # r207 route (REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT_FIT RECORD / ON only): the expiry-first plan, the chosen-order
    # plan (RECORD: `plan` is it; ON: `plan` is the fitted one) and the bound check against the route. None when OFF.
    fit: WindowPlan | None = None
    chosen_order: WindowPlan | None = None
    bound: dict | None = None
    fit_error: str | None = None       # r207 v2: a failed fit is this (the kept plan is then the chosen-order plan)


def plan_coverage(plan: WindowPlan | None) -> dict:
    """r207 route: how a plan's requests spread over its expressions: expressions with any request, (expression,
    expiry) pairs chosen and requested, expressions with a requested PREFERRED-band contract."""
    if plan is None:
        return {"expressions": 0, "expressions_with_request": 0, "expiries_chosen": 0, "expiries_with_request": 0,
                "expressions_with_preferred": 0}
    requested = frozenset(plan.requested)
    with_request = chosen_pairs = requested_pairs = preferred = 0
    for request in plan.expressions:
        chosen = request.expression.chosen
        asked = [pick for pick in chosen if pick.contract_ticker in requested]
        with_request += int(bool(asked))
        chosen_pairs += len({pick.expiration_date for pick in chosen})
        requested_pairs += len({pick.expiration_date for pick in asked})
        preferred += int(any(pick.pick == PICK_PREFERRED for pick in asked))
    return {"expressions": len(plan.expressions), "expressions_with_request": with_request,
            "expiries_chosen": chosen_pairs, "expiries_with_request": requested_pairs,
            "expressions_with_preferred": preferred}


def kept_cut_bound(route_plan: WindowPlan | None, kept_plan: WindowPlan | None, *,
                   bound_trade: Collection[str] = ()) -> dict:
    """r207 route: the kept route's cut against the route's. The cut of a plan is order-free (its expressions'
    unstreamed chosen contracts minus the window cap), every kept OS1 signal is one of the route's signals and an
    expression's contracts depend only on its underlyer and side, so the kept cut can exceed the route's only by the
    unstreamed chosen contracts of the expressions no route signal shares (the held gaps')."""
    streamed = frozenset(bound_trade)
    route_cut = 0 if route_plan is None else route_plan.cut_by_window_cap
    kept_cut = 0 if kept_plan is None else kept_plan.cut_by_window_cap
    shared = set() if route_plan is None else {(item.underlyer, item.direction) for item in route_plan.expressions}
    held_only = [] if kept_plan is None else [
        item for item in kept_plan.expressions if (item.underlyer, item.direction) not in shared]
    held_contracts = sum(1 for item in held_only for pick in item.expression.chosen
                         if pick.contract_ticker not in streamed)
    return {"route_cut": route_cut, "kept_cut": kept_cut, "held_gap_only_expressions": len(held_only),
            "held_gap_only_contracts": held_contracts, "bound": route_cut + held_contracts,
            "holds": kept_cut <= route_cut + held_contracts,
            "kept_cut_within_route_cut": kept_cut <= route_cut}


def _route_signal(signal, first_window: bool) -> RouteSignal:
    from .advanced_options_os_participation import signal_levels

    return RouteSignal(signal.detector_id, signal.underlyer, int(signal.direction), str(signal.signal_id),
                       signal.market_time, signal.valid_until, bool(first_window), signal.trigger_price, signal.stop,
                       signal.target, signal.prior_close, signal.threshold, signal_levels(signal))


def kept_signals(signals: Sequence[RouteSignal], names: Mapping[str, Mapping], *, setup_plan=None,
                 ) -> tuple[list[RouteSignal], dict, int]:
    """The window's rule on the route's signals: OS2 dropped, OS1 kept when its bar is a setup, plus the held-gap
    one-bar OS1 signals (built by the window's own `held_gap_signals` when `setup_plan` is given).
    Returns (kept, dropped counts, held gaps)."""
    from .advanced_options_os_setup_quality import held_gap_signals, keep_setup_signals

    os1 = [(signal, signal.first_window) for signal in signals if signal.detector == "OS1"]
    kept = [signal for signal, _first in keep_setup_signals({"OS1": os1}, names)["OS1"]]
    held = []
    if setup_plan is not None:
        try:
            held = [_route_signal(signal, first) for signal, first in held_gap_signals(setup_plan, names)]
        except Exception:  # noqa: BLE001 - no held gaps this window, as the window when its build fails
            held = []
    ids = {signal.signal_id for signal in kept}
    out = [signal for signal in held if signal.signal_id not in ids] + kept
    out.sort(key=lambda item: (item.underlyer, item.detector, item.market_time, item.signal_id))
    dropped = {"OS2": sum(1 for signal in signals if signal.detector == "OS2"),
               "OS1_NOT_A_SETUP": len(os1) - len(kept)}
    return out, dropped, len(out) - len(kept)


# ---- the read ---------------------------------------------------------------------------------------------------------

@dataclass(slots=True)
class DailyCache:
    """The 15 prior daily bars per name, for one session and history source."""
    key: tuple | None = None
    bars: dict = field(default_factory=dict)

    def for_key(self, key: tuple) -> "DailyCache":
        if self.key != key:
            self.key, self.bars = key, {}
        return self


@dataclass(frozen=True, slots=True)
class SignalBars:
    bars_by_ticker: Mapping[str, tuple]
    known_by: datetime
    daily_missing: Mapping[str, str]
    daily_read: int
    daily_cached: int
    daily_seconds: float
    intraday_bars: int
    intraday_gaps: tuple[str, ...]
    # G106 W3 (REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT RECORD / ON only): the window's setup-rule names
    # ({ticker: band and session closes}), the names without them, and a failed read's reason. None when OFF.
    setup_names: Mapping | None = None
    setup_missing: Mapping | None = None
    setup_error: str | None = None


def _setup_plan(*, equity_cutoff: datetime, decision_at: datetime, security_ids: Mapping, underlyings: Sequence[str]):
    """The few plan fields the window's setup rule reads (`advanced_options_os_setup_quality`)."""
    from types import SimpleNamespace

    return SimpleNamespace(
        cutoff=decision_at, equity_input_receipt=SimpleNamespace(cutoff=equity_cutoff),
        enrollment=SimpleNamespace(equity_plan=SimpleNamespace(security_ids=dict(security_ids))),
        control_plane=SimpleNamespace(session_date=equity_cutoff.date(),
                                      universe=SimpleNamespace(option_underlyings=tuple(underlyings))))


def read_setup_names_cursor(cursor, *, equity_cutoff: datetime, known_by: datetime, security_ids: Mapping,
                            underlyings: Sequence[str], daily: Mapping) -> tuple[dict, dict]:
    """G106 W3: the window's setup-rule inputs (`_session_names`: the band from the 15 prior daily bars and the
    session's final live 5m closes known by `known_by`), the window's own read and code."""
    from .advanced_options_os_setup_quality import _session_names

    plan = _setup_plan(equity_cutoff=equity_cutoff, decision_at=equity_cutoff, security_ids=security_ids,
                       underlyings=underlyings)
    usable = [{"known_by": known_by, "by_ticker": {ticker: daily.get(ticker, ()) for ticker in underlyings}}]
    return _session_names(cursor, plan, usable)


def read_signal_bars_cursor(cursor, *, equity_cutoff: datetime, context: Mapping, policy: SignalRoutePolicy,
                            cache: DailyCache, clock: Callable[[], float] = time.monotonic,
                            setup: bool = False) -> SignalBars:
    """The window role's OS inputs for the scheduler (dict cursor, read-only transaction, own statement timeout):
    the receipt's known-by time, the 15 prior daily bars (cached per session), the session's last 5m bars. `setup`
    (G106 W3, the kept route only): also the window's setup-rule names."""
    from options.calendar import OptionExchangeCalendar

    from .advanced_options_native_loader import _equity_bar
    from .advanced_options_os_participation import EXTENDED_5M_BARS
    from .equity_bar_repository import load_known_bar_revisions_cursor
    from .equity_history import equity_history_coordinates, load_equity_history_cursor

    from uuid import UUID

    cursor.execute(f"SET LOCAL statement_timeout = '{int(policy.statement_timeout_seconds)}s'")
    security_ids = dict(context["security_ids"])
    missing: dict[str, str] = {str(name): "NO_SECURITY_ID" for name in context["underlyings"]
                               if str(name) not in security_ids}
    underlyings = tuple(str(name) for name in context["underlyings"] if str(name) in security_ids)
    known_by = equity_cutoff
    if context.get("equity_receipt_id") is not None:
        cursor.execute("SELECT known_by FROM rt.cycle_receipts WHERE receipt_id=%s AND receipt_kind='INPUT_READY'",
                       (str(context["equity_receipt_id"]),))
        row = cursor.fetchone()
        if row is not None and row["known_by"] is not None:
            known_by = max(equity_cutoff, row["known_by"])
    history_source = UUID(str(context["history_source_cohort_id"]))
    daily = cache.for_key((equity_cutoff.date(), str(history_source))).bars
    cached = sum(1 for ticker in underlyings if ticker in daily)
    calendar = OptionExchangeCalendar("XNYS")
    sessions = calendar.trailing_sessions_before(equity_cutoff.date(), DAILY_SESSIONS)
    read = 0
    started = clock()
    for ticker in underlyings:
        if ticker in daily:
            continue
        if clock() - started > policy.daily_read_budget_seconds:
            missing[ticker] = "DAILY_READ_BUDGET"
            continue
        read += 1
        cursor.execute("SAVEPOINT options_signal_route_daily")
        try:
            history = load_equity_history_cursor(
                cursor, cohort_id=history_source, security_id=security_ids[ticker], ticker=ticker, interval="1d",
                adjusted=False, sessions=sessions, checked_at=equity_cutoff)
        except Exception as error:  # noqa: BLE001 - this name has no signal this window
            cursor.execute("ROLLBACK TO SAVEPOINT options_signal_route_daily")
            missing[ticker] = f"DAILY_READ_FAILED:{type(error).__name__}"
            continue
        cursor.execute("RELEASE SAVEPOINT options_signal_route_daily")
        rows = history.rows
        if tuple(row["session_date"] for row in rows) != sessions or any(
            row["availability_mode"] not in DAILY_MODES
            or (row["bar_start"], row["bar_end"]) != equity_history_coordinates(calendar, "1d", row["session_date"])[0]
            for row in rows
        ):
            missing[ticker] = "DAILY_INCOMPLETE"
            continue
        daily[ticker] = tuple((_equity_bar(row), row["created_at"]) for row in rows)
    daily_seconds = round(clock() - started, 3)
    cursor.execute(
        "SELECT instrument_id,security_id::text AS security_id FROM rt.instruments "
        "WHERE security_id=ANY(%s::uuid[]) AND contract_id IS NULL",
        ([str(security_ids[ticker]) for ticker in underlyings],),
    )
    ticker_by_security = {str(security_ids[ticker]): ticker for ticker in underlyings}
    instruments = {int(row["instrument_id"]): ticker_by_security[str(row["security_id"])] for row in cursor.fetchall()}
    cutoff_day = datetime.combine(equity_cutoff.date(), datetime.min.time(), UTC)
    loaded = load_known_bar_revisions_cursor(
        cursor, instrument_ids=tuple(instruments), interval="5m", basis="RAW_UNADJUSTED", known_by=known_by,
        start=cutoff_day, end=equity_cutoff, scopes=("RTH",), latest=EXTENDED_5M_BARS)
    intraday: dict[str, list] = {}
    for instrument_id, rows in loaded.items():
        for row in rows:
            if (row["availability_mode"] == "LIVE_OBSERVED" and row["is_final"]
                    and row["session_date"] == equity_cutoff.date()):
                intraday.setdefault(instruments[instrument_id], []).append((_equity_bar(row), row["created_at"]))
    bars = {ticker: (*daily[ticker], *intraday.get(ticker, ())) for ticker in underlyings if ticker in daily}
    gaps = tuple(sorted(ticker for ticker in underlyings
                        if not any(item[0].bar_end == equity_cutoff for item in intraday.get(ticker, ()))))
    setup_fields = {}
    if setup:
        try:
            names, setup_missing = read_setup_names_cursor(
                cursor, equity_cutoff=equity_cutoff, known_by=known_by, security_ids=security_ids,
                underlyings=underlyings, daily=daily)
            setup_fields = {"setup_names": names, "setup_missing": dict(sorted(setup_missing.items()))}
        except Exception as error:  # noqa: BLE001 - the kept route then has no signals and says why
            setup_fields = {"setup_names": {}, "setup_missing": {},
                            "setup_error": f"{type(error).__name__}: {error}"[:200]}
    return SignalBars(bars, known_by, dict(sorted(missing.items())), read, cached, daily_seconds,
                      sum(len(rows) for rows in intraday.values()), gaps, **setup_fields)


def read_signal_bars(provider, *, equity_cutoff: datetime, context: Mapping, policy: SignalRoutePolicy,
                     cache: DailyCache, setup: bool = False) -> SignalBars:
    """One read-only transaction on the scheduler's pool (a failure raises; the caller records it)."""
    from .database_access_v2 import APP_ROLE

    with provider.transaction(APP_ROLE, read_only=True, dict_cursor=True) as unit:
        return read_signal_bars_cursor(unit.cursor, equity_cutoff=equity_cutoff, context=context, policy=policy,
                                       cache=cache, **({"setup": True} if setup else {}))


# ---- the recorder -----------------------------------------------------------------------------------------------------

def _print_line(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_slot_rotation import _print_line as print_line

    print_line(event, document)


@dataclass(slots=True)
class WindowRoute:
    """One window's route: what was read and computed, and the plan (None when nothing can be requested)."""
    mode: SignalRouteMode
    session_date: date
    equity_cutoff: datetime
    started: float
    status: str = STATUS_OK
    reason: str | None = None
    decision_at: datetime | None = None
    bars: SignalBars | None = None
    failures: dict = field(default_factory=dict)
    plan: WindowPlan | None = None
    read_seconds: float | None = None
    compute_seconds: float | None = None
    kept: KeptRoute | None = None       # G106 W3: REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT RECORD / ON only

    @property
    def stock_signal(self) -> frozenset:
        """What the selector is given: the requested contracts under ON, nothing otherwise."""
        if self.mode is not SignalRouteMode.ON or self.plan is None:
            return frozenset()
        return frozenset(self.plan.requested)


def _money(value) -> str | None:
    return None if value is None else str(value)


def _pick_line(pick: ContractPick, plan: WindowPlan, requested: frozenset) -> list:
    return [pick.contract_ticker, pick.expiration_date.isoformat(), pick.dte, pick.dte_calendar, round(pick.delta, 4),
            _money(pick.bid), _money(pick.ask), round(pick.spread_fraction * 100, 2), pick.open_interest,
            pick.quote_age_seconds, pick.pick, plan.capability.get(pick.contract_ticker),
            pick.contract_ticker in requested]


SIGNAL_COLUMNS = ("detector", "underlyer", "direction", "signal_id", "market_time", "valid_until", "first_window",
                  "trigger", "stop", "target", "prior_close", "threshold", "levels", "expression")
EXPRESSION_COLUMNS = ("expression", "side", "signals", "considered", "eligible", "expiries", "rejected", "chosen")
CHOSEN_COLUMNS = ("contract", "expiry", "dte", "dte_calendar", "delta", "bid", "ask", "spread_pct", "oi",
                  "quote_age_s", "pick", "capability", "requested")
LEVEL_KEYS = ("close", "atr14", "pdh", "pdl", "pdc")


class SignalRouteRecorder:
    """The broad scan's signal route: one per scheduler process. `prepare` runs before the window's selection,
    `finish` after it; neither raises."""

    def __init__(self, mode: SignalRouteMode | str, *, policy: SignalRoutePolicy | None = None, reader=None,
                 emit: Callable[[str, Mapping[str, object]], None] = _print_line,
                 fault: Callable[..., object] = emit_fault, dte_of: Callable[[date, date], int | None] | None = None,
                 calendar=None, kept: SignalRouteMode | str | None = None,
                 fit: SignalRouteMode | str | None = None) -> None:
        self.mode = parse_signal_route_mode(mode)
        # G106 W3: REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT (None / OFF = the route as before).
        self.kept_mode = SignalRouteMode.OFF if kept is None else parse_signal_route_mode(kept)
        # r207 route: REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT_FIT (None / OFF = the kept route as before; read only while
        # the kept route runs).
        self.fit_mode = (SignalRouteMode.OFF if fit is None or self.kept_mode is SignalRouteMode.OFF
                         else parse_signal_route_mode(fit))
        self.policy = policy if policy is not None or self.mode is SignalRouteMode.OFF else signal_route_policy()
        self._reader = read_signal_bars if reader is None else reader
        self._emit, self._fault = emit, fault
        self._dte = TradingDte(calendar) if dte_of is None else dte_of
        self._calendar = calendar
        self._daily = DailyCache()

    def start(self) -> None:
        if self.mode is SignalRouteMode.OFF:
            return
        self._safe_emit(SIGNAL_ROUTE_SETTING_EVENT, {
            "mode": self.mode.value, "setting": SIGNAL_ROUTE_SETTING, "version": VERSION,
            "applied": self.mode is SignalRouteMode.ON, "policy": dict(self.policy.document),
            "policy_sha256": self.policy.sha256,
            **({} if self.kept_mode is SignalRouteMode.OFF else {
                "kept_mode": self.kept_mode.value, "kept_setting": SIGNAL_ROUTE_KEPT_SETTING,
                "kept_version": KEPT_VERSION}),
            **({} if self.fit_mode is SignalRouteMode.OFF else {
                "kept_fit_mode": self.fit_mode.value, "kept_fit_setting": SIGNAL_ROUTE_KEPT_FIT_SETTING,
                "kept_fit_version": KEPT_FIT_VERSION}),
        })

    def _session_close(self, session_date: date) -> datetime:
        if self._calendar is None:
            from options.calendar import OptionExchangeCalendar

            self._calendar = OptionExchangeCalendar("XNYS")
        return self._calendar.session_close(session_date)

    def prepare(self, provider, *, session_date: date, equity_cutoff: datetime, changes: Sequence,
                bound_quote: Collection[str] = (), bound_trade: Collection[str] = (),
                context: Mapping | None = None) -> WindowRoute:
        """Read, compute the live signals and choose their contracts. Never raises: a failure leaves no plan and a
        reason."""
        route = WindowRoute(self.mode, session_date, equity_cutoff, time.monotonic())
        try:
            if not context or context.get("error"):
                route.status = STATUS_NO_CONTEXT
                route.reason = str((context or {}).get("error") or "NO_SIGNAL_CONTEXT")[:200]
                return route
            decision_at = context.get("decision_at") or equity_cutoff
            route.decision_at = decision_at
            read_started = time.monotonic()
            kept_on = self.kept_mode is not SignalRouteMode.OFF
            try:
                bars = self._reader(provider, equity_cutoff=equity_cutoff, context=context, policy=self.policy,
                                    cache=self._daily, **({"setup": True} if kept_on else {}))
            except Exception as error:  # noqa: BLE001 - nothing is requested this window
                route.status, route.reason = STATUS_READ_FAILED, f"{type(error).__name__}: {error}"[:200]
                return route
            finally:
                route.read_seconds = round(time.monotonic() - read_started, 3)
            route.bars = bars
            compute_started = time.monotonic()
            signals, route.failures = route_signals(
                bars.bars_by_ticker, security_ids=dict(context["security_ids"]), equity_cutoff=equity_cutoff,
                known_by=bars.known_by, decision_at=decision_at, session_close=self._session_close(session_date))
            route.plan = plan_window(
                signals, [change.observation for change in changes], session_date=session_date, policy=self.policy,
                dte_of=self._dte, bound_quote=bound_quote, bound_trade=bound_trade)
            if kept_on:  # G106 W3: the route of the signals the window keeps
                route.kept = self._kept_route(signals, bars, changes=changes, session_date=session_date,
                                              equity_cutoff=equity_cutoff, decision_at=decision_at, context=context,
                                              bound_quote=bound_quote, bound_trade=bound_trade)
                if self.fit_mode is not SignalRouteMode.OFF and route.kept.plan is not None:
                    # r207 route: the kept cut against the route's (before the kept route may replace it below). Its
                    # own try (v2): a failure is the fit block's error, never the route's or the kept plan's.
                    try:
                        route.kept.bound = kept_cut_bound(route.plan, route.kept.chosen_order or route.kept.plan,
                                                          bound_trade=bound_trade)
                    except Exception as error:  # noqa: BLE001
                        route.kept.bound = {"error": f"{type(error).__name__}: {error}"[:200]}
                if self.kept_mode is SignalRouteMode.ON:
                    route.plan = route.kept.plan
            route.compute_seconds = round(time.monotonic() - compute_started, 3)
        except Exception as error:  # noqa: BLE001 - never the window
            route.status, route.reason, route.plan = STATUS_FAILED, f"{type(error).__name__}: {error}"[:200], None
        return route

    def _kept_route(self, signals, bars, *, changes, session_date, equity_cutoff, decision_at, context, bound_quote,
                    bound_trade) -> KeptRoute:
        """G106 W3: the kept signals and their plan. A missing setup read leaves no kept signal (said on the line)."""
        names = getattr(bars, "setup_names", None)
        detected = {detector: sum(1 for signal in signals if signal.detector == detector) for detector in DETECTORS}
        error = getattr(bars, "setup_error", None)
        if names is None or error:
            return KeptRoute(detected, {"ALL": len(signals)}, 0, [], None, STATUS_READ_FAILED,
                             error or "NO_SETUP_NAMES")
        setup_plan = _setup_plan(equity_cutoff=equity_cutoff, decision_at=decision_at,
                                 security_ids=dict(context["security_ids"]), underlyings=tuple(names))
        kept, dropped, held = kept_signals(signals, names, setup_plan=setup_plan)
        observations = [change.observation for change in changes]
        plan = plan_window(kept, observations, session_date=session_date,
                           policy=self.policy, dte_of=self._dte, bound_quote=bound_quote, bound_trade=bound_trade)
        if self.fit_mode is SignalRouteMode.OFF:
            return KeptRoute(detected, dropped, held, kept, plan)
        # r207 route: the same kept expressions, requested expiry first; ON: that is the kept route's plan. Its own try
        # (v2): a failed fit leaves the kept route exactly as without the fit (its chosen-order plan, in every mode)
        # and says why in the fit block.
        try:
            fitted = plan_window(kept, observations, session_date=session_date, policy=self.policy, dte_of=self._dte,
                                 bound_quote=bound_quote, bound_trade=bound_trade, fit=True)
        except Exception as error:  # noqa: BLE001
            return KeptRoute(detected, dropped, held, kept, plan, chosen_order=plan,
                             fit_error=f"{type(error).__name__}: {error}"[:200])
        decides = self.fit_mode is SignalRouteMode.ON
        return KeptRoute(detected, dropped, held, kept, fitted if decides else plan, fit=fitted, chosen_order=plan)

    def finish(self, route: WindowRoute, *, selection, window_id: str | None, changes: Sequence = (),
               coverage: Mapping | None = None) -> dict[str, object]:
        """The window's OPTIONS_SIGNAL_ROUTE_RECORD line (after the selection, so it can say what the request changed)
        and the cycle result's summary. Never raises."""
        try:
            document = self._document(route, selection=selection, window_id=window_id, changes=changes,
                                      coverage=coverage)
            self._emit(SIGNAL_ROUTE_RECORD_EVENT, document)
            return {"status": route.status, "mode": self.mode.value, "applied": document["applied"],
                    "signals": document["totals"]["signals"], "requested": document["totals"]["requested"],
                    "seconds": document["seconds"]}
        except Exception as error:  # noqa: BLE001
            detail = f"{type(error).__name__}: {error}"[:300]
            self._safe_emit(SIGNAL_ROUTE_FAILED_EVENT, {
                "mode": self.mode.value, "error": detail, "session": str(route.session_date),
                "equity_cutoff": str(route.equity_cutoff), "window_id": window_id})
            self._safe_fault(
                kind="OPTIONS_SIGNAL_ROUTE_RECORD_FAILED", severity="DEGRADED", recoverable=True, action="SKIP_WINDOW",
                service=FAULT_SERVICE, key=type(error).__name__,
                message=f"options signal route record failed at {route.equity_cutoff}: {detail}"[:300],
                context={"session": str(route.session_date), "equity_cutoff": str(route.equity_cutoff)})
            return {"status": STATUS_FAILED, "mode": self.mode.value, "reason": detail[:160]}

    def _document(self, route: WindowRoute, *, selection, window_id, changes, coverage) -> dict:
        plan = route.plan
        requested = frozenset(() if plan is None else plan.requested)
        candidates = {candidate.contract_ticker: candidate for candidate in getattr(selection, "candidates", ())}
        from .options_broad_scan import SOURCE_STOCK_SIGNAL

        signal_candidates = [candidate for candidate in candidates.values()
                             if SOURCE_STOCK_SIGNAL in candidate.sources]
        if self.mode is SignalRouteMode.ON:
            # What the selector did with them: a contract only the signal asked for is a new request; one that was a
            # candidate anyway moved ahead in the request order.
            only = sum(1 for candidate in signal_candidates if tuple(candidate.sources) == (SOURCE_STOCK_SIGNAL,))
            effect = {"stock_signal_candidates": len(signal_candidates), "signal_only": only,
                      "shared_with_other_sources": len(signal_candidates) - only}
        else:
            already = sum(1 for ticker in requested if ticker in candidates)
            effect = {"already_candidates": already, "would_be_new": len(requested) - already}
        # Which requested contracts would cost a first page in this window's trade pass: none fetched yet and traded
        # today, or a changed (or unknown) day volume since the last capture. An estimate: the pass's own clock decides
        # a settled tail.
        by_ticker = {change.observation.contract_ticker: change for change in changes}
        coverage = coverage if isinstance(coverage, Mapping) else {}
        first_pages = 0
        for ticker in requested:
            change = by_ticker.get(ticker)
            if change is None:
                continue
            if ticker not in coverage:
                first_pages += int(change.day_volume != 0)
            else:
                first_pages += int(change.traded is not False)
        effect["first_page_estimate"] = first_pages
        signals = [] if plan is None else plan.signals
        by_detector: dict[str, dict[str, int]] = {}
        for signal in signals:
            side = by_detector.setdefault(signal.detector, {"bull": 0, "bear": 0})
            side["bull" if signal.direction == 1 else "bear"] += 1
        rejected: dict[str, int] = {}
        for request in ([] if plan is None else plan.expressions):
            for reason, count in request.expression.rejected.items():
                rejected[reason] = rejected.get(reason, 0) + count
        key_of = {} if plan is None else {
            (request.underlyer, request.direction): request.key for request in plan.expressions}
        bars = route.bars
        return {
            "mode": self.mode.value, "applied": self.mode is SignalRouteMode.ON and plan is not None,
            "session": str(route.session_date), "equity_cutoff": route.equity_cutoff.isoformat(),
            "window_id": window_id, "version": VERSION, "policy": self.policy.version,
            "policy_sha256": self.policy.sha256, "status": route.status, "reason": route.reason,
            "decision_at": None if route.decision_at is None else route.decision_at.isoformat(),
            "known_by": None if bars is None else bars.known_by.isoformat(),
            "read": None if bars is None else {
                "seconds": route.read_seconds, "daily_seconds": bars.daily_seconds, "daily_read": bars.daily_read,
                "daily_cached": bars.daily_cached, "daily_missing": dict(bars.daily_missing),
                "names_with_bars": len(bars.bars_by_ticker), "intraday_bars": bars.intraday_bars,
                "intraday_gaps": list(bars.intraday_gaps)},
            # The window blocks both OS lanes when any name's context is incomplete; this route keeps the other names.
            "window_lanes_would_block": None if bars is None else bool(bars.daily_missing or bars.intraday_gaps),
            "signal_failures": dict(sorted(route.failures.items())),
            "by_detector": dict(sorted(by_detector.items())),
            "totals": {
                "signals": len(signals), "expressions": 0 if plan is None else len(plan.expressions),
                "chosen": 0 if plan is None else sum(len(request.expression.chosen) for request in plan.expressions),
                "requested": len(requested), "cut_by_window_cap": 0 if plan is None else plan.cut_by_window_cap,
                "stream_trades": 0 if plan is None else len(plan.stream_trades),
                "requested_bound_quote": 0 if plan is None else sum(
                    1 for ticker in requested if plan.capability.get(ticker) == CAPABILITY_STREAM_QUOTES),
                "rejected": dict(sorted(rejected.items())), **effect,
            },
            "signal_columns": list(SIGNAL_COLUMNS),
            "signals": [[
                signal.detector, signal.underlyer, signal.direction, signal.signal_id, signal.market_time.isoformat(),
                signal.valid_until.isoformat(), signal.first_window, _money(signal.trigger), _money(signal.stop),
                _money(signal.target), _money(signal.prior_close), _money(signal.threshold),
                None if not signal.levels else [signal.levels.get(key) for key in LEVEL_KEYS],
                key_of.get((signal.underlyer.upper(), signal.direction)),
            ] for signal in signals],
            "expression_columns": list(EXPRESSION_COLUMNS), "chosen_columns": list(CHOSEN_COLUMNS),
            "expressions": [] if plan is None else [[
                request.key, request.expression.side, len(request.signals), request.expression.considered,
                request.expression.eligible, request.expression.expiries, dict(request.expression.rejected),
                [_pick_line(pick, plan, requested) for pick in request.expression.chosen],
            ] for request in plan.expressions],
            "requested": [] if plan is None else list(plan.requested),
            "compute_seconds": route.compute_seconds,
            **({} if self.kept_mode is SignalRouteMode.OFF else {"kept_route": self._kept_document(route)}),
            "seconds": round(time.monotonic() - route.started, 3),
        }

    def _kept_document(self, route: WindowRoute) -> dict:
        """G106 W3: the kept route's block of the line (RECORD: beside the route; ON: the route above is this one)."""
        kept = route.kept
        bars = route.bars
        document = {"mode": self.kept_mode.value, "version": KEPT_VERSION,
                    "decides": self.kept_mode is SignalRouteMode.ON,
                    "setup": None if bars is None else {
                        "names": None if bars.setup_names is None else len(bars.setup_names),
                        "missing": dict(bars.setup_missing or {}), "error": bars.setup_error}}
        if kept is None:
            return {**document, "status": route.status, "reason": route.reason}
        plan = kept.plan
        requested = [] if plan is None else list(plan.requested)
        return {
            **document, "status": kept.status, "reason": kept.reason, "detected": kept.detected,
            "dropped": kept.dropped, "held_gap_signals": kept.held_gaps, "kept": len(kept.signals),
            "kept_signals": [[signal.underlyer, signal.direction, signal.signal_id, signal.market_time.isoformat(),
                              signal.first_window] for signal in kept.signals[:KEPT_LISTED]],
            "expressions": 0 if plan is None else len(plan.expressions),
            "chosen": 0 if plan is None else sum(len(request.expression.chosen) for request in plan.expressions),
            "requested": len(requested), "cut_by_window_cap": 0 if plan is None else plan.cut_by_window_cap,
            "stream_trades": 0 if plan is None else len(plan.stream_trades),
            "requested_contracts": requested,
            **({} if self.fit_mode is SignalRouteMode.OFF else {"fit": self._fit_document(kept)}),
        }

    def _fit_document(self, kept: KeptRoute) -> dict:
        """r207 route: the kept block's `fit` (RECORD: beside the chosen-order kept plan; ON: the kept plan is it).
        Never raises (v2): a failure is the block's `error`, the rest of the line as without the fit."""
        head = {"mode": self.fit_mode.value, "version": KEPT_FIT_VERSION}
        if kept.fit_error is not None:
            return {**head, "decides": False, "error": kept.fit_error, "bound": kept.bound}
        try:
            return self._fit_block(kept)
        except Exception as error:  # noqa: BLE001
            return {**head, "decides": self.fit_mode is SignalRouteMode.ON,
                    "error": f"{type(error).__name__}: {error}"[:200]}

    def _fit_block(self, kept: KeptRoute) -> dict:
        fitted, chosen_order = kept.fit, kept.chosen_order
        fit_requested = () if fitted is None else fitted.requested
        order_requested = () if chosen_order is None else chosen_order.requested
        fit_set, order_set = frozenset(fit_requested), frozenset(order_requested)
        # What the fit asks for that the chosen order does not, and the reverse (the kept block lists the plan that
        # decides: the chosen order's under RECORD, the fit's under ON), so the line stays small.
        return {
            "mode": self.fit_mode.value, "version": KEPT_FIT_VERSION, "decides": self.fit_mode is SignalRouteMode.ON,
            "order": "EXPIRY_FIRST", "requested": len(fit_requested),
            "cut_by_window_cap": 0 if fitted is None else fitted.cut_by_window_cap,
            "added": [ticker for ticker in fit_requested if ticker not in order_set],
            "removed": [ticker for ticker in order_requested if ticker not in fit_set],
            "coverage": plan_coverage(fitted), "chosen_order_coverage": plan_coverage(chosen_order),
            "bound": kept.bound,
        }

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


def start_signal_route(mode: SignalRouteMode | str | None = None, **kwargs) -> SignalRouteRecorder | None:
    """The scheduler's start: None for OFF (nothing is logged, nothing runs); otherwise the route, after its start
    line."""
    mode = signal_route_mode() if mode is None else parse_signal_route_mode(mode)
    if mode is SignalRouteMode.OFF:
        return None
    if "kept" not in kwargs:  # G106 W3: the kept route's switch, read with the route's
        kwargs["kept"] = signal_route_kept_mode()
    if "fit" not in kwargs:  # r207 route: the kept route's fit, read with it
        kwargs["fit"] = signal_route_kept_fit_mode()
    route = SignalRouteRecorder(mode, **kwargs)
    route.start()
    return route


__all__ = [
    "ContractPick", "DailyCache", "Expression", "KeptRoute", "POLICY_PATH", "POLICY_SHA256", "RouteSignal",
    "SIGNAL_ROUTE_KEPT_SETTING", "SIGNAL_ROUTE_RECORD_EVENT", "SIGNAL_ROUTE_SETTING", "SignalBars", "SignalRouteMode", "SignalRoutePolicy", "SignalRouteRecorder", "TradingDte",
    "WindowPlan", "WindowRoute", "check_contract", "choose_expression", "load_policy", "parse_signal_route_mode",
    "SIGNAL_ROUTE_KEPT_FIT_SETTING", "expiry_first", "kept_cut_bound", "plan_coverage", "signal_route_kept_fit_mode",
    "kept_signals", "plan_window", "prepare_signal_route", "read_setup_names_cursor", "read_signal_bars",
    "read_signal_bars_cursor", "route_signals", "signal_route_kept_mode", "signal_route_mode", "signal_route_policy",
    "start_signal_route",
]
