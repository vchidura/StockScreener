"""G106 RB12 (W10, Dec 2 2026): an aggressor side for REST-fetched option trades, RECORD only.

Design: docs/g106/G106_REST_BREADTH_DESIGN_20261124.md section 6.2 ("journal quotes at the trade's time for bound
contracts, `/v3/quotes` for a few large prints"). Work item: rollout/options-work-items-20261201/WORK_ITEMS.md W10.

Why: an execution the targeted trade pass (`options_rest_trades`) stores in `rt.option_rest_trades` carries no side,
so all REST premium is unclassified and cannot count toward bought / sold flow (Flow page prints, Options tide, O1
direction). This module places each eligible REST execution against a quote from its own time, with the stream's own
rule, and records what that would give. It changes no row, no lane and no page.

The rule is the flow engine's (`option_flow.classifier.classify_aggression`, aggression_v1), so a REST side means what
a streamed print's side means: price at or above the ask AT_OR_ABOVE_ASK (BOUGHT), at or below a positive bid
AT_OR_BELOW_BID (SOLD), else INSIDE_SPREAD with its position in the spread (above the midpoint leans BOUGHT, below
leans SOLD, at it MID; a lean is never tide flow, as on the stream). A locked / crossed quote, a quote without an
offer, a quote older than `stale_quote_ms` before the trade, a multi-leg or an unknown condition: no side, with the
reason. Confidence as on the stream: HIGH <= `fresh_quote_ms`, MEDIUM <= `stale_quote_ms`, LOW for a quote in the
trade's own millisecond or a negotiated (cross / floor) print. One exception, labelled: a quote PROVEN standing at
the trade (a later snapshot or as-of-cutoff quote says its last change was at or before the trade, so nothing changed
between) is used whatever its age, with MEDIUM confidence at most and the method suffix `_STANDING`.

Quote sources, freshest first (ties in this order):
- JOURNAL: the session journal's streamed NBBO at or before the trade's millisecond, for the batch's contracts with
  streamed quotes (capability STREAM_QUOTES: the quote-only top-ups). The design's main source. The scheduler reads the
  Options cohort's journals of the session (`rt.advanced_journal_registry`, resolved under
  `REALTIME_V2_ADVANCED_JOURNAL_DIR`) read-only, one indexed point lookup per trade, within `journal.budget_seconds`. The journals volume is mounted today
  only in the Options ingress / window containers, not in the scheduler: until it is mounted (read-only) there, the
  line says NOT_MOUNTED and nothing is read.
- STREAM_PRINT: a stored streamed print (`rt.option_flow_events`) of the same execution (contract and sequence number
  equal, SIP millisecond equal; Dec 1: 427 of 427 stream prints inside the REST coverage matched this way, with equal
  price and size). That execution already has the stream's side and is already in the tide: counted apart, never in
  `would_add`.
- STREAM_QUOTE: the NBBO an earlier stored streamed print of the same contract carried (journal quotes kept by the flow
  engine); its age is the trade's time minus that quote's time.
- CHAIN_SNAPSHOT: the quote of a chain observation (`rt.option_breadth_observations`, last change `quote_at`); proven
  standing when the capture was taken at or after the trade.
- CUTOFF_QUOTE: an X5 as-of-cutoff REST quote (`rt.option_rest_cutoff_quotes`, status OK); proven standing for a trade
  between the quote's SIP time and the cutoff.
- REST_QUOTE: `GET /v3/quotes/{contract}?timestamp.lte=<trade SIP ns>&order=desc&sort=timestamp&limit=1` for the
  largest eligible prints still without a side (premium >= `large_print.min_premium`, at most
  `large_print.max_requests_per_window` per window), through the trade pass's transport, each request reserved and
  finished in `rt.provider_request_ledger` under this step's own session scope (`<authorization>:REST_TRADE_SIDE`,
  `session_request_ceiling`), charged to the shared account ceiling. A 429 stops the step's requests at once.

Scope per window: the eligible executions (one body, correction 0, treatment INCLUDED) FIRST SEEN in the window's batch
(`first_batch_sequence`), so each execution is sided once per session; at most `max_trades_per_batch` (the line says
when it truncated).

Switch `REALTIME_V3_OPTIONS_REST_TRADE_SIDE` (Options scheduler):
| OFF (default, unset, blank) | nothing: no query, no request, no line, no key anywhere (r204-base exactly) |
| RECORD | after the trade pass commits its batch: one `OPTIONS_REST_TRADE_SIDE_RECORD` line per window (trades sided /
           unsided, method, source, quote age at the trade, confidence, the bought / sold totals the side would add);
           the few `/v3/quotes` requests; nothing else is written. Never fails the pass, the window or the cycle |
| ON | REFUSED at start (designed, not accepted): ON would fill the activity rows' ask / bid / inside premium and the
       classified fraction (new feature revision) for the lanes and the tide to read; it waits for the replay
       acceptance (agreement with the streamed aggressor >= the agreed rate) and the user's yes |
Anything else stops the scheduler at start.
"""
from __future__ import annotations

import bisect
import json
import os
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Callable, Iterable, Mapping, Sequence
from urllib.parse import quote as url_quote
from uuid import uuid4

from .contracts import canonical_sha256

UTC = timezone.utc

TRADE_SIDE_SETTING = "REALTIME_V3_OPTIONS_REST_TRADE_SIDE"
TRADE_SIDE_RECORD_EVENT = "OPTIONS_REST_TRADE_SIDE_RECORD"
TRADE_SIDE_FAILED_EVENT = "OPTIONS_REST_TRADE_SIDE_RECORD_FAILED"
VERSION = "rest-trade-side-record-v1"
ENDPOINT_CLASS = "OPTIONS_QUOTES_AT_TRADE"
BASE_URL = "https://api.massive.com"
RESPONSE_BYTE_CEILING = 200_000
ACCOUNTED_RESPONSE_BYTE_CEILING = RESPONSE_BYTE_CEILING + 1
STATEMENT_TIMEOUT = "20s"
LISTED = 12

SOURCE_JOURNAL = "JOURNAL"
SOURCE_STREAM_PRINT = "STREAM_PRINT"
SOURCE_STREAM_QUOTE = "STREAM_QUOTE"
SOURCE_CHAIN = "CHAIN_SNAPSHOT"
SOURCE_CUTOFF = "CUTOFF_QUOTE"
SOURCE_REST_QUOTE = "REST_QUOTE"
SOURCES = (SOURCE_JOURNAL, SOURCE_STREAM_PRINT, SOURCE_STREAM_QUOTE, SOURCE_CHAIN, SOURCE_CUTOFF, SOURCE_REST_QUOTE)

BOUGHT, SOLD, LEAN_BOUGHT, LEAN_SOLD, MID, UNSIDED = "BOUGHT", "SOLD", "LEAN_BOUGHT", "LEAN_SOLD", "MID", "UNSIDED"
DIRECTIONS = (BOUGHT, SOLD, LEAN_BOUGHT, LEAN_SOLD, MID, UNSIDED)
AGE_BUCKETS = ((100, "<=100ms"), (1_000, "<=1s"), (5_000, "<=5s"), (15_000, "<=15s"), (60_000, "<=60s"))
SIZE_BUCKETS = ((9, "1-9"), (49, "10-49"), (99, "50-99"), (499, "100-499"))

POLICY: dict[str, object] = {
    "version": "rest-trade-side-v1",
    "applied": False,
    "rule": "flow engine aggression_v1 (option_flow.classifier.classify_aggression): price >= ask AT_OR_ABOVE_ASK, "
            "price <= bid (bid > 0) AT_OR_BELOW_BID, else INSIDE_SPREAD with its position; locked / crossed, no offer, "
            "older than stale_quote_ms, multi-leg or unknown condition: no side",
    "fresh_quote_ms": 1_000,
    "stale_quote_ms": 5_000,
    "standing": "a quote proven standing at the trade (a later snapshot or cutoff quote dates its last change at or "
                "before the trade) is used whatever its age, MEDIUM confidence at most, method suffix _STANDING",
    "direction": {"AT_OR_ABOVE_ASK": BOUGHT, "AT_OR_BELOW_BID": SOLD,
                  "INSIDE_SPREAD": "position > 0.5 LEAN_BOUGHT, < 0.5 LEAN_SOLD, = 0.5 MID; a lean is never tide flow"},
    "sources": list(SOURCES),
    "source_choice": "the freshest quote at or before the trade; ties in the order of sources; a stream print of the "
                     "same execution (contract, sequence number, SIP millisecond) takes the stream's own side",
    "scope": "eligible executions (one body, correction 0, treatment INCLUDED) first seen in the window's batch",
    "max_trades_per_batch": 200_000,  # Dec 1: p50 30,193, p90 62,952, max 115,294 first-seen per batch
    "journal": {"contracts": "the batch's contracts with STREAM_QUOTES", "budget_seconds": 5,
                "lookup": "newest Q at or before the trade's millisecond (source_timestamp, event_offset)"},
    "stream_lookback_seconds": 300,
    "large_print": {"min_premium": 25_000, "max_requests_per_window": 12, "workers": 4, "fetch_seconds": 8,
                    "endpoint": "/v3/quotes/{contract}?timestamp.lte=<trade sip ns>&order=desc&sort=timestamp&limit=1"},
    "session_request_ceiling": 2_000,
    "stop_on_status": [429],
    "would_add": "BOUGHT = AT_OR_ABOVE_ASK premium, SOLD = AT_OR_BELOW_BID premium (the tide's own rule), excluding "
                 "executions a stored stream print already carries",
    "multiplier": 100,
}
POLICY_SHA256 = canonical_sha256(POLICY)
_FRESH_MS = int(POLICY["fresh_quote_ms"])
_STALE_MS = int(POLICY["stale_quote_ms"])
_LARGE = POLICY["large_print"]
_MULTIPLIER = int(POLICY["multiplier"])


# ---- the switch ------------------------------------------------------------------------------------------------------

class TradeSideMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_trade_side_mode(raw: object) -> TradeSideMode:
    if isinstance(raw, TradeSideMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{TRADE_SIDE_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or TradeSideMode.OFF.value
    if value == "ON":
        raise ValueError(
            f"{TRADE_SIDE_SETTING}=ON is not accepted yet: RB12 stays RECORD until a replay shows agreement with the "
            "streamed aggressor at the agreed rate and the user says yes (set OFF or RECORD)")
    try:
        return TradeSideMode(value)
    except ValueError:
        raise ValueError(f"{TRADE_SIDE_SETTING} must be OFF or RECORD, not {raw!r}") from None


def trade_side_mode(environ: Mapping[str, str] | None = None) -> TradeSideMode:
    """`REALTIME_V3_OPTIONS_REST_TRADE_SIDE`; unset or blank is OFF; ON and anything else raise (scheduler start)."""
    return parse_trade_side_mode((os.environ if environ is None else environ).get(TRADE_SIDE_SETTING))


# ---- quotes ----------------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class SourceQuote:
    """A quote from one source: `at_ns` its market time (last change), `standing_to_ns` the latest time it is proven
    to have stood unchanged (None = not proven beyond `at_ns`)."""
    source: str
    at_ns: int
    bid: Decimal | None
    ask: Decimal | None
    standing_to_ns: int | None = None


class QuoteBook:
    """Per contract and source, quotes sorted by market time; `lookup` gives each source's newest quote at or before a
    time. Deterministic whatever the input order: among quotes with the same market time the one proven standing the
    longest is used (then the larger bid / ask text)."""

    def __init__(self, quotes: Iterable[tuple[str, SourceQuote]] = ()) -> None:
        grouped: dict[tuple[str, str], list[SourceQuote]] = {}
        for contract, item in quotes:
            grouped.setdefault((contract, item.source), []).append(item)
        self._quotes: dict[tuple[str, str], list[SourceQuote]] = {}
        self._times: dict[tuple[str, str], list[int]] = {}
        for key, items in grouped.items():
            ordered = sorted(set(items), key=lambda item: (item.at_ns, item.standing_to_ns or 0,
                                                            str(item.bid), str(item.ask)))
            self._quotes[key] = ordered
            self._times[key] = [item.at_ns for item in ordered]
        self.counts = {source: sum(len(items) for (_contract, kind), items in self._quotes.items() if kind == source)
                       for source in SOURCES}
        self.contracts = {source: len({contract for contract, kind in self._quotes if kind == source})
                          for source in SOURCES}

    def lookup(self, contract: str, at_ns: int, source: str) -> SourceQuote | None:
        times = self._times.get((contract, source))
        if not times:
            return None
        index = bisect.bisect_right(times, at_ns) - 1
        if index < 0:
            return None
        return self._quotes[(contract, source)][index]


# ---- the classification (pure) ---------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class SideTrade:
    contract_ticker: str
    sip_timestamp_ns: int
    sequence_number: int
    exchange: int
    price: Decimal
    size: int
    conditions: tuple[int, ...]

    @property
    def premium(self) -> Decimal:
        return self.price * self.size * _MULTIPLIER

    @property
    def underlying(self) -> str:
        ticker = self.contract_ticker[2:] if self.contract_ticker.startswith("O:") else self.contract_ticker
        letters = ""
        for character in ticker:
            if character.isdigit():
                break
            letters += character
        return letters or "?"


@dataclass(frozen=True, slots=True)
class SideResult:
    trade: SideTrade
    side_class: str
    confidence: str
    direction: str
    method: str
    source: str | None
    quote_age_ms: float | None
    position: Decimal | None = None
    standing: bool = False
    reasons: tuple[str, ...] = ()

    @property
    def sided(self) -> bool:
        return self.direction in (BOUGHT, SOLD)


@dataclass(frozen=True, slots=True)
class StreamSide:
    """A stored streamed print of the same execution: the stream's own side (journal quote at the print)."""
    side_class: str
    confidence: str
    quote_time_ns: int | None
    bid: Decimal | None
    ask: Decimal | None
    spread_position: Decimal | None = None


def _direction(side_class: str, position: Decimal | None) -> str:
    if side_class == "AT_OR_ABOVE_ASK":
        return BOUGHT
    if side_class == "AT_OR_BELOW_BID":
        return SOLD
    if side_class == "INSIDE_SPREAD" and position is not None:
        return LEAN_BOUGHT if position > Decimal("0.5") else LEAN_SOLD if position < Decimal("0.5") else MID
    return UNSIDED


def _method(side_class: str, position: Decimal | None, standing: bool) -> str:
    if side_class == "INSIDE_SPREAD":
        label = ("INSIDE_ABOVE_MID" if position is not None and position > Decimal("0.5")
                 else "INSIDE_BELOW_MID" if position is not None and position < Decimal("0.5") else "INSIDE_AT_MID")
    else:
        label = side_class
    return f"{label}_STANDING" if standing and side_class in ("AT_OR_ABOVE_ASK", "AT_OR_BELOW_BID",
                                                             "INSIDE_SPREAD") else label


def classify_trade(trade: SideTrade, quote: SourceQuote | None, *, verdict) -> SideResult:
    """The stream's aggression rule on one REST execution and the quote standing at its time (None = no quote).
    `verdict`: the pinned condition semantics' ConditionVerdict for the trade's conditions."""
    from .option_flow.classifier import AggressionPolicy, classify_aggression
    from .option_flow.quote_cache import QuoteLookup, QuoteView

    if quote is None:
        result = classify_aggression(float(trade.price), None, verdict=verdict, quote_listed=True,
                                     policy=AggressionPolicy())
        return SideResult(trade, result.side_class.value, result.confidence.value, UNSIDED, result.side_class.value,
                          None, None, None, False, tuple(result.reasons))
    age_ns = trade.sip_timestamp_ns - quote.at_ns
    age_ms = age_ns / 1_000_000
    standing = (quote.standing_to_ns is not None and quote.standing_to_ns >= trade.sip_timestamp_ns
                and age_ms > _STALE_MS)
    bid = float(quote.bid) if quote.bid is not None else 0.0
    ask = float(quote.ask) if quote.ask is not None else 0.0
    view = QuoteView(bid, ask, 0, 0, quote.at_ns // 1_000_000, 0, None, None)
    # A standing quote is placed as if MEDIUM-fresh: its age says when it last changed, not that it is out of date.
    effective_age = min(int(age_ms), _STALE_MS) if standing else int(age_ms)
    lookup = QuoteLookup(view, None, effective_age, quote.at_ns // 1_000_000 == trade.sip_timestamp_ns // 1_000_000)
    result = classify_aggression(float(trade.price), lookup, verdict=verdict, quote_listed=True,
                                 policy=AggressionPolicy(fresh_quote_ms=_FRESH_MS, stale_quote_ms=_STALE_MS))
    confidence = result.confidence.value
    if standing and confidence == "HIGH":
        confidence = "MEDIUM"
    side_class = result.side_class.value
    return SideResult(trade, side_class, confidence, _direction(side_class, result.position),
                      _method(side_class, result.position, standing), quote.source, round(age_ms, 3),
                      result.position, standing, tuple(result.reasons))


def from_stream(trade: SideTrade, stream: StreamSide) -> SideResult:
    """The stream's own side for the same execution (already in the tide)."""
    age = None if stream.quote_time_ns is None else round((trade.sip_timestamp_ns - stream.quote_time_ns) / 1e6, 3)
    position = stream.spread_position
    return SideResult(trade, stream.side_class, stream.confidence, _direction(stream.side_class, position),
                      _method(stream.side_class, position, False), SOURCE_STREAM_PRINT, age, position)


def best_quote(book: QuoteBook, trade: SideTrade, sources: Sequence[str]) -> SourceQuote | None:
    """The freshest quote at or before the trade among `sources` (a proven-standing quote counts as fresh at the
    trade); ties in the order of `sources`."""
    best, best_key = None, None
    for rank, source in enumerate(sources):
        found = book.lookup(trade.contract_ticker, trade.sip_timestamp_ns, source)
        if found is None:
            continue
        standing = found.standing_to_ns is not None and found.standing_to_ns >= trade.sip_timestamp_ns
        key = (0 if standing else trade.sip_timestamp_ns - found.at_ns, rank)
        if best_key is None or key < best_key:
            best, best_key = found, key
    return best


def side_trades(trades: Sequence[SideTrade], book: QuoteBook, *, verdicts: Callable[[tuple[int, ...]], object],
                stream: Mapping[tuple[str, int], tuple[int, StreamSide]] | None = None,
                sources: Sequence[str] = (SOURCE_JOURNAL, SOURCE_STREAM_QUOTE, SOURCE_CHAIN, SOURCE_CUTOFF,
                                          SOURCE_REST_QUOTE),
                ) -> list[SideResult]:
    """Every trade's side. `stream`: (contract, sequence number) -> (SIP ms, the stream print's side); a trade whose
    SIP millisecond is within 1 ms of that print is the same execution and takes the stream's side."""
    results = []
    for trade in trades:
        matched = None if stream is None else stream.get((trade.contract_ticker, trade.sequence_number))
        if matched is not None and abs(matched[0] - trade.sip_timestamp_ns // 1_000_000) <= 1:
            results.append(from_stream(trade, matched[1]))
            continue
        results.append(classify_trade(trade, best_quote(book, trade, sources), verdict=verdicts(trade.conditions)))
    return results


_SIDED_CLASSES = ("AT_OR_ABOVE_ASK", "AT_OR_BELOW_BID", "INSIDE_SPREAD")
_TIDE = {"AT_OR_ABOVE_ASK": BOUGHT, "AT_OR_BELOW_BID": SOLD}


def stream_agreement(results: Sequence[SideResult], book: QuoteBook, *, verdicts) -> dict:
    """The acceptance measure, on the executions a stored stream print also carries: the side this step would give
    them WITHOUT that print (journal, chain snapshot, cutoff quote; never the print's own quote) against the stream's
    side. `class`: the same class where both are sided; `tide`: the same BOUGHT / SOLD where both are at the ask or
    the bid."""
    table = {"matched": 0, "stream_sided": 0, "ours_sided": 0, "both_sided": 0, "same_class": 0, "tide_both": 0,
             "tide_same": 0, "by_source": {}}
    for result in results:
        if result.source != SOURCE_STREAM_PRINT:
            continue
        trade = result.trade
        ours = classify_trade(trade, best_quote(book, trade, (SOURCE_JOURNAL, SOURCE_CHAIN, SOURCE_CUTOFF)),
                              verdict=verdicts(trade.conditions))
        table["matched"] += 1
        stream_sided, ours_sided = result.side_class in _SIDED_CLASSES, ours.side_class in _SIDED_CLASSES
        table["stream_sided"] += stream_sided
        table["ours_sided"] += ours_sided
        if stream_sided and ours_sided:
            table["both_sided"] += 1
            table["same_class"] += result.side_class == ours.side_class
            entry = table["by_source"].setdefault(ours.source or "NONE", [0, 0])
            entry[0] += 1
            entry[1] += result.side_class == ours.side_class
        if result.side_class in _TIDE and ours.side_class in _TIDE:
            table["tide_both"] += 1
            table["tide_same"] += _TIDE[result.side_class] == _TIDE[ours.side_class]
    table["class_agreement"] = None if not table["both_sided"] else round(table["same_class"] / table["both_sided"], 4)
    table["tide_agreement"] = None if not table["tide_both"] else round(table["tide_same"] / table["tide_both"], 4)
    table["by_source_columns"] = ["both_sided", "same_class"]
    return table


def _age_bucket(age_ms: float | None) -> str:
    if age_ms is None:
        return "none"
    for limit, label in AGE_BUCKETS:
        if age_ms <= limit:
            return label
    return ">60s"


def size_bucket(size: int) -> str:
    for limit, label in SIZE_BUCKETS:
        if size <= limit:
            return label
    return "500+"


def _money(value: Decimal) -> str:
    return format(value.quantize(Decimal("0.01")), "f")


def summarize(results: Sequence[SideResult]) -> dict:
    """The line's counts: sided / unsided, by method, source, confidence, quote age, and the would-add totals."""
    def bucket() -> dict:
        return {"trades": 0, "volume": 0, "premium": Decimal(0)}

    def add(target: dict, result: SideResult) -> None:
        target["trades"] += 1
        target["volume"] += result.trade.size
        target["premium"] += result.trade.premium

    total, sided, unsided, streamed = bucket(), bucket(), bucket(), bucket()
    by_method: dict[str, dict] = {}
    by_source: dict[str, int] = {}
    by_confidence: dict[str, int] = {}
    ages = {label: 0 for _limit, label in AGE_BUCKETS}
    ages.update({">60s": 0, "none": 0})
    would = {direction: bucket() for direction in (BOUGHT, SOLD, LEAN_BOUGHT, LEAN_SOLD, MID)}
    by_underlying: dict[str, list] = {}
    for result in results:
        add(total, result)
        add(sided if result.sided else unsided, result)
        add(by_method.setdefault(result.method, bucket()), result)
        by_source[result.source or "NONE"] = by_source.get(result.source or "NONE", 0) + 1
        by_confidence[result.confidence] = by_confidence.get(result.confidence, 0) + 1
        ages[_age_bucket(result.quote_age_ms)] += 1
        name = by_underlying.setdefault(result.trade.underlying, [0, 0, Decimal(0), Decimal(0)])
        name[0] += 1
        if result.source == SOURCE_STREAM_PRINT:
            add(streamed, result)
            continue
        if result.direction in would:
            add(would[result.direction], result)
        if result.sided:
            name[1] += 1
            name[2 if result.direction == BOUGHT else 3] += result.trade.premium

    def money(target: dict) -> dict:
        return {**target, "premium": _money(target["premium"])}

    ranked = sorted(by_underlying.items(), key=lambda item: (-(item[1][2] + item[1][3]), item[0]))
    return {
        "trades": money(total), "sided": money(sided), "unsided": money(unsided),
        "sided_share": None if not total["trades"] else round(sided["trades"] / total["trades"], 4),
        "sided_premium_share": None if not total["premium"] else round(float(sided["premium"] / total["premium"]), 4),
        "already_streamed": money(streamed),
        "by_method": {name: money(value) for name, value in sorted(by_method.items())},
        "by_source": dict(sorted(by_source.items())),
        "by_confidence": dict(sorted(by_confidence.items())),
        "quote_age": ages,
        "would_add": {**{direction.lower(): money(value) for direction, value in would.items()},
                      "net_premium": _money(would[BOUGHT]["premium"] - would[SOLD]["premium"])},
        "by_underlying": {name: [values[0], values[1], _money(values[2]), _money(values[3])]
                          for name, values in ranked[:LISTED]},
        "by_underlying_columns": ["trades", "sided", "bought_premium", "sold_premium"],
    }


# ---- the stored reads ------------------------------------------------------------------------------------------------

# The batch's executions first seen in it, grouped by identity like the aggregation (a two-body identity, a correction
# or a treatment other than INCLUDED is not eligible). The index (session_date, first_batch_sequence) serves it.
TRADES_SQL = (
    "SELECT contract_ticker,sip_timestamp_ns,sequence_number,exchange,count(*) AS bodies,"
    "bool_and(correction=0) AS regular,bool_and(treatment='INCLUDED') AS included,max(price) AS price,"
    "max(size) AS size,max(conditions) AS conditions "
    "FROM rt.option_rest_trades WHERE session_date=%(session)s AND first_batch_sequence=%(sequence)s "
    "GROUP BY contract_ticker,sip_timestamp_ns,sequence_number,exchange "
    "ORDER BY contract_ticker,sip_timestamp_ns,sequence_number,exchange LIMIT %(limit)s"
)
TRADE_FIELDS = ("contract_ticker", "sip_timestamp_ns", "sequence_number", "exchange", "bodies", "regular", "included",
                "price", "size", "conditions")
# Stored stream prints of these contracts around the trades: their own sides (same execution) and their quotes.
STREAM_SQL = (
    "SELECT contract_ticker,source_seq,(extract(epoch FROM event_time)*1000)::bigint AS event_ms,side_class,"
    "side_confidence,(extract(epoch FROM quote_time)*1000000)::bigint AS quote_us,quote_bid,quote_ask,spread_position "
    "FROM rt.option_flow_events WHERE session_date=%(session)s AND contract_ticker=ANY(%(tickers)s) "
    "AND event_time>=%(from_at)s AND event_time<=%(to_at)s AND revision=1"
)
STREAM_FIELDS = ("contract_ticker", "source_seq", "event_ms", "side_class", "side_confidence", "quote_us", "quote_bid",
                 "quote_ask", "spread_position")
CHAIN_SQL = (
    "SELECT contract_ticker,(extract(epoch FROM quote_at)*1000000)::bigint AS quote_us,"
    "(extract(epoch FROM observed_at)*1000000)::bigint AS observed_us,bid,ask "
    "FROM rt.option_breadth_observations WHERE session_date=%(session)s AND contract_ticker=ANY(%(tickers)s) "
    "AND observed_at>=%(from_at)s AND quote_at IS NOT NULL AND quote_at<=%(to_at)s"
)
CHAIN_FIELDS = ("contract_ticker", "quote_us", "observed_us", "bid", "ask")
CUTOFF_SQL = (
    "SELECT contract_ticker,sip_timestamp_ns,(extract(epoch FROM cutoff)*1000000)::bigint AS cutoff_us,bid,ask "
    "FROM rt.option_rest_cutoff_quotes WHERE session_date=%(session)s AND contract_ticker=ANY(%(tickers)s) "
    "AND status='OK' AND sip_timestamp_ns IS NOT NULL AND cutoff>=%(from_at)s AND quote_at<=%(to_at)s"
)
CUTOFF_FIELDS = ("contract_ticker", "sip_timestamp_ns", "cutoff_us", "bid", "ask")


def _fields(row, names: Sequence[str]) -> tuple:
    return tuple(row[name] for name in names) if isinstance(row, Mapping) else tuple(row)


def _decimal(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def _moment(nanoseconds: int) -> datetime:
    return datetime.fromtimestamp(nanoseconds / 1_000_000_000, tz=UTC)


@dataclass(slots=True)
class BatchRead:
    trades: list[SideTrade]
    book: QuoteBook
    stream: dict
    identities: int = 0
    not_eligible: dict = field(default_factory=dict)
    truncated: bool = False
    read_ms: float = 0.0
    items: list = field(default_factory=list)

    def with_quotes(self, extra: Sequence[tuple[str, SourceQuote]]) -> "BatchRead":
        """The same read with more quotes in its book (the journal's)."""
        if not extra:
            return self
        items = list(self.items) + list(extra)
        return BatchRead(self.trades, QuoteBook(items), self.stream, self.identities, self.not_eligible,
                         self.truncated, self.read_ms, items)


def read_batch_cursor(cursor, *, session_date: date, batch_sequence: int, limit: int | None = None,
                      optional_sources: bool = True) -> BatchRead:
    """The batch's eligible executions and every stored quote that can side them (read only). A failed optional read
    (the X5 relation, for example) leaves that source empty and says so in `not_eligible['_sources']`."""
    started = time.perf_counter()
    limit = int(POLICY["max_trades_per_batch"]) if limit is None else limit
    cursor.execute(TRADES_SQL, {"session": session_date, "sequence": batch_sequence, "limit": limit + 1})
    rows = cursor.fetchall()
    truncated = len(rows) > limit
    trades, not_eligible = [], {}
    for row in rows[:limit]:
        ticker, sip, sequence, exchange, bodies, regular, included, price, size, conditions = _fields(row, TRADE_FIELDS)
        reason = ("CONFLICTING_BODIES" if int(bodies) > 1 else "CORRECTION" if not regular
                  else "NOT_INCLUDED" if not included else None)
        if reason is not None:
            not_eligible[reason] = not_eligible.get(reason, 0) + 1
            continue
        trades.append(SideTrade(str(ticker), int(sip), int(sequence), int(exchange), Decimal(str(price)), int(size),
                                tuple(int(code) for code in (conditions or ()))))
    book_items: list[tuple[str, SourceQuote]] = []
    stream: dict = {}
    if trades:
        tickers = sorted({trade.contract_ticker for trade in trades})
        first_ns = min(trade.sip_timestamp_ns for trade in trades)
        last_ns = max(trade.sip_timestamp_ns for trade in trades)
        window = {"session": session_date, "tickers": tickers,
                  "from_at": _moment(first_ns) - timedelta(seconds=int(POLICY["stream_lookback_seconds"])),
                  "to_at": _moment(last_ns) + timedelta(seconds=1)}
        cursor.execute(STREAM_SQL, window)
        for row in cursor.fetchall():
            ticker, sequence, event_ms, side_class, confidence, quote_us, bid, ask, position = _fields(
                row, STREAM_FIELDS)
            quote_ns = None if quote_us is None else int(quote_us) * 1_000
            stream[(str(ticker), int(sequence))] = (int(event_ms), StreamSide(
                str(side_class), str(confidence), quote_ns, _decimal(bid), _decimal(ask), _decimal(position)))
            if quote_ns is not None and bid is not None and ask is not None:
                book_items.append((str(ticker), SourceQuote(SOURCE_STREAM_QUOTE, quote_ns, _decimal(bid),
                                                            _decimal(ask), int(event_ms) * 1_000_000)))
        # A snapshot taken before the first trade's lookback still dates quotes that may stand at it.
        chain_window = {**window, "from_at": window["from_at"] - timedelta(minutes=10)}
        for sql, fields, source, parameters in ((CHAIN_SQL, CHAIN_FIELDS, SOURCE_CHAIN, chain_window),
                                                (CUTOFF_SQL, CUTOFF_FIELDS, SOURCE_CUTOFF, window)):
            if source == SOURCE_CUTOFF and not optional_sources:
                continue
            try:
                cursor.execute(f"SAVEPOINT rest_trade_side_{source.lower()}")
                cursor.execute(sql, parameters)
                fetched = cursor.fetchall()
                cursor.execute(f"RELEASE SAVEPOINT rest_trade_side_{source.lower()}")
            except Exception as error:  # noqa: BLE001 - an optional source never fails the step
                try:
                    cursor.execute(f"ROLLBACK TO SAVEPOINT rest_trade_side_{source.lower()}")
                    cursor.execute(f"RELEASE SAVEPOINT rest_trade_side_{source.lower()}")
                except Exception:  # noqa: BLE001
                    pass
                not_eligible.setdefault("_sources", {})[source] = f"FAILED:{type(error).__name__}"
                continue
            for row in fetched:
                ticker, at, standing, bid, ask = _fields(row, fields)
                if at is None:
                    continue
                at_ns = int(at) if source == SOURCE_CUTOFF else int(at) * 1_000
                book_items.append((str(ticker), SourceQuote(source, at_ns, _decimal(bid), _decimal(ask),
                                                            None if standing is None else int(standing) * 1_000)))
    return BatchRead(trades, QuoteBook(book_items), stream, identities=len(rows[:limit]), not_eligible=not_eligible,
                     truncated=truncated, read_ms=round((time.perf_counter() - started) * 1000, 1), items=book_items)


# ---- the journal (streamed quotes at the trade's time) ---------------------------------------------------------------

JOURNAL_DIR_ENV = "REALTIME_V2_ADVANCED_JOURNAL_DIR"
JOURNAL_REGISTRY_SQL = (
    "SELECT journal_generation::text,relative_path FROM rt.advanced_journal_registry "
    "WHERE cohort_id=%(cohort)s AND session_date=%(session)s ORDER BY relative_path"
)
QUOTED_CONTRACTS_SQL = (
    "SELECT activity.contract_ticker,instrument.instrument_id FROM rt.option_contract_activity AS activity "
    "JOIN ref.option_contracts AS contract ON contract.contract_ticker=activity.contract_ticker "
    "JOIN rt.instruments AS instrument ON instrument.contract_id=contract.contract_id "
    "WHERE activity.session_date=%(session)s AND activity.batch_sequence=%(sequence)s "
    "AND 'STREAM_QUOTES'=ANY(activity.capabilities)"
)
JOURNAL_QUOTE_SQL = (
    "SELECT source_timestamp,bid_text,ask_text FROM normalized_events INDEXED BY idx_normalized_event_instrument_time "
    "WHERE instrument_id=? AND event_kind='Q' AND source_timestamp<=? "
    "ORDER BY source_timestamp DESC,event_offset DESC LIMIT 1"
)


@dataclass(slots=True)
class JournalRead:
    state: str
    quotes: list = field(default_factory=list)
    journals: int = 0
    contracts: int = 0
    lookups: int = 0
    found: int = 0
    ms: float = 0.0

    def line(self) -> dict:
        return {"state": self.state, "journals": self.journals, "contracts": self.contracts, "lookups": self.lookups,
                "found": self.found, "ms": self.ms}


def journal_root(environ: Mapping[str, str] | None = None) -> "Path | None":
    """The mounted journals directory, or None (not mounted in this container)."""
    from pathlib import Path

    raw = str((os.environ if environ is None else environ).get(JOURNAL_DIR_ENV) or "").strip()
    if not raw:
        return None
    root = Path(raw)
    return root if root.is_dir() else None


def journal_quotes(trades: Sequence[SideTrade], *, root, registrations: Sequence[tuple[str, str]],
                   instruments: Mapping[str, int], budget_seconds: float | None = None) -> JournalRead:
    """The newest streamed quote at or before each trade's millisecond, from every registered journal of the cohort
    and session (read-only SQLite, its generation checked against the registry). Never raises."""
    import sqlite3
    from uuid import UUID

    from .advanced_journal_registry import resolve_registered_journal_path
    from .journal import _connect

    started = time.perf_counter()
    budget = float(POLICY["journal"]["budget_seconds"] if budget_seconds is None else budget_seconds)
    wanted = [trade for trade in trades if trade.contract_ticker in instruments]
    read = JournalRead("OK", journals=len(registrations),
                       contracts=len({trade.contract_ticker for trade in wanted}))
    if not registrations:
        read.state = "NO_JOURNAL_REGISTERED"
        return read
    if not wanted:
        return read
    over = False

    def check() -> int:
        nonlocal over
        over = time.perf_counter() - started > budget
        return 1 if over else 0

    found: set = set()
    for generation, relative_path in registrations:
        connection = None
        try:
            path = resolve_registered_journal_path(root, relative_path)
            if not path.is_file():
                read.state = "JOURNAL_FILE_MISSING"
                continue
            connection = _connect(path, timeout_seconds=2.0, read_only=True)
            metadata = connection.execute(
                "SELECT journal_generation FROM journal_metadata WHERE singleton=1").fetchone()
            if metadata is None or UUID(str(metadata[0])) != UUID(str(generation)):
                read.state = "JOURNAL_GENERATION_MISMATCH"
                continue
            connection.set_progress_handler(check, 10_000)
            for trade in wanted:
                read.lookups += 1
                row = connection.execute(
                    JOURNAL_QUOTE_SQL, (instruments[trade.contract_ticker], trade.sip_timestamp_ns // 1_000_000)
                ).fetchone()
                if row is None:
                    continue
                bid, ask = _decimal(row[1]), _decimal(row[2])
                item = (trade.contract_ticker, SourceQuote(SOURCE_JOURNAL, int(row[0]) * 1_000_000, bid, ask))
                if item not in found:
                    found.add(item)
                    read.quotes.append(item)
                    read.found += 1
        except (sqlite3.Error, OSError, ValueError, TypeError) as error:
            read.state = ("PARTIAL:READ_TIME_BUDGET_EXCEEDED" if over
                          else f"UNAVAILABLE:{type(error).__name__}")[:64]
            if over:
                break
        finally:
            if connection is not None:
                try:
                    connection.set_progress_handler(None, 0)
                    connection.close()
                except Exception:  # noqa: BLE001
                    pass
    read.ms = round((time.perf_counter() - started) * 1000, 1)
    return read


# ---- the few REST quotes ---------------------------------------------------------------------------------------------

def quote_request(trade: SideTrade) -> tuple[str, dict[str, str]]:
    """The newest quote at or before the trade's SIP time (nanoseconds, exact)."""
    return (f"{BASE_URL}/v3/quotes/{url_quote(trade.contract_ticker, safe=':')}",
            {"timestamp.lte": str(trade.sip_timestamp_ns), "order": "desc", "sort": "timestamp", "limit": "1"})


def parse_quote(body: bytes, *, at_or_before_ns: int) -> tuple[str, SourceQuote | None]:
    """(status, quote): OK with a quote at or before the trade, EMPTY, AFTER_TRADE (never used) or INVALID."""
    try:
        document = json.loads(body)
    except (ValueError, TypeError):
        return "INVALID", None
    if not isinstance(document, Mapping):
        return "INVALID", None
    results = document.get("results")
    if results is None or results == []:
        return "EMPTY", None
    if not isinstance(results, list) or not isinstance(results[0], Mapping):
        return "INVALID", None
    row = results[0]
    sip = row.get("sip_timestamp")
    if isinstance(sip, bool) or not isinstance(sip, (int, float)) or sip != int(sip) or int(sip) <= 0:
        return "INVALID", None
    if int(sip) > at_or_before_ns:
        return "AFTER_TRADE", None
    bid, ask = _decimal(row.get("bid_price")), _decimal(row.get("ask_price"))
    if (row.get("bid_price") is not None and bid is None) or (row.get("ask_price") is not None and ask is None):
        return "INVALID", None
    return "OK", SourceQuote(SOURCE_REST_QUOTE, int(sip), bid, ask)


def large_print_requests(results: Sequence[SideResult]) -> list[SideTrade]:
    """The largest eligible prints still without a side (or with a stale / missing quote), by premium, capped."""
    pending = [result.trade for result in results
               if result.source != SOURCE_STREAM_PRINT and result.direction == UNSIDED
               and result.side_class in ("NO_QUOTE", "QUOTE_STALE")
               and result.trade.premium >= Decimal(_LARGE["min_premium"])]
    pending.sort(key=lambda trade: (-trade.premium, trade.contract_ticker, trade.sip_timestamp_ns,
                                    trade.sequence_number))
    return pending[: int(_LARGE["max_requests_per_window"])]


@dataclass(slots=True)
class QuoteFetch:
    requested: int = 0
    statuses: dict = field(default_factory=dict)
    quotes: dict = field(default_factory=dict)  # (contract, sip ns, sequence) -> SourceQuote
    stopped: str | None = None
    seconds: float = 0.0


def fetch_quotes(trades: Sequence[SideTrade], *, http: Callable[[str, Mapping[str, str]], tuple],
                 reserve: Callable[[Sequence[SideTrade]], Sequence[object]],
                 finish: Callable[[Sequence[tuple]], None], clock: Callable[[], datetime], deadline: datetime,
                 workers: int = int(_LARGE["workers"])) -> QuoteFetch:
    """One request per trade, at most `workers` in flight. `reserve(trades)` -> one token per reserved request, in
    order (fewer = the budget ended there); `finish([(token, trade, status, response_bytes, error), ...])`. Stops at
    the deadline, the budget, and at once on a 429. Only `http` runs on worker threads."""
    fetch = QuoteFetch()
    started = time.monotonic()
    queue = list(trades)
    in_flight: dict = {}
    stop = frozenset(int(code) for code in POLICY["stop_on_status"])
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        try:
            while True:
                while fetch.stopped is None and queue and len(in_flight) < workers:
                    if clock() >= deadline:
                        fetch.stopped = "DEADLINE"
                        break
                    group = queue[: workers - len(in_flight)]
                    tokens = list(reserve(group))
                    if len(tokens) < len(group):
                        fetch.stopped = "SESSION_BUDGET"
                    for token, trade in zip(tokens, group):
                        url, params = quote_request(trade)
                        in_flight[pool.submit(http, url, params)] = (token, trade)
                    queue = queue[len(tokens):]
                    fetch.requested += len(tokens)
                    if fetch.stopped is not None:
                        break
                if not in_flight:
                    break
                done, _pending = wait(in_flight, return_when=FIRST_COMPLETED)
                finished = []
                for future in done:
                    token, trade = in_flight.pop(future)
                    try:
                        status, body, error = future.result()
                    except Exception as failure:  # noqa: BLE001
                        status, body, error = None, b"", failure
                    if error is None and status == 200:
                        state, found = parse_quote(body or b"", at_or_before_ns=trade.sip_timestamp_ns)
                        if found is not None:
                            fetch.quotes[(trade.contract_ticker, trade.sip_timestamp_ns, trade.sequence_number)] = found
                        if state not in ("OK", "EMPTY"):
                            error = ValueError(state)
                    else:
                        state = f"HTTP_{status}" if status not in (None, 200) else (
                            type(error).__name__ if error is not None else "ERROR")
                        if error is None:
                            error = ValueError(state)
                        if status in stop and fetch.stopped is None:
                            fetch.stopped = f"HTTP_{status}"
                    fetch.statuses[state] = fetch.statuses.get(state, 0) + 1
                    finished.append((token, trade, status, len(body or b""), error))
                finish(finished)
        finally:
            if in_flight:
                leftover = []
                for future, (token, trade) in list(in_flight.items()):
                    try:
                        status, body, _error = future.result()
                    except Exception:  # noqa: BLE001
                        status, body = None, b""
                    leftover.append((token, trade, status, len(body or b""), ValueError("step ended first")))
                in_flight.clear()
                try:
                    finish(leftover)
                except Exception:  # noqa: BLE001
                    pass
    fetch.seconds = round(time.monotonic() - started, 3)
    return fetch


def trade_side_budget(*, session_date: date, authorization_reference: str, authorized_until: datetime):
    """This step's own session scope (a few quote requests per window), charged to the shared account ceiling."""
    from .acquisition_ledger import ProviderRequestLane
    from .provider_budget import (
        MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING, MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING, ProviderBudgetScope,
    )

    ceiling = int(POLICY["session_request_ceiling"])
    return ProviderBudgetScope(
        account_alias="MASSIVE_ADVANCED", session_date=session_date,
        authorization_reference=f"{authorization_reference}:REST_TRADE_SIDE",
        provider_authorization_reference=authorization_reference,
        expected_cost="G106 RB12 quotes at the trade time for a few large REST option prints",
        request_ceiling=ceiling, decoded_byte_ceiling=ceiling * ACCOUNTED_RESPONSE_BYTE_CEILING,
        account_request_ceiling=MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
        account_decoded_byte_ceiling=MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
        lanes=frozenset({ProviderRequestLane.OPTIONS_ALIGNMENT}), authorized_until=authorized_until,
    )


# ---- the recorder ----------------------------------------------------------------------------------------------------

def _print_line(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_slot_rotation import _print_line as print_line

    print_line(event, document)


def condition_verdicts() -> Callable[[tuple[int, ...]], object]:
    """The flow engine's pinned condition semantics, as a verdict per condition tuple (memoised)."""
    from .option_flow.conditions import load_default_live_semantics

    semantics = load_default_live_semantics()
    memo: dict[tuple[int, ...], object] = {}

    def verdict(conditions: tuple[int, ...]):
        key = tuple(conditions)
        found = memo.get(key)
        if found is None:
            found = memo[key] = semantics.classify(key)
        return found

    return verdict


class RestTradeSideRecorder:
    """RB12 RECORD: after each committed trade-pass batch, side its new executions and log one line. Never raises."""

    def __init__(self, *, emit: Callable[[str, Mapping[str, object]], None] = _print_line,
                 verdicts: Callable[[tuple[int, ...]], object] | None = None,
                 journal_root: Callable[[], object] | None = journal_root) -> None:
        self.mode = TradeSideMode.RECORD
        self._emit = emit
        self._verdicts = verdicts
        # The journals directory when mounted (None = never read it).
        self._journal_root = journal_root

    def start_document(self) -> dict:
        return {"mode": self.mode.value, "setting": TRADE_SIDE_SETTING, "version": VERSION, "applied": False,
                "policy": POLICY, "policy_sha256": POLICY_SHA256}

    def record_batch(self, provider, *, session_date: date, batch_id, batch_sequence: int, window_id,
                     equity_cutoff: datetime, clock: Callable[[], datetime], api_key: str, transport_factory,
                     cohort_id, authorization_reference: str, authorized_until: datetime) -> dict:
        started = time.monotonic()
        try:
            return self._record(provider, session_date=session_date, batch_id=batch_id,
                                batch_sequence=batch_sequence, window_id=window_id, equity_cutoff=equity_cutoff,
                                clock=clock, api_key=api_key, transport_factory=transport_factory,
                                cohort_id=cohort_id, authorization_reference=authorization_reference,
                                authorized_until=authorized_until, started=started)
        except Exception as error:  # noqa: BLE001 - RECORD never fails the pass
            detail = f"{type(error).__name__}: {error}"[:300]
            try:
                self._emit(TRADE_SIDE_FAILED_EVENT, {
                    "mode": self.mode.value, "error": detail, "session": str(session_date),
                    "batch_sequence": batch_sequence, "applied": False,
                    "seconds": round(time.monotonic() - started, 3)})
            except Exception:  # noqa: BLE001
                pass
            return {"status": "FAILED", "reason": detail[:160]}

    def _record(self, provider, *, session_date, batch_id, batch_sequence, window_id, equity_cutoff, clock, api_key,
                transport_factory, cohort_id, authorization_reference, authorized_until, started) -> dict:
        from .database_access_v2 import APP_ROLE

        if self._verdicts is None:
            self._verdicts = condition_verdicts()
        root = self._journal_root() if self._journal_root is not None else None
        registrations, instruments = [], {}
        with provider.transaction(APP_ROLE, read_only=True) as unit:
            unit.cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            read = read_batch_cursor(unit.cursor, session_date=session_date, batch_sequence=batch_sequence)
            if root is not None and read.trades:
                unit.cursor.execute(JOURNAL_REGISTRY_SQL, {"cohort": str(cohort_id), "session": session_date})
                registrations = [tuple(str(value) for value in _fields(row, ("journal_generation", "relative_path")))
                                 for row in unit.cursor.fetchall()]
                unit.cursor.execute(QUOTED_CONTRACTS_SQL, {"session": session_date, "sequence": batch_sequence})
                instruments = {str(ticker): int(instrument) for ticker, instrument in (
                    _fields(row, ("contract_ticker", "instrument_id")) for row in unit.cursor.fetchall())}
        journal = JournalRead("NOT_MOUNTED")
        if root is not None:
            journal = journal_quotes(read.trades, root=root, registrations=registrations, instruments=instruments)
            read = read.with_quotes(journal.quotes)
        results = side_trades(read.trades, read.book, verdicts=self._verdicts, stream=read.stream)
        agreement = stream_agreement(results, read.book, verdicts=self._verdicts)
        wanted = large_print_requests(results)
        fetch = QuoteFetch()
        if wanted:
            fetch = self._fetch(provider, wanted, session_date=session_date, clock=clock, api_key=api_key,
                                transport_factory=transport_factory, cohort_id=cohort_id, batch_id=batch_id,
                                authorization_reference=authorization_reference, authorized_until=authorized_until)
            if fetch.quotes:
                improved = {}
                for index, result in enumerate(results):
                    key = (result.trade.contract_ticker, result.trade.sip_timestamp_ns, result.trade.sequence_number)
                    if key in fetch.quotes:
                        improved[index] = classify_trade(result.trade, fetch.quotes[key],
                                                         verdict=self._verdicts(result.trade.conditions))
                results = [improved.get(index, result) for index, result in enumerate(results)]
        summary = summarize(results)
        large = sorted((result for result in results if result.trade.premium >= Decimal(_LARGE["min_premium"])
                        and result.source != SOURCE_STREAM_PRINT),
                       key=lambda item: (-item.trade.premium, item.trade.contract_ticker, item.trade.sip_timestamp_ns))
        document = {
            "mode": self.mode.value, "session": str(session_date), "equity_cutoff": equity_cutoff.isoformat(),
            "window_id": None if window_id is None else str(window_id), "version": VERSION,
            "policy_sha256": POLICY_SHA256, "applied": False, "batch_id": str(batch_id),
            "batch_sequence": batch_sequence,
            "scope": {"identities_first_seen": read.identities, "eligible": len(read.trades),
                      "not_eligible": read.not_eligible, "truncated": read.truncated},
            "sources": {
                SOURCE_JOURNAL: {"state": "NOT_MOUNTED"} if root is None else journal.line(),
                SOURCE_STREAM_PRINT: {"prints": len(read.stream)},
                **{source: {"quotes": read.book.counts.get(source, 0), "contracts": read.book.contracts.get(source, 0)}
                   for source in (SOURCE_STREAM_QUOTE, SOURCE_CHAIN, SOURCE_CUTOFF)},
                SOURCE_REST_QUOTE: {"wanted": len(wanted), "requested": fetch.requested,
                                    "statuses": dict(sorted(fetch.statuses.items())), "stopped": fetch.stopped,
                                    "seconds": fetch.seconds},
            },
            **summary,
            "stream_agreement": agreement,
            "large_prints": [[result.trade.contract_ticker, result.trade.size, _money(result.trade.premium),
                              result.method, result.source, result.quote_age_ms, result.confidence]
                             for result in large[:LISTED]],
            "large_prints_columns": ["contract", "size", "premium", "method", "source", "quote_age_ms", "confidence"],
            "read_ms": read.read_ms, "seconds": round(time.monotonic() - started, 3),
        }
        self._emit(TRADE_SIDE_RECORD_EVENT, document)
        return {"status": "RECORDED", "mode": self.mode.value, "applied": False, "eligible": len(read.trades),
                "sided": summary["sided"]["trades"], "requests": fetch.requested, "seconds": document["seconds"]}

    def _fetch(self, provider, wanted, *, session_date, clock, api_key, transport_factory, cohort_id, batch_id,
               authorization_reference, authorized_until) -> QuoteFetch:
        from .acquisition_ledger import (
            PriceBasis, ProviderRequestCompletion, ProviderRequestLane, ProviderRequestOutcome,
            ProviderRequestReservation, ProviderRequestState, RequestCompleteness, finish_provider_request_cursor,
        )
        from .database_access_v2 import APP_ROLE
        from .provider_budget import ProviderBudgetExceeded, reserve_coordinated_provider_request_cursor

        budget = trade_side_budget(session_date=session_date, authorization_reference=authorization_reference,
                                   authorized_until=authorized_until)
        begun = clock()
        deadline = min(begun + timedelta(seconds=int(_LARGE["fetch_seconds"])), authorized_until)
        if deadline <= begun:
            fetch = QuoteFetch()
            fetch.stopped = "AFTER_ACQUISITION_STOP"
            return fetch

        def reserve(trades):
            tokens = []
            with provider.transaction(APP_ROLE) as unit:
                for trade in trades:
                    url, params = quote_request(trade)
                    reserved_at = clock()
                    reservation = ProviderRequestReservation(
                        request_id=uuid4(), account_alias=budget.account_alias,
                        lane=ProviderRequestLane.OPTIONS_ALIGNMENT, endpoint_class=ENDPOINT_CLASS,
                        request_sha256=canonical_sha256({"policy": POLICY_SHA256, "batch": str(batch_id),
                                                         "contract": trade.contract_ticker, "url": url,
                                                         "params": params}),
                        reserved_at=reserved_at, attempt=1, cohort_id=cohort_id,
                    )
                    unit.cursor.execute("SAVEPOINT rest_trade_side_reservation")
                    try:
                        reserve_coordinated_provider_request_cursor(
                            unit.cursor, budget, reservation,
                            reserved_response_bytes=ACCOUNTED_RESPONSE_BYTE_CEILING, account_wide=True)
                    except ProviderBudgetExceeded:
                        unit.cursor.execute("ROLLBACK TO SAVEPOINT rest_trade_side_reservation")
                        break
                    unit.cursor.execute("RELEASE SAVEPOINT rest_trade_side_reservation")
                    tokens.append((reservation.request_id, reserved_at))
            return tokens

        def finish(finished):
            if not finished:
                return
            completed = clock()
            with provider.transaction(APP_ROLE) as unit:
                for (request_id, reserved_at), trade, status, response_bytes, error in finished:
                    outcome = (ProviderRequestOutcome.OK if error is None
                               else ProviderRequestOutcome.HTTP_429 if status == 429
                               else ProviderRequestOutcome.HTTP_ERROR if status not in (None, 200)
                               else ProviderRequestOutcome.INVALID)
                    finish_provider_request_cursor(unit.cursor, request_id, ProviderRequestCompletion(
                        state=ProviderRequestState.COMPLETE if error is None else ProviderRequestState.FAILED,
                        started_at=reserved_at, completed_at=max(completed, reserved_at), outcome=outcome,
                        http_status=status, response_bytes=response_bytes, row_count=None if error else 1,
                        pages_fetched=int(status is not None), requested_from=_moment(trade.sip_timestamp_ns),
                        requested_to=_moment(trade.sip_timestamp_ns), price_basis=PriceBasis.NOT_APPLICABLE,
                        completeness=RequestCompleteness.COMPLETE if error is None else RequestCompleteness.INCOMPLETE,
                        failure_code=None if error is None else type(error).__name__[:64]))

        def http(url, params):
            transport = None
            try:
                transport = transport_factory(api_key, maximum_response_bytes=RESPONSE_BYTE_CEILING,
                                              deadline=deadline, clock=clock)
                response = transport.get(url, params)
                return response.status_code, response.body, None
            except Exception as error:  # noqa: BLE001 - one request never stops the step
                return getattr(transport, "http_status", None), b"", error

        return fetch_quotes(wanted, http=http, reserve=reserve, finish=finish, clock=clock, deadline=deadline)


def start_trade_side(mode: TradeSideMode | str | None = None, **kwargs) -> RestTradeSideRecorder | None:
    """The trade pass's start: None when OFF (nothing runs, no line); RECORD the recorder. ON / invalid raise."""
    resolved = trade_side_mode() if mode is None else parse_trade_side_mode(mode)
    if resolved is TradeSideMode.OFF:
        return None
    return RestTradeSideRecorder(**kwargs)


__all__ = [
    "BatchRead", "JournalRead", "POLICY", "POLICY_SHA256", "journal_quotes", "journal_root", "QuoteBook",
    "RestTradeSideRecorder", "SideResult", "SideTrade",
    "SourceQuote", "StreamSide", "TRADE_SIDE_RECORD_EVENT", "TRADE_SIDE_SETTING", "TradeSideMode", "best_quote",
    "classify_trade", "fetch_quotes", "from_stream", "large_print_requests", "parse_quote", "parse_trade_side_mode",
    "quote_request", "read_batch_cursor", "side_trades", "size_bucket", "start_trade_side", "stream_agreement",
    "summarize",
    "trade_side_budget", "trade_side_mode",
]
