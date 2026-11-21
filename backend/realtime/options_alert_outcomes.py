"""G106 W1-C (Nov 19 night): offline Option-alert outcome recorder - exact package outcomes per Option alert.

Every Option alert in rt.alert_current stays lifecycle OPEN with outcome_status NOT_BOUND_TO_PROSPECTIVE_OUTCOMES, and
rt.option_package_mark_revisions had 0 rows on Nov 19: nothing in the platform records how an alert's package did. The
Nov 18 and Nov 19 EODs rebuilt the outcomes by hand. This module is that rebuild as a reusable, tested tool. It values
each alert's ORIGINAL package (the leg marks the alert was published with) after the session:

  entry   sum over the legs of sign * ratio * model_mark (sign +1 BUY, -1 SELL): > 0 is a debit paid, < 0 a credit
          received (in dollars with each leg's multiplier)
  t0      max(triggered_at, original_package.market_data_time): the earliest time the alert existed with that entry
  value   the same signed sum over the legs' quote mids ("mid"), or over the exit side of each leg ("cons",
          conservative: the bid for a BUY leg, the ask for a SELL leg)
  return  (value - entry) / |entry| in percent: + means the package made money, for debits and credits alike

Outcomes per alert:
  +h (default +15/+30/+60 min)  the first usable quote of each leg at or after t0 + h, no later than t0 + h + the
                                source's lag (MARK 300 s = one window period, CHAIN / FILE 600 s), never after the
                                session close or the leg's expiry
  exit                          the last usable quote at or before the alert's exit deadline, not before t0 and not
                                older than the source's age (MARK 300 s, CHAIN / FILE 600 s); a deadline after the
                                session close is AFTER_CLOSE (a later session's quotes are not read)
  close                         the same at the session close
  excursion                     max adverse (MAE) / max favourable (MFE) excursion of the mid between t0 and the exit:
                                every point at which one source values all legs, plus the horizon points above;
                                MAE = min(0, lowest return), MFE = max(0, highest return)

Quote sources, in priority order (OutcomePolicy.source_order):
  MARK   journal NBBO marks the Options window stored at its cutoffs (rt.option_mark_evidence, MASSIVE_ADVANCED);
         the quote time is the mark's market_time
  CHAIN  REST chain captures: rt.option_breadth_current / rt.option_breadth_daily rows or their saved per-capture copies
         (same columns); the quote holds at the capture's observed_at, and is STALE when its NBBO (quote_at) is older
         than max_quote_age at that moment
  FILE   any other quote file in the generic format (e.g. journal minute quotes from the H2 research datasets)
A point is valued from one source for all legs when it can (the legs quoted within max_leg_skew_s of each other, so
two cutoffs or captures never form one value); otherwise, with allow_mixed, each leg takes its own best source
(MIXED); otherwise, with late_marks, MARK up to the CHAIN limits (MARK_LATE: a mark of a later or earlier window
when nothing closer exists).

Every missing value carries a reason: NO_PACKAGE (the alert has no usable original package), NO_QUOTE (no usable
quote in the window), STALE (a quote exists but too far from the target, or its NBBO is older than max_quote_age),
EXPIRED (the target is after a leg's expiry), AFTER_CLOSE (the target is after the session close). A detail string
says which leg and source.

Pure and offline: no database writes and no live switch. `read_session_from_cursor` only runs SELECTs; the operator
script `backend/scripts/options_alert_outcomes.py` connects read-only and writes JSONL + a summary to files. A stored
outcome table is a later step (W2, needs a migration).
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import math
import re
import statistics
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime, time as clock_time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

UTC = timezone.utc
EXCHANGE_TIME_ZONE = "America/New_York"
SCHEMA = "options_alert_outcome_v1"
POLICY_VERSION = "options-alert-outcomes-v1"

SOURCE_MARK = "MARK"
SOURCE_CHAIN = "CHAIN"
SOURCE_FILE = "FILE"
SOURCE_MIXED = "MIXED"
SOURCE_MARK_LATE = "MARK_LATE"
SOURCES = (SOURCE_MARK, SOURCE_CHAIN, SOURCE_FILE)

NO_PACKAGE = "NO_PACKAGE"
NO_QUOTE = "NO_QUOTE"
STALE = "STALE"
EXPIRED = "EXPIRED"
AFTER_CLOSE = "AFTER_CLOSE"
REASONS = (NO_PACKAGE, NO_QUOTE, STALE, EXPIRED, AFTER_CLOSE)

LOOKUP_AT_OR_AFTER = "AT_OR_AFTER"
LOOKUP_NEAREST = "NEAREST"

T0_LATER_OF_TRIGGER_AND_PACKAGE = "LATER_OF_TRIGGER_AND_PACKAGE"
T0_TRIGGER = "TRIGGER"  # reproduction of the Nov 18 hand-built EOD only: the entry is still the package's marks

DEFAULT_DETECTORS = ("O1", "OS1", "OS2", "F0DTE")
BREADTH_COLUMNS = (
    "session_date", "contract_ticker", "underlying", "contract_type", "expiration_date", "strike_price", "day_volume",
    "open_interest", "last_trade_price", "last_trade_at", "bid", "ask", "quote_at", "implied_volatility", "delta",
    "gamma", "theta", "vega", "underlying_price", "local_iv", "local_delta", "local_gamma", "local_theta_per_day",
    "local_vega_per_vol_point", "local_rho_per_rate_point", "spot", "risk_free_rate", "dividend_yield",
    "valuation_basis", "greeks_reason", "equity_cutoff", "observed_at",
)
_TICKER = re.compile(r"^O:([A-Z0-9.]+?)(\d{6})([CP])(\d{8})$")


# --------------------------------------------------------------------------------------------------------------------
# small parsers


def parse_ts(value: Any) -> datetime | None:
    """A timezone-aware UTC datetime from an ISO string or a datetime; psql forms ("2026-11-19 06:39:59.886-08",
    "+00") and any number of fractional digits are accepted. Naive values are refused."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("naive datetime")
        return value.astimezone(UTC)
    text = str(value).strip()
    if not text:
        return None
    text = text.replace(" ", "T", 1)
    if text[-1] in "Zz":
        text = text[:-1] + "+00:00"
    day, sep, clock = text.partition("T")
    if not sep:
        raise ValueError(f"not a timestamp: {value!r}")
    offset = ""
    for index in range(len(clock) - 1, -1, -1):
        if clock[index] in "+-":
            offset, clock = clock[index:], clock[:index]
            break
    if not offset:
        raise ValueError(f"naive timestamp: {value!r}")
    if ":" not in offset:
        offset = offset[:3] + ":" + (offset[3:5] or "00")
    if "." in clock:
        whole, fraction = clock.split(".", 1)
        clock = f"{whole}.{(fraction + '000000')[:6]}"
    return datetime.fromisoformat(f"{day}T{clock}{offset}").astimezone(UTC)


def _num(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return None if isinstance(value, float) and math.isnan(value) else float(value)
    text = str(value).strip()
    if not text or text.lower() in ("none", "null", "nan"):
        return None
    return float(text)


def _date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value).strip()[:10])


def parse_contract_ticker(ticker: str) -> dict | None:
    """O:NVDA261120C00157500 -> root NVDA, expiry 2026-11-20, CALL, strike 157.5 (None if not an OCC ticker)."""
    match = _TICKER.match((ticker or "").strip().upper())
    if not match:
        return None
    root, ymd, kind, strike = match.groups()
    return {
        "root": root,
        "expiration_date": date(2000 + int(ymd[:2]), int(ymd[2:4]), int(ymd[4:])),
        "contract_type": "CALL" if kind == "C" else "PUT",
        "strike": int(strike) / 1000.0,
    }


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(UTC).isoformat()


def _round(value: float | None, digits: int = 4) -> float | None:
    return None if value is None else round(value, digits)


# --------------------------------------------------------------------------------------------------------------------
# policy and session clock


@dataclass(frozen=True)
class OutcomePolicy:
    horizons_min: tuple[int, ...] = (15, 30, 60)
    max_lag_s: int = 600            # CHAIN / FILE: a horizon quote at most this long after its target
    max_quote_age_s: int = 600      # a CHAIN row whose NBBO (quote_at) is older than this at capture time is STALE
    close_max_age_s: int = 600      # CHAIN / FILE: an exit / close quote at most this long before the deadline
    mark_max_age_s: int = 300       # MARK: both limits (one window period), so a mark from another window never
                                    # wins over a capture that is closer to the target
    late_marks: bool = True         # when nothing else values a point, a MARK up to the CHAIN limits (MARK_LATE)
    max_leg_skew_s: int = 5         # the legs of one package value are quoted within this of each other
    source_order: tuple[str, ...] = (SOURCE_MARK, SOURCE_CHAIN, SOURCE_FILE)
    chain_lookup: str = LOOKUP_AT_OR_AFTER
    t0_basis: str = T0_LATER_OF_TRIGGER_AND_PACKAGE
    allow_mixed: bool = True
    allow_zero_bid: bool = True     # a zero bid is a real (near-total) loss, not a missing quote; flagged ZERO_BID

    def __post_init__(self):
        if not self.horizons_min or any(int(h) <= 0 for h in self.horizons_min):
            raise ValueError("horizons must be positive minutes")
        if min(self.max_lag_s, self.mark_max_age_s, self.max_quote_age_s, self.close_max_age_s,
               self.max_leg_skew_s) < 0:
            raise ValueError("ages must be >= 0")
        unknown = [s for s in self.source_order if s not in SOURCES]
        if unknown or not self.source_order or len(set(self.source_order)) != len(self.source_order):
            raise ValueError(f"source_order must be distinct names from {SOURCES}")
        if self.chain_lookup not in (LOOKUP_AT_OR_AFTER, LOOKUP_NEAREST):
            raise ValueError("chain_lookup must be AT_OR_AFTER or NEAREST")
        if self.t0_basis not in (T0_LATER_OF_TRIGGER_AND_PACKAGE, T0_TRIGGER):
            raise ValueError("t0_basis must be LATER_OF_TRIGGER_AND_PACKAGE or TRIGGER")

    def lag_s(self, source: str, late: bool = False) -> int:
        """How long after a horizon target a quote of this source may be."""
        return self.mark_max_age_s if source == SOURCE_MARK and not late else self.max_lag_s

    def close_age_s(self, source: str, late: bool = False) -> int:
        """How long before an exit deadline / the close a quote of this source may be."""
        return self.mark_max_age_s if source == SOURCE_MARK and not late else self.close_max_age_s

    def identity(self) -> dict:
        fields = {k: (list(v) if isinstance(v, tuple) else v) for k, v in asdict(self).items()}
        return {"version": POLICY_VERSION, **fields}

    @property
    def sha256(self) -> str:
        return hashlib.sha256(json.dumps(self.identity(), sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class SessionClock:
    session_date: date
    open_at: datetime
    close_at: datetime
    expiry_cutoff: Callable[[date], datetime]


def session_clock(session_date: date, calendar=None, *, close_override: datetime | None = None) -> SessionClock:
    """The session's open / close and each expiry's cutoff. With an exchange calendar (options.calendar.
    OptionExchangeCalendar) holidays and half-days are right; without one, 09:30-16:00 New York and an expiry cutoff
    at 16:00 New York on the expiration date."""
    if calendar is not None:
        open_at = calendar.session_open(session_date)
        close_at = calendar.session_close(session_date)
        cache: dict[date, datetime] = {}

        def expiry(day: date) -> datetime:
            if day not in cache:
                cache[day] = calendar.expiration_cutoff(day)
            return cache[day]
    else:
        new_york = ZoneInfo(EXCHANGE_TIME_ZONE)
        open_at = datetime.combine(session_date, clock_time(9, 30), new_york).astimezone(UTC)
        close_at = datetime.combine(session_date, clock_time(16, 0), new_york).astimezone(UTC)

        def expiry(day: date) -> datetime:
            return datetime.combine(day, clock_time(16, 0), new_york).astimezone(UTC)
    if close_override is not None:
        close_at = close_override.astimezone(UTC)
    return SessionClock(session_date, open_at.astimezone(UTC), close_at.astimezone(UTC), expiry)


# --------------------------------------------------------------------------------------------------------------------
# alerts


@dataclass(frozen=True)
class Leg:
    leg_index: int
    side: str
    ratio: int
    multiplier: float
    contract_ticker: str
    contract_id: int | None
    contract_type: str | None
    strike: float | None
    expiration_date: date | None
    entry_mark: float | None

    @property
    def sign(self) -> int:
        return 1 if self.side == "BUY" else -1


@dataclass(frozen=True)
class OptionAlert:
    alert_id: str
    event_id: str | None
    session_date: date
    detector: str
    underlyer: str
    direction: int
    triggered_at: datetime
    market_data_time: datetime | None
    exit_deadline: datetime | None
    legs: tuple[Leg, ...]
    structure_type: str | None = None
    capital_at_risk: float | None = None
    package_status: str | None = None
    lifecycle: str | None = None
    outcome_status: str | None = None
    hit_count: int | None = None
    candidate_id: str | None = None
    t0_basis: str = T0_LATER_OF_TRIGGER_AND_PACKAGE
    signal: Mapping | None = None  # G106 DQ6b: {kind, id, at} with --signal-ids; None = not requested

    @property
    def t0(self) -> datetime:
        if self.t0_basis == T0_TRIGGER:
            return self.triggered_at
        return max(self.triggered_at, self.market_data_time or self.triggered_at)

    @property
    def side(self) -> str:
        return "BULLISH" if self.direction > 0 else "BEARISH" if self.direction < 0 else "NEUTRAL"

    @property
    def entry_net(self) -> float | None:
        if not self.legs or any(leg.entry_mark is None for leg in self.legs):
            return None
        return sum(leg.sign * leg.ratio * leg.entry_mark for leg in self.legs)

    @property
    def entry_dollars(self) -> float | None:
        if not self.legs or any(leg.entry_mark is None for leg in self.legs):
            return None
        return sum(leg.sign * leg.ratio * leg.multiplier * leg.entry_mark for leg in self.legs)

    @property
    def economics(self) -> str:
        entry = self.entry_net
        return "UNKNOWN" if entry is None else "DEBIT" if entry > 0 else "CREDIT" if entry < 0 else "ZERO"

    @property
    def structure(self) -> str:
        legs = self.legs
        if not legs:
            return "NO_PACKAGE"
        if len(legs) == 1:
            return f"{'LONG' if legs[0].side == 'BUY' else 'SHORT'}_{legs[0].contract_type or 'OPTION'}"
        if (len(legs) == 2 and {leg.side for leg in legs} == {"BUY", "SELL"}
                and legs[0].contract_type == legs[1].contract_type and legs[0].contract_type
                and legs[0].expiration_date == legs[1].expiration_date and legs[0].ratio == legs[1].ratio):
            kind = "DEBIT" if (self.entry_net or 0) > 0 else "CREDIT"
            return f"{legs[0].contract_type}_{kind}_VERTICAL"
        return self.structure_type or f"{len(legs)}_LEG"

    @property
    def expiry_dates(self) -> tuple[date, ...]:
        return tuple(sorted({leg.expiration_date for leg in self.legs if leg.expiration_date}))

    def package_problem(self) -> str | None:
        if not self.legs:
            return "NO_LEGS"
        if any(not leg.contract_ticker for leg in self.legs):
            return "LEG_WITHOUT_CONTRACT_TICKER"
        if any(leg.entry_mark is None or leg.entry_mark <= 0 for leg in self.legs):
            return "LEG_WITHOUT_ENTRY_MARK"
        if any(leg.side not in ("BUY", "SELL") for leg in self.legs):
            return "LEG_WITHOUT_SIDE"
        if not self.entry_dollars:
            return "ZERO_ENTRY"
        return None


def alert_from_projection(*, alert_id: str, event_id: str | None, lifecycle: str | None, projection: Mapping | str,
                          ticker_by_contract: Mapping[int, str] | None = None,
                          package_exit_deadline: datetime | None = None) -> OptionAlert:
    """An OptionAlert from an rt.alert_current OPTION row (its projection jsonb)."""
    p = json.loads(projection) if isinstance(projection, str) else dict(projection)
    package = p.get("original_package") or {}
    tickers = ticker_by_contract or {}
    legs = []
    for raw in sorted(package.get("legs") or [], key=lambda leg: int(leg.get("leg_index") or 0)):
        contract_id = raw.get("contract_id")
        contract_id = int(contract_id) if contract_id not in (None, "") else None
        ticker = (raw.get("contract_ticker") or (tickers.get(contract_id) if contract_id is not None else None) or "")
        ticker = ticker.strip().upper()
        parsed = parse_contract_ticker(ticker) or {}
        legs.append(Leg(
            leg_index=int(raw.get("leg_index") or 0),
            side=str(raw.get("side") or "").strip().upper(),
            ratio=int(raw.get("ratio") or 1),
            multiplier=_num(raw.get("multiplier")) or 100.0,
            contract_ticker=ticker,
            contract_id=contract_id,
            contract_type=(str(raw.get("contract_type") or parsed.get("contract_type") or "").upper() or None),
            strike=_num(raw.get("strike")) if raw.get("strike") not in (None, "") else parsed.get("strike"),
            expiration_date=_date(raw.get("expiration_date")) or parsed.get("expiration_date"),
            entry_mark=_num(raw.get("model_mark")),
        ))
    triggered = parse_ts(p.get("triggered_at")) or parse_ts(p.get("first_selected_at"))
    if triggered is None:
        raise ValueError(f"alert {alert_id} has no triggered_at")
    hits = p.get("hit_count")
    return OptionAlert(
        alert_id=str(alert_id),
        event_id=None if event_id is None else str(event_id),
        session_date=_date(p.get("session_date")) or triggered.date(),
        detector=str(p.get("detector_id") or p.get("category") or "UNKNOWN"),
        underlyer=str(p.get("underlyer") or ""),
        direction=int(_num(p.get("direction")) or 0),
        triggered_at=triggered,
        market_data_time=parse_ts(package.get("market_data_time")),
        exit_deadline=parse_ts(p.get("exit_deadline")) or package_exit_deadline,
        legs=tuple(legs),
        structure_type=package.get("structure_type"),
        capital_at_risk=_num(package.get("capital_at_risk")),
        package_status=package.get("status"),
        lifecycle=lifecycle,
        outcome_status=p.get("outcome_status"),
        hit_count=None if hits in (None, "") else int(hits),
        candidate_id=p.get("candidate_id"),
    )


# G106 DQ6b: the signal / episode an alert came from, so that paired comparisons (two arms or detectors judged on one
# signal) pair per signal, not per (session, detector, underlying, direction) cluster. Read from the alert's
# observation: OS1 / OS2 the stock signal's `signal_id`; O1 the activity finding's `episode_id`; O3 its
# `activity_episode_id`; F0DTE (no id of its own) its contract and window start.
SIGNAL_KINDS = ("OS_SIGNAL", "O1_ACTIVITY_EPISODE", "O3_ACTIVITY_EPISODE", "F0DTE_WINDOW", "UNIDENTIFIED")


def signal_ids_from_observation(observation: Mapping | None) -> dict:
    """The id fields of an alert projection's `observation` (the same fields ALERTS_SIGNAL_IDS_SQL extracts)."""
    observation = observation if isinstance(observation, Mapping) else {}
    signal = observation.get("signal") if isinstance(observation.get("signal"), Mapping) else {}
    return {"signal_id": signal.get("signal_id"), "signal_market_time": signal.get("market_time"),
            "episode_id": observation.get("episode_id"), "activity_episode_id": observation.get("activity_episode_id"),
            "contract_ticker": observation.get("contract_ticker"), "window_start": observation.get("window_start")}


def signal_identity(detector: str, ids: Mapping | None) -> dict:
    """{kind, id, at}: the signal / episode of one alert; kind UNIDENTIFIED (id None) when its fields are absent."""
    values = {key: str(value) for key, value in (ids or {}).items() if value not in (None, "")}
    if detector in ("OS1", "OS2") and values.get("signal_id"):
        return {"kind": "OS_SIGNAL", "id": values["signal_id"], "at": values.get("signal_market_time")}
    if detector == "O1" and values.get("episode_id"):
        return {"kind": "O1_ACTIVITY_EPISODE", "id": values["episode_id"], "at": None}
    if detector == "O3" and (values.get("activity_episode_id") or values.get("episode_id")):
        return {"kind": "O3_ACTIVITY_EPISODE", "id": values.get("activity_episode_id") or values["episode_id"],
                "at": None}
    if detector == "F0DTE" and values.get("contract_ticker") and values.get("window_start"):
        return {"kind": "F0DTE_WINDOW", "id": f"{values['contract_ticker'].upper()}@{values['window_start']}",
                "at": values["window_start"]}
    return {"kind": "UNIDENTIFIED", "id": None, "at": None}


# --------------------------------------------------------------------------------------------------------------------
# quotes


@dataclass(frozen=True)
class Quote:
    contract_ticker: str
    valid_at: datetime              # the NBBO is known to hold at this time
    quote_at: datetime | None       # when that NBBO was last updated (CHAIN quote_at; MARK market_time)
    bid: float | None
    ask: float | None
    source: str
    ref: str = ""


class QuoteBook:
    """Quotes per (source, contract), ordered by valid_at; exact duplicates are dropped."""

    def __init__(self, quotes: Iterable[Quote] = ()):
        self._raw: dict[tuple[str, str], list[Quote]] = defaultdict(list)
        self._series: dict[tuple[str, str], tuple[list[Quote], list[float]]] = {}
        for quote in quotes:
            self.add(quote)

    def add(self, quote: Quote) -> None:
        if quote.source not in SOURCES:
            raise ValueError(f"unknown quote source {quote.source}")
        self._raw[(quote.source, quote.contract_ticker.upper())].append(quote)
        self._series.pop((quote.source, quote.contract_ticker.upper()), None)

    def extend(self, quotes: Iterable[Quote]) -> None:
        for quote in quotes:
            self.add(quote)

    def series(self, source: str, ticker: str) -> tuple[list[Quote], list[float]]:
        key = (source, ticker.upper())
        if key not in self._series:
            seen, ordered = set(), []
            for quote in sorted(self._raw.get(key, ()), key=lambda q: (q.valid_at, q.ref)):
                identity = (quote.valid_at, quote.bid, quote.ask)
                if identity in seen:
                    continue
                seen.add(identity)
                ordered.append(quote)
            self._series[key] = (ordered, [q.valid_at.timestamp() for q in ordered])
        return self._series[key]

    def sources(self) -> tuple[str, ...]:
        return tuple(s for s in SOURCES if any(k[0] == s for k in self._raw))

    def counts(self) -> dict[str, dict[str, int]]:
        out: dict[str, dict[str, int]] = {}
        for source in self.sources():
            keys = [k for k in self._raw if k[0] == source]
            out[source] = {"contracts": len(keys), "quotes": sum(len(self.series(*k)[0]) for k in keys)}
        return out


def _quote_problem(quote: Quote, policy: OutcomePolicy) -> tuple[str, str] | None:
    if quote.bid is None or quote.ask is None:
        return NO_QUOTE, "ONE_SIDED"
    if quote.ask <= 0:
        return NO_QUOTE, "NO_ASK"
    if quote.bid < 0 or quote.bid > quote.ask:
        return NO_QUOTE, "CROSSED"
    if quote.bid == 0 and not policy.allow_zero_bid:
        return NO_QUOTE, "ZERO_BID"
    if quote.quote_at is None:
        return STALE, "NO_QUOTE_TIME"
    if (quote.valid_at - quote.quote_at).total_seconds() > policy.max_quote_age_s:
        return STALE, "QUOTE_AGE"
    return None


_LegResult = tuple[Quote | None, str | None, str]
_MAX_JOINT_STEPS = 10_000


def _combine(results: Sequence[tuple[_LegResult, int]], prefer_late: bool) -> _LegResult:
    """One leg's best quote over several sources (each result paired with its priority index): the earliest (or, at
    or before a deadline, the latest) usable quote, ties to the higher priority; otherwise the most telling reason."""
    usable = [(r[0], rank) for r, rank in results if r[0] is not None]
    if usable:
        if prefer_late:
            return max(usable, key=lambda x: (x[0].valid_at, -x[1]))[0], None, ""
        return min(usable, key=lambda x: (x[0].valid_at, x[1]))[0], None, ""
    reasons = [r[1] for r, _ in results]
    return None, (STALE if STALE in reasons else NO_QUOTE), ",".join(r[2] for r, _ in results)


def _leg_after(book: QuoteBook, sources: Sequence[str], ticker: str, anchor: datetime, target: datetime,
               hard_end: datetime, policy: OutcomePolicy, late: bool = False) -> _LegResult:
    """The first usable quote at or after anchor (>= the horizon target) and no later than the target plus the
    source's max lag, the close or the expiry (hard_end)."""
    results = []
    for rank, source in enumerate(sources):
        series, times = book.series(source, ticker)
        if not series:
            results.append(((None, NO_QUOTE, f"{source}:NO_ROWS"), rank))
            continue
        end = min(target + timedelta(seconds=policy.lag_s(source, late)), hard_end)
        index = bisect_left(times, anchor.timestamp())
        problem, found = None, None
        while index < len(series) and series[index].valid_at <= end:
            issue = _quote_problem(series[index], policy)
            if issue is None:
                found = series[index]
                break
            problem = problem or issue
            index += 1
        if found is not None:
            results.append(((found, None, ""), rank))
        elif problem:
            results.append(((None, problem[0], f"{source}:{problem[1]}"), rank))
        elif index < len(series) and series[index].valid_at <= hard_end:
            results.append(((None, STALE, f"{source}:NEXT_QUOTE_AFTER_MAX_LAG"), rank))
        else:
            results.append(((None, NO_QUOTE, f"{source}:NONE_AT_OR_AFTER_TARGET"), rank))
    return _combine(results, prefer_late=False)


def _leg_before(book: QuoteBook, sources: Sequence[str], ticker: str, anchor: datetime, target: datetime,
                t0: datetime, policy: OutcomePolicy, age_s: Callable[[str], int]) -> _LegResult:
    """The last usable quote at or before anchor (<= target) and not before t0 or target minus the source's age."""
    results = []
    for rank, source in enumerate(sources):
        series, times = book.series(source, ticker)
        if not series:
            results.append(((None, NO_QUOTE, f"{source}:NO_ROWS"), rank))
            continue
        not_before = max(t0, target - timedelta(seconds=age_s(source)))
        index = bisect_right(times, anchor.timestamp()) - 1
        problem, found = None, None
        while index >= 0 and series[index].valid_at >= not_before:
            issue = _quote_problem(series[index], policy)
            if issue is None:
                found = series[index]
                break
            problem = problem or issue
            index -= 1
        if found is not None:
            results.append(((found, None, ""), rank))
        elif problem:
            results.append(((None, problem[0], f"{source}:{problem[1]}"), rank))
        elif index >= 0 and series[index].valid_at >= t0:
            results.append(((None, STALE, f"{source}:LAST_QUOTE_OLDER_THAN_MAX_AGE"), rank))
        else:
            results.append(((None, NO_QUOTE, f"{source}:NONE_AFTER_T0"), rank))
    return _combine(results, prefer_late=True)


def _usable_near(book: QuoteBook, sources: Sequence[str], ticker: str, target: datetime, floor: datetime,
                 hard_end: datetime, policy: OutcomePolicy) -> tuple[list[Quote], tuple[str, str] | None]:
    """Usable quotes within each source's max lag of target (not before floor = t0, not after hard_end)."""
    quotes, problem = [], None
    for source in sources:
        series, times = book.series(source, ticker)
        lag = timedelta(seconds=policy.lag_s(source))
        start, end = max(floor, target - lag), min(hard_end, target + lag)
        lo, hi = bisect_left(times, start.timestamp()), bisect_right(times, end.timestamp())
        for quote in series[lo:hi]:
            issue = _quote_problem(quote, policy)
            if issue is None:
                quotes.append(quote)
            else:
                problem = problem or (issue[0], f"{source}:{issue[1]}")
    return quotes, problem


def _spread_s(quotes: Sequence[Quote]) -> float:
    times = [q.valid_at for q in quotes]
    return (max(times) - min(times)).total_seconds()


def _joint(alert: OptionAlert, lookup: Callable[[Leg, datetime], _LegResult], anchor: datetime, policy: OutcomePolicy,
           forward: bool) -> list[_LegResult]:
    """Every leg's quote such that all legs are within max_leg_skew_s of each other: when they are not, the anchor
    moves (forward: to the latest leg time minus the skew; backward: to the earliest plus the skew) and the legs are
    looked up again. Quotes of different cutoffs or captures never form one package value."""
    skew = timedelta(seconds=policy.max_leg_skew_s)
    moved = False
    for _ in range(_MAX_JOINT_STEPS):
        results = [lookup(leg, anchor) for leg in alert.legs]
        quotes = [q for q, _, _ in results]
        if any(q is None for q in quotes):
            if moved:
                return [(None, STALE, f"NO_POINT_WITH_LEGS_WITHIN_{policy.max_leg_skew_s}S")] * len(alert.legs)
            return results
        if _spread_s(quotes) <= policy.max_leg_skew_s:
            return results
        times = [q.valid_at for q in quotes]
        anchor = (max(times) - skew) if forward else (min(times) + skew)
        moved = True
    raise RuntimeError("leg skew search did not converge")


def _nearest_joint(alert: OptionAlert, book: QuoteBook, sources: Sequence[str], target: datetime, floor: datetime,
                   hard_end: datetime, policy: OutcomePolicy) -> list[_LegResult]:
    per_leg, problems = [], []
    for leg in alert.legs:
        quotes, problem = _usable_near(book, sources, leg.contract_ticker, target, floor, hard_end, policy)
        per_leg.append(quotes)
        problems.append(problem)
    if any(not quotes for quotes in per_leg):
        return [(None, p[0], p[1]) if p else (None, NO_QUOTE, "NONE_NEAR_TARGET") for p in problems]
    anchors = sorted({q.valid_at for quotes in per_leg for q in quotes},
                     key=lambda t: (abs((t - target).total_seconds()), -t.timestamp()))
    for anchor in anchors:
        chosen = []
        for quotes in per_leg:
            near = [q for q in quotes if abs((q.valid_at - anchor).total_seconds()) <= policy.max_leg_skew_s]
            if not near:
                break
            chosen.append(min(near, key=lambda q: (abs((q.valid_at - anchor).total_seconds()),
                                                   -q.valid_at.timestamp())))
        if len(chosen) == len(per_leg) and _spread_s(chosen) <= policy.max_leg_skew_s:
            return [(q, None, "") for q in chosen]
    return [(None, STALE, f"NO_POINT_WITH_LEGS_WITHIN_{policy.max_leg_skew_s}S")] * len(alert.legs)


# --------------------------------------------------------------------------------------------------------------------
# valuation


def _point(alert: OptionAlert, quotes: Sequence[Quote], source: str) -> dict:
    mid = cons = mid_dollars = cons_dollars = 0.0
    flags = []
    for leg, quote in zip(alert.legs, quotes):
        leg_mid = (quote.bid + quote.ask) / 2.0
        leg_exit = quote.bid if leg.sign > 0 else quote.ask
        mid += leg.sign * leg.ratio * leg_mid
        cons += leg.sign * leg.ratio * leg_exit
        mid_dollars += leg.sign * leg.ratio * leg.multiplier * leg_mid
        cons_dollars += leg.sign * leg.ratio * leg.multiplier * leg_exit
        if quote.bid == 0:
            flags.append("ZERO_BID")
    entry = alert.entry_dollars
    return {
        "status": "OK", "reason": None, "detail": None, "source": source,
        "at": _iso(max(q.valid_at for q in quotes)),
        "quote_times": [_iso(q.valid_at) for q in quotes],
        "quote_refs": [q.ref for q in quotes],
        "leg_sources": [q.source for q in quotes],
        "leg_skew_s": round(_spread_s(quotes), 3),
        "value_mid": _round(mid, 6), "value_cons": _round(cons, 6),
        "pnl_mid_dollars": _round(mid_dollars - entry, 4), "pnl_cons_dollars": _round(cons_dollars - entry, 4),
        "return_mid_pct": _round((mid_dollars - entry) / abs(entry) * 100.0),
        "return_cons_pct": _round((cons_dollars - entry) / abs(entry) * 100.0),
        "flags": sorted(set(flags)),
    }


def _missing(reason: str, detail: str | None) -> dict:
    return {"status": "MISSING", "reason": reason, "detail": detail, "source": None, "at": None, "quote_times": None,
            "quote_refs": None, "leg_sources": None, "leg_skew_s": None, "value_mid": None, "value_cons": None,
            "pnl_mid_dollars": None, "pnl_cons_dollars": None, "return_mid_pct": None, "return_cons_pct": None,
            "flags": []}


def _value(alert: OptionAlert, sources: Sequence[str], policy: OutcomePolicy,
           solve: Callable[[Sequence[str], bool], list[_LegResult]]) -> dict:
    """The point from the first source that values every leg; then, with allow_mixed, from all sources together
    (each leg its own best quote, legs still within the skew); then, with late_marks, from MARK up to the CHAIN
    limits (MARK_LATE); otherwise MISSING with the reason per leg."""
    if not sources:
        return _missing(NO_QUOTE, "NO_QUOTE_SOURCES_LOADED")
    attempts = {}
    for source in sources:
        results = solve([source], False)
        attempts[source] = results
        if all(quote is not None for quote, _, _ in results):
            return _point(alert, [quote for quote, _, _ in results], source)
    if policy.allow_mixed and len(sources) > 1:
        results = solve(list(sources), False)
        if all(quote is not None for quote, _, _ in results):
            quotes = [quote for quote, _, _ in results]
            used = {q.source for q in quotes}
            return _point(alert, quotes, SOURCE_MIXED if len(used) > 1 else used.pop())
    if policy.late_marks and SOURCE_MARK in sources:
        results = solve([SOURCE_MARK], True)
        if all(quote is not None for quote, _, _ in results):
            return _point(alert, [quote for quote, _, _ in results], SOURCE_MARK_LATE)
    reasons, details = [], []
    for k, leg in enumerate(alert.legs):
        leg_reasons = [attempts[s][k][1] for s in sources if attempts[s][k][0] is None]
        if len(leg_reasons) < len(sources):
            continue  # some source had this leg; the package failed on another leg or on the skew
        reasons.append(STALE if STALE in leg_reasons else NO_QUOTE)
        details.append(f"{leg.contract_ticker} " + ",".join(f"{s}:{attempts[s][k][2]}"
                                                           if not attempts[s][k][2].startswith(s) else attempts[s][k][2]
                                                           for s in sources))
    if not reasons:
        return _missing(NO_QUOTE, "NO_SINGLE_SOURCE_FOR_ALL_LEGS")
    return _missing(NO_QUOTE if NO_QUOTE in reasons else STALE, "; ".join(details))


def _expiry_cutoff(alert: OptionAlert, clock: SessionClock) -> datetime | None:
    dates = alert.expiry_dates
    return min(clock.expiry_cutoff(day) for day in dates) if dates else None


def _precheck(alert: OptionAlert, clock: SessionClock, target: datetime) -> dict | None:
    problem = alert.package_problem()
    if problem:
        return _missing(NO_PACKAGE, problem)
    expiry = _expiry_cutoff(alert, clock)
    if expiry is not None and target > expiry:
        return _missing(EXPIRED, f"target {_iso(target)} after the expiry cutoff {_iso(expiry)}")
    if target > clock.close_at:
        return _missing(AFTER_CLOSE, f"target {_iso(target)} after the session close {_iso(clock.close_at)}")
    return None


def _horizon(alert: OptionAlert, book: QuoteBook, clock: SessionClock, policy: OutcomePolicy, sources: Sequence[str],
             minutes: int) -> dict:
    target = alert.t0 + timedelta(minutes=minutes)
    pre = _precheck(alert, clock, target)
    if pre:
        return {"target": _iso(target), **pre}
    hard_end = min([clock.close_at] + ([_expiry_cutoff(alert, clock)] if alert.expiry_dates else []))

    def solve(use: Sequence[str], late: bool) -> list[_LegResult]:
        if policy.chain_lookup == LOOKUP_NEAREST and SOURCE_CHAIN in use:
            return _nearest_joint(alert, book, use, target, alert.t0, hard_end, policy)
        return _joint(alert, lambda leg, anchor: _leg_after(book, use, leg.contract_ticker, anchor, target, hard_end,
                                                            policy, late), target, policy, forward=True)

    result = _value(alert, sources, policy, solve)
    if result["status"] == "OK":
        result["lag_s"] = round(max((parse_ts(t) - target).total_seconds() for t in result["quote_times"]), 3)
    return {"target": _iso(target), **result}


def _at_deadline(alert: OptionAlert, book: QuoteBook, clock: SessionClock, policy: OutcomePolicy,
                 sources: Sequence[str], deadline: datetime) -> dict:
    problem = alert.package_problem()
    if problem:
        return {"target": _iso(deadline), **_missing(NO_PACKAGE, problem)}
    if deadline > clock.close_at:
        return {"target": _iso(deadline), **_missing(AFTER_CLOSE, f"deadline {_iso(deadline)} after the session close")}
    if alert.t0 > deadline:
        reason = AFTER_CLOSE if deadline >= clock.close_at else NO_QUOTE
        return {"target": _iso(deadline), **_missing(reason, f"t0 {_iso(alert.t0)} after the deadline")}
    expiry = _expiry_cutoff(alert, clock)
    if expiry is not None and deadline > expiry:
        return {"target": _iso(deadline), **_missing(EXPIRED, f"deadline after the expiry cutoff {_iso(expiry)}")}

    def solve(use: Sequence[str], late: bool) -> list[_LegResult]:
        return _joint(alert, lambda leg, anchor: _leg_before(book, use, leg.contract_ticker, anchor, deadline,
                                                             alert.t0, policy, lambda s: policy.close_age_s(s, late)),
                      deadline, policy, forward=False)

    result = _value(alert, sources, policy, solve)
    if result["status"] == "OK":
        result["age_s"] = round(max((deadline - parse_ts(t)).total_seconds() for t in result["quote_times"]), 3)
    return {"target": _iso(deadline), **result}


def _excursion(alert: OptionAlert, book: QuoteBook, policy: OutcomePolicy, sources: Sequence[str], end: datetime,
               extra_points: Iterable[dict]) -> dict:
    """MAE / MFE of the mid between t0 and `end`: every time at which one source values all legs (each leg's last
    usable quote of that source at or before the time, not before t0, within max_lag, legs within the skew), plus
    the horizon / exit / close points."""
    t0 = alert.t0
    empty = {"mae_pct": None, "mae_at": None, "mfe_pct": None, "mfe_at": None, "path_min_pct": None,
             "path_max_pct": None, "points": 0, "points_by_source": {}, "end": _iso(end)}
    problem = alert.package_problem()
    if problem:
        return {**empty, "reason": NO_PACKAGE, "detail": problem}
    if end < t0:
        return {**empty, "reason": AFTER_CLOSE, "detail": f"t0 {_iso(t0)} after the exit {_iso(end)}"}
    entry = alert.entry_dollars
    points: dict[tuple[str, float], tuple[datetime, float, str]] = {}
    for source in sources:
        stamps = set()
        for leg in alert.legs:
            series, times = book.series(source, leg.contract_ticker)
            lo, hi = bisect_left(times, t0.timestamp()), bisect_right(times, end.timestamp())
            stamps.update(q.valid_at for q in series[lo:hi])
        for stamp in sorted(stamps):
            quotes = [_leg_before(book, [source], leg.contract_ticker, stamp, stamp, t0, policy, policy.lag_s)[0]
                      for leg in alert.legs]
            if any(q is None for q in quotes) or _spread_s(quotes) > policy.max_leg_skew_s:
                continue
            mid_dollars = sum(leg.sign * leg.ratio * leg.multiplier * (q.bid + q.ask) / 2.0
                              for leg, q in zip(alert.legs, quotes))
            points[(source, stamp.timestamp())] = (stamp, (mid_dollars - entry) / abs(entry) * 100.0, source)
    for extra in extra_points:
        if extra.get("status") == "OK" and extra.get("return_mid_pct") is not None:
            at = parse_ts(extra["at"])
            if t0 <= at <= end:
                points[(extra["source"], at.timestamp())] = (at, extra["return_mid_pct"], extra["source"])
    if not points:
        return {**empty, "reason": NO_QUOTE, "detail": "no point between t0 and the exit valued every leg"}
    ordered = sorted(points.values(), key=lambda p: p[0])
    low = min(ordered, key=lambda p: p[1])
    high = max(ordered, key=lambda p: p[1])
    return {
        "mae_pct": _round(min(0.0, low[1])), "mae_at": _iso(low[0]) if low[1] < 0 else None,
        "mfe_pct": _round(max(0.0, high[1])), "mfe_at": _iso(high[0]) if high[1] > 0 else None,
        "path_min_pct": _round(low[1]), "path_max_pct": _round(high[1]),
        "points": len(ordered), "points_by_source": dict(Counter(p[2] for p in ordered)),
        "end": _iso(end), "reason": None, "detail": None,
    }


def outcome_record(alert: OptionAlert, book: QuoteBook, clock: SessionClock, policy: OutcomePolicy) -> dict:
    """One JSONL record: the alert, its original package and every outcome with its source or missing reason."""
    if alert.t0_basis != policy.t0_basis:
        alert = replace(alert, t0_basis=policy.t0_basis)
    loaded = book.sources()
    sources = [s for s in policy.source_order if s in loaded]
    t0 = alert.t0
    horizons = {f"+{m}": _horizon(alert, book, clock, policy, sources, m) for m in policy.horizons_min}
    deadline_basis = "EXIT_DEADLINE"
    deadline = alert.exit_deadline
    if deadline is None:
        deadline, deadline_basis = clock.close_at, "SESSION_CLOSE_NO_EXIT_DEADLINE"
    exit_result = _at_deadline(alert, book, clock, policy, sources, deadline)
    exit_result["basis"] = deadline_basis
    close_result = _at_deadline(alert, book, clock, policy, sources, clock.close_at)
    expiry = _expiry_cutoff(alert, clock)
    path_end = min([deadline, clock.close_at] + ([expiry] if expiry else []))
    excursion = _excursion(alert, book, policy, sources, path_end,
                           list(horizons.values()) + [exit_result, close_result])
    entry = alert.entry_net
    record = {
        "schema": SCHEMA,
        "policy_sha256": policy.sha256,
        "session_date": alert.session_date.isoformat(),
        "alert_id": alert.alert_id,
        "event_id": alert.event_id,
        "candidate_id": alert.candidate_id,
        "detector": alert.detector,
        "underlyer": alert.underlyer,
        "direction": alert.direction,
        "side": alert.side,
        "structure": alert.structure,
        "structure_type": alert.structure_type,
        "economics": alert.economics,
        "lifecycle": alert.lifecycle,
        "stored_outcome_status": alert.outcome_status,
        "hit_count": alert.hit_count,
        "package_status": alert.package_status,
        "package_problem": alert.package_problem(),
        "legs": [{
            "leg_index": leg.leg_index, "side": leg.side, "ratio": leg.ratio, "multiplier": leg.multiplier,
            "contract_ticker": leg.contract_ticker, "contract_id": leg.contract_id, "contract_type": leg.contract_type,
            "strike": leg.strike,
            "expiration_date": None if leg.expiration_date is None else leg.expiration_date.isoformat(),
            "entry_mark": leg.entry_mark,
        } for leg in alert.legs],
        "entry_net": _round(entry, 6),
        "entry_dollars": _round(alert.entry_dollars, 4),
        "capital_at_risk": alert.capital_at_risk,
        "triggered_at": _iso(alert.triggered_at),
        "market_data_time": _iso(alert.market_data_time),
        "t0": _iso(t0),
        "t0_basis": alert.t0_basis,
        "exit_deadline": _iso(alert.exit_deadline),
        "session_close": _iso(clock.close_at),
        "expiry_cutoff": _iso(expiry),
        "horizons": horizons,
        "exit": exit_result,
        "close": close_result,
        "excursion": excursion,
    }
    if alert.signal is not None:  # G106 DQ6b (--signal-ids only: without it the record is as it was)
        record["signal"] = dict(alert.signal)
    return record


def compute_outcomes(alerts: Iterable[OptionAlert], book: QuoteBook, clock: SessionClock,
                     policy: OutcomePolicy) -> list[dict]:
    ordered = sorted(alerts, key=lambda a: (a.t0, a.detector, a.alert_id))
    return [outcome_record(alert, book, clock, policy) for alert in ordered]


# --------------------------------------------------------------------------------------------------------------------
# input readers (files and a read-only cursor)


def _open_text(path: Path):
    path = Path(path)
    if path.suffix == ".gz":
        return io.TextIOWrapper(gzip.open(path, "rb"), encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def _rows(path: Path) -> Iterable[dict]:
    csv.field_size_limit(1 << 30)
    with _open_text(path) as stream:
        if Path(path).name.endswith((".jsonl", ".jsonl.gz")):
            for line in stream:
                if line.strip():
                    yield json.loads(line)
        else:
            yield from csv.DictReader(stream)


def alerts_from_rows(rows: Iterable[Mapping], *, session_date: date | None = None,
                     detectors: Sequence[str] | None = None,
                     ticker_by_contract: Mapping[int, str] | None = None,
                     exit_by_candidate: Mapping[str, datetime] | None = None,
                     signal_ids: bool = False) -> list[OptionAlert]:
    """Alerts from rt.alert_current rows: dicts with alert_id, event_id, lifecycle and the projection (a dict, or JSON
    text under 'projection' or 'proj' as in the EOD exports). Filtered to the session and detectors when given.
    `signal_ids` (G106 DQ6b): each alert carries its signal / episode identity, from the row's `signal_ids` (what
    ALERTS_SIGNAL_IDS_SQL extracts) or else the projection's `observation`."""
    out = []
    for row in rows:
        if row.get("alert_kind") not in (None, "", "OPTION"):
            continue
        projection = row.get("projection") if row.get("projection") is not None else row.get("proj")
        if isinstance(projection, str):
            projection = json.loads(projection)
        if session_date is not None and str(projection.get("session_date")) != session_date.isoformat():
            continue
        detector = str(projection.get("detector_id") or projection.get("category") or "")
        if detectors and detector not in detectors:
            continue
        candidate = projection.get("candidate_id")
        alert = alert_from_projection(
            alert_id=row["alert_id"], event_id=row.get("event_id"), lifecycle=row.get("lifecycle"),
            projection=projection, ticker_by_contract=ticker_by_contract,
            package_exit_deadline=(exit_by_candidate or {}).get(str(candidate)) if candidate else None)
        if signal_ids:
            ids = row.get("signal_ids")
            if isinstance(ids, str):
                ids = json.loads(ids)
            if not ids:
                ids = signal_ids_from_observation(projection.get("observation"))
            alert = replace(alert, signal=signal_identity(alert.detector, ids))
        out.append(alert)
    return out


def mark_quotes_from_rows(rows: Iterable[Mapping], ticker_by_contract: Mapping[int, str] | None = None,
                          tickers: set[str] | None = None) -> list[Quote]:
    """MARK quotes from rt.option_mark_evidence rows (contract_ticker or contract_id, market_time, bid, ask)."""
    out = []
    for row in rows:
        ticker = row.get("contract_ticker")
        if not ticker and ticker_by_contract is not None and row.get("contract_id") not in (None, ""):
            ticker = ticker_by_contract.get(int(row["contract_id"]))
        if not ticker:
            continue
        ticker = str(ticker).upper()
        if tickers is not None and ticker not in tickers:
            continue
        at = parse_ts(row["market_time"])
        out.append(Quote(ticker, at, at, _num(row.get("bid")), _num(row.get("ask")), SOURCE_MARK,
                         ref=str(row.get("evidence_id") or "")))
    return out


def chain_quotes_from_rows(rows: Iterable[Mapping], *, origin: str, tickers: set[str] | None = None,
                           session_date: date | None = None) -> list[Quote]:
    """CHAIN quotes from rows with the rt.option_breadth_current columns (contract_ticker, bid, ask, quote_at,
    equity_cutoff, observed_at); the quote holds at observed_at."""
    out = []
    for row in rows:
        ticker = str(row.get("contract_ticker") or "").upper()
        if not ticker or (tickers is not None and ticker not in tickers):
            continue
        if session_date is not None and row.get("session_date") not in (None, "") \
                and _date(row["session_date"]) != session_date:
            continue
        observed = parse_ts(row.get("observed_at"))
        if observed is None:
            continue
        cutoff = parse_ts(row.get("equity_cutoff"))
        ref = f"{origin}@{cutoff.strftime('%H:%M') if cutoff else '?'}"
        out.append(Quote(ticker, observed, parse_ts(row.get("quote_at")), _num(row.get("bid")), _num(row.get("ask")),
                         SOURCE_CHAIN, ref=ref))
    return out


def file_quotes_from_rows(rows: Iterable[Mapping], *, origin: str, tickers: set[str] | None = None) -> list[Quote]:
    """FILE quotes in the generic format: contract_ticker, valid_at, bid, ask[, quote_at] (quote_at defaults to
    valid_at)."""
    out = []
    for row in rows:
        ticker = str(row.get("contract_ticker") or "").upper()
        if not ticker or (tickers is not None and ticker not in tickers):
            continue
        valid = parse_ts(row["valid_at"])
        quote_at = parse_ts(row.get("quote_at")) if row.get("quote_at") not in (None, "") else valid
        out.append(Quote(ticker, valid, quote_at, _num(row.get("bid")), _num(row.get("ask")), SOURCE_FILE,
                         ref=str(row.get("ref") or origin)))
    return out


def read_rows(path: Path) -> list[dict]:
    return list(_rows(Path(path)))


def read_csv_rows_matching(path: Path, needles: Iterable[str]) -> list[dict]:
    """CSV rows of a (gzipped) file whose line contains one of the needles (e.g. the alert contracts), parsed only
    after that cheap text filter: a chain capture holds thousands of contracts and an alert uses a few."""
    pattern = re.compile("|".join(re.escape(n) for n in sorted(set(needles))) or "(?!)")
    csv.field_size_limit(1 << 30)
    with _open_text(Path(path)) as stream:
        header = next(csv.reader([stream.readline()]), None)
        if not header:
            return []
        lines = [line for line in stream if pattern.search(line)]
    return [dict(zip(header, row)) for row in csv.reader(lines)]


def chain_capture_files(directory: Path) -> list[Path]:
    """Saved chain captures (<dir>/<HHMM>/<NAME>.csv.gz, the QR4 copies of rt.option_breadth_current) or any
    .csv/.csv.gz below the directory."""
    directory = Path(directory)
    return sorted(p for p in directory.rglob("*") if p.is_file() and p.name.endswith((".csv", ".csv.gz")))


def alert_tickers(alerts: Iterable[OptionAlert]) -> set[str]:
    return {leg.contract_ticker for alert in alerts for leg in alert.legs if leg.contract_ticker}


ALERTS_SQL = """
SELECT alert_id::text AS alert_id, event_id::text AS event_id, alert_kind, lifecycle,
       projection - 'observation' AS projection
FROM rt.alert_current
WHERE alert_kind = 'OPTION' AND projection->>'session_date' = %(session)s
ORDER BY projection->>'triggered_at', alert_id
"""
# G106 DQ6b: the same rows plus the signal / episode id fields of the observation (only these paths, never the whole
# observation, which ALERTS_SQL leaves out for size).
ALERTS_SIGNAL_IDS_SQL = """
SELECT alert_id::text AS alert_id, event_id::text AS event_id, alert_kind, lifecycle,
       projection - 'observation' AS projection,
       jsonb_build_object(
           'signal_id', projection #>> '{observation,signal,signal_id}',
           'signal_market_time', projection #>> '{observation,signal,market_time}',
           'episode_id', projection #>> '{observation,episode_id}',
           'activity_episode_id', projection #>> '{observation,activity_episode_id}',
           'contract_ticker', projection #>> '{observation,contract_ticker}',
           'window_start', projection #>> '{observation,window_start}') AS signal_ids
FROM rt.alert_current
WHERE alert_kind = 'OPTION' AND projection->>'session_date' = %(session)s
ORDER BY projection->>'triggered_at', alert_id
"""
CONTRACTS_SQL = """
SELECT c.contract_id, c.contract_ticker, i.instrument_id
FROM ref.option_contracts AS c
LEFT JOIN rt.instruments AS i ON i.contract_id = c.contract_id
WHERE c.contract_id = ANY(%(contract_ids)s)
"""
PACKAGES_SQL = """
SELECT candidate_id::text AS candidate_id, exit_deadline
FROM rt.option_packages
WHERE candidate_id = ANY(%(candidate_ids)s::uuid[])
"""
MARKS_SQL = """
SELECT evidence_id::text AS evidence_id, instrument_id, contract_id, market_time, bid, ask, mark
FROM rt.option_mark_evidence
WHERE instrument_id = ANY(%(instrument_ids)s) AND provider_tier = 'MASSIVE_ADVANCED'
  AND market_time >= %(start)s AND market_time <= %(end)s
ORDER BY instrument_id, market_time
"""
BREADTH_SQL = """
SELECT session_date, contract_ticker, bid, ask, quote_at, equity_cutoff, observed_at
FROM {relation}
WHERE session_date = %(session)s AND contract_ticker = ANY(%(tickers)s)
"""
BREADTH_RELATIONS = ("rt.option_breadth_current", "rt.option_breadth_daily")


def _fetch(cursor, sql: str, params: Mapping) -> list[dict]:
    cursor.execute(sql, params)
    names = [d[0] for d in cursor.description]
    return [row if isinstance(row, Mapping) else dict(zip(names, row)) for row in cursor.fetchall()]


def read_session_from_cursor(cursor, session_date: date, clock: SessionClock, *,
                             detectors: Sequence[str] | None = None, read_marks: bool = True,
                             read_breadth: bool = True,
                             signal_ids: bool = False) -> tuple[list[OptionAlert], list[Quote], dict]:
    """The session's OPTION alerts and their legs' MARK / CHAIN quotes, with SELECTs only. The caller owns the
    read-only transaction (and checks it). Returns (alerts, quotes, read counts). `signal_ids` (G106 DQ6b): the
    alerts carry their signal / episode identity (ALERTS_SIGNAL_IDS_SQL)."""
    rows = _fetch(cursor, ALERTS_SIGNAL_IDS_SQL if signal_ids else ALERTS_SQL, {"session": session_date.isoformat()})
    projections = [r["projection"] if not isinstance(r["projection"], str) else json.loads(r["projection"])
                   for r in rows]
    contract_ids = sorted({int(leg["contract_id"]) for p in projections
                           for leg in (p.get("original_package") or {}).get("legs") or []
                           if leg.get("contract_id") not in (None, "")})
    contracts = _fetch(cursor, CONTRACTS_SQL, {"contract_ids": contract_ids}) if contract_ids else []
    ticker_by_contract = {int(r["contract_id"]): str(r["contract_ticker"]).upper() for r in contracts}
    candidates = sorted({str(p["candidate_id"]) for p in projections if p.get("candidate_id")})
    packages = _fetch(cursor, PACKAGES_SQL, {"candidate_ids": candidates}) if candidates else []
    exit_by_candidate = {r["candidate_id"]: parse_ts(r["exit_deadline"]) for r in packages if r["exit_deadline"]}
    alerts = alerts_from_rows([{**r, "projection": p} for r, p in zip(rows, projections)], session_date=session_date,
                              detectors=detectors, ticker_by_contract=ticker_by_contract,
                              exit_by_candidate=exit_by_candidate, **({"signal_ids": True} if signal_ids else {}))
    wanted = alert_tickers(alerts)
    quotes: list[Quote] = []
    counts = {"alert_rows": len(rows), "alerts": len(alerts), "contracts": len(contracts), "packages": len(packages)}
    wanted_ids = sorted({int(r["instrument_id"]) for r in contracts
                         if r.get("instrument_id") is not None and ticker_by_contract[int(r["contract_id"])] in wanted})
    if read_marks and wanted_ids:
        marks = _fetch(cursor, MARKS_SQL, {"instrument_ids": wanted_ids,
                                           "start": clock.open_at - timedelta(minutes=30),
                                           "end": clock.close_at + timedelta(minutes=30)})
        quotes += mark_quotes_from_rows(marks, ticker_by_contract=ticker_by_contract, tickers=wanted)
        counts["mark_rows"] = len(marks)
    if read_breadth and wanted:
        for relation in BREADTH_RELATIONS:
            exists = _fetch(cursor, "SELECT to_regclass(%(relation)s)::text AS relation", {"relation": relation})
            if not exists or not exists[0]["relation"]:
                counts[relation] = "ABSENT"
                continue
            breadth = _fetch(cursor, BREADTH_SQL.format(relation=relation),
                             {"session": session_date.isoformat(), "tickers": sorted(wanted)})
            quotes += chain_quotes_from_rows(breadth, origin=relation.split(".", 1)[1], tickers=wanted,
                                             session_date=session_date)
            counts[relation] = len(breadth)
    return alerts, quotes, counts


# --------------------------------------------------------------------------------------------------------------------
# summaries


def _metric_columns(policy: OutcomePolicy) -> list[tuple[str, Callable[[dict], float | None]]]:
    cols: list[tuple[str, Callable[[dict], float | None]]] = []
    for minutes in policy.horizons_min:
        cols.append((f"+{minutes}", lambda r, k=f"+{minutes}": r["horizons"][k]["return_mid_pct"]))
    cols += [
        ("exit", lambda r: r["exit"]["return_mid_pct"]),
        ("close", lambda r: r["close"]["return_mid_pct"]),
        ("close cons", lambda r: r["close"]["return_cons_pct"]),
        ("MAE", lambda r: r["excursion"]["mae_pct"]),
        ("MFE", lambda r: r["excursion"]["mfe_pct"]),
    ]
    return cols


def _stats(values: Iterable[float | None]) -> dict:
    v = [x for x in values if x is not None]
    if not v:
        return {"n": 0, "mean": None, "median": None, "win": None}
    return {"n": len(v), "mean": round(statistics.mean(v), 2), "median": round(statistics.median(v), 2),
            "win": round(sum(x > 0 for x in v) / len(v), 4)}


GROUPINGS = (
    ("detector", ("detector",)),
    ("detector / name", ("detector", "underlyer")),
    ("detector / side", ("detector", "side")),
    ("detector / structure", ("detector", "structure")),
)


def summary_tables(records: Sequence[dict], policy: OutcomePolicy) -> dict:
    cols = _metric_columns(policy)
    tables = {}
    for title, keys in (("all", ()),) + GROUPINGS:
        groups: dict[tuple, list[dict]] = defaultdict(list)
        for record in records:
            groups[tuple(record[k] for k in keys)].append(record)
        rows = []
        for key in sorted(groups, key=lambda k: (-len(groups[k]), k)):
            members = groups[key]
            rows.append({
                "group": dict(zip(keys, key)), "alerts": len(members),
                "metrics": {name: _stats(fn(m) for m in members) for name, fn in cols},
                "close_missing": dict(Counter(m["close"]["reason"] for m in members if m["close"]["reason"])),
            })
        tables[title] = rows
    sources = {}
    for name in [f"+{m}" for m in policy.horizons_min] + ["exit", "close"]:
        pick = (lambda r, n=name: r["horizons"][n]) if name.startswith("+") else (lambda r, n=name: r[n])
        sources[name] = dict(Counter(pick(r)["source"] or f"missing {pick(r)['reason']}" for r in records))
    return {"tables": tables, "sources": sources}


def _cell(stat: dict, column: str = "") -> str:
    if not stat["n"]:
        return "-"
    if column in ("MAE", "MFE"):
        return f"{stat['mean']:+.1f}% (med {stat['median']:+.1f}, n {stat['n']})"
    return f"{stat['mean']:+.1f}% (win {stat['win']:.0%}, n {stat['n']})"


def _pct(value: float | None) -> str:
    return "-" if value is None else f"{value:+.1f}%"


def render_markdown(records: Sequence[dict], policy: OutcomePolicy, meta: Mapping) -> str:
    summary = summary_tables(records, policy)
    cols = [name for name, _ in _metric_columns(policy)]
    lines = [
        f"# Option alert outcomes - session {meta.get('session_date')}",
        "",
        f"Generated {meta.get('generated_at')} by `backend/scripts/options_alert_outcomes.py` (offline, read-only; "
        f"policy {POLICY_VERSION} {policy.sha256[:12]}).",
        "",
        "- Return = (package value - entry) / |entry| of the alert's original package; entry = the published leg "
        "marks (signed: debit > 0, credit < 0); t0 = max(triggered_at, package market time).",
        f"- +h: first quote at or after t0 + h within {policy.mark_max_age_s} s (MARK) / {policy.max_lag_s} s "
        f"(CHAIN, FILE); exit / close: last quote at or before the deadline / close within "
        f"{policy.mark_max_age_s} s (MARK) / {policy.close_max_age_s} s and not before t0; mid unless 'cons' "
        "(bid for bought legs, ask for sold legs); MAE/MFE of the mid between t0 and the exit.",
        f"- Source order {', '.join(policy.source_order)} (MARK = rt.option_mark_evidence journal NBBO marks; CHAIN = "
        f"chain captures, NBBO age <= {policy.max_quote_age_s} s); MIXED = legs from different sources; the legs of "
        f"one value are quoted within {policy.max_leg_skew_s} s of each other; MARK_LATE = a mark beyond "
        f"{policy.mark_max_age_s} s, used because nothing closer valued the point.",
        f"- Inputs: {json.dumps(meta.get('inputs') or {}, sort_keys=True)}",
        f"- Quotes loaded: {json.dumps(meta.get('quote_counts') or {}, sort_keys=True)}",
        f"- Alerts: {len(records)} {dict(Counter(r['detector'] for r in records))}",
        "",
        "## All alerts", "",
        "| alerts | " + " | ".join(cols) + " | close missing |", "|" + "---|" * (len(cols) + 2),
    ]
    for row in summary["tables"]["all"]:
        missing = ", ".join(f"{k} {v}" for k, v in sorted(row["close_missing"].items())) or "-"
        cells = " | ".join(_cell(row["metrics"][c], c) for c in cols)
        lines.append(f"| {row['alerts']} | {cells} | {missing} |")
    lines.append("")
    for title, fields in GROUPINGS:
        lines += [f"## By {title}", "",
                  "| " + " | ".join(title.split(" / ")) + " | alerts | " + " | ".join(cols) + " | close missing |",
                  "|" + "---|" * (len(fields) + len(cols) + 2)]
        for row in summary["tables"][title]:
            missing = ", ".join(f"{k} {v}" for k, v in sorted(row["close_missing"].items())) or "-"
            lines.append("| " + " | ".join(str(row["group"][f]) for f in fields) + f" | {row['alerts']} | "
                         + " | ".join(_cell(row["metrics"][c], c) for c in cols) + f" | {missing} |")
        lines.append("")
    lines += ["## Quote source per outcome", "", "| outcome | sources / missing reasons |", "|---|---|"]
    for name, counts in summary["sources"].items():
        lines.append(f"| {name} | " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())) + " |")
    lines += ["", "## Every alert", "",
              "| # | detector | t0 | name | side | structure / legs | entry | " + " | ".join(cols) + " | sources |",
              "|" + "---|" * (len(cols) + 8)]
    for index, r in enumerate(records, 1):
        legs = " / ".join(f"{leg['side'][0]} {leg['contract_ticker'][2:]}" for leg in r["legs"]) or "-"
        values = [r["horizons"][f"+{m}"]["return_mid_pct"] for m in policy.horizons_min] + [
            r["exit"]["return_mid_pct"], r["close"]["return_mid_pct"], r["close"]["return_cons_pct"],
            r["excursion"]["mae_pct"], r["excursion"]["mfe_pct"]]
        outcomes = [r["horizons"][f"+{m}"] for m in policy.horizons_min] + [r["exit"], r["close"]]
        src = "/".join((o["source"] or o["reason"] or "-")[:5] for o in outcomes)
        entry = "-" if r["entry_net"] is None else f"{r['entry_net']:.3f}"
        lines.append(f"| {index} | {r['detector']} | {r['t0'][11:19]} | {r['underlyer']} | {r['side']} | "
                     f"{r['structure']}: {legs} | {entry} | " + " | ".join(_pct(v) for v in values) + f" | {src} |")
    lines += ["", "Missing cells: see each record's `reason` / `detail` in outcomes.jsonl "
              f"({', '.join(REASONS)}).", ""]
    return "\n".join(lines)
