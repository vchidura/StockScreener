"""G106 W1 / RB10 (Dec 2 2026): the REST cutoff mark, its own mark class, RECORD. Design:
docs/g106/G106_REST_MARKS_AND_SUBSCRIBE_20261126.md section 2; work item W1 of
rollout/options-work-items-20261201/WORK_ITEMS.md (user, Dec 1: "option detectors leverage REST fetched contracts and
their quotes for alerts").

The problem
- A package is priced at a cutoff mark: a streamed NBBO at or before the window's Options cutoff K, at most 1 s old.
  A contract the stream does not carry, or one whose last streamed quote is older than 1 s at K, has none, so it can
  confirm a signal but can be neither alerted nor priced. Dec 1: O1_DEBIT_VERTICAL rejected O1DV_LONG_LEG_UNMARKED
  14,181 times; OSDV had no contract 56 / an unmarked long leg 33; OS_CHAIN_PRICE found no streamed expression for 40
  of 134 signals; X5 quoted only 116 contracts all day.

The mark (`rest_mark`, the interface later work builds on)
- From the window's PINNED X5 quote (`options_rest_cutoff_quotes`, rt.option_rest_cutoff_quotes by the pinned ids) of a
  contract WITHOUT a fresh streamed mark: X5's cutoff-mark rule (`cutoff_mark_reasons`: status OK, market time at or
  before K, both sides positive, ask not below bid, both sizes and exchanges) at this policy's own maximum age
  (`options_rest_cutoff_mark_v1.json`, seed 5 s; the stream keeps its 1 s), received before the pin's freeze.
  mark = midpoint. It is labelled `mark_source=REST_CUTOFF` and carries its age, spread, quote id and the pin's
  selection hash. No spread or size limit beyond the stream's: the consuming rule applies its own.
- A quote observed after K is never a mark (X5 already refuses it; the reasons say so). A contract with a fresh
  streamed mark is never given a REST mark (the stream's mark wins).
- `RestMark` duck-types the window's leg mark (bid, ask, mark, market_time, evidence_id), so the debit-vertical rule
  (`advanced_options_o1_debit_vertical.select_debit_vertical`) runs unchanged on merged marks (`vertical_with_rest`).
- Chain contracts (the DQ2 rows of `rt.option_breadth_current` the window already read for its OS lanes) can stand in
  for watched contracts as vertical legs (`ChainContract`), so a REST-marked further-OTM strike can complete a spread
  the watched set cannot (O1DV / OSDV `NO_FURTHER_OTM_WATCHED_CONTRACT`).

What the window does (RECORD)
1. Feed X5 (`WindowMarkContext.feed_requests`, inside the X5 step, before its fetch): the contracts that block
   packages join X5's promotion set as three more sources, after X5's own: OS_PACKAGE_LEG (the legs the OS lanes'
   debit verticals and the stock-only chain picks need), SIGNAL_ROUTE (the RB9 route's best strike per chosen expiry
   for the window's KEPT OS1 signals, W3, round-robin across signals), O1_PACKAGE_LEG (the O1 debit verticals'
   unmarked legs, most events first). A leg with a fresh streamed mark is skipped (instead of every bound leg: a bound
   contract with a stale quote needs a mark too). The unique-contract cap is this policy's (25; X5 alone keeps 20);
   X5's request caps stay (30 a window incl. retries, the session ceiling 2,400).
2. One `REST_CUTOFF_MARK_RECORD` line per window after the X5 pin: the X5 request count, the feed, the REST marks
   (age distribution, spread at the cutoff, reasons, quotes after the cutoff = 0), and what the marks would unlock:
   OS stock-only alerts (the chain pick marked, the arm's spread / mid limits on the REST quote), OS participation
   alerts (RB5's needs_stream_promotion contract marked), OS debit verticals, OSDV and O1DV verticals (each with its
   legs' mark sources and ages), and the route's kept-signal coverage.
   Nothing is stored and no lane, package, alert or identity changes. Never raises.

`REALTIME_V3_REST_CUTOFF_MARK` (Options window role):
| OFF (default, unset, blank) | nothing: X5 runs exactly as before (its sources, its bound set, its line), no read |
| RECORD | the above; needs REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES=RECORD (the quotes) |
| ON | r209: after X5 pins, a second native assembly names the pin and marks in its identity, admits packages whose
       missing streamed legs have those marks, and carries `mark_source=REST_CUTOFF` in package evidence. Publication
       remains held by `rest_mark_publication_hold` until freshness and monitoring exist. |
Anything else stops the window service at start.

r206 (D7, Dec 3 2026): while D7's v2 legs run (REALTIME_V3_OS_DEBIT_VERTICAL=RECORD and
REALTIME_V3_OS_DEBIT_VERTICAL_V2=RECORD) the window runs this module's v2 policy (`options_rest_cutoff_mark_v2.json`,
`active_policy`): v1 plus feed.os_vertical, under which the OSDV requests of the OS_PACKAGE_LEG source are D7 v2's own
`needs` (bounded per window) instead of v1's. Everything else is v1's; otherwise this module runs v1 exactly as before.

r207 route (Dec 4 2026) - the feed under crowding. Dec 3 14:44-14:59 (a gap open: 11 of 25 names held a gap, the
window kept 13-14 OS1 signals) the route asked for 39-42 contracts (one strike for each of 3 expiries per kept
expression) inside the 25-contract cap, so route coverage over all of them could not pass 0.48-0.72; and the O1 legs
were taken by event count, so at 15:23 the two DETECTED MSTR events whose long leg was unmarked lost their request to
contracts with more (undetected) events. `REALTIME_V3_REST_CUTOFF_MARK_FEED` (Options window role; needs this module
at RECORD):
| OFF (default, unset, blank) | the feed exactly as above |
| RECORD | the same requests, admitted by tier before X5's source order (`PromotionRequest.tier`): 0 = X5's own and the
           OS legs (as before, first), 1 = every kept expression's first route contract (its nearest expiry's best
           strike) and the O1 legs of the events the O1 rule DETECTS (`detect_option_participation` on the event's own
           source, as the lane will; newest event first per contract, within FEED_DETECTION_BUDGET_SECONDS; a contract
           not judged in time stays tier 3), 2 = the other route contracts, 3 = the other O1 legs by event count. Same
           cap (25), same request caps. The line adds `feed.feed_v2` (tiers offered, the detection) and
           `unlocked.feed_v2` (rank-0 route coverage and the detected O1 legs quoted / marked / unlocked) |
| ON | refused at start: the feed has no separate decision to apply; use RECORD with either W1 RECORD or ON |
What changes under RECORD: which contracts X5 quotes (its rows, pin and ledger rows, and the RECORD consumers that read
the pin: this line, D7 v2's and O3's REST marks, the trade-side and alert-outcome evidence); no lane input, package,
alert or identity.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from enum import Enum
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence
from uuid import NAMESPACE_URL, UUID, uuid5

from .contracts import canonical_sha256

SETTING = "REALTIME_V3_REST_CUTOFF_MARK"
SETTING_EVENT = "REST_CUTOFF_MARK_SETTING"
RECORD_EVENT = "REST_CUTOFF_MARK_RECORD"
VERSION = "rest-cutoff-mark-record-v1"
MARK_SOURCE = "REST_CUTOFF"
STREAM_MARK_SOURCE = "STREAM_NBBO"
POLICY_PATH = Path(__file__).resolve().parents[1] / "options" / "policies" / "options_rest_cutoff_mark_v1.json"
# r206 D7: v1 + feed.os_vertical (the OS debit verticals' legs from D7 v2), used while D7's v2 legs run
# (`active_policy_path`); otherwise everything here runs v1 exactly as before.
POLICY_V2_PATH = Path(__file__).resolve().parents[1] / "options" / "policies" / "options_rest_cutoff_mark_v2.json"
LINE_BYTE_LIMIT = 15_000
LIST_LIMIT = 30

SOURCE_OS_LEG = "OS_PACKAGE_LEG"
SOURCE_ROUTE = "SIGNAL_ROUTE"
SOURCE_O1_LEG = "O1_PACKAGE_LEG"
FEED_SOURCES = (SOURCE_OS_LEG, SOURCE_ROUTE, SOURCE_O1_LEG)

# The vertical rule's reasons a REST mark or a chain strike can lift.
UNLOCKABLE = frozenset({"O1DV_LONG_LEG_UNMARKED", "O1DV_SHORT_LEG_UNMARKED", "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT",
                        "O1DV_LONG_LEG_NOT_WATCHED"})

# ---- the switch -------------------------------------------------------------------------------------------------------

class RestCutoffMarkMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def parse_rest_cutoff_mark_mode(raw: object) -> RestCutoffMarkMode:
    if isinstance(raw, RestCutoffMarkMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{SETTING} must be OFF, RECORD or ON, not {raw!r}")
    value = (raw or "").strip().upper() or RestCutoffMarkMode.OFF.value
    try:
        return RestCutoffMarkMode(value)
    except ValueError:
        raise ValueError(f"{SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def rest_cutoff_mark_mode(environ: Mapping[str, str] | None = None) -> RestCutoffMarkMode:
    """`REALTIME_V3_REST_CUTOFF_MARK`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    return parse_rest_cutoff_mark_mode((os.environ if environ is None else environ).get(SETTING))


# ---- r207 route: the feed v2 switch ----------------------------------------------------------------------------------

FEED_SETTING = "REALTIME_V3_REST_CUTOFF_MARK_FEED"
FEED_VERSION = "rest-cutoff-mark-feed-v2"
FEED_DETECTION_BUDGET_SECONDS = 0.25
FEED_EVENTS_PER_CONTRACT = 3      # r207 v2: at most this many events judged per contract (newest first)
TIER_FIRST, TIER_DETECTED_OR_ROUTED, TIER_ROUTE_REST, TIER_O1_REST = 0, 1, 2, 3


class FeedMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def feed_mode(environ: Mapping[str, str] | None = None) -> FeedMode:
    """`REALTIME_V3_REST_CUTOFF_MARK_FEED`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    raw = (os.environ if environ is None else environ).get(FEED_SETTING)
    value = (raw or "").strip().upper() or FeedMode.OFF.value
    try:
        return FeedMode(value)
    except ValueError:
        raise ValueError(f"{FEED_SETTING} must be OFF or RECORD, not {raw!r}") from None


def feed_mode_or_off(environ: Mapping[str, str] | None = None) -> FeedMode:
    """The window's feed mode; an invalid value (refused at start) or ON (refused at start) is OFF here."""
    try:
        mode = feed_mode(environ)
    except ValueError:
        return FeedMode.OFF
    return mode if mode is FeedMode.RECORD else FeedMode.OFF


# ---- the policy -------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class RestMarkPolicy:
    version: str
    sha256: str
    document: Mapping
    maximum_age_seconds: int
    record_ages: tuple[int, ...]
    priority: tuple[str, ...]
    o1_requests_maximum: int
    route_strikes_per_expiry: int = 1
    max_unique_contracts: int = 20
    os_vertical: Mapping | None = None  # r206 v2 feed.os_vertical; None = v1's OSDV feed


def policy_from_document(document: Mapping) -> RestMarkPolicy:
    """Validate the policy file. A broken file stops the window service at start, never a window."""
    from .options_rest_cutoff_quotes import SOURCES

    if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
        raise ValueError("REST cutoff mark policy: version is required")
    if document.get("applied") is not False:
        raise ValueError("REST cutoff mark policy: applied must be false (RECORD only)")
    if document.get("mark_source") != MARK_SOURCE:
        raise ValueError(f"REST cutoff mark policy: mark_source must be {MARK_SOURCE}")
    mark, feed = document.get("mark"), document.get("feed")
    if not isinstance(mark, Mapping) or not isinstance(feed, Mapping):
        raise ValueError("REST cutoff mark policy: mark and feed are required")
    age = mark.get("maximum_age_seconds")
    if type(age) is not int or not 1 <= age <= 15:
        raise ValueError("REST cutoff mark policy: mark.maximum_age_seconds must be a whole number in [1, 15]")
    ages = document.get("record_ages_seconds")
    if (not isinstance(ages, list) or not ages or not all(type(item) is int and 1 <= item <= 3600 for item in ages)
            or age not in ages or sorted(set(ages)) != ages):
        raise ValueError("REST cutoff mark policy: record_ages_seconds must be ascending whole seconds incl. the age")
    priority = tuple(str(value) for value in feed.get("priority") or ())
    if priority != (*SOURCES, *FEED_SOURCES):
        raise ValueError(f"REST cutoff mark policy: feed.priority must be {[*SOURCES, *FEED_SOURCES]}")
    o1_maximum = feed.get("o1_requests_maximum")
    if type(o1_maximum) is not int or not 0 <= o1_maximum <= 500:
        raise ValueError("REST cutoff mark policy: feed.o1_requests_maximum must be a whole number in [0, 500]")
    from .options_rest_cutoff_quotes import load_policy as load_x5_policy

    request_cap = load_x5_policy().max_requests_per_window
    contracts = feed.get("max_unique_contracts")
    if type(contracts) is not int or not 1 <= contracts <= request_cap:
        raise ValueError(f"REST cutoff mark policy: feed.max_unique_contracts must be a whole number in [1, "
                         f"{request_cap}] (X5's request cap per window)")
    strikes = feed.get("route_strikes_per_expiry")
    if type(strikes) is not int or not 1 <= strikes <= 10:
        raise ValueError("REST cutoff mark policy: feed.route_strikes_per_expiry must be a whole number in [1, 10]")
    os_vertical = feed.get("os_vertical")  # r206 v2 only; v1 has none (validated exactly as before)
    if os_vertical is not None:
        maximum = os_vertical.get("requests_maximum") if isinstance(os_vertical, Mapping) else None
        if type(maximum) is not int or not 0 <= maximum <= contracts:
            raise ValueError("REST cutoff mark policy: feed.os_vertical.requests_maximum must be a whole number in "
                             f"[0, {contracts}] (feed.max_unique_contracts)")
        os_vertical = {"requests_maximum": maximum}
    return RestMarkPolicy(version=str(document["version"]), sha256=canonical_sha256(dict(document)),
                          document=dict(document), maximum_age_seconds=age, record_ages=tuple(ages),
                          priority=priority, o1_requests_maximum=o1_maximum, route_strikes_per_expiry=strikes,
                          max_unique_contracts=contracts, os_vertical=os_vertical)


_POLICY_CACHE: dict = {}


def load_policy(path: Path | str = POLICY_PATH) -> RestMarkPolicy:
    key = str(Path(path).resolve())
    cached = _POLICY_CACHE.get(key)
    if cached is None:
        cached = _POLICY_CACHE[key] = policy_from_document(json.loads(Path(path).read_text(encoding="utf-8")))
    return cached


def active_policy_path(environ: Mapping[str, str] | None = None) -> Path:
    """r206 D7: the v2 policy while D7's v2 legs run (REALTIME_V3_OS_DEBIT_VERTICAL=RECORD and
    REALTIME_V3_OS_DEBIT_VERTICAL_V2=RECORD: D7 v2 names the OS legs), else v1. An invalid D7 value gives v1 here (the
    D7 start check refuses it)."""
    from .advanced_options_os_debit_vertical import os_debit_vertical_v2_enabled

    return POLICY_V2_PATH if os_debit_vertical_v2_enabled(environ) else POLICY_PATH


def active_policy(environ: Mapping[str, str] | None = None) -> RestMarkPolicy:
    return load_policy(active_policy_path(environ))


def prepare_rest_cutoff_mark(environ: Mapping[str, str] | None = None) -> RestCutoffMarkMode:
    """The window service's start check. RECORD is evidence-only; ON applies pinned marks with publication holds."""
    environment = os.environ if environ is None else environ
    mode = rest_cutoff_mark_mode(environment)
    # r207 route: the feed v2 switch (unset: OFF, nothing to check); ON is refused, RECORD needs this module at RECORD.
    feed = feed_mode(environment)
    if feed is FeedMode.ON:
        raise ValueError(f"{FEED_SETTING}=ON is refused: the W1 feed ordering is evidence only; use RECORD")
    if feed is FeedMode.RECORD and mode is RestCutoffMarkMode.OFF:
        raise ValueError(f"{FEED_SETTING}=RECORD needs {SETTING}=RECORD or ON (it orders that feed)")
    if mode is RestCutoffMarkMode.OFF:
        return mode
    load_policy(active_policy_path(environment))
    from .options_rest_cutoff_quotes import SETTING as X5_SETTING, RestCutoffQuotesMode, rest_cutoff_quotes_mode

    if rest_cutoff_quotes_mode(environment) is not RestCutoffQuotesMode.RECORD:
        raise ValueError(f"{SETTING}={mode.value} needs {X5_SETTING}=RECORD (the window's pinned REST quotes)")
    return mode


def _emit(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str, separators=(',', ':'))}", file=sys.stderr,
          flush=True)


def log_rest_cutoff_mark_setting(mode: RestCutoffMarkMode, emit: Callable = _emit) -> None:
    if mode is RestCutoffMarkMode.OFF:
        return
    try:
        policy = active_policy()
        feed = feed_mode_or_off()
        emit(SETTING_EVENT, {"mode": mode.value, "setting": SETTING, "version": VERSION,
                             "applied": mode is RestCutoffMarkMode.ON,
                             "policy": policy.document, "policy_sha256": policy.sha256, "mark_source": MARK_SOURCE,
                             # r207 route: only when the feed v2 switch is RECORD (OFF: the line as before)
                             **({} if feed is FeedMode.OFF else {"feed": {
                                 "mode": feed.value, "setting": FEED_SETTING, "version": FEED_VERSION,
                                 "detection_budget_s": FEED_DETECTION_BUDGET_SECONDS}})})
    except Exception:  # noqa: BLE001 - a setting line never stops the service (the start check already ran)
        pass


# ---- the mark (pure) --------------------------------------------------------------------------------------------------

def _ticker(value: object) -> str:
    return str(value or "").strip().upper()


def _decimal(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


@dataclass(frozen=True)
class RestMark:
    """A cutoff mark from the window's pinned REST quote (mark class REST_CUTOFF). Duck-types the window's leg mark
    (`bid`, `ask`, `mark`, `market_time`, `evidence_id`) for the vertical rule; never a streamed mark."""

    contract_ticker: str
    bid: Decimal
    ask: Decimal
    mark: Decimal
    market_time: datetime
    observed_time: datetime | None
    age_seconds: float
    spread_fraction: float | None      # (ask - bid) / mid
    bid_size: int
    ask_size: int
    quote_id: str | None
    selection_sha256: str | None
    policy_sha256: str
    evidence_id: UUID
    instrument_id: int | None = None
    mark_source: str = MARK_SOURCE

    def with_instrument(self, instrument_id: int) -> "RestMark":
        from dataclasses import replace

        return replace(self, instrument_id=int(instrument_id))

    def brief(self) -> dict:
        return {"contract": self.contract_ticker, "mark_source": self.mark_source, "bid": str(self.bid),
                "ask": str(self.ask), "mark": str(self.mark), "age_s": round(self.age_seconds, 3),
                "spread_of_mid": None if self.spread_fraction is None else round(self.spread_fraction, 4)}

    @property
    def payload_sha256(self) -> str:
        return canonical_sha256({
            "mark_source": self.mark_source,
            "evidence_id": self.evidence_id,
            "instrument_id": self.instrument_id,
            "contract_ticker": self.contract_ticker,
            "selection_sha256": self.selection_sha256,
            "policy_sha256": self.policy_sha256,
            "quote_id": self.quote_id,
            "market_time": self.market_time,
            "observed_time": self.observed_time,
            "bid": self.bid,
            "ask": self.ask,
            "mark": self.mark,
            "bid_size": self.bid_size,
            "ask_size": self.ask_size,
        })


def spread_fraction(bid, ask) -> float | None:
    bid, ask = _decimal(bid), _decimal(ask)
    if bid is None or ask is None or bid + ask <= 0:
        return None
    return float((ask - bid) / ((ask + bid) / 2))


def rest_mark(row: Mapping, *, cutoff: datetime, policy: RestMarkPolicy, selection_sha256: str | None = None,
              freeze_at: datetime | None = None) -> tuple[RestMark | None, tuple[str, ...]]:
    """The REST cutoff mark of one stored X5 quote row, or the reasons it is none. Never raises on data."""
    from .options_rest_cutoff_quotes import cutoff_mark_reasons, from_ns, quote_age_seconds

    try:
        normalized = dict(row)
        for name in ("bid", "ask"):
            normalized[name] = _decimal(row.get(name))
        reasons = list(cutoff_mark_reasons(normalized, cutoff=cutoff,
                                           maximum_age_seconds=float(policy.maximum_age_seconds)))
        received = row.get("received_at")
        if freeze_at is not None and received is not None and received > freeze_at:
            reasons.append("REST_QUOTE_RECEIVED_AFTER_FREEZE")
        if reasons:
            return None, tuple(reasons)
        age = quote_age_seconds(normalized, cutoff)
        bid, ask = normalized["bid"], normalized["ask"]
        identity = {"mark_source": MARK_SOURCE, "policy_sha256": policy.sha256, "selection_sha256": selection_sha256,
                    "quote_id": None if row.get("quote_id") is None else str(row["quote_id"]),
                    "contract_ticker": _ticker(row.get("contract_ticker")), "cutoff": cutoff}
        return RestMark(
            contract_ticker=_ticker(row.get("contract_ticker")), bid=bid, ask=ask, mark=(bid + ask) / Decimal(2),
            market_time=from_ns(int(row["sip_timestamp_ns"])), observed_time=received, age_seconds=float(age),
            spread_fraction=spread_fraction(bid, ask), bid_size=int(row["bid_size"]), ask_size=int(row["ask_size"]),
            quote_id=identity["quote_id"], selection_sha256=selection_sha256, policy_sha256=policy.sha256,
            evidence_id=uuid5(NAMESPACE_URL, f"stockscreener:rest-cutoff-mark:{canonical_sha256(identity)}"),
        ), ()
    except (ValueError, TypeError, KeyError, ArithmeticError) as error:
        return None, (f"REST_MARK_INVALID:{type(error).__name__}",)


@dataclass
class RestMarks:
    """The window's REST marks from its pin: ticker -> mark, ticker -> reasons, and the quote rows read."""

    status: str
    marks: dict = field(default_factory=dict)
    reasons: dict = field(default_factory=dict)
    rows: dict = field(default_factory=dict)
    selection_sha256: str | None = None


@dataclass(frozen=True)
class NativeRestMarks:
    """W1 ON marks bound to the selected instruments and named by the native input identity."""

    status: str
    selection_sha256: str | None
    policy_sha256: str
    marks: Mapping[int, RestMark]
    marks_by_ticker: Mapping[str, RestMark]
    reasons: Mapping[str, tuple[str, ...]]

    @property
    def identity(self) -> dict[str, object]:
        return {
            "status": self.status,
            "mark_source": MARK_SOURCE,
            "selection_sha256": self.selection_sha256,
            "policy_sha256": self.policy_sha256,
            "marks": tuple(
                (
                    mark.instrument_id,
                    ticker,
                    mark.evidence_id,
                    mark.payload_sha256,
                    mark.quote_id,
                )
                for ticker, mark in sorted(self.marks_by_ticker.items())
            ),
            "reasons": tuple(sorted((ticker, tuple(reasons)) for ticker, reasons in self.reasons.items())),
        }

    @property
    def marked_instrument_ids(self) -> frozenset[int]:
        return frozenset(self.marks)


def native_rest_marks(plan, pinned, *, policy: RestMarkPolicy | None = None) -> NativeRestMarks:
    """Pure W1 ON binding: only originally unmarked selected contracts can receive the pinned REST mark."""
    policy = policy or active_policy()
    rest = rest_marks_from_pin(pinned, cutoff=plan.cutoff, policy=policy)
    unmarked = frozenset(int(value) for value in plan.unmarked_instrument_ids)
    by_ticker = {
        _ticker(row.contract_ticker): row
        for row in plan.enrollment.activity_selection.contracts
        if int(row.instrument_id) in unmarked
    }
    marks: dict[int, RestMark] = {}
    marks_by_ticker: dict[str, RestMark] = {}
    for ticker, mark in rest.marks.items():
        contract = by_ticker.get(_ticker(ticker))
        if mark.observed_time is None:
            continue
        applied = mark if contract is None else mark.with_instrument(int(contract.instrument_id))
        marks_by_ticker[_ticker(ticker)] = applied
        if contract is not None:
            marks[int(contract.instrument_id)] = applied
    return NativeRestMarks(
        status=rest.status,
        selection_sha256=rest.selection_sha256,
        policy_sha256=policy.sha256,
        marks=marks,
        marks_by_ticker=marks_by_ticker,
        reasons={ticker: tuple(reasons) for ticker, reasons in rest.reasons.items()},
    )


def read_native_rest_marks_cursor(
    cursor,
    plan,
    *,
    environ: Mapping[str, str] | None = None,
) -> NativeRestMarks | None:
    """W1 ON's guarded pin read. OFF/RECORD return before any read and preserve r208 assembly identity."""
    if rest_cutoff_mark_mode(environ) is not RestCutoffMarkMode.ON:
        return None
    from .options_rest_cutoff_quotes import read_pinned_cutoff_quotes_cursor

    pinned = read_pinned_cutoff_quotes_cursor(
        cursor,
        session_date=plan.control_plane.session_date,
        cohort_id=plan.control_plane.cohort_id,
        cutoff=plan.cutoff,
    )
    return native_rest_marks(plan, pinned, policy=active_policy(environ))


def rest_marks_from_rows(rows: Mapping[str, Mapping], *, cutoff: datetime, policy: RestMarkPolicy,
                         selection_sha256: str | None = None, freeze_at: datetime | None = None,
                         status: str = "OK") -> RestMarks:
    out = RestMarks(status=status, rows={_ticker(key): value for key, value in rows.items()},
                    selection_sha256=selection_sha256)
    for ticker, row in out.rows.items():
        mark, reasons = rest_mark(row, cutoff=cutoff, policy=policy, selection_sha256=selection_sha256,
                                  freeze_at=freeze_at)
        if mark is None:
            out.reasons[ticker] = reasons
        else:
            out.marks[ticker] = mark
    return out


def rest_marks_from_pin(pinned, *, cutoff: datetime, policy: RestMarkPolicy) -> RestMarks:
    """The marks of an X5 `PinnedCutoffQuotes` read. Anything but a consistent pin gives no mark."""
    if not getattr(pinned, "usable", False):
        return RestMarks(status=str(getattr(pinned, "status", "NOT_PINNED")))
    return rest_marks_from_rows(pinned.quotes, cutoff=cutoff, policy=policy, selection_sha256=pinned.selection_sha256,
                                freeze_at=pinned.freeze_at)


def mark_summary(rest: RestMarks, *, cutoff: datetime, policy: RestMarkPolicy) -> dict:
    """The line's mark block: quotes read, marked, reasons, age distribution of every valid quote (any age) and of the
    marks, spread at the cutoff, and the count of quotes stamped after the cutoff (must be 0 as marks)."""
    from .options_rest_cutoff_quotes import cutoff_mark_reasons, quote_age_seconds

    ages, mark_ages, spreads, reasons = [], [], [], Counter()
    after_cutoff = 0
    for ticker, row in rest.rows.items():
        normalized = {**row, "bid": _decimal(row.get("bid")), "ask": _decimal(row.get("ask"))}
        age = quote_age_seconds(normalized, cutoff) if row.get("sip_timestamp_ns") is not None else None
        if age is not None and age < 0:
            after_cutoff += 1
        if not cutoff_mark_reasons(normalized, cutoff=cutoff, maximum_age_seconds=float("inf")) and age is not None:
            ages.append(age)
        for reason in rest.reasons.get(ticker, ()):
            reasons[reason] += 1
    for mark in rest.marks.values():
        mark_ages.append(mark.age_seconds)
        if mark.spread_fraction is not None:
            spreads.append(mark.spread_fraction)
    ages.sort()
    mark_ages.sort()
    spreads.sort()

    def quantiles(values):
        if not values:
            return {}
        return {"min": round(values[0], 4), "p50": round(values[len(values) // 2], 4),
                "p90": round(values[min(len(values) - 1, int(len(values) * 0.9))], 4), "max": round(values[-1], 4)}

    return {
        "quotes": len(rest.rows), "valid_quotes": len(ages), "marked": len(rest.marks),
        "maximum_age_seconds": policy.maximum_age_seconds,
        "valid_within": {f"{limit}s": sum(1 for age in ages if age <= limit) for limit in policy.record_ages},
        "valid_age_s": quantiles(ages), "mark_age_s": quantiles(mark_ages), "mark_spread_of_mid": quantiles(spreads),
        "mark_spread_buckets": {"<=5%": sum(1 for value in spreads if value <= 0.05),
                                "<=10%": sum(1 for value in spreads if value <= 0.10),
                                "<=15%": sum(1 for value in spreads if value <= 0.15), "all": len(spreads)},
        "quotes_after_cutoff": after_cutoff,
        "marks_after_cutoff": sum(1 for mark in rest.marks.values() if mark.market_time > cutoff),
        "reasons": dict(sorted(reasons.items())),
    }


# ---- legs: watched and chain contracts, streamed and REST marks (pure) ----------------------------------------------

def chain_instrument_id(contract_ticker: str) -> int:
    """A stable stand-in id for a chain contract the window does not watch (negative: never a real instrument)."""
    return -int(hashlib.sha256(_ticker(contract_ticker).encode("utf-8")).hexdigest()[:12], 16) - 1


@dataclass(frozen=True)
class ChainContract:
    """A DQ2 chain row as a vertical leg candidate (the fields the vertical rule reads of a watched contract)."""

    contract_ticker: str
    underlying: str
    call_put: str
    strike: Decimal
    expiration: date
    multiplier: int
    instrument_id: int
    contract_id: int | None = None
    catalog_version_id: int | None = None


@dataclass(frozen=True)
class ChainLiquidity:
    open_interest: int | None
    day_volume: int | None


def chain_contracts(rows: Iterable, *, watched: Mapping[str, object]) -> tuple[list[ChainContract], dict]:
    """Chain rows not watched, as leg candidates, and their liquidity by stand-in id (the chain's OI and volume)."""
    contracts, liquidity = [], {}
    seen = set()
    for row in rows:
        ticker = _ticker(getattr(row, "contract_ticker", None))
        strike = _decimal(getattr(row, "strike", None))
        if not ticker or ticker in watched or ticker in seen or strike is None or strike <= 0:
            continue
        seen.add(ticker)
        contract = ChainContract(ticker, _ticker(row.underlying), str(row.call_put), strike, row.expiration, 100,
                                 chain_instrument_id(ticker))
        contracts.append(contract)
        liquidity[contract.instrument_id] = ChainLiquidity(row.open_interest, row.day_volume)
    return contracts, liquidity


@dataclass(frozen=True)
class LegView:
    """Everything the vertical rule reads, with REST marks merged in for contracts without a fresh streamed mark."""

    contracts: tuple
    by_ticker: Mapping[str, object]
    marks: Mapping[int, object]
    quotes: Mapping[int, object]
    unmarked: frozenset
    spots: Mapping[str, Decimal]
    rest_ids: frozenset


def leg_view(inputs, *, unmarked_ids: Iterable[int], rest: Mapping[str, RestMark] | None = None,
             chain_rows: Iterable = ()) -> LegView:
    """The window's watched contracts and streamed marks (`O1VerticalInputs`), plus chain contracts and REST marks. A
    REST mark is added only where the stream has no usable mark (the stream's mark wins)."""
    rest = rest or {}
    unmarked = frozenset(int(value) for value in unmarked_ids)
    contracts = list(getattr(inputs, "contracts", ()) or ())
    by_ticker = {_ticker(row.contract_ticker): row for row in contracts}
    marks = dict(getattr(inputs, "marks", {}) or {})
    quotes = dict(getattr(inputs, "quotes", {}) or {})
    extra, liquidity = chain_contracts(chain_rows, watched=by_ticker)
    for contract in extra:
        by_ticker[contract.contract_ticker] = contract
    contracts.extend(extra)
    quotes.update(liquidity)
    rest_ids = set()
    for ticker, mark in rest.items():
        contract = by_ticker.get(_ticker(ticker))
        if contract is None:
            continue
        instrument_id = int(contract.instrument_id)
        streamed = marks.get(instrument_id)
        if streamed is not None and instrument_id not in unmarked and not isinstance(streamed, RestMark):
            continue
        marks[instrument_id] = mark.with_instrument(instrument_id)
        rest_ids.add(instrument_id)
    return LegView(tuple(contracts), by_ticker, marks, quotes, frozenset(unmarked - rest_ids),
                   dict(getattr(inputs, "spots", {}) or {}), frozenset(rest_ids))


def is_marked(view: LegView, ticker: str, cutoff: datetime) -> bool:
    from .advanced_options_o1_debit_vertical import usable_mark

    contract = view.by_ticker.get(_ticker(ticker))
    return contract is not None and usable_mark(contract, view.marks, view.unmarked, cutoff) is not None


def short_candidate(view: LegView, long, *, spot: Decimal | None, policy) -> object | None:
    """The first short leg the vertical rule would try: same underlying, expiry, type and multiplier, further out of
    the money, nearest strike whose width is inside the policy."""
    if long is None or spot is None or not spot.is_finite() or spot <= 0:
        return None
    call = long.call_put == "C"
    further = sorted((row for row in view.contracts
                      if row.underlying == long.underlying and row.expiration == long.expiration
                      and row.call_put == long.call_put and row.multiplier == long.multiplier
                      and row.contract_ticker != long.contract_ticker
                      and (row.strike > long.strike if call else row.strike < long.strike)),
                     key=lambda row: (abs(row.strike - long.strike), row.contract_ticker))
    for row in further:
        fraction = abs(row.strike - long.strike) / spot
        if fraction < policy.minimum_width_fraction:
            continue
        if fraction > policy.maximum_width_fraction:
            return None
        return row
    return None


def vertical_with_rest(long_ticker: str, view: LegView, *, session_date: date, cutoff: datetime, policy):
    """The debit vertical of `long_ticker` on the merged legs (`select_debit_vertical`, unchanged), or its reason."""
    from .advanced_options_o1_debit_vertical import select_debit_vertical

    long = view.by_ticker.get(_ticker(long_ticker))
    try:
        return select_debit_vertical(long, view.contracts, view.marks, view.quotes, unmarked=view.unmarked,
                                     spot=None if long is None else view.spots.get(long.underlying),
                                     session_date=session_date, cutoff=cutoff, policy=policy)
    except (ValueError, TypeError, ArithmeticError, KeyError, AttributeError) as error:
        return f"O1DV_BUILD_FAILED:{type(error).__name__}"


def leg_source(mark) -> str:
    return getattr(mark, "mark_source", None) or STREAM_MARK_SOURCE


def _age(mark, cutoff: datetime) -> float:
    age = getattr(mark, "age_seconds", None)
    return round(float(age if age is not None else (cutoff - mark.market_time).total_seconds()), 3)


def vertical_brief(vertical, cutoff: datetime) -> dict:
    return {"long": vertical.long.contract_ticker, "short": vertical.short.contract_ticker,
            "long_source": leg_source(vertical.long_mark), "short_source": leg_source(vertical.short_mark),
            "long_age_s": _age(vertical.long_mark, cutoff), "short_age_s": _age(vertical.short_mark, cutoff),
            "net_debit": str(vertical.net_debit), "reward_risk": str(round(vertical.return_on_risk, 3)),
            "width": str(vertical.width), "capital_at_risk": str(vertical.capital_at_risk)}


def arm_reasons(mark: RestMark) -> tuple[str, ...]:
    """The OS stock-only arm's quote limits on a REST-marked contract (spread at most 10 % of mid, mid >= 0.25)."""
    from .advanced_options_os_stock_arm import STOCK_ARM_SEEDS

    reasons = []
    if mark.mark < Decimal(str(STOCK_ARM_SEEDS["minimum_mid"])):
        reasons.append("ARM_MID_LOW")
    if mark.spread_fraction is None or mark.spread_fraction * 100 > float(STOCK_ARM_SEEDS["maximum_spread_pct_of_mid"]):
        reasons.append("ARM_SPREAD_WIDE")
    return tuple(reasons)


# ---- the W3 route on the window's chain rows (pure) ------------------------------------------------------------------

@dataclass(frozen=True)
class _RouteObservation:
    """A DQ2 chain row in the shape the RB9 route's contract choice reads."""

    contract_ticker: str
    underlying: str
    contract_type: str
    expiration_date: date
    delta: float | None
    bid: Decimal | None
    ask: Decimal | None
    quote_at: datetime | None
    observed_at: datetime | None
    open_interest: int | None


def route_observations(rows: Iterable, cutoff: datetime) -> list[_RouteObservation]:
    out = []
    for row in rows:
        if row.observed_at is not None and row.observed_at > cutoff:
            continue  # a later capture: never used at this cutoff
        out.append(_RouteObservation(
            _ticker(row.contract_ticker), _ticker(row.underlying), "call" if row.call_put == "C" else "put",
            row.expiration, row.delta, _decimal(row.bid), _decimal(row.ask), row.quote_at,
            row.observed_at or row.quote_at or cutoff, row.open_interest))
    return out


def route_feed(picks: Sequence, strikes_per_expiry: int) -> list[tuple[int, object]]:
    """(rank, pick): the best `strikes_per_expiry` strikes of each chosen expiry, in the route's order; rank 0 is the
    expression's first contract (its weight in X5's order is highest)."""
    out, seen = [], Counter()
    for pick in picks:
        if seen[pick.expiration_date] >= strikes_per_expiry:
            continue
        seen[pick.expiration_date] += 1
        out.append((len(out), pick))
    return out


def route_picks(kept_signals: Iterable[tuple[str, int]], rows_by_underlying: Mapping[str, Sequence], *,
                session_date: date, cutoff: datetime, route_policy=None, dte_of=None) -> dict[tuple[str, int], list]:
    """The RB9 route's expression contracts (options_signal_route.choose_expression, its pinned policy) for each kept
    (underlyer, direction), on the window's chain rows. {(underlyer, direction): [ContractPick, ...]}"""
    from .options_signal_route import TradingDte, choose_expression, side_of, signal_route_policy

    route_policy = route_policy or signal_route_policy()
    dte_of = dte_of or TradingDte()
    out = {}
    for underlyer, direction in sorted(set((_ticker(name), int(value)) for name, value in kept_signals)):
        observations = route_observations(rows_by_underlying.get(underlyer, ()), cutoff)
        expression = choose_expression(observations, underlyer=underlyer, side=side_of(direction),
                                       session_date=session_date, policy=route_policy, dte_of=dte_of)
        out[(underlyer, direction)] = list(expression.chosen)
    return out


# ---- the window: what the first assembly left, the feed, the record ---------------------------------------------------

def _lane(bundle, name: str):
    return getattr(bundle, name, None) if bundle is not None else None


def o1_outcomes(bundle) -> list[tuple[str, str, str]]:
    """(event id, long contract, reason) of the O1 lane's rejected debit verticals the REST mark could lift."""
    out = []
    lane = _lane(bundle, "o1")
    for invocation in getattr(lane, "invocations", ()) or ():
        outcome = getattr(invocation, "debit_vertical", None)
        reason = getattr(outcome, "reason", None)
        if reason in UNLOCKABLE:
            out.append((str(invocation.event_id), _ticker(outcome.contract_ticker), reason))
    return out


def _o1_detection(source, calendar) -> str:
    """The O1 lane's own judgement of one event (`run_o1_adapter`: the participation rule with the event's market time
    as the cutoff and its receipt as the decision time) and the permanent liquidity floor (r189; below it a detection
    is NOT_DETECTED, a missing input UNAVAILABLE): DETECTED / NOT_DETECTED / UNAVAILABLE. The lane's 0DTE gate
    (permanent ON since r189, AL6) is applied first (r207 cert finding, Dec 4: on Dec 2 every tier-1 pick was a 0DTE SPY
    contract the lane drops with O1ZD_EXPIRES_TODAY): a contract under the minimum DTE is NOT_DETECTED. The print-quality
    gate is not applied: this only orders the feed."""
    from options.dual_origin import activity_liquidity_floor_reasons, detect_option_participation

    from .advanced_options_o1_gates import days_to_expiration, minimum_dte_reasons, o1_min_dte_policy
    from .advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy

    try:
        under_minimum_dte = bool(minimum_dte_reasons(days_to_expiration(source), o1_min_dte_policy()))
    except Exception:  # noqa: BLE001 - no expiry / session: the lane's own rule below decides
        under_minimum_dte = False
    if under_minimum_dte:
        return "NOT_DETECTED"
    finding = detect_option_participation(source, market_cutoff=source.market_time, decision_at=source.received_at,
                                          calendar=calendar)
    if finding.disposition != "DETECTED":
        return finding.disposition
    reasons = activity_liquidity_floor_reasons(source.open_interest, source.day_volume, o1_liquidity_floor_policy())
    if not reasons:
        return "DETECTED"
    return "UNAVAILABLE" if any(reason.endswith("_UNAVAILABLE") for reason in reasons) else "NOT_DETECTED"


def o1_detected_longs(bundle, *, budget_seconds: float = FEED_DETECTION_BUDGET_SECONDS,
                      clock: Callable[[], float] = time.perf_counter, detect: Callable | None = None,
                      ) -> tuple[dict[str, bool], dict]:
    """r207 route: {long contract: whether one of its unlockable O1 events is a detection} for the feed's order, and a
    summary. Per contract the newest event first (day volume only grows and the prior open interest is fixed, so the
    newest event has the contract's highest volume / OI ratio: below the baseline or the floor there means below it
    at every earlier event); an event the rule cannot judge (UNAVAILABLE) sends it to the next one, at most
    FEED_EVENTS_PER_CONTRACT events a contract. Contracts with the most events first, within `budget_seconds`, checked
    before the calendar is built and before every event (r207 v2): at the budget the judging stops, the contract in
    progress and every later one are `not_judged` (never a detection). The overrun is at most one event's judgement
    (~0.2-0.5 ms). Never raises."""
    started = clock()
    sources: dict[str, list] = {}
    lane = _lane(bundle, "o1")
    for invocation in getattr(lane, "invocations", ()) or ():
        outcome = getattr(invocation, "debit_vertical", None)
        if getattr(outcome, "reason", None) in UNLOCKABLE:
            sources.setdefault(_ticker(outcome.contract_ticker), []).append(getattr(invocation, "source", None))
    state: Counter = Counter()
    found: dict[str, bool] = {}
    order = sorted(sources, key=lambda name: (-len(sources[name]), name))

    def summary(status: str) -> dict:
        return {"status": status, "contracts": len(sources), "judged": len(found),
                "detected": sum(1 for value in found.values() if value), **dict(sorted(state.items())),
                "seconds": round(clock() - started, 4)}

    if clock() - started > budget_seconds:   # before the calendar is built
        state["not_judged"] = len(order)
        return found, summary("BUDGET")
    try:
        if detect is None:
            from options.calendar import OptionExchangeCalendar

            calendar = OptionExchangeCalendar()

            def detect(source):
                return _o1_detection(source, calendar)
    except Exception as error:  # noqa: BLE001 - no detection: the feed keeps the event-count order
        return {}, {"status": f"FAILED:{type(error).__name__}", "contracts": len(sources)}
    def newest_first(source):
        moment = getattr(source, "market_time", None)
        return (moment is not None, moment or 0)

    stopped = False
    for ticker in order:
        if stopped:
            state["not_judged"] += 1
            continue
        try:
            events = sorted((source for source in sources[ticker] if source is not None), key=newest_first,
                            reverse=True)
        except Exception:  # noqa: BLE001 - unorderable times: this contract is not judged
            state["errors"] += 1
            continue
        detected, judged = False, True
        for index, source in enumerate(events):
            if index >= FEED_EVENTS_PER_CONTRACT:
                state["events_capped"] += 1
                break
            if clock() - started > budget_seconds:
                stopped, judged = True, False
                break
            try:
                state["evaluated"] += 1
                verdict = detect(source)
            except Exception:  # noqa: BLE001 - this event cannot be judged here; the next one can
                state["errors"] += 1
                continue
            if verdict == "DETECTED":
                detected = True
                break
            if verdict == "NOT_DETECTED":
                break   # below the baseline or the floor at the contract's newest judgeable event: every earlier too
        if not judged:
            state["not_judged"] += 1
            continue
        found[ticker] = detected
    return found, summary("BUDGET" if stopped else "OK")


def os_vertical_outcomes(bundle) -> list:
    """The OS lanes' debit-vertical outcomes (`OSDebitVerticalOutcome`), detector-tagged."""
    out = []
    for name in ("os1", "os2"):
        lane = _lane(bundle, name)
        record = getattr(lane, "os_vertical", None)
        for outcome in getattr(record, "outcomes", ()) or ():
            out.append((name.upper(), outcome))
    return out


def chain_price_entries(cohort_id, cutoff: datetime) -> dict:
    """The OS chain-price entries of this window's first assembly ({(detector, signal id): entry}), {} otherwise."""
    try:
        from . import advanced_options_os_chain_price as chain

        if chain._WINDOW.get("key") != (str(cohort_id), cutoff.isoformat()):
            return {}
        return dict(chain._WINDOW.get("entries") or {})
    except Exception:  # noqa: BLE001
        return {}


def catalog_rows(cohort_id, cutoff: datetime) -> dict:
    """The DQ2 chain rows this window read ({underlying: [CatalogRow]}), {} when none were read."""
    try:
        from . import advanced_options_os_expression_record as catalog

        if catalog._WINDOW.get("key") != (str(cohort_id), cutoff.isoformat()):
            return {}
        return {name: list(rows) for name, rows in (catalog._WINDOW.get("rows") or {}).items()}
    except Exception:  # noqa: BLE001
        return {}


def marked_tickers(plan) -> frozenset:
    """The window's contracts with a fresh streamed cutoff mark: its selected contracts the marks did not leave out."""
    unmarked = frozenset(int(value) for value in plan.unmarked_instrument_ids)
    return frozenset(_ticker(row.contract_ticker) for row in plan.enrollment.activity_selection.contracts
                     if int(row.instrument_id) not in unmarked)


class WindowMarkContext:
    """One window's REST-mark work: built in the X5 step (before its fetch) from the first native assembly; gives X5
    its extra requests and, after the pin, writes the record line. Never raises out of its public methods."""

    def __init__(self, plan, preflight, *, policy: RestMarkPolicy, mode: RestCutoffMarkMode, inputs=None,
                 inputs_reason: str | None = None, entries: Mapping | None = None, rows: Mapping | None = None,
                 vertical_policy=None, route_policy=None, dte_of=None, feed: "FeedMode" = None,
                 detect: Callable | None = None) -> None:
        self.plan, self.policy, self.mode = plan, policy, mode
        # r207 route: REALTIME_V3_REST_CUTOFF_MARK_FEED (OFF: the feed and the record exactly as before).
        self.feed = FeedMode.OFF if feed is None else FeedMode(feed)
        self.detect = detect
        self.o1_detected: dict = {}        # feed v2: {long contract: the legs its detected events need}
        self.feed_v2: dict = {}
        self.bundle = getattr(preflight, "bundle", None)
        self.cutoff = plan.cutoff
        self.session_date = plan.control_plane.session_date
        self.inputs, self.inputs_reason = inputs, inputs_reason
        cohort = plan.control_plane.cohort_id
        self.entries = chain_price_entries(cohort, plan.cutoff) if entries is None else dict(entries)
        self.rows = catalog_rows(cohort, plan.cutoff) if rows is None else dict(rows)
        self.vertical_policy, self.route_policy, self.dte_of = vertical_policy, route_policy, dte_of
        self.marked = marked_tickers(plan)
        self.unmarked_ids = tuple(int(value) for value in plan.unmarked_instrument_ids)
        self.feed_state: dict = {}
        self.route: dict = {}
        self._view0: LegView | None = None

    # -- the legs without REST marks (the first assembly's view)
    def _vertical_policy(self):
        if self.vertical_policy is None:
            from .advanced_options_o1_debit_vertical import o1_debit_vertical_policy

            self.vertical_policy = o1_debit_vertical_policy()
        return self.vertical_policy

    def _chain_rows(self, underlyings: Iterable[str]) -> list:
        out = []
        for name in sorted(set(_ticker(value) for value in underlyings)):
            out.extend(self.rows.get(name, ()))
        return out

    def view(self, rest: Mapping[str, RestMark] | None = None) -> LegView:
        if rest is None and self._view0 is not None:
            return self._view0
        view = leg_view(self.inputs, unmarked_ids=self.unmarked_ids, rest=rest, chain_rows=self._chain_rows(self.rows))
        if rest is None:
            self._view0 = view
        return view

    def _needs(self, view: LegView, long_ticker: str) -> list[str]:
        """The legs a vertical on `long_ticker` needs a mark for: the long and its first short candidate, unmarked."""
        long = view.by_ticker.get(_ticker(long_ticker))
        legs = [] if is_marked(view, long_ticker, self.cutoff) else [_ticker(long_ticker)]
        short = short_candidate(view, long, spot=None if long is None else view.spots.get(long.underlying),
                                policy=self._vertical_policy())
        if short is not None and not is_marked(view, short.contract_ticker, self.cutoff):
            legs.append(_ticker(short.contract_ticker))
        return legs

    def _feed_os_vertical(self, requests: list, counts: Counter) -> None:
        """r206 v2: one OS_PACKAGE_LEG request per OS invocation whose D7 v2 vertical still needs REST marks (its
        `needs`, legs with a fresh streamed mark dropped), deduplicated by legs, at most
        feed.os_vertical.requests_maximum a window (the rest counted, not offered)."""
        from .options_rest_cutoff_quotes import PromotionRequest

        limit = int(self.policy.os_vertical["requests_maximum"])
        seen: set = set()
        for detector, outcome in os_vertical_outcomes(self.bundle):
            needs = tuple(getattr(getattr(outcome, "v2", None), "needs", ()) or ())
            legs = tuple(leg for leg in (_ticker(value) for value in needs) if leg and leg not in self.marked)
            if not legs or legs in seen:
                continue
            seen.add(legs)
            if counts["osdv_requests"] >= limit:
                counts["osdv_requests_not_offered"] += 1
                continue
            requests.append(PromotionRequest(SOURCE_OS_LEG, f"OSDV:{detector}:{outcome.signal_id}", legs, 1))
            counts["osdv_requests"] += 1
            counts["osdv_legs"] += len(legs)

    def kept_signals(self) -> list[tuple[str, int]]:
        return sorted({(_ticker(entry.get("underlyer")), int(entry.get("direction")))
                       for entry in self.entries.values() if entry.get("underlyer") and entry.get("direction")})

    def feed_requests(self) -> tuple[tuple, dict]:
        """X5's extra requests (OS_PACKAGE_LEG, SIGNAL_ROUTE, O1_PACKAGE_LEG) and a summary for the lines."""
        from .options_rest_cutoff_quotes import PromotionRequest

        started = time.perf_counter()
        requests: list = []
        state: dict = {"status": "OK", "inputs": "OK" if self.inputs is not None else (self.inputs_reason or "NONE"),
                       "chain_rows": sum(len(rows) for rows in self.rows.values()),
                       "chain_price_signals": len(self.entries)}
        try:
            view = self.view()
            counts = Counter()
            # OS: the stock-only chain picks (the arm needs a mark: a watched pick with a stale quote included) and the
            # OS debit verticals the lanes could not build.
            for (detector, signal_id), entry in sorted(self.entries.items()):
                if entry.get("case") != "NO_STREAMED_EXPRESSION":
                    continue
                legs = [_ticker(item["contract"]) for item in (entry.get("long"), entry.get("short"))
                        if isinstance(item, Mapping) and item.get("contract")]
                legs = [leg for leg in legs if leg not in self.marked]
                if legs:
                    requests.append(PromotionRequest(SOURCE_OS_LEG, f"ARM:{detector}:{signal_id}", tuple(legs), 2))
                    counts["os_arm_requests"] += 1
            if self.policy.os_vertical is not None:
                # r206 v2 (REALTIME_V3_OS_DEBIT_VERTICAL not OFF): D7 v2's needs, bounded per window.
                self._feed_os_vertical(requests, counts)
            else:
                for detector, outcome in os_vertical_outcomes(self.bundle):
                    if outcome.reason not in UNLOCKABLE or not outcome.contract_ticker:
                        continue
                    legs = self._needs(view, outcome.contract_ticker)
                    if legs:
                        requests.append(PromotionRequest(SOURCE_OS_LEG, f"OSDV:{detector}:{outcome.signal_id}",
                                                         tuple(legs), 1))
                        counts["osdv_requests"] += 1
            # W3: the RB9 route's expression contracts of the kept OS1 signals.
            v2 = self.feed is FeedMode.RECORD   # r207 route: tiers (OFF: every request tier 0, the order as before)
            picks = route_picks(self.kept_signals(), self.rows, session_date=self.session_date, cutoff=self.cutoff,
                                route_policy=self.route_policy, dte_of=self.dte_of)
            route_contracts, rank0 = [], []
            for (underlyer, direction), chosen in picks.items():
                # Round-robin in X5's order: every expression's rank-0 contract weighs the most, then rank 1, ...
                for rank, pick in route_feed(chosen, self.policy.route_strikes_per_expiry):
                    ticker = _ticker(pick.contract_ticker)
                    route_contracts.append(ticker)
                    if rank == 0:
                        rank0.append(ticker)
                    if ticker not in self.marked:
                        requests.append(PromotionRequest(
                            SOURCE_ROUTE, f"ROUTE:{underlyer}:{'C' if direction == 1 else 'P'}:{rank}", (ticker,),
                            max(1, 100 - rank),
                            **({} if not v2 else {"tier": TIER_DETECTED_OR_ROUTED if rank == 0 else TIER_ROUTE_REST})))
            self.route = {"expressions": len(picks), "contracts": list(dict.fromkeys(route_contracts)),
                          "stream_marked": sorted({ticker for ticker in route_contracts if ticker in self.marked})}
            if v2:
                self.route["rank0"] = list(dict.fromkeys(rank0))
            counts["route_requests"] = sum(1 for request in requests if request.source == SOURCE_ROUTE)
            # O1: the unmarked legs of the O1 debit verticals, most events first, bounded. Feed v2: the contracts with
            # a DETECTED event first (tier 1, never left unoffered by the bound), then the rest by events (tier 3).
            by_long: Counter = Counter()
            for _event, ticker, _reason in o1_outcomes(self.bundle):
                by_long[ticker] += 1
            detected: dict[str, bool] = {}
            if v2:
                detected, detection = o1_detected_longs(self.bundle, detect=self.detect)
                self.feed_v2 = {"mode": self.feed.value, "version": FEED_VERSION, "detection": detection}
            o1 = 0
            for ticker, events in sorted(by_long.items(), key=lambda item: (not detected.get(item[0], False),
                                                                           -item[1], item[0])):
                if o1 >= self.policy.o1_requests_maximum:
                    counts["o1_requests_not_offered"] += 1
                    continue
                legs = self._needs(view, ticker)
                if legs:
                    tier = {} if not v2 else {
                        "tier": TIER_DETECTED_OR_ROUTED if detected.get(ticker) else TIER_O1_REST}
                    requests.append(PromotionRequest(SOURCE_O1_LEG, f"O1DV:{ticker}", tuple(legs), events, **tier))
                    o1 += 1
                    if detected.get(ticker):
                        self.o1_detected[ticker] = tuple(legs)
            counts["o1_requests"] = o1
            counts["o1_events_unlockable"] = sum(by_long.values())
            if v2:
                offered = Counter(int(getattr(request, "tier", 0)) for request in requests)
                self.feed_v2["tiers_offered"] = {str(tier): offered[tier] for tier in sorted(offered)}
                self.feed_v2["o1_detected_requests"] = len(self.o1_detected)
                state["feed_v2"] = self.feed_v2
            state.update(counts=dict(sorted(counts.items())), requests=len(requests))
        except Exception as error:  # noqa: BLE001 - the feed is extra; X5's own sources still run
            state.update(status=f"FEED_FAILED:{type(error).__name__}", error=str(error)[:160])
            requests = []
        state["seconds"] = round(time.perf_counter() - started, 3)
        self.feed_state = state
        return tuple(requests), state

    # -- the record
    def unlocks(self, rest: RestMarks) -> dict:
        """What the REST marks would unlock at this cutoff (record only)."""
        view = self.view(rest.marks)
        policy = self._vertical_policy()
        cutoff, session_date = self.cutoff, self.session_date
        counts: Counter = Counter()
        items: list[dict] = []
        reasons: Counter = Counter()
        # OS stock-only alerts and verticals from the chain picks of signals with no streamed expression.
        for (detector, signal_id), entry in sorted(self.entries.items()):
            if entry.get("case") != "NO_STREAMED_EXPRESSION":
                continue
            counts["os_no_streamed_expression"] += 1
            long = entry.get("long") or {}
            ticker = _ticker(long.get("contract"))
            mark = rest.marks.get(ticker)
            if mark is None:
                reasons["OS_ARM_LONG_NO_REST_MARK:" + ",".join(rest.reasons.get(ticker, ("NOT_QUOTED",)))] += 1
                continue
            refused = arm_reasons(mark)
            if refused:
                reasons["OS_ARM_" + "+".join(refused)] += 1
                continue
            counts["os_alerts_unlocked"] += 1
            item = {"kind": "OS_ALERT", "detector": detector, "signal_id": signal_id,
                    "underlyer": entry.get("underlyer"), "direction": entry.get("direction"), "leg": mark.brief()}
            vertical = vertical_with_rest(ticker, view, session_date=session_date, cutoff=cutoff, policy=policy)
            if isinstance(vertical, str):
                item["vertical_reason"] = vertical
            else:
                counts["os_alert_verticals"] += 1
                item["vertical"] = vertical_brief(vertical, cutoff)
            items.append(item)
        # OS participation (RB5): a contract that confirmed a live signal but is not streamed, now marked.
        try:
            from .options_rest_cutoff_quotes import rb5_promotion_requests

            promotion, _state = rb5_promotion_requests(self.plan.control_plane.cohort_id, cutoff)
        except Exception:  # noqa: BLE001
            promotion = ()
        for request in promotion:
            ticker = _ticker(request.legs[0]) if request.legs else ""
            counts["rb5_promotion"] += 1
            found = rest.marks.get(ticker)
            if found is None:
                reasons["RB5_PROMOTION_NO_REST_MARK:" + ",".join(rest.reasons.get(ticker, ("NOT_QUOTED",)))] += 1
                continue
            counts["rb5_promotion_marked"] += 1
            items.append({"kind": "OS_PARTICIPATION", "key": request.key, "leg": found.brief()})
        # OS debit verticals the lanes could not build.
        for detector, outcome in os_vertical_outcomes(self.bundle):
            if outcome.reason not in UNLOCKABLE or not outcome.contract_ticker:
                continue
            counts["osdv_unlockable"] += 1
            vertical = vertical_with_rest(outcome.contract_ticker, view, session_date=session_date, cutoff=cutoff,
                                          policy=policy)
            if isinstance(vertical, str):
                reasons[f"OSDV_{vertical}"] += 1
                continue
            counts["osdv_unlocked"] += 1
            items.append({"kind": "OSDV", "detector": detector, "signal_id": outcome.signal_id,
                          "underlyer": outcome.underlyer, "base_reason": outcome.reason,
                          "vertical": vertical_brief(vertical, cutoff)})
        # O1 debit verticals (O1 detection is decided later in the window: every evaluated event is counted).
        by_long: dict[str, list] = {}
        for _event, ticker, reason in o1_outcomes(self.bundle):
            by_long.setdefault(ticker, []).append(reason)
        unlocked_longs: set = set()
        for ticker, base in sorted(by_long.items()):
            counts["o1dv_unlockable_events"] += len(base)
            vertical = vertical_with_rest(ticker, view, session_date=session_date, cutoff=cutoff, policy=policy)
            if isinstance(vertical, str):
                reasons[f"O1DV_{vertical}"] += len(base)
                continue
            unlocked_longs.add(ticker)
            counts["o1dv_unlocked_events"] += len(base)
            counts["o1dv_unlocked_contracts"] += 1
            if len([item for item in items if item["kind"] == "O1DV"]) < LIST_LIMIT // 2:
                items.append({"kind": "O1DV", "long": ticker, "events": len(base),
                              "base_reasons": dict(Counter(base)), "vertical": vertical_brief(vertical, cutoff)})
        # W3: the kept-signal route contracts that have a cutoff mark now (stream or REST).
        route_contracts = list(self.route.get("contracts") or ())
        stream_marked = set(self.route.get("stream_marked") or ())
        quoted = [ticker for ticker in route_contracts if ticker in rest.rows]
        rest_marked = [ticker for ticker in route_contracts if ticker in rest.marks and ticker not in stream_marked]
        route = {"expressions": self.route.get("expressions", 0), "contracts": len(route_contracts),
                 "stream_marked": len(stream_marked), "rest_quoted": len(quoted), "rest_marked": len(rest_marked),
                 "coverage": (None if not route_contracts else
                              round((len(stream_marked) + len(rest_marked)) / len(route_contracts), 4)),
                 "quoted_or_streamed": (None if not route_contracts else round(
                     len(set(quoted) | stream_marked) / len(route_contracts), 4))}
        document = {"counts": dict(sorted(counts.items())), "not_unlocked": dict(sorted(reasons.items())),
                    "route": route, "items": items[:LIST_LIMIT], "items_total": len(items)}
        if self.feed is FeedMode.RECORD:  # r207 route: the feed v2's own measures (OFF: no key)
            document["feed_v2"] = self._feed_v2_document(rest, stream_marked, unlocked_longs)
        return document

    def _feed_v2_document(self, rest: RestMarks, stream_marked: set, unlocked_longs: set) -> dict:
        """What the tiers bought: each kept expression's first route contract (target: quoted or streamed >= 0.9 in a
        window with kept signals) and the detected O1 events' legs (quoted, marked, the vertical unlocked)."""
        def share(part: int, whole: int):
            return None if not whole else round(part / whole, 4)

        rank0 = list(self.route.get("rank0") or ())
        streamed = [ticker for ticker in rank0 if ticker in stream_marked]
        quoted = [ticker for ticker in rank0 if ticker in rest.rows and ticker not in stream_marked]
        marked = [ticker for ticker in rank0 if ticker in rest.marks and ticker not in stream_marked]
        legs = sorted({leg for needed in self.o1_detected.values() for leg in needed})
        return {
            "mode": self.feed.value, "version": FEED_VERSION,   # the tiers offered and the detection: feed.feed_v2
            "route_rank0": {"expressions": len(rank0), "stream_marked": len(streamed), "rest_quoted": len(quoted),
                            "rest_marked": len(marked), "quoted_or_streamed": share(len(streamed) + len(quoted),
                                                                                    len(rank0)),
                            "coverage": share(len(streamed) + len(marked), len(rank0)),
                            "not_quoted": [ticker for ticker in rank0
                                           if ticker not in stream_marked and ticker not in rest.rows][:LIST_LIMIT]},
            "o1_detected": {"longs": len(self.o1_detected), "legs": len(legs),
                            "legs_quoted": sum(1 for leg in legs if leg in rest.rows),
                            "legs_marked": sum(1 for leg in legs if leg in rest.marks),
                            "verticals_unlocked": sum(1 for ticker in self.o1_detected if ticker in unlocked_longs),
                            "contracts": sorted(self.o1_detected)[:LIST_LIMIT]},
        }


def window_context(provider, plan, preflight, *, mode: RestCutoffMarkMode, policy: RestMarkPolicy | None = None,
                   feed: "FeedMode | None" = None) -> WindowMarkContext:
    """The window's context: the O1 vertical inputs (watched contracts, streamed marks, leg activity, spots) are read
    once, read-only, behind a savepoint (the same reads the O1 lane makes)."""
    from .advanced_options_o1_debit_vertical import load_o1_vertical_inputs_guarded
    from .database_access_v2 import APP_ROLE

    inputs, reason = None, None
    try:
        with provider.transaction(APP_ROLE, read_only=True, dict_cursor=True) as unit:
            unit.cursor.execute("SELECT set_config('statement_timeout', %s, true)", ("5000ms",))
            unit.cursor.fetchone()
            inputs, reason = load_o1_vertical_inputs_guarded(unit.cursor, plan)
    except Exception as error:  # noqa: BLE001
        reason = f"INPUTS_READ_FAILED:{type(error).__name__}"
    return WindowMarkContext(plan, preflight, policy=policy or active_policy(), mode=mode, inputs=inputs,
                             inputs_reason=reason, **({} if feed is None else {"feed": feed}))


def _bounded(document: dict) -> dict:
    text = json.dumps(document, sort_keys=True, default=str)
    if len(RECORD_EVENT) + 1 + len(text.encode("utf-8")) <= LINE_BYTE_LIMIT:
        return document
    unlocked = document.get("unlocked") or {}
    while unlocked.get("items") and len(json.dumps(document, sort_keys=True, default=str)) > LINE_BYTE_LIMIT - 200:
        unlocked["items"].pop()
        document["items_truncated"] = True
    return document


def record_window(context: WindowMarkContext | None, provider, plan, *, window_id=None, x5: Mapping | None = None,
                  emit: Callable = _emit, clock: Callable[[], float] = time.monotonic) -> dict | None:
    """After the X5 pin: read the pinned quotes, build the REST marks, write one REST_CUTOFF_MARK_RECORD line.
    Never raises."""
    if context is None:
        return None
    started = clock()
    document: dict = {"mode": context.mode.value, "version": VERSION, "applied": False, "mark_source": MARK_SOURCE,
                      "policy": context.policy.version, "policy_sha256": context.policy.sha256,
                      "session": str(context.session_date), "cutoff": context.cutoff.isoformat(),
                      "window_id": None if window_id is None else str(window_id)}
    try:
        from .database_access_v2 import APP_ROLE
        from .options_rest_cutoff_quotes import read_pinned_cutoff_quotes_cursor

        x5 = dict(x5 or {})
        document["x5"] = {"status": x5.get("status"), "requests": (x5.get("fetch") or {}).get("requests"),
                          "quotes": (x5.get("pin") or {}).get("quotes"),
                          "selection_sha256": (x5.get("pin") or {}).get("selection_sha256")}
        document["feed"] = context.feed_state or {"status": "NOT_RUN"}
        with provider.transaction(APP_ROLE, read_only=True, dict_cursor=True) as unit:
            pinned = read_pinned_cutoff_quotes_cursor(unit.cursor, session_date=context.session_date,
                                                      cohort_id=plan.control_plane.cohort_id, cutoff=context.cutoff)
        rest = rest_marks_from_pin(pinned, cutoff=context.cutoff, policy=context.policy)
        document["pin"] = {"status": pinned.status, "selection_sha256": pinned.selection_sha256,
                           "freeze_at": pinned.freeze_at, "contracts": len(pinned.contracts)}
        document["marks"] = mark_summary(rest, cutoff=context.cutoff, policy=context.policy)
        document["unlocked"] = context.unlocks(rest)
        document["status"] = "OK" if rest.status == "OK" else rest.status
    except Exception as error:  # noqa: BLE001 - evidence only
        document["status"] = "FAILED"
        document["error"] = f"{type(error).__name__}: {error}"[:200]
    document["seconds"] = round(clock() - started, 3)
    try:
        emit(RECORD_EVENT, _bounded(document))
    except Exception:  # noqa: BLE001
        pass
    return document


__all__ = [
    "POLICY_V2_PATH", "active_policy", "active_policy_path",
    "ChainContract", "FEED_SOURCES", "LegView", "MARK_SOURCE", "NativeRestMarks", "RECORD_EVENT",
    "RestCutoffMarkMode", "RestMark", "RestMarkPolicy", "RestMarks", "SETTING", "WindowMarkContext", "arm_reasons",
    "chain_contracts", "is_marked",
    "leg_view", "load_policy", "log_rest_cutoff_mark_setting", "mark_summary", "marked_tickers",
    "native_rest_marks", "parse_rest_cutoff_mark_mode", "policy_from_document", "prepare_rest_cutoff_mark",
    "read_native_rest_marks_cursor", "record_window", "rest_mark",
    "route_feed",
    "rest_cutoff_mark_mode", "rest_marks_from_pin", "rest_marks_from_rows", "route_picks", "short_candidate",
    "vertical_with_rest", "window_context",
    "FEED_SETTING", "FeedMode", "feed_mode", "feed_mode_or_off", "o1_detected_longs",
]
