"""G106 RB3 / RB4 (Nov 24 2026; v2 Nov 25 after review): targeted REST trades, committed batches and contract activity
rows, in the Options scheduler. Design: docs/g106/G106_REST_BREADTH_DESIGN_20261124.md.

The broad scan (`options_broad_scan`) names this window's candidates. This pass fetches their trades from
`/v3/trades/{contract}`, stores every execution as received, and writes one activity row per candidate: all-trade
aggregates (before any large-print retention filter) with the coverage they rest on, beside the chain snapshot's day
volume, open interest and quote as separate measurements.

Fetch
- A candidate's first fetch covers the detector lookback (`initial_lookback_seconds`: the longest window, 30 min,
  plus the settle time).
- The provider publishes a trade some seconds after it happened (20-25 s measured on Nov 24). A time is SETTLED once it
  has been fetched at least `settle_seconds` after it. Each contract keeps `settled_to`; a later fetch starts there
  (and at least `overlap_seconds` before the last covered time), so the unsettled tail is always read again; the
  store's key makes the overlap free of duplicates.
- A candidate whose chain day volume did not change since the previous capture is not fetched
  (NOT_FETCHED_NO_CHANGE) only when its tail is settled: everything up to the last change the snapshot showed (its
  `day.last_updated`, else the capture time) has been fetched after the settle time. Otherwise it is fetched once
  more (kind TAIL) although the volume is unchanged, so a trade the snapshot already counted but REST had not yet
  published is recovered.
- At most `workers` requests are in flight. Every answer is handled as it arrives: parsed, its trades handed to the
  store in bounded chunks, its ledger row finished. A 429 stops scheduling at once (only the requests already in
  flight finish). Further limits end a pass early and leave the rest for the next window, first in line: the fetch
  deadline, the window's request cap (first pages may use only `max_first_page_requests` of it, so following pages
  and retries always have room), `max_rows_per_pass` and `max_response_bytes_per_pass`.
- Coverage is recorded per contract and batch: COMPLETE (the last page had no next page and every row was usable),
  DATA_REJECTED (all pages read, but the provider sent rows that could not be used: the reasons are kept and no
  window that overlaps the fetched interval is reported), PARTIAL (covered up to the last trade received), FAILED, or
  one of the NOT_FETCHED states. A 5xx is retried once.
- Requests are reserved and finished in `rt.provider_request_ledger` under this pass's own session scope, charged to
  the shared account ceiling. Each reservation transaction covers only the few requests about to start, so the shared
  account-budget lock is held for milliseconds.

Store and identity
- `rt.option_rest_trades` key = contract, SIP timestamp (ns), sequence number, exchange, body hash. The first four are
  the execution's identity (on Nov 24 only the sequence number separated 1,552 groups of otherwise identical
  executions). The body hash covers price, size, correction, conditions and participant timestamp. A repeated delivery
  is not stored twice. A delivery whose body differs in ANY of those is a second row, and an identity with two rows is
  not aggregated (counted as `conflicts`). A row with a correction code other than 0 is kept and not aggregated
  (counted as `corrections`): the provider's correction codes are not yet reviewed.
- Condition treatment comes from the pinned condition semantics the flow engine uses; only INCLUDED trades are
  aggregated. REST and stream sequence numbers are NOT assumed to match: nothing here merges the two sources.

Activity (`rt.option_contract_activity`, one row per batch and candidate)
- 5 / 10 / 30 minute volume, trade count and premium ending at `window_end` = the batch's settled boundary
  (`fetch_to` - `settle_seconds`). A window is reported only when the contract's covered interval holds both the
  window's start and its end, the coverage is COMPLETE and no rejected row falls in the window; otherwise NULL. An
  unchanged chain snapshot does not extend coverage. Trades after `window_end` are provisional: kept apart in
  `detail.provisional_tail`, never in a window.
- Premium by side: all REST premium is `unclassified_premium` (classified_fraction 0) until a quote from the trade's
  own time classifies it. Unclassified premium is never directional flow.
- The chain's day volume with its state (SNAPSHOT, STALE_PRIOR_SESSION, UNKNOWN), `day.last_updated` and the capture
  time; open interest; the capture's quote. Never summed with the trade windows.
- A batch's aggregates use only executions first seen at or before that batch, so a batch can be rebuilt exactly. A
  late arrival shows up in the next batch's row (a later revision); the earlier row is not changed.

Cancellations (G106 RB3c, `REALTIME_V3_OPTIONS_REST_CANCEL_NETTING`)
- A cancel (treatment CANCELED: 201 Canceled, 203 Last and Canceled, ... per the pinned semantics) is an execution of
  its own and was never aggregated, but the print it cancels was. Netting reverses each cancel against the latest
  earlier eligible INCLUDED execution of the same contract, exchange, price and size that no earlier cancel took (one
  to one, cancels in (SIP timestamp, sequence number) order). The reversed print leaves the windows, the provisional
  tail and the newest-trade time, which is then the newest SURVIVING eligible print.
- The provider sends no reference to the execution a cancel cancels: matching by those fields is a heuristic, never a
  claimed identity. Every cancel in the batch's window or tail is reported as MATCHED (one candidate), AMBIGUOUS (more
  than one unmatched earlier candidate: the latest is reversed), DUPLICATE (no unmatched candidate left, an earlier
  cancel took one), UNMATCHED (no earlier candidate known) or UNUSABLE (conflicting bodies or a correction code): counts
  and a capped example list on the `OPTIONS_REST_TRADES_RECORD` line (`cancel_netting`).
- Knowledge boundary: only executions first seen at or before the batch take part, the cancel and its original alike.
  The original is searched in the whole session (it may come from an earlier batch or lie before the window). A cancel
  first seen in a later batch corrects that later batch's rows (a later revision); a stored row is never changed, so a
  window that pinned an earlier batch reads, and replays, exactly what it read. Rebuilding a batch from its sequence
  gives the same values. No schema change: everything is computed from the stored executions.
| OFF (default, unset, blank) | today's aggregation byte for byte: no extra query, no new field anywhere |
| RECORD | the matching runs and is reported on the line and in the batch detail; the activity rows are unchanged |
| ON | the matched originals are removed from the rows, which carry feature revision `contract-activity-v3` and, per
       contract with a cancel in scope, `detail.cancel_netting`. A failed matching query (rolled back to a savepoint)
       leaves that batch's rows un-netted with revision `contract-activity-v2` and the reason on the line |
Anything else stops the scheduler at start.

Restart: the session's batch sequence, every contract's covered interval, settled time and rejected intervals are
read back from the committed activity rows, so a restarted scheduler continues with incremental fetches.

Readers never choose batches by time alone: the window role stores the batch ids its first assembly selected
(`rt.option_activity_selections`) and every later assembly and replay read by those ids
(`advanced_options_activity_input`).

The pass always runs in the Options scheduler (permanent since switch batch 2, Nov 27 2026; was
`REALTIME_V3_OPTIONS_REST_TRADES=RECORD`, whose RECORD and ON ran the same pass; the key is ignored now, whatever its
value): one pass per window after the broad scan, one `OPTIONS_REST_TRADES_RECORD` line (`mode` stays "RECORD"). The line
carries shadow gate counts (what the participation and activity gates of O1, OS and O3 would see on these rows); they
are estimates for the review, not lane results. A window-role lane reads the activity rows for decisions under its own
switch (`REALTIME_V3_OS_ACTIVITY_INPUT`). `REALTIME_V3_OPTIONS_REST_TRADES_SESSION_REQUEST_CEILING` (default 100,000; 1,000-500,000;
was 30,000 / 40,000 before Nov 26 2026, when the user confirmed the data package sets no API request limit) bounds the
session's requests. What bounds a pass is time and `max_first_page_requests`, not this ceiling. The pass never fails the window or the cycle; it ends within `pass_seconds` of its start
(fetching stops at `fetch_seconds`, the closing transaction's statement timeout is what is left).
"""
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Callable, Collection, Iterable, Mapping, Sequence
from urllib.parse import quote, urlsplit
from uuid import UUID, uuid4

from .acquisition_ledger import (
    PriceBasis, ProviderRequestCompletion, ProviderRequestLane, ProviderRequestOutcome, ProviderRequestReservation,
    ProviderRequestState, RequestCompleteness, finish_provider_request_cursor,
)
from .contracts import canonical_sha256
from .fault_journal import emit_fault
from .options_broad_scan import CAPABILITY_REST_TRADES, FAULT_SERVICE, Candidate, ensure_session_partitions_cursor
from .provider_budget import (
    MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING, MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING, ProviderBudgetExceeded,
    ProviderBudgetScope, reserve_coordinated_provider_request_cursor,
)

UTC = timezone.utc

# The retired key's name, kept only as the label the start line has always carried (it is not read).
REST_TRADES_SETTING = "REALTIME_V3_OPTIONS_REST_TRADES"
REST_TRADES_SETTING_EVENT = "OPTIONS_REST_TRADES_SETTING"
REST_TRADES_RECORD_EVENT = "OPTIONS_REST_TRADES_RECORD"
REST_TRADES_FAILED_EVENT = "OPTIONS_REST_TRADES_RECORD_FAILED"
SESSION_REQUEST_CEILING_ENV = "REALTIME_V3_OPTIONS_REST_TRADES_SESSION_REQUEST_CEILING"
SESSION_REQUEST_CEILING = 100_000  # Nov 26 2026: was 30,000 (Nov 25 used 25,934); no provider limit behind it
MINIMUM_SESSION_REQUEST_CEILING = 1_000
MAXIMUM_SESSION_REQUEST_CEILING = 500_000  # was 40,000
VERSION = "options-rest-trades-record-v2"
FEATURE_REVISION = "contract-activity-v2"
BASE_URL = "https://api.massive.com"
APPROVED_HOSTS = frozenset({"api.massive.com", "api.polygon.io"})
ENDPOINT_CLASS = "OPTIONS_TRADES"
RESPONSE_BYTE_CEILING = 2_000_000
ACCOUNTED_RESPONSE_BYTE_CEILING = RESPONSE_BYTE_CEILING + 1
STATEMENT_TIMEOUT = "30s"
CHUNK_STATEMENT_TIMEOUT = "15s"
MINIMUM_CLOSING_SECONDS = 5
FREEZE_MARGIN_SECONDS = 2
LISTED = 15

COVERAGE_COMPLETE = "COMPLETE"
COVERAGE_REJECTED = "DATA_REJECTED"
COVERAGE_PARTIAL = "PARTIAL"
COVERAGE_FAILED = "FAILED"
COVERAGE_NO_CHANGE = "NOT_FETCHED_NO_CHANGE"
COVERAGE_BUDGET = "NOT_FETCHED_BUDGET"
COVERAGE_DEADLINE = "NOT_FETCHED_DEADLINE"
_READ_STATES = (COVERAGE_COMPLETE, COVERAGE_REJECTED)

POLICY: dict[str, object] = {
    "version": "options-rest-trades-v2",
    "feature_revision": FEATURE_REVISION,
    "applied": False,
    "endpoint": "/v3/trades/{contract}",
    "page_limit": 5000,
    "max_pages_per_contract": 6,
    # The longest window (30 min) plus the settle time, so a first fetch already holds a whole 30-minute window.
    "initial_lookback_seconds": 1860,
    "overlap_seconds": 90,
    # A time is settled once fetched this long after it (provider publication lag measured Nov 24: 20-25 s).
    "settle_seconds": 60,
    "max_requests_per_window": 400,
    # First pages may use this much of the window's requests; the rest is kept for following pages and retries.
    "max_first_page_requests": 340,
    "workers": 6,
    # The pass ends within pass_seconds of its start: fetching stops at fetch_seconds, the rest is for the store.
    "fetch_seconds": 40,
    "pass_seconds": 60,
    "max_rows_per_pass": 300_000,
    "max_response_bytes_per_pass": 300_000_000,
    "persist_chunk_rows": 20_000,
    "retry": {"statuses": [500, 502, 503, 504], "attempts": 2},
    "stop_on_status": [429],
    "windows_seconds": [300, 600, 1800],
    "multiplier": 100,
    "identity": ["contract_ticker", "sip_timestamp_ns", "sequence_number", "exchange"],
    "body": ["price", "size", "correction", "conditions (ascending)", "participant_timestamp_ns"],
    "eligible": "condition treatment INCLUDED, correction 0, one body per identity",
    "window": "ends at fetch_to - settle_seconds; reported only when coverage holds its start and its end, the "
              "coverage is COMPLETE and no rejected row lies in it",
    "no_change_rule": "chain day volume unchanged since the previous capture AND the tail settled: not fetched, "
                      "coverage not advanced; unchanged with an unsettled tail: fetched once more (TAIL)",
    "tail_reference": "the snapshot's day.last_updated when present and not after the capture, else the capture time",
    "side": "UNCLASSIFIED until a quote from the trade's time classifies it",
    "stream_merge": "none: REST and stream sequence correspondence is unverified",
    # The lanes' own data gates, mirrored for the RECORD review only (dual_origin.py, advanced_options_o3_inputs.py,
    # advanced_options_os_participation.py).
    "shadow": {
        "o1_participation": {"min_open_interest": 100, "min_day_volume": 500, "min_volume_oi_ratio": 3,
                             "trade_within_seconds": 600, "exclude_dte": [0]},
        "os_participation": {"min_volume_oi_ratio": 3, "trade_within_seconds": 1800},
        "o3_leg_activity": {"min_open_interest": 500, "min_day_volume": 50, "trade_within_seconds": 600},
    },
}
POLICY_SHA256 = canonical_sha256(POLICY)
_RETRY_STATUSES = frozenset(POLICY["retry"]["statuses"])
_RETRY_ATTEMPTS = int(POLICY["retry"]["attempts"])
_STOP_STATUSES = frozenset(POLICY["stop_on_status"])
_WINDOWS = tuple(int(value) for value in POLICY["windows_seconds"])
_MULTIPLIER = int(POLICY["multiplier"])
_SHADOW = POLICY["shadow"]
_SETTLE = timedelta(seconds=int(POLICY["settle_seconds"]))
_OVERLAP = timedelta(seconds=int(POLICY["overlap_seconds"]))

# G106 RB3c: its own policy and hash, so OFF leaves POLICY, POLICY_SHA256 and every request hash exactly as before.
CANCEL_NETTING_SETTING = "REALTIME_V3_OPTIONS_REST_CANCEL_NETTING"
CANCEL_NETTING_VERSION = "rest-cancel-netting-v1"
FEATURE_REVISION_NETTED = "contract-activity-v3"
CANCEL_EXAMPLES = 10
MATCHED, AMBIGUOUS, DUPLICATE, UNMATCHED, UNUSABLE = "MATCHED", "AMBIGUOUS", "DUPLICATE", "UNMATCHED", "UNUSABLE"
CANCEL_OUTCOMES = (MATCHED, AMBIGUOUS, DUPLICATE, UNMATCHED, UNUSABLE)
ROLE_CANCEL, ROLE_ORIGINAL, ROLE_UNUSABLE = "CANCEL", "ORIGINAL", "CANCEL_UNUSABLE"
CANCEL_NETTING_POLICY: dict[str, object] = {
    "version": CANCEL_NETTING_VERSION,
    "feature_revision": FEATURE_REVISION_NETTED,
    "cancel": "an identity with one body, correction 0 and treatment CANCELED (pinned condition semantics)",
    "candidate": "an eligible execution (one body, correction 0, treatment INCLUDED) of the same contract, exchange, "
                 "price and size, earlier in (sip timestamp, sequence number) order",
    "match": "cancels in (sip timestamp, sequence number) order; each takes the latest candidate not yet taken",
    "identity": "heuristic: the provider sends no reference to the canceled execution",
    "outcomes": {
        MATCHED: "one candidate: reversed",
        AMBIGUOUS: "more than one candidate: the latest is reversed, the cancel is reported",
        DUPLICATE: "no candidate left, an earlier cancel took one: nothing reversed",
        UNMATCHED: "no candidate known by the batch: nothing reversed",
        UNUSABLE: "the cancel's identity has conflicting bodies or a correction code: nothing reversed",
    },
    "knowledge": "only executions first seen at or before the batch (first_batch_sequence); a later-known cancel "
                 "corrects a later batch's rows, a stored row is never changed",
    "scope": "cancels in the batch's 30-minute window or provisional tail; candidates searched in the whole session",
    "effect": "a reversed original leaves the windows, the provisional tail and the newest-trade time",
}
CANCEL_NETTING_POLICY_SHA256 = canonical_sha256(CANCEL_NETTING_POLICY)


# ---- the switches -----------------------------------------------------------------------------------------------------

class RestTradesMode(str, Enum):
    """The `mode` the pass's lines carry: always RECORD (the pass is permanent since switch batch 2; it was
    REALTIME_V3_OPTIONS_REST_TRADES=RECORD, and that key is no longer read)."""

    RECORD = "RECORD"


class CancelNettingMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def parse_cancel_netting_mode(raw: object) -> CancelNettingMode:
    if isinstance(raw, CancelNettingMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{CANCEL_NETTING_SETTING} must be OFF, RECORD or ON, not {raw!r}")
    value = (raw or "").strip().upper() or CancelNettingMode.OFF.value
    try:
        return CancelNettingMode(value)
    except ValueError:
        raise ValueError(f"{CANCEL_NETTING_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def cancel_netting_mode(environ: Mapping[str, str] | None = None) -> CancelNettingMode:
    """`REALTIME_V3_OPTIONS_REST_CANCEL_NETTING`; unset or blank is OFF, anything but OFF, RECORD or ON raises (the
    scheduler validates it at start)."""
    return parse_cancel_netting_mode((os.environ if environ is None else environ).get(CANCEL_NETTING_SETTING))


def session_request_ceiling(environ: Mapping[str, str] | None = None) -> int:
    raw = (os.environ if environ is None else environ).get(SESSION_REQUEST_CEILING_ENV)
    text = str(raw or "").strip()
    if not text:
        return SESSION_REQUEST_CEILING
    if not (text.isascii() and text.isdigit()) or not (
        MINIMUM_SESSION_REQUEST_CEILING <= int(text) <= MAXIMUM_SESSION_REQUEST_CEILING
    ):
        raise ValueError(
            f"{SESSION_REQUEST_CEILING_ENV} must be a whole number of requests in "
            f"[{MINIMUM_SESSION_REQUEST_CEILING}, {MAXIMUM_SESSION_REQUEST_CEILING}], not {raw!r}"
        )
    return int(text)


# Nov 26 2026 (user: raise the per-window cap once it is shown to fit the window timing): the pass's first-page cap
# as a scheduler setting. Unset / blank = the policy's own numbers (340 first pages of 400 per window): the policy, its
# sha256 and every line byte for byte as before. A whole number N in [MINIMUM, MAXIMUM] = N first pages and N + the
# policy's following-page reserve (60) per window; the effective policy and its sha256 then appear on every line and in
# every request identity. Anything else stops the scheduler at start. The pass's time limits (`fetch_seconds`,
# `pass_seconds`) are NOT changed: a pass that cannot reach N first pages in time carries the rest forward, as today.
FIRST_PAGE_CAP_ENV = "REALTIME_V3_OPTIONS_REST_TRADES_FIRST_PAGE_CAP"
MINIMUM_FIRST_PAGE_CAP = 50
MAXIMUM_FIRST_PAGE_CAP = 2_000


def first_page_cap(environ: Mapping[str, str] | None = None) -> int | None:
    """The `REALTIME_V3_OPTIONS_REST_TRADES_FIRST_PAGE_CAP` override, or None (the policy's own cap)."""
    raw = (os.environ if environ is None else environ).get(FIRST_PAGE_CAP_ENV)
    text = str(raw or "").strip()
    if not text:
        return None
    if not (text.isascii() and text.isdigit()) or not (MINIMUM_FIRST_PAGE_CAP <= int(text) <= MAXIMUM_FIRST_PAGE_CAP):
        raise ValueError(
            f"{FIRST_PAGE_CAP_ENV} must be a whole number of requests in "
            f"[{MINIMUM_FIRST_PAGE_CAP}, {MAXIMUM_FIRST_PAGE_CAP}], not {raw!r}"
        )
    return int(text)


# Nov 26 2026 (r191; user: keep the pass under the ~100 requests / second self-cap from the provider research). With
# the running ledger counts (r190) the pass is bounded by the provider only: the VM probe of Nov 26 measured 200-230
# requests / second with six workers. Unset / blank = unpaced (r190 exactly: the policy, its sha256 and every line as
# before). A whole number N in [MINIMUM, MAXIMUM] = at most N request starts per second across the pass's workers
# (evenly spaced, no burst; retries and following pages count), and `max_requests_per_second: N` joins the effective
# policy and its sha256. Anything else stops the scheduler at start.
MAX_REQUESTS_PER_SECOND_ENV = "REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND"
MINIMUM_REQUESTS_PER_SECOND = 5
MAXIMUM_REQUESTS_PER_SECOND = 1_000


def max_requests_per_second(environ: Mapping[str, str] | None = None) -> int | None:
    """The `REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND` setting, or None (unpaced)."""
    raw = (os.environ if environ is None else environ).get(MAX_REQUESTS_PER_SECOND_ENV)
    text = str(raw or "").strip()
    if not text:
        return None
    if not (text.isascii() and text.isdigit()) or not (
        MINIMUM_REQUESTS_PER_SECOND <= int(text) <= MAXIMUM_REQUESTS_PER_SECOND
    ):
        raise ValueError(
            f"{MAX_REQUESTS_PER_SECOND_ENV} must be a whole number of requests per second in "
            f"[{MINIMUM_REQUESTS_PER_SECOND}, {MAXIMUM_REQUESTS_PER_SECOND}], not {raw!r}"
        )
    return int(text)


class RequestPacer:
    """At most `rate` request starts per second across threads, evenly spaced: each caller takes the next slot (one
    every 1 / rate seconds) and sleeps until it. Never more than one slot per interval, so no burst. Counts the waits."""

    def __init__(self, rate: int, *, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        if rate <= 0:
            raise ValueError("pacing rate must be positive")
        self.interval = 1.0 / rate
        self._clock, self._sleep = clock, sleep
        self._lock = threading.Lock()
        self._next = None
        self.waits = 0
        self.wait_seconds = 0.0

    def wait(self) -> None:
        with self._lock:
            now = self._clock()
            slot = now if self._next is None or self._next <= now else self._next
            self._next = slot + self.interval
            delay = slot - now
            if delay > 0:
                self.waits += 1
                self.wait_seconds += delay
        if delay > 0:
            self._sleep(delay)


def pass_policy(environ: Mapping[str, str] | None = None) -> tuple[Mapping[str, object], str]:
    """(the pass's effective policy, its sha256): the pinned POLICY unless the first-page cap or the request rate is
    set (each then joins the policy and its sha256)."""
    cap = first_page_cap(environ)
    rate = max_requests_per_second(environ)
    if cap is None and rate is None:
        return POLICY, POLICY_SHA256
    effective = dict(POLICY)
    if cap is not None:
        reserve = int(POLICY["max_requests_per_window"]) - int(POLICY["max_first_page_requests"])
        effective.update(max_first_page_requests=cap, max_requests_per_window=cap + reserve)
    if rate is not None:
        effective["max_requests_per_second"] = rate
    return effective, canonical_sha256(effective)


def rest_trades_budget(*, session_date: date, authorization_reference: str, authorized_until: datetime,
                       environ=None) -> ProviderBudgetScope:
    ceiling = session_request_ceiling(environ)
    return ProviderBudgetScope(
        account_alias="MASSIVE_ADVANCED",
        session_date=session_date,
        authorization_reference=f"{authorization_reference}:REST_TRADES",
        provider_authorization_reference=authorization_reference,
        expected_cost="G106 RB targeted option trade pages for the window's candidates",
        request_ceiling=ceiling,
        decoded_byte_ceiling=ceiling * ACCOUNTED_RESPONSE_BYTE_CEILING,
        account_request_ceiling=MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
        account_decoded_byte_ceiling=MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
        lanes=frozenset({ProviderRequestLane.OPTIONS_ALIGNMENT}),
        authorized_until=authorized_until,
    )


# ---- trades -----------------------------------------------------------------------------------------------------------

class TradePageError(ValueError):
    """A page that cannot be used."""


@dataclass(frozen=True, slots=True)
class RestTrade:
    contract_ticker: str
    sip_timestamp_ns: int
    sequence_number: int
    exchange: int
    price: Decimal
    size: int
    correction: int
    conditions: tuple[int, ...]
    participant_timestamp_ns: int | None
    treatment: str

    @property
    def body_hash(self) -> UUID:
        """Everything the provider sent beside the identity, normalized: a changed body is a different hash."""
        text = "|".join((
            format(self.price.normalize(), "f"), str(self.size), str(self.correction),
            ",".join(str(code) for code in sorted(self.conditions)),
            "" if self.participant_timestamp_ns is None else str(self.participant_timestamp_ns),
        ))
        return UUID(bytes=hashlib.sha256(text.encode("ascii")).digest()[:16])


def _whole(value) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value != int(value):
        return None
    return int(value)


def parse_trades_page(document: Mapping[str, object], *, contract_ticker: str, classify,
                      reasons: dict[str, int] | None = None) -> tuple[list[RestTrade], int]:
    """The page's executions and the number of rows that could not be used (why, counted into `reasons`).
    `classify(conditions)` returns the condition treatment (INCLUDED / EXCLUDED / CANCELED / UNKNOWN)."""
    results = document.get("results") if isinstance(document, Mapping) else None
    if results is None and isinstance(document, Mapping) and str(document.get("status") or "").upper() == "OK":
        results = []  # an interval without trades
    if not isinstance(results, list):
        raise TradePageError("trades page has no results list")
    trades, unusable = [], 0

    def reject(reason: str) -> None:
        nonlocal unusable
        unusable += 1
        if reasons is not None:
            reasons[reason] = reasons.get(reason, 0) + 1

    for raw in results:
        if not isinstance(raw, Mapping):
            reject("NOT_AN_OBJECT")
            continue
        timestamp, sequence, size = (_whole(raw.get(name)) for name in ("sip_timestamp", "sequence_number", "size"))
        try:
            price = Decimal(str(raw.get("price")))
        except (InvalidOperation, ValueError):
            price = None
        if timestamp is None or timestamp <= 0:
            reject("SIP_TIMESTAMP")
            continue
        if sequence is None or sequence < 0:
            reject("SEQUENCE_NUMBER")
            continue
        if size is None or size <= 0:
            reject("SIZE")
            continue
        if price is None or not price.is_finite() or price <= 0:
            reject("PRICE")
            continue
        codes = raw.get("conditions")
        conditions = tuple(int(code) for code in codes if _whole(code) is not None) if isinstance(codes, list) else ()
        exchange, correction = _whole(raw.get("exchange")), _whole(raw.get("correction"))
        trades.append(RestTrade(
            contract_ticker=contract_ticker, sip_timestamp_ns=timestamp, sequence_number=sequence,
            exchange=-1 if exchange is None else exchange, price=price, size=size,
            correction=0 if correction is None else correction, conditions=conditions,
            participant_timestamp_ns=_whole(raw.get("participant_timestamp")), treatment=classify(conditions),
        ))
    return trades, unusable


def condition_classifier() -> Callable[[tuple[int, ...]], str]:
    """The flow engine's pinned condition semantics as a treatment function."""
    from .option_flow.conditions import load_default_live_semantics

    semantics = load_default_live_semantics()
    return lambda conditions: semantics.classify(tuple(conditions)).treatment.value


def _ns(moment: datetime) -> int:
    return int(moment.timestamp() * 1_000_000) * 1_000


def _moment(nanoseconds: int) -> datetime:
    return datetime.fromtimestamp(nanoseconds / 1_000_000_000, tz=UTC)


# ---- coverage and the fetch plan (pure) -------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Coverage:
    """What has been fetched for one contract. `settled_to`: every time up to it was fetched at least the settle time
    after it (None = covered_to minus the settle time). `changed_at`: the capture that last showed the chain day volume
    changing (or first showed the contract). `rejects`: fetched intervals in which the provider sent unusable rows."""
    covered_from: datetime
    covered_to: datetime
    settled_to: datetime | None = None
    changed_at: datetime | None = None
    rejects: tuple[tuple[datetime, datetime], ...] = ()

    @property
    def settled(self) -> datetime:
        return self.covered_to - _SETTLE if self.settled_to is None else self.settled_to

    @property
    def tail_unsettled(self) -> bool:
        return self.changed_at is not None and self.settled < self.changed_at

    def as_detail(self) -> dict:
        return {"settled_to": self.settled.isoformat(),
                "changed_at": None if self.changed_at is None else self.changed_at.isoformat(),
                "rejects": [[start.isoformat(), end.isoformat()] for start, end in self.rejects]}


def coverage_from_row(covered_from: datetime, covered_to: datetime, detail: Mapping | None) -> Coverage:
    """A stored activity row's coverage (restart)."""
    detail = detail if isinstance(detail, Mapping) else {}

    def at(value):
        return None if not value else datetime.fromisoformat(str(value))

    rejects = tuple((at(item[0]), at(item[1])) for item in detail.get("rejects") or ()
                    if isinstance(item, (list, tuple)) and len(item) == 2)
    return Coverage(covered_from, covered_to, at(detail.get("settled_to")), at(detail.get("changed_at")), rejects)


def change_time(observation) -> datetime:
    """When the chain's day volume last changed, as far as the snapshot says: its `day.last_updated` (the newest
    trade the day block counts) when it carries one that is not after the capture, else the capture time. A fetch
    made the settle time after it has given REST that long to publish every trade the snapshot counted."""
    updated = observation.day_last_updated
    if updated is not None and updated <= observation.observed_at:
        return updated
    return observation.observed_at


@dataclass(frozen=True, slots=True)
class FetchTask:
    contract_ticker: str
    fetch_from: datetime
    fetch_to: datetime
    kind: str  # INITIAL, INCREMENTAL or TAIL
    changed_at: datetime | None = None


def plan_fetch(candidates: Sequence[Candidate], coverage: Mapping[str, Coverage], *, fetch_to: datetime,
               request_cap: int, carried: Collection[str] = ()) -> tuple[list[FetchTask], dict[str, str]]:
    """The window's first-page tasks in request order (contracts carried forward from the previous pass first), and
    the state of every candidate that is not fetched. `request_cap` is the first-page cap."""
    tasks: list[FetchTask] = []
    skipped: dict[str, str] = {}
    ordered = sorted(candidates, key=lambda candidate: candidate.contract_ticker not in carried)  # stable
    for candidate in ordered:
        ticker = candidate.contract_ticker
        covered = coverage.get(ticker)
        change = candidate.change
        observed_at = change_time(candidate.observation)
        if covered is None:
            if change.day_volume == 0:  # the snapshot says no trade today
                skipped[ticker] = COVERAGE_NO_CHANGE
                continue
            task = FetchTask(ticker, fetch_to - timedelta(seconds=POLICY["initial_lookback_seconds"]), fetch_to,
                             "INITIAL", observed_at)
        else:
            start = min(covered.settled, covered.covered_to - _OVERLAP, fetch_to)
            if change.traded is False:
                # Unchanged volume: only the unsettled tail is owed, and only once this fetch can settle it.
                if not covered.tail_unsettled or fetch_to - _SETTLE < covered.changed_at:
                    skipped[ticker] = COVERAGE_NO_CHANGE
                    continue
                task = FetchTask(ticker, start, fetch_to, "TAIL", covered.changed_at)
            else:
                task = FetchTask(ticker, start, fetch_to, "INCREMENTAL", observed_at)
        if len(tasks) >= request_cap:
            skipped[ticker] = COVERAGE_BUDGET
            continue
        tasks.append(task)
    return tasks, skipped


def trades_request(task: FetchTask) -> tuple[str, dict[str, str]]:
    return (
        f"{BASE_URL}/v3/trades/{quote(task.contract_ticker, safe=':')}",
        {"timestamp.gte": str(_ns(task.fetch_from)), "timestamp.lt": str(_ns(task.fetch_to)),
         "limit": str(POLICY["page_limit"]), "sort": "timestamp", "order": "asc"},
    )


def _approved_next(url: str) -> bool:
    parsed = urlsplit(url)
    return (parsed.scheme == "https" and parsed.netloc in APPROVED_HOSTS and not parsed.fragment
            and parsed.path.startswith("/v3/trades/"))


# ---- connection reuse -------------------------------------------------------------------------------------------------

class _KeptSession:
    """A worker thread's HTTP session, handed to the single-attempt transport as its `session_factory`. The transport
    opens a session per request, mounts fresh adapters and closes it, which costs a TLS handshake for each of a
    window's few hundred requests (the provider's own client keeps connections per host for this reason). Here the
    adapters are mounted once and `mount` / leaving the `with` block do nothing; the pass closes the sessions."""

    def __init__(self) -> None:
        from requests import Session
        from requests.adapters import HTTPAdapter

        self._session = Session()
        for scheme in ("https://", "http://"):
            self._session.mount(scheme, HTTPAdapter(max_retries=0, pool_connections=1, pool_maxsize=1))

    def __enter__(self):
        return self

    def __exit__(self, *_exc) -> bool:
        return False

    def mount(self, *_args) -> None:
        return None

    def get(self, *args, **kwargs):
        return self._session.get(*args, **kwargs)

    def close(self) -> None:
        self._session.close()


class SessionPool:
    """One kept session per worker thread for the length of a pass."""

    def __init__(self, factory: Callable[[], object] = _KeptSession) -> None:
        self._factory, self._local, self._all, self._lock = factory, threading.local(), [], threading.Lock()

    def session(self):
        kept = getattr(self._local, "session", None)
        if kept is None:
            kept = self._local.session = self._factory()
            with self._lock:
                self._all.append(kept)
        return kept

    def close(self) -> None:
        with self._lock:
            sessions, self._all = self._all, []
        for kept in sessions:
            try:
                kept.close()
            except Exception:  # noqa: BLE001
                pass


# ---- the fetch (bounded, streaming) -----------------------------------------------------------------------------------

@dataclass(slots=True)
class TaskResult:
    task: FetchTask
    state: str = COVERAGE_FAILED
    pages: int = 0
    trades: list = field(default_factory=list)  # filled only when the fetch has no sink
    trade_count: int = 0
    latest_ns: int | None = None
    unusable: int = 0
    unusable_reasons: dict = field(default_factory=dict)
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class _PageRequest:
    index: int
    url: str
    params: Mapping[str, str]
    page: int
    attempt: int


@dataclass(slots=True)
class FetchOutcome:
    results: list[TaskResult]
    requests: int = 0
    statuses: dict = field(default_factory=dict)
    stopped: str | None = None
    rows: int = 0
    response_bytes: int = 0
    max_in_flight: int = 0
    not_started: int = 0


_STOP_STATES = {"DEADLINE": COVERAGE_DEADLINE, "WINDOW_REQUEST_CAP": COVERAGE_BUDGET,
                "FIRST_PAGE_CAP": COVERAGE_BUDGET, "SESSION_BUDGET": COVERAGE_BUDGET,
                "PASS_ROW_LIMIT": COVERAGE_BUDGET, "PASS_BYTE_LIMIT": COVERAGE_BUDGET}


def fetch_tasks(
    tasks: Sequence[FetchTask],
    *,
    http: Callable[[str, Mapping[str, str]], tuple[int | None, bytes, BaseException | None]],
    reserve: Callable[[Sequence[_PageRequest]], Sequence[object]],
    finish: Callable[[Sequence[tuple]], None],
    classify: Callable[[tuple[int, ...]], str],
    clock: Callable[[], datetime],
    deadline: datetime,
    request_cap: int,
    workers: int = int(POLICY["workers"]),
    sink: Callable[[Sequence[RestTrade]], None] | None = None,
    row_limit: int = int(POLICY["max_rows_per_pass"]),
    byte_limit: int = int(POLICY["max_response_bytes_per_pass"]),
) -> FetchOutcome:
    """Fetch every task's pages with at most `workers` requests in flight. Each answer is handled as it arrives: its
    trades go to `sink` (or stay on the result when there is none) and its ledger row is finished. `reserve(requests)`
    returns one token per reserved request, in order (fewer than asked = the budget ended there);
    `finish([(token, request, status, response_bytes, rows, error), ...])` closes them. `reserve`, `finish` and `sink`
    run on the caller's thread; only `http` runs on worker threads. Scheduling stops at the deadline, the request cap,
    the session budget, the row or byte limit, and at once on a stop status (429): requests already in flight finish,
    nothing new starts."""
    results = [TaskResult(task) for task in tasks]
    outcome = FetchOutcome(results)
    first: deque[_PageRequest] = deque()
    for index, task in enumerate(tasks):
        url, params = trades_request(task)
        first.append(_PageRequest(index, url, params, 0, 1))
    following: deque[_PageRequest] = deque()  # next pages and retries go before any new first page
    seen: set[str] = set()
    workers = max(1, workers)
    in_flight: dict = {}

    def stop_reason() -> str | None:
        if clock() >= deadline:
            return "DEADLINE"
        if outcome.requests >= request_cap:
            return "WINDOW_REQUEST_CAP"
        if outcome.rows >= row_limit:
            return "PASS_ROW_LIMIT"
        if outcome.response_bytes >= byte_limit:
            return "PASS_BYTE_LIMIT"
        return None

    def handle(token, request: _PageRequest, response) -> tuple:
        status, body, error = response
        result = results[request.index]
        key = str(status) if error is None or status is not None else f"ERR:{type(error).__name__}"
        outcome.statuses[key] = outcome.statuses.get(key, 0) + 1
        outcome.response_bytes += len(body or b"")
        rows = None
        if error is None and status == 200:
            try:
                document = json.loads(body)
                trades, unusable = parse_trades_page(
                    document, contract_ticker=result.task.contract_ticker, classify=classify,
                    reasons=result.unusable_reasons)
            except (ValueError, TypeError) as failure:
                error = TradePageError(f"unreadable page: {type(failure).__name__}")
            else:
                rows = len(trades)
                outcome.rows += rows
                result.pages += 1
                result.trade_count += rows
                result.unusable += unusable
                if trades:
                    newest = max(trade.sip_timestamp_ns for trade in trades)
                    result.latest_ns = newest if result.latest_ns is None else max(result.latest_ns, newest)
                    if sink is None:
                        result.trades.extend(trades)
                    else:
                        sink(trades)
                next_url = document.get("next_url")
                if not next_url:
                    # Pagination finished. Usable data is complete only when the provider sent no unusable row.
                    if result.unusable:
                        result.state, result.reason = COVERAGE_REJECTED, "UNUSABLE_ROWS"
                    else:
                        result.state, result.reason = COVERAGE_COMPLETE, None
                elif not _approved_next(str(next_url)) or str(next_url) in seen:
                    result.state, result.reason = COVERAGE_PARTIAL, "NEXT_URL_NOT_APPROVED"
                elif result.pages >= POLICY["max_pages_per_contract"]:
                    result.state, result.reason = COVERAGE_PARTIAL, "PAGE_CEILING"
                else:
                    seen.add(str(next_url))
                    result.state, result.reason = COVERAGE_PARTIAL, "PAGES_PENDING"
                    following.append(_PageRequest(request.index, str(next_url), {}, request.page + 1, 1))
        elif error is None:
            error = TradePageError(f"HTTP {status}")
        if error is not None:
            if status in _STOP_STATUSES and outcome.stopped is None:
                outcome.stopped = f"HTTP_{status}"
            if status in _RETRY_STATUSES and request.attempt < _RETRY_ATTEMPTS and outcome.stopped is None:
                following.append(_PageRequest(request.index, request.url, request.params, request.page,
                                              request.attempt + 1))
                result.reason = f"RETRY_AFTER_HTTP_{status}"
            else:
                reason = (f"HTTP_{status}" if status not in (None, 200) else type(error).__name__)[:64]
                result.state = COVERAGE_PARTIAL if result.pages else COVERAGE_FAILED
                result.reason = reason
        return (token, request, status, len(body or b""), rows, error)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        try:
            while True:
                while outcome.stopped is None and len(in_flight) < workers and (following or first):
                    reason = stop_reason()
                    if reason is not None:
                        outcome.stopped = reason
                        break
                    room = min(workers - len(in_flight), request_cap - outcome.requests)
                    group: list[_PageRequest] = []
                    while len(group) < room and (following or first):
                        group.append(following.popleft() if following else first.popleft())
                    tokens = list(reserve(group))
                    if len(tokens) < len(group):
                        for request in reversed(group[len(tokens):]):
                            (following if request.page or request.attempt > 1 else first).appendleft(request)
                        group = group[: len(tokens)]
                        outcome.stopped = "SESSION_BUDGET"
                    for token, request in zip(tokens, group):
                        in_flight[pool.submit(http, request.url, request.params)] = (token, request)
                    outcome.requests += len(group)
                    outcome.max_in_flight = max(outcome.max_in_flight, len(in_flight))
                if not in_flight:
                    break
                done, _waiting = wait(in_flight, return_when=FIRST_COMPLETED)
                finished = []
                for future in done:
                    token, request = in_flight.pop(future)
                    try:
                        response = future.result()
                    except Exception as error:  # noqa: BLE001 - http is not expected to raise
                        response = (None, b"", error)
                    finished.append(handle(token, request, response))
                finish(finished)
        finally:
            # An error on the caller's thread (the store, the ledger): let the requests in flight end and close
            # their ledger rows, so no reservation is left open.
            if in_flight:
                leftover = []
                for future, (token, request) in list(in_flight.items()):
                    try:
                        status, body, _error = future.result()
                    except Exception:  # noqa: BLE001
                        status, body = None, b""
                    leftover.append((token, request, status, len(body or b""), None,
                                     TradePageError("pass ended before the answer was handled")))
                in_flight.clear()
                try:
                    finish(leftover)
                except Exception:  # noqa: BLE001
                    pass
    stopped = outcome.stopped
    for request in list(following) + list(first):
        result = results[request.index]
        outcome.not_started += 1
        if result.state in _READ_STATES:
            continue
        if result.pages:
            result.state, result.reason = COVERAGE_PARTIAL, stopped or "NOT_STARTED"
        else:
            result.state = _STOP_STATES.get(stopped or "", COVERAGE_FAILED)
            result.reason = stopped or "NOT_STARTED"
    return outcome


# ---- storage ----------------------------------------------------------------------------------------------------------

TRADE_COLUMNS = (
    "session_date,contract_ticker,sip_timestamp_ns,sequence_number,exchange,price,size,correction,conditions,"
    "participant_timestamp_ns,treatment,body_hash,first_batch_sequence,first_batch_id,received_at"
)
# Windows end at %(end_ns)s (the settled boundary); the executions from there to %(to_ns)s are the provisional tail.
AGGREGATE_SQL = (
    "WITH identity AS ("
    "SELECT contract_ticker,sip_timestamp_ns,sequence_number,exchange,count(*) AS bodies,"
    "bool_and(correction=0) AS regular,bool_and(treatment='INCLUDED') AS included,"
    "max(price) AS price,max(size) AS size "
    "FROM rt.option_rest_trades WHERE session_date=%(session)s AND contract_ticker=ANY(%(tickers)s) "
    "AND first_batch_sequence<=%(sequence)s AND sip_timestamp_ns>=%(from_ns)s AND sip_timestamp_ns<%(to_ns)s "
    "GROUP BY contract_ticker,sip_timestamp_ns,sequence_number,exchange"
    "), marked AS (SELECT *,(bodies=1 AND regular AND included) AS eligible,"
    "(sip_timestamp_ns<%(end_ns)s) AS settled FROM identity) "
    "SELECT contract_ticker,"
    + ",".join(
        f"coalesce(sum(size) FILTER (WHERE eligible AND settled AND sip_timestamp_ns>=%(w{seconds})s),0) "
        f"AS volume_{seconds},"
        f"count(*) FILTER (WHERE eligible AND settled AND sip_timestamp_ns>=%(w{seconds})s) AS trades_{seconds},"
        f"coalesce(sum(price*size*{_MULTIPLIER}) FILTER (WHERE eligible AND settled AND "
        f"sip_timestamp_ns>=%(w{seconds})s),0) AS premium_{seconds}"
        for seconds in _WINDOWS
    )
    + ",max(sip_timestamp_ns) FILTER (WHERE eligible AND settled) AS latest_ns,"
    "coalesce(sum(size) FILTER (WHERE eligible AND NOT settled),0) AS tail_volume,"
    "count(*) FILTER (WHERE eligible AND NOT settled) AS tail_trades,"
    f"coalesce(sum(price*size*{_MULTIPLIER}) FILTER (WHERE eligible AND NOT settled),0) AS tail_premium,"
    "max(sip_timestamp_ns) FILTER (WHERE eligible AND NOT settled) AS tail_latest_ns,"
    "count(*) FILTER (WHERE bodies>1) AS conflicts,"
    "count(*) FILTER (WHERE bodies=1 AND NOT regular) AS corrections,"
    "count(*) FILTER (WHERE bodies=1 AND regular AND NOT included) AS not_included "
    "FROM marked GROUP BY contract_ticker"
)
AGGREGATE_FIELDS = tuple(
    name for seconds in _WINDOWS for name in (f"volume_{seconds}", f"trades_{seconds}", f"premium_{seconds}")
) + ("latest_ns", "tail_volume", "tail_trades", "tail_premium", "tail_latest_ns", "conflicts", "corrections",
     "not_included")

# G106 RB3c. The same aggregation with the reversed originals (%(r_*)s, one entry per identity) no longer eligible:
# they leave every window, the tail and both newest-trade times. Used only when netting is ON and reversed something;
# otherwise AGGREGATE_SQL runs unchanged.
_ELIGIBLE = "), marked AS (SELECT *,(bodies=1 AND regular AND included) AS eligible,"
_ELIGIBLE_NETTED = (
    "), netted AS (SELECT * FROM unnest(%(r_tickers)s::text[],%(r_sips)s::bigint[],%(r_sequences)s::bigint[],"
    "%(r_exchanges)s::integer[]) AS item(contract_ticker,sip_timestamp_ns,sequence_number,exchange)"
    "), marked AS (SELECT identity.*,(bodies=1 AND regular AND included AND NOT EXISTS (SELECT 1 FROM netted "
    "WHERE netted.contract_ticker=identity.contract_ticker AND netted.sip_timestamp_ns=identity.sip_timestamp_ns "
    "AND netted.sequence_number=identity.sequence_number AND netted.exchange=identity.exchange)) AS eligible,"
)
if AGGREGATE_SQL.count(_ELIGIBLE) != 1:  # pragma: no cover - a guard against an edit of AGGREGATE_SQL
    raise RuntimeError("AGGREGATE_SQL changed: the netted aggregation must be derived again")
AGGREGATE_NETTED_SQL = AGGREGATE_SQL.replace(_ELIGIBLE, _ELIGIBLE_NETTED)
# The (contract, exchange, price, size) groups with a cancel in the batch's window or tail, known by the batch. Cheap:
# the same index range the aggregation reads; most batches find none and stop here.
CANCEL_SCOPE_SQL = (
    "SELECT DISTINCT contract_ticker,exchange,price,size FROM rt.option_rest_trades "
    "WHERE session_date=%(session)s AND contract_ticker=ANY(%(tickers)s) AND first_batch_sequence<=%(sequence)s "
    "AND sip_timestamp_ns>=%(from_ns)s AND sip_timestamp_ns<%(to_ns)s AND treatment='CANCELED' "
    "ORDER BY contract_ticker,exchange,price,size"
)
# Every cancel and every eligible execution of those groups in the whole session (before the batch's fetch end), known
# by the batch, for the contracts that have a cancel only. An identity is grouped over all its bodies (a body that
# differs in price or size still makes it a conflict); a cancel whose identity is not usable comes back as such.
NETTING_SQL = (
    "WITH scoped AS (SELECT * FROM unnest(%(g_tickers)s::text[],%(g_exchanges)s::integer[],%(g_prices)s::numeric[],"
    "%(g_sizes)s::integer[]) AS item(contract_ticker,exchange,price,size)"
    "), keyed AS (SELECT DISTINCT trade.contract_ticker,trade.sip_timestamp_ns,trade.sequence_number,trade.exchange "
    "FROM rt.option_rest_trades AS trade JOIN scoped ON scoped.contract_ticker=trade.contract_ticker "
    "AND scoped.exchange=trade.exchange AND scoped.price=trade.price AND scoped.size=trade.size "
    "WHERE trade.session_date=%(session)s AND trade.contract_ticker=ANY(%(cancel_tickers)s) "
    "AND trade.first_batch_sequence<=%(sequence)s AND trade.sip_timestamp_ns<%(to_ns)s"
    "), identity AS (SELECT trade.contract_ticker,trade.sip_timestamp_ns,trade.sequence_number,trade.exchange,"
    "count(*) AS bodies,bool_and(trade.correction=0) AS regular,bool_and(trade.treatment='INCLUDED') AS included,"
    "bool_and(trade.treatment='CANCELED') AS canceled,bool_or(trade.treatment='CANCELED') AS any_canceled,"
    "max(trade.price) AS price,max(trade.size) AS size,min(trade.first_batch_sequence) AS first_batch_sequence "
    "FROM rt.option_rest_trades AS trade JOIN keyed ON keyed.contract_ticker=trade.contract_ticker "
    "AND keyed.sip_timestamp_ns=trade.sip_timestamp_ns AND keyed.sequence_number=trade.sequence_number "
    "AND keyed.exchange=trade.exchange "
    "WHERE trade.session_date=%(session)s AND trade.contract_ticker=ANY(%(cancel_tickers)s) "
    "AND trade.first_batch_sequence<=%(sequence)s "
    "GROUP BY trade.contract_ticker,trade.sip_timestamp_ns,trade.sequence_number,trade.exchange"
    ") SELECT contract_ticker,sip_timestamp_ns,sequence_number,exchange,price,size,first_batch_sequence,"
    "CASE WHEN bodies=1 AND regular AND canceled THEN 'CANCEL' WHEN bodies=1 AND regular AND included THEN 'ORIGINAL' "
    "ELSE 'CANCEL_UNUSABLE' END AS role FROM identity "
    "WHERE (bodies=1 AND regular AND (included OR canceled)) OR any_canceled "
    "ORDER BY contract_ticker,exchange,price,size,sip_timestamp_ns,sequence_number"
)
NETTING_FIELDS = ("contract_ticker", "sip_timestamp_ns", "sequence_number", "exchange", "price", "size",
                  "first_batch_sequence", "role")
ACTIVITY_COLUMNS = (
    "batch_id", "contract_ticker", "session_date", "batch_sequence", "underlying", "contract_type",
    "expiration_date", "strike_price", "sources", "capabilities", "coverage_state", "covered_from", "covered_to",
    "window_end", "window_5m_volume", "window_5m_trades", "window_5m_premium", "window_10m_volume",
    "window_10m_trades", "window_10m_premium", "window_30m_volume", "window_30m_trades", "window_30m_premium",
    "latest_trade_at", "ask_premium", "bid_premium", "inside_premium", "unclassified_premium", "classified_fraction",
    "day_volume", "day_volume_state", "day_volume_as_of", "day_volume_observed_at", "open_interest",
    "open_interest_reference_date", "bid", "ask", "quote_at", "detail",
)
_WINDOW_NAMES = {300: "5m", 600: "10m", 1800: "30m"}
COVERAGE_RESTORE_SQL = (
    "SELECT DISTINCT ON (contract_ticker) contract_ticker,covered_from,covered_to,detail->'coverage' AS coverage "
    "FROM rt.option_contract_activity WHERE session_date=%s AND covered_from IS NOT NULL AND covered_to IS NOT NULL "
    "ORDER BY contract_ticker,batch_sequence DESC"
)


def insert_trades_cursor(cursor, trades: Sequence[RestTrade], *, session_date: date, batch_sequence: int,
                         batch_id: UUID, received_at: datetime) -> list[tuple[str, int]]:
    """Insert the executions that are not stored yet; returns (contract, sip_timestamp_ns) of the new rows. A delivery
    whose body differs from a stored one is a new row (its identity then has two bodies and is not aggregated)."""
    if not trades:
        return []
    from psycopg2.extras import execute_values

    rows = execute_values(
        cursor,
        f"INSERT INTO rt.option_rest_trades ({TRADE_COLUMNS}) VALUES %s ON CONFLICT DO NOTHING "
        "RETURNING contract_ticker,sip_timestamp_ns",
        [
            (session_date, trade.contract_ticker, trade.sip_timestamp_ns, trade.sequence_number, trade.exchange,
             trade.price, trade.size, trade.correction, list(trade.conditions), trade.participant_timestamp_ns,
             trade.treatment, str(trade.body_hash), batch_sequence, str(batch_id), received_at)
            for trade in trades
        ],
        page_size=1000, fetch=True,
    )
    return [(str(row[0]), int(row[1])) if not isinstance(row, Mapping)
            else (str(row["contract_ticker"]), int(row["sip_timestamp_ns"])) for row in rows or ()]


def aggregate_cursor(cursor, *, session_date: date, tickers: Sequence[str], batch_sequence: int,
                     fetch_to: datetime, window_end: datetime | None = None,
                     reversed_identities: Collection[tuple[str, int, int, int]] = ()) -> dict[str, dict]:
    """Per contract the all-trade aggregates of the executions first seen at or before `batch_sequence`: the windows
    end at `window_end` (default `fetch_to`), the executions from there to `fetch_to` are the provisional tail.
    `reversed_identities` (RB3c ON): (contract, sip ns, sequence, exchange) of canceled originals, not aggregated.
    Without any, the statement and its parameters are exactly today's."""
    if not tickers:
        return {}
    to_ns = _ns(fetch_to)
    end_ns = to_ns if window_end is None else _ns(window_end)
    parameters = {"session": session_date, "tickers": list(tickers), "sequence": batch_sequence,
                  "from_ns": end_ns - max(_WINDOWS) * 1_000_000_000, "to_ns": to_ns, "end_ns": end_ns,
                  **{f"w{seconds}": end_ns - seconds * 1_000_000_000 for seconds in _WINDOWS}}
    if reversed_identities:
        ordered = sorted(set(reversed_identities))
        parameters.update(r_tickers=[item[0] for item in ordered], r_sips=[int(item[1]) for item in ordered],
                          r_sequences=[int(item[2]) for item in ordered],
                          r_exchanges=[int(item[3]) for item in ordered])
        cursor.execute(AGGREGATE_NETTED_SQL, parameters)
    else:
        cursor.execute(AGGREGATE_SQL, parameters)
    found = {}
    for row in cursor.fetchall():
        values = dict(row) if isinstance(row, Mapping) else dict(zip(("contract_ticker",) + AGGREGATE_FIELDS, row))
        found[str(values["contract_ticker"])] = values
    return found


# ---- cancellations (RB3c) ---------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class NettingTrade:
    """One identity of a netting group: a CANCEL, an eligible ORIGINAL candidate, or a CANCEL_UNUSABLE."""
    contract_ticker: str
    sip_timestamp_ns: int
    sequence_number: int
    exchange: int
    price: Decimal
    size: int
    first_batch_sequence: int
    role: str

    @property
    def identity(self) -> tuple[str, int, int, int]:
        return (self.contract_ticker, self.sip_timestamp_ns, self.sequence_number, self.exchange)

    @property
    def order(self) -> tuple[int, int]:
        return (self.sip_timestamp_ns, self.sequence_number)

    @property
    def group(self) -> tuple[str, int, Decimal, int]:
        return (self.contract_ticker, self.exchange, self.price, self.size)


@dataclass(frozen=True, slots=True)
class CancelMatch:
    cancel: NettingTrade
    outcome: str
    original: NettingTrade | None = None
    candidates: int = 0       # unmatched earlier candidates when the cancel was matched


def match_cancels(trades: Iterable[NettingTrade]) -> tuple[CancelMatch, ...]:
    """Every cancel's outcome. Per (contract, exchange, price, size) the identities are walked in (sip timestamp,
    sequence number) order: an ORIGINAL becomes a candidate; a CANCEL takes the latest candidate no earlier cancel took
    (MATCHED with one candidate, AMBIGUOUS with more), else it is DUPLICATE (an earlier cancel took one) or UNMATCHED.
    The result depends only on the set given, never on its order."""
    groups: dict[tuple, list[NettingTrade]] = {}
    matches: list[CancelMatch] = []
    for trade in trades:
        if trade.role == ROLE_UNUSABLE:
            matches.append(CancelMatch(trade, UNUSABLE))
        elif trade.role in (ROLE_CANCEL, ROLE_ORIGINAL):
            groups.setdefault(trade.group, []).append(trade)
        else:
            raise ValueError(f"unknown netting role {trade.role!r}")
    for key in sorted(groups):
        candidates: list[NettingTrade] = []
        taken = 0
        for trade in sorted(groups[key], key=lambda item: item.order):
            if trade.role == ROLE_ORIGINAL:
                candidates.append(trade)
            elif candidates:
                count = len(candidates)
                matches.append(CancelMatch(trade, MATCHED if count == 1 else AMBIGUOUS, candidates.pop(), count))
                taken += 1
            else:
                matches.append(CancelMatch(trade, DUPLICATE if taken else UNMATCHED))
    return tuple(sorted(matches, key=lambda match: (match.cancel.order, match.cancel.contract_ticker,
                                                    match.cancel.exchange)))


def _example(match: CancelMatch, *, from_ns: int, end_ns: int) -> dict:
    cancel, original = match.cancel, match.original
    example = {
        "contract": cancel.contract_ticker, "outcome": match.outcome, "exchange": cancel.exchange,
        "price": format(cancel.price.normalize(), "f"), "size": cancel.size,
        "cancel_at": _moment(cancel.sip_timestamp_ns).isoformat(), "cancel_sequence": cancel.sequence_number,
        "cancel_batch": cancel.first_batch_sequence, "candidates": match.candidates,
    }
    if original is not None:
        example.update(
            original_at=_moment(original.sip_timestamp_ns).isoformat(), original_sequence=original.sequence_number,
            original_batch=original.first_batch_sequence,
            original_place=("BEFORE_WINDOW" if original.sip_timestamp_ns < from_ns
                            else "WINDOW" if original.sip_timestamp_ns < end_ns else "TAIL"))
    return example


@dataclass(frozen=True, slots=True)
class CancelNetting:
    """One batch's cancel matching. `matches` covers every cancel of the scoped groups in the session; what the batch
    reports and reverses is the part in its range [from_ns, to_ns) (window from_ns..end_ns, tail end_ns..to_ns)."""
    batch_sequence: int
    from_ns: int
    end_ns: int
    to_ns: int
    matches: tuple[CancelMatch, ...] = ()
    status: str = "OK"
    error: str | None = None
    ms: float = 0.0

    @property
    def ok(self) -> bool:
        return self.status == "OK"

    def in_scope(self) -> list[CancelMatch]:
        return [match for match in self.matches if self.from_ns <= match.cancel.sip_timestamp_ns < self.to_ns]

    def reversed_identities(self) -> tuple[tuple[str, int, int, int], ...]:
        """The matched originals inside the batch's range: the executions the aggregation must leave out."""
        return tuple(sorted({match.original.identity for match in self.matches if match.original is not None
                             and self.from_ns <= match.original.sip_timestamp_ns < self.to_ns}))

    def _counts(self, matches: Sequence[CancelMatch]) -> dict:
        counts: dict[str, object] = {"cancels": len(matches)}
        counts.update({outcome.lower(): 0 for outcome in CANCEL_OUTCOMES})
        reversed_count = outside = volume = tail_volume = 0
        premium = Decimal(0)
        for match in matches:
            counts[match.outcome.lower()] += 1
            original = match.original
            if original is None:
                continue
            if original.sip_timestamp_ns < self.from_ns:
                outside += 1
            elif original.sip_timestamp_ns < self.end_ns:
                reversed_count += 1
                volume += original.size
                premium += original.price * original.size * _MULTIPLIER
            else:
                reversed_count += 1
                tail_volume += original.size
        counts.update(reversed=reversed_count, reversed_volume=volume,
                      reversed_premium=format(premium.normalize(), "f"), reversed_tail_volume=tail_volume,
                      outside_window=outside)
        return counts

    def by_contract(self) -> dict[str, dict]:
        """Per contract with a cancel in range: what its row's netting did (ON rows carry it)."""
        grouped: dict[str, list[CancelMatch]] = {}
        for match in self.in_scope():
            grouped.setdefault(match.cancel.contract_ticker, []).append(match)
        return {ticker: self._counts(matches) for ticker, matches in sorted(grouped.items())}

    def summary(self, mode: CancelNettingMode, *, applied: bool) -> dict:
        """The batch detail's and the line's `cancel_netting`."""
        scope = self.in_scope()
        priority = {AMBIGUOUS: 0, DUPLICATE: 1, UNMATCHED: 2, UNUSABLE: 3, MATCHED: 4}
        listed = sorted(scope, key=lambda match: (priority[match.outcome], match.cancel.order,
                                                  match.cancel.contract_ticker, match.cancel.exchange))
        return {
            "mode": mode.value, "version": CANCEL_NETTING_VERSION, "policy_sha256": CANCEL_NETTING_POLICY_SHA256,
            "applied": applied, "status": self.status, "error": self.error, "ms": self.ms,
            **self._counts(scope),
            "first_seen": sum(1 for match in scope if match.cancel.first_batch_sequence == self.batch_sequence),
            "contracts": len({match.cancel.contract_ticker for match in scope}),
            "examples": [_example(match, from_ns=self.from_ns, end_ns=self.end_ns)
                         for match in listed[:CANCEL_EXAMPLES]],
        }


def _fields(row, names: Sequence[str]) -> tuple:
    return tuple(row[name] for name in names) if isinstance(row, Mapping) else tuple(row)


def net_cancels_cursor(cursor, *, session_date: date, tickers: Sequence[str], batch_sequence: int,
                       fetch_to: datetime, window_end: datetime | None = None) -> CancelNetting:
    """The batch's cancel matching from the stored executions it knows (first seen at or before `batch_sequence`), in a
    savepoint. Never raises: a failure is rolled back to the savepoint and returned as status FAILED:<type>."""
    started = time.perf_counter()
    to_ns = _ns(fetch_to)
    end_ns = to_ns if window_end is None else _ns(window_end)
    netting = CancelNetting(batch_sequence, end_ns - max(_WINDOWS) * 1_000_000_000, end_ns, to_ns)
    if not tickers:
        return netting
    try:
        cursor.execute("SAVEPOINT rest_cancel_netting")
    except Exception as error:  # noqa: BLE001 - netting never fails the pass
        return replace(netting, status=f"FAILED:{type(error).__name__}", error=str(error).splitlines()[0][:160]
                       if str(error) else None)
    try:
        base = {"session": session_date, "sequence": batch_sequence, "to_ns": to_ns}
        cursor.execute(CANCEL_SCOPE_SQL, {**base, "tickers": list(tickers), "from_ns": netting.from_ns})
        groups = [_fields(row, ("contract_ticker", "exchange", "price", "size")) for row in cursor.fetchall()]
        rows = []
        if groups:
            cursor.execute(NETTING_SQL, {
                **base, "cancel_tickers": sorted({str(group[0]) for group in groups}),
                "g_tickers": [str(group[0]) for group in groups], "g_exchanges": [int(group[1]) for group in groups],
                "g_prices": [Decimal(str(group[2])) for group in groups],
                "g_sizes": [int(group[3]) for group in groups],
            })
            for row in cursor.fetchall():
                ticker, sip, sequence, exchange, price, size, first_batch, role = _fields(row, NETTING_FIELDS)
                rows.append(NettingTrade(str(ticker), int(sip), int(sequence), int(exchange), Decimal(str(price)),
                                         int(size), int(first_batch), str(role)))
        matches = match_cancels(rows)
        cursor.execute("RELEASE SAVEPOINT rest_cancel_netting")
    except Exception as error:  # noqa: BLE001 - netting never fails the pass
        try:
            cursor.execute("ROLLBACK TO SAVEPOINT rest_cancel_netting")
            cursor.execute("RELEASE SAVEPOINT rest_cancel_netting")
        except Exception:  # noqa: BLE001
            pass
        return replace(netting, status=f"FAILED:{type(error).__name__}",
                       error=str(error).splitlines()[0][:160] if str(error) else None,
                       ms=round((time.perf_counter() - started) * 1000, 1))
    return replace(netting, matches=matches, ms=round((time.perf_counter() - started) * 1000, 1))


def window_unknown_reason(coverage: Coverage | None, coverage_state: str, *, start: datetime, end: datetime
                          ) -> str | None:
    """Why the window [start, end] cannot be reported, or None when the coverage holds both of its boundaries."""
    if coverage is None:
        return "NO_COVERAGE"
    if coverage.covered_from > start:
        return "COVERAGE_STARTS_AFTER_WINDOW_START"
    if coverage.covered_to < end or coverage.settled < end:
        # An unchanged snapshot (NOT_FETCHED_NO_CHANGE) or a failed fetch does not extend what was fetched.
        return "COVERAGE_ENDS_BEFORE_WINDOW_END"
    if coverage_state != COVERAGE_COMPLETE:
        return f"COVERAGE_{coverage_state}"
    if any(rejected_from < end and rejected_to > start for rejected_from, rejected_to in coverage.rejects):
        return "REJECTED_ROWS_IN_WINDOW"
    return None


def activity_row(candidate: Candidate, *, batch_id: UUID, batch_sequence: int, session_date: date,
                 fetch_to: datetime, coverage_state: str, coverage: Coverage | None, aggregate: Mapping | None,
                 result: TaskResult | None, window_end: datetime | None = None,
                 feature_revision: str = FEATURE_REVISION, cancel_netting: Mapping | None = None) -> dict:
    """One candidate's activity row. A window ends at `window_end` (the settled boundary; default `fetch_to` minus the
    settle time) and is reported only when `window_unknown_reason` is None. RB3c ON: `feature_revision` is
    FEATURE_REVISION_NETTED and `cancel_netting` (only for a contract with a cancel in range) joins the detail."""
    observation, change = candidate.observation, candidate.change
    end = fetch_to - _SETTLE if window_end is None else window_end
    row: dict[str, object] = {
        "batch_id": str(batch_id), "contract_ticker": candidate.contract_ticker, "session_date": session_date,
        "batch_sequence": batch_sequence, "underlying": observation.underlying,
        "contract_type": observation.contract_type, "expiration_date": observation.expiration_date,
        "strike_price": observation.strike_price, "sources": list(candidate.sources),
        "capabilities": list(candidate.capabilities) + ([CAPABILITY_REST_TRADES] if coverage is not None else []),
        "coverage_state": coverage_state,
        "covered_from": None if coverage is None else coverage.covered_from,
        "covered_to": None if coverage is None else coverage.covered_to,
        "window_end": end,
        "latest_trade_at": None, "ask_premium": None, "bid_premium": None, "inside_premium": None,
        "unclassified_premium": None, "classified_fraction": None,
        "day_volume": change.day_volume, "day_volume_state": change.day_volume_state,
        "day_volume_as_of": observation.day_last_updated, "day_volume_observed_at": observation.observed_at,
        "open_interest": observation.open_interest,
        "open_interest_reference_date": None if observation.open_interest is None else session_date,
        "bid": observation.bid, "ask": observation.ask, "quote_at": observation.quote_at,
    }
    unknown: dict[str, str] = {}
    for seconds in _WINDOWS:
        name = _WINDOW_NAMES[seconds]
        why = window_unknown_reason(coverage, coverage_state, start=end - timedelta(seconds=seconds), end=end)
        if why is not None:
            unknown[name] = why
        for kind, default in (("volume", 0), ("trades", 0), ("premium", Decimal(0))):
            row[f"window_{name}_{kind}"] = (
                (default if aggregate is None else aggregate[f"{kind}_{seconds}"]) if why is None else None)
    # A stored trade is a fact whatever the coverage: the newest eligible settled trade in the last 30 minutes.
    if aggregate is not None and aggregate.get("latest_ns") is not None:
        row["latest_trade_at"] = _moment(int(aggregate["latest_ns"]))
    if row["window_30m_premium"] is not None:
        row["unclassified_premium"], row["classified_fraction"] = row["window_30m_premium"], 0.0
        row["ask_premium"] = row["bid_premium"] = row["inside_premium"] = Decimal(0)
    quote_age = None if observation.quote_at is None else round(
        (observation.observed_at - observation.quote_at).total_seconds(), 1)
    tail = None
    if aggregate is not None and int(aggregate.get("tail_trades") or 0):
        tail = {"volume": int(aggregate["tail_volume"]), "trades": int(aggregate["tail_trades"]),
                "premium": str(aggregate["tail_premium"]),
                "latest_trade_at": _moment(int(aggregate["tail_latest_ns"])).isoformat(),
                "from": end.isoformat(), "to": fetch_to.isoformat()}
    row["detail"] = {
        "feature_revision": feature_revision, "dte": candidate.dte, "dte_group": candidate.group,
        "rank": candidate.rank, "suitable": candidate.suitable, "unsuitable_reason": candidate.unsuitable_reason,
        "retained_windows_left": candidate.retained_windows_left,
        "selector": getattr(candidate, "selector", None),
        "change": {"state": change.state, "volume": change.volume,
                   "estimated_premium": None if change.estimated_premium is None else str(change.estimated_premium),
                   "premium_basis": change.premium_basis, "interval_seconds": change.interval_seconds},
        "fetch": None if result is None else {"kind": result.task.kind, "pages": result.pages,
                                              "trades": result.trade_count, "unusable": result.unusable,
                                              "unusable_reasons": dict(sorted(result.unusable_reasons.items())),
                                              "reason": result.reason, "from": result.task.fetch_from.isoformat()},
        "coverage": None if coverage is None else coverage.as_detail(),
        "window_unknown": unknown,
        "provisional_tail": tail,
        "not_aggregated": None if aggregate is None else {
            name: int(aggregate[name] or 0) for name in ("conflicts", "corrections", "not_included")},
        "quote_age_seconds": quote_age, "open_interest_source": "CHAIN_SNAPSHOT",
        "day_volume_source": "CHAIN_SNAPSHOT", "side": "UNCLASSIFIED", "multiplier": _MULTIPLIER,
    }
    if cancel_netting is not None:
        row["detail"]["cancel_netting"] = dict(cancel_netting)
    return row


def activity_rows_cursor(cursor, candidates: Sequence[Candidate], *, batch_id: UUID, batch_sequence: int,
                         session_date: date, fetch_to: datetime, window_end: datetime, states: Mapping[str, str],
                         coverage: Mapping[str, Coverage], results: Mapping[str, TaskResult],
                         cancel_netting: CancelNettingMode | str = CancelNettingMode.OFF,
                         ) -> tuple[list[dict], dict | None, str]:
    """The batch's activity rows (one per candidate), the RB3c `cancel_netting` summary (None when OFF) and the
    feature revision the rows carry. OFF runs exactly today's aggregation; RECORD adds the matching and reports it,
    rows unchanged; ON leaves the matched originals out (a failed matching leaves the rows un-netted, revision v2)."""
    mode = parse_cancel_netting_mode(cancel_netting)
    tickers = [candidate.contract_ticker for candidate in candidates]
    netting, revision, reversed_identities, per_contract = None, FEATURE_REVISION, (), {}
    if mode is not CancelNettingMode.OFF:
        netting = net_cancels_cursor(cursor, session_date=session_date, tickers=tickers,
                                     batch_sequence=batch_sequence, fetch_to=fetch_to, window_end=window_end)
        if mode is CancelNettingMode.ON and netting.ok:
            revision = FEATURE_REVISION_NETTED
            reversed_identities, per_contract = netting.reversed_identities(), netting.by_contract()
    aggregates = aggregate_cursor(cursor, session_date=session_date, tickers=tickers, batch_sequence=batch_sequence,
                                  fetch_to=fetch_to, window_end=window_end, reversed_identities=reversed_identities)
    rows = [
        activity_row(
            candidate, batch_id=batch_id, batch_sequence=batch_sequence, session_date=session_date,
            fetch_to=fetch_to, window_end=window_end,
            coverage_state=states.get(candidate.contract_ticker, COVERAGE_FAILED),
            coverage=coverage.get(candidate.contract_ticker), aggregate=aggregates.get(candidate.contract_ticker),
            result=results.get(candidate.contract_ticker), feature_revision=revision,
            cancel_netting=per_contract.get(candidate.contract_ticker),
        )
        for candidate in candidates
    ]
    summary = None if netting is None else netting.summary(mode, applied=revision == FEATURE_REVISION_NETTED)
    return rows, summary, revision


def insert_activity_cursor(cursor, rows: Sequence[Mapping]) -> None:
    if not rows:
        return
    from psycopg2.extras import Json, execute_values

    execute_values(
        cursor,
        f"INSERT INTO rt.option_contract_activity ({','.join(ACTIVITY_COLUMNS)}) VALUES %s",
        [tuple(Json(row[name]) if name == "detail" else row[name] for name in ACTIVITY_COLUMNS) for row in rows],
        page_size=500,
    )


BATCH_COLUMNS = (
    "batch_id,session_date,batch_sequence,equity_cutoff,window_id,state,started_at,fetch_to,complete_through,"
    "committed_at,candidates,requests,trades_received,trades_new,late_arrivals,policy_sha256,feature_revision,detail"
)


def insert_batch_cursor(cursor, values: Mapping) -> None:
    from psycopg2.extras import Json

    names = BATCH_COLUMNS.split(",")
    cursor.execute(
        f"INSERT INTO rt.option_rest_trade_batches ({BATCH_COLUMNS}) VALUES ({','.join(['%s'] * len(names))})",
        tuple(Json(values[name]) if name == "detail" else values[name] for name in names),
    )


def restore_coverage_cursor(cursor, *, session_date: date) -> dict[str, Coverage]:
    """Every contract's coverage as its newest committed activity row states it (a restart)."""
    cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
    cursor.execute(COVERAGE_RESTORE_SQL, (session_date,))
    restored = {}
    for row in cursor.fetchall():
        ticker, covered_from, covered_to, detail = (
            (row["contract_ticker"], row["covered_from"], row["covered_to"], row["coverage"])
            if isinstance(row, Mapping) else row)
        if isinstance(detail, str):
            detail = json.loads(detail)
        restored[str(ticker)] = coverage_from_row(covered_from, covered_to, detail)
    return restored


# ---- the frozen read --------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class ActivityView:
    """What one evaluation may see: the newest activity row per contract from a fixed list of batches."""
    rows: Mapping[str, Mapping]
    manifest: Mapping[str, object]


def load_contract_activity_cursor(cursor, *, session_date: date, freeze_at: datetime | None = None,
                                  batch_ids: Sequence[str] | None = None) -> ActivityView:
    """The activity rows of exactly `batch_ids`, or (for review tools only) of the batches visible now whose
    `committed_at` is at least FREEZE_MARGIN_SECONDS before `freeze_at`. A read by `freeze_at` is NOT reproducible: a
    batch still committing is not visible yet. An evaluation therefore stores the ids its first read returned
    (`rt.option_activity_selections`) and every later read passes them back."""
    if (freeze_at is None) == (batch_ids is None):
        raise ValueError("give freeze_at or batch_ids, not both")
    if batch_ids is None:
        cursor.execute(
            "SELECT batch_id::text,batch_sequence,feature_revision,committed_at FROM rt.option_rest_trade_batches "
            "WHERE session_date=%s AND committed_at<=%s ORDER BY batch_sequence",
            (session_date, freeze_at - timedelta(seconds=FREEZE_MARGIN_SECONDS)),
        )
    else:
        cursor.execute(
            "SELECT batch_id::text,batch_sequence,feature_revision,committed_at FROM rt.option_rest_trade_batches "
            "WHERE session_date=%s AND batch_id=ANY(%s::uuid[]) ORDER BY batch_sequence",
            (session_date, [str(value) for value in batch_ids]),
        )
    batches = [tuple(row.values()) if isinstance(row, Mapping) else tuple(row) for row in cursor.fetchall()]
    ids = [str(row[0]) for row in batches]
    if batch_ids is not None and set(ids) != {str(value) for value in batch_ids}:
        raise LookupError("a recorded activity batch is missing")
    rows: dict[str, Mapping] = {}
    if ids:
        cursor.execute(
            f"SELECT DISTINCT ON (contract_ticker) {','.join(ACTIVITY_COLUMNS)} FROM rt.option_contract_activity "
            "WHERE session_date=%s AND batch_id=ANY(%s::uuid[]) ORDER BY contract_ticker,batch_sequence DESC",
            (session_date, ids),
        )
        for row in cursor.fetchall():
            values = dict(row) if isinstance(row, Mapping) else dict(zip(ACTIVITY_COLUMNS, row))
            rows[str(values["contract_ticker"])] = values
    manifest = {
        "batch_ids": ids, "batches": len(ids),
        "newest_sequence": batches[-1][1] if batches else None,
        "newest_committed_at": batches[-1][3].isoformat() if batches else None,
        "feature_revisions": sorted({str(row[2]) for row in batches}),
        "sha256": canonical_sha256({"session_date": session_date, "batch_ids": ids}),
    }
    return ActivityView(rows, manifest)


# ---- shadow gates (RECORD review only) --------------------------------------------------------------------------------

def lane_shadow(rows: Sequence[Mapping], *, fetch_to: datetime) -> dict:
    """What the lanes' participation / activity data gates would see on these rows: pass, fail and unknown counts per
    gate. Unknown inputs stay unknown; nothing here is a lane result."""

    def recent(row, seconds) -> bool | None:
        latest = row.get("latest_trade_at")
        if latest is not None and (fetch_to - latest).total_seconds() <= seconds:
            return True
        window = {600: "window_10m_trades", 1800: "window_30m_trades"}[seconds]
        return None if row.get(window) is None else bool(row[window])

    def ratio_ok(row, minimum) -> bool | None:
        if row.get("day_volume_state") != "SNAPSHOT" or row.get("day_volume") is None or not row.get("open_interest"):
            return None
        return int(row["day_volume"]) >= minimum * int(row["open_interest"])

    def floor(row, name, minimum) -> bool | None:
        if name == "day_volume" and row.get("day_volume_state") != "SNAPSHOT":
            return None
        return None if row.get(name) is None else int(row[name]) >= minimum

    def verdict(checks) -> str:
        return "fail" if any(check is False for check in checks) else "unknown" if any(
            check is None for check in checks) else "pass"

    o1, os_, o3 = _SHADOW["o1_participation"], _SHADOW["os_participation"], _SHADOW["o3_leg_activity"]
    gates = {name: {"pass": 0, "fail": 0, "unknown": 0, "contracts": []}
             for name in ("o1_participation", "os_participation", "o3_leg_activity")}
    for row in rows:
        dte = (row["expiration_date"] - row["session_date"]).days
        outcomes = {
            "o1_participation": verdict([
                dte not in o1["exclude_dte"], floor(row, "open_interest", o1["min_open_interest"]),
                floor(row, "day_volume", o1["min_day_volume"]), ratio_ok(row, o1["min_volume_oi_ratio"]),
                recent(row, o1["trade_within_seconds"])]),
            "os_participation": verdict([
                ratio_ok(row, os_["min_volume_oi_ratio"]), recent(row, os_["trade_within_seconds"])]),
            "o3_leg_activity": verdict([
                floor(row, "open_interest", o3["min_open_interest"]), floor(row, "day_volume", o3["min_day_volume"]),
                recent(row, o3["trade_within_seconds"])]),
        }
        for name, outcome in outcomes.items():
            gates[name][outcome] += 1
            if outcome == "pass" and len(gates[name]["contracts"]) < LISTED:
                gates[name]["contracts"].append(row["contract_ticker"])
    return gates


# ---- the recorder -----------------------------------------------------------------------------------------------------

def _print_line(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_slot_rotation import _print_line as print_line

    print_line(event, document)


def _peak_rss_mib() -> float | None:
    """The process's peak resident memory (Linux reports kB), for the pass's line."""
    try:
        import resource

        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    except Exception:  # noqa: BLE001 - not available on every platform
        return None


class RestTradesRecorder:
    """The scheduler's targeted trade pass: one per process. It keeps each candidate's coverage, the contracts the
    last pass could not reach, and the session's batch sequence; all three are rebuilt from the store after a
    restart (the carried list starts empty)."""

    def __init__(
        self,
        *,
        emit: Callable[[str, Mapping[str, object]], None] = _print_line,
        fault: Callable[..., object] = emit_fault,
        classify: Callable[[tuple[int, ...]], str] | None = None,
        cancel_netting: CancelNettingMode | str | None = None,
        trade_side: object | None = None,
    ) -> None:
        self.mode = RestTradesMode.RECORD
        # G106 RB3c: None reads REALTIME_V3_OPTIONS_REST_CANCEL_NETTING (validated at scheduler start).
        self.cancel_netting = (cancel_netting_mode() if cancel_netting is None
                               else parse_cancel_netting_mode(cancel_netting))
        self._emit, self._fault = emit, fault
        self._classify = classify
        # G106 RB12 (W10): None reads REALTIME_V3_OPTIONS_REST_TRADE_SIDE (OFF = None: nothing runs, nothing is
        # added anywhere; RECORD = the side recorder after each committed batch; ON or anything else raises at start).
        # A test or a replay passes the recorder itself, or "OFF" / "RECORD".
        if trade_side is None or isinstance(trade_side, str):
            from .options_rest_trade_side import start_trade_side

            trade_side = start_trade_side(trade_side)
        self.trade_side = trade_side
        # Nov 26 2026: the effective pass policy, fixed for the process (the first-page cap setting is read once).
        self._policy, self._policy_sha256 = pass_policy()
        self._session: date | None = None
        self._sequence: int | None = None
        self.coverage: dict[str, Coverage] = {}
        self.carried: set[str] = set()
        self.restored: int | None = None

    def start(self) -> None:
        # The start line keeps its RECORD form (the pass policy, the ceilings and the RB3c netting it announces).
        try:
            ceiling = session_request_ceiling()
        except ValueError:
            ceiling = None
        document = {
            "mode": self.mode.value, "setting": REST_TRADES_SETTING, "version": VERSION, "applied": False,
            "policy": self._policy, "policy_sha256": self._policy_sha256, "session_request_ceiling": ceiling,
            "account_request_ceiling": MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
        }
        if self.cancel_netting is not CancelNettingMode.OFF:
            document["cancel_netting"] = {
                "mode": self.cancel_netting.value, "setting": CANCEL_NETTING_SETTING,
                "version": CANCEL_NETTING_VERSION, "policy": CANCEL_NETTING_POLICY,
                "policy_sha256": CANCEL_NETTING_POLICY_SHA256}
        if self.trade_side is not None:  # RB12 RECORD only: OFF adds nothing to the start line
            document["trade_side"] = self.trade_side.start_document()
        self._safe_emit(REST_TRADES_SETTING_EVENT, document)

    def run_window(self, provider, *, session_date: date, equity_cutoff: datetime, window_id: str | None,
                   candidates: Sequence[Candidate], clock: Callable[[], datetime], api_key: str, transport_factory,
                   cohort_id, authorization_reference: str, authorized_until: datetime) -> dict[str, object]:
        """One pass for the window's candidates. Never raises."""
        started = time.monotonic()
        try:
            return self._run(provider, session_date=session_date, equity_cutoff=equity_cutoff, window_id=window_id,
                             candidates=candidates, clock=clock, api_key=api_key,
                             transport_factory=transport_factory, cohort_id=cohort_id,
                             authorization_reference=authorization_reference, authorized_until=authorized_until,
                             started=started)
        except Exception as error:  # noqa: BLE001 - the pass never fails the cycle
            detail = f"{type(error).__name__}: {error}"[:300]
            self._safe_emit(REST_TRADES_FAILED_EVENT, {
                "mode": self.mode.value, "error": detail, "session": str(session_date),
                "equity_cutoff": str(equity_cutoff), "window_id": window_id, "applied": False,
                "seconds": round(time.monotonic() - started, 3)})
            try:
                self._fault(
                    kind="OPTIONS_REST_TRADES_RECORD_FAILED", severity="DEGRADED", recoverable=True,
                    action="SKIP_WINDOW", service=FAULT_SERVICE, key=type(error).__name__,
                    message=f"options REST trade pass failed at {equity_cutoff}: {detail}"[:300],
                    context={"session": str(session_date), "equity_cutoff": str(equity_cutoff)},
                )
            except Exception:  # noqa: BLE001
                pass
            return {"status": "FAILED", "mode": self.mode.value, "reason": detail[:160],
                    "seconds": round(time.monotonic() - started, 3)}

    def _restore(self, provider, session_date: date) -> None:
        """The first pass of the session in this process: the batch sequence and every contract's coverage from the
        committed rows, so a restart continues with incremental fetches."""
        from .database_access_v2 import APP_ROLE

        try:
            with provider.transaction(APP_ROLE) as unit:
                ensure_session_partitions_cursor(unit.cursor, session_date)
        except Exception:  # noqa: BLE001 - the maintenance loop normally created them; a missing one fails the insert
            pass
        with provider.transaction(APP_ROLE, read_only=True) as unit:
            unit.cursor.execute(
                "SELECT coalesce(max(batch_sequence),0) FROM rt.option_rest_trade_batches WHERE session_date=%s",
                (session_date,))
            row = unit.cursor.fetchone()
            self._sequence = int(row[0] if not isinstance(row, Mapping) else next(iter(row.values())))
            self.coverage = restore_coverage_cursor(unit.cursor, session_date=session_date) if self._sequence else {}
        self.restored = len(self.coverage)

    def _run(self, provider, *, session_date, equity_cutoff, window_id, candidates, clock, api_key,
             transport_factory, cohort_id, authorization_reference, authorized_until, started):
        from .database_access_v2 import APP_ROLE

        if not candidates:
            return {"status": "NO_CANDIDATES", "mode": self.mode.value}
        if self._classify is None:
            self._classify = condition_classifier()
        if self._session != session_date:
            self._session, self._sequence, self.coverage, self.carried = session_date, None, {}, set()
        restored = None
        if self._sequence is None:
            self._restore(provider, session_date)
            restored = self.restored
        begun = clock()
        pass_deadline = min(begun + timedelta(seconds=POLICY["pass_seconds"]), authorized_until)
        deadline = min(begun + timedelta(seconds=POLICY["fetch_seconds"]), authorized_until)
        if deadline <= begun:
            return {"status": "AFTER_ACQUISITION_STOP", "mode": self.mode.value}
        fetch_to = begun.replace(microsecond=0)
        window_end = fetch_to - _SETTLE
        request_cap = int(self._policy["max_requests_per_window"])
        carried_in = len(self.carried)
        tasks, skipped = plan_fetch(candidates, self.coverage, fetch_to=fetch_to,
                                    request_cap=int(self._policy["max_first_page_requests"]), carried=self.carried)
        budget = rest_trades_budget(session_date=session_date, authorization_reference=authorization_reference,
                                    authorized_until=authorized_until)
        batch_id, sequence = uuid4(), self._sequence + 1
        ledger = {"transactions": 0, "seconds": 0.0, "max_seconds": 0.0}

        def timed(since: float) -> None:
            spent = time.monotonic() - since
            ledger["transactions"] += 1
            ledger["seconds"] += spent
            ledger["max_seconds"] = max(ledger["max_seconds"], spent)

        def reserve(requests):
            # One short transaction for the few requests about to start: the shared account-budget lock is released
            # before any of them is sent.
            tokens = []
            since = time.monotonic()
            with provider.transaction(APP_ROLE) as unit:
                for request in requests:
                    task = tasks[request.index]
                    reserved_at = clock()
                    reservation = ProviderRequestReservation(
                        request_id=uuid4(), account_alias=budget.account_alias,
                        lane=ProviderRequestLane.OPTIONS_ALIGNMENT, endpoint_class=ENDPOINT_CLASS,
                        request_sha256=canonical_sha256({
                            "policy": self._policy_sha256, "batch": str(batch_id), "contract": task.contract_ticker,
                            "from": task.fetch_from.isoformat(), "to": task.fetch_to.isoformat(),
                            "page": request.page, "attempt": request.attempt, "url": request.url,
                        }),
                        reserved_at=reserved_at, attempt=request.attempt, cohort_id=cohort_id,
                    )
                    unit.cursor.execute("SAVEPOINT rest_trade_reservation")
                    try:
                        reserve_coordinated_provider_request_cursor(
                            unit.cursor, budget, reservation,
                            reserved_response_bytes=ACCOUNTED_RESPONSE_BYTE_CEILING, account_wide=True,
                        )
                    except ProviderBudgetExceeded:
                        unit.cursor.execute("ROLLBACK TO SAVEPOINT rest_trade_reservation")
                        break
                    unit.cursor.execute("RELEASE SAVEPOINT rest_trade_reservation")
                    tokens.append((reservation.request_id, reserved_at))
            timed(since)
            return tokens

        def finish(finished):
            if not finished:
                return
            completed = clock()
            since = time.monotonic()
            with provider.transaction(APP_ROLE) as unit:
                for (request_id, reserved_at), request, status, response_bytes, rows, error in finished:
                    task = tasks[request.index]
                    outcome = (
                        ProviderRequestOutcome.OK if error is None
                        else ProviderRequestOutcome.HTTP_429 if status == 429
                        else ProviderRequestOutcome.HTTP_ERROR if status not in (None, 200)
                        else ProviderRequestOutcome.INVALID
                    )
                    finish_provider_request_cursor(
                        unit.cursor, request_id,
                        ProviderRequestCompletion(
                            state=ProviderRequestState.COMPLETE if error is None else ProviderRequestState.FAILED,
                            started_at=reserved_at, completed_at=max(completed, reserved_at), outcome=outcome,
                            http_status=status, response_bytes=response_bytes, row_count=rows,
                            pages_fetched=int(status is not None), requested_from=task.fetch_from,
                            requested_to=task.fetch_to, price_basis=PriceBasis.NOT_APPLICABLE,
                            completeness=(RequestCompleteness.COMPLETE if error is None
                                          else RequestCompleteness.INCOMPLETE),
                            failure_code=None if error is None else type(error).__name__[:64],
                        ),
                    )
            timed(since)

        # Trades are stored in bounded chunks while the fetch runs, each in its own short transaction, under this
        # batch's sequence. A pass that fails later leaves them stored; the next pass takes the same sequence (no
        # batch row was written), so they belong to its batch and are aggregated there.
        store = {"buffer": [], "peak": 0, "received": 0, "new": 0, "late": 0, "lateness": 0.0, "chunks": 0,
                 "seconds": 0.0}
        chunk_rows = int(POLICY["persist_chunk_rows"])

        def flush() -> None:
            buffer = store["buffer"]
            if not buffer:
                return
            since = time.monotonic()
            with provider.transaction(APP_ROLE) as unit:
                unit.cursor.execute(f"SET LOCAL statement_timeout = '{CHUNK_STATEMENT_TIMEOUT}'")
                inserted = insert_trades_cursor(unit.cursor, buffer, session_date=session_date,
                                                batch_sequence=sequence, batch_id=batch_id, received_at=clock())
            store["chunks"] += 1
            store["seconds"] += time.monotonic() - since
            store["new"] += len(inserted)
            for ticker, timestamp in inserted:
                before = self.coverage.get(ticker)
                if before is not None and _moment(timestamp) < before.settled:
                    store["late"] += 1
                    store["lateness"] = max(store["lateness"],
                                            (before.covered_to - _moment(timestamp)).total_seconds())
            store["buffer"] = []

        def sink(trades) -> None:
            store["buffer"].extend(trades)
            store["received"] += len(trades)
            store["peak"] = max(store["peak"], len(store["buffer"]))
            if len(store["buffer"]) >= chunk_rows:
                flush()

        sessions = SessionPool()
        # r191: pacing (REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND; unset = unpaced, as r190).
        rate = self._policy.get("max_requests_per_second")
        pacer = RequestPacer(int(rate)) if rate else None

        def http(url, params):
            transport = None
            if pacer is not None:
                pacer.wait()
            try:
                transport = transport_factory(api_key, maximum_response_bytes=RESPONSE_BYTE_CEILING,
                                              deadline=deadline, clock=clock, session_factory=sessions.session)
                response = transport.get(url, params)
                return response.status_code, response.body, None
            except Exception as error:  # noqa: BLE001 - one request never stops the pass
                return getattr(transport, "http_status", None), b"", error

        fetch_started = time.monotonic()
        try:
            outcome = fetch_tasks(tasks, http=http, reserve=reserve, finish=finish, classify=self._classify,
                                  clock=clock, deadline=deadline, request_cap=request_cap, sink=sink)
        finally:
            sessions.close()
        flush()
        fetch_seconds = round(time.monotonic() - fetch_started, 3)
        results = {result.task.contract_ticker: result for result in outcome.results}

        # The coverage each candidate has after this pass (applied to memory only after the commit).
        coverage_after: dict[str, Coverage] = {}
        states: dict[str, str] = dict(skipped)
        for ticker, result in results.items():
            states[ticker] = result.state
            before = self.coverage.get(ticker)
            task = result.task
            start = task.fetch_from if before is None else min(before.covered_from, task.fetch_from)
            rejects = () if before is None else tuple(
                item for item in before.rejects if item[1] > fetch_to - timedelta(seconds=max(_WINDOWS)) - _SETTLE)
            if result.unusable:
                rejects += ((task.fetch_from, fetch_to),)
            if result.state in _READ_STATES:
                # Every page was read: the interval is covered and settled up to the settle time before this fetch.
                coverage_after[ticker] = Coverage(start, fetch_to, window_end, task.changed_at, rejects)
            elif result.state == COVERAGE_PARTIAL and result.latest_ns is not None:
                reached = _moment(result.latest_ns)
                if before is None or reached > before.covered_to:
                    settled = min(reached, window_end)
                    if before is not None:
                        settled = max(settled, before.settled)
                    coverage_after[ticker] = Coverage(start, reached, settled, task.changed_at, rejects)
        tickers = [candidate.contract_ticker for candidate in candidates]
        state_counts: dict[str, int] = {}
        for ticker in tickers:
            state_counts[states.get(ticker, COVERAGE_FAILED)] = state_counts.get(states.get(ticker, COVERAGE_FAILED), 0) + 1
        incomplete = any(state not in (COVERAGE_COMPLETE, COVERAGE_NO_CHANGE) for state in states.values())
        # Carried forward explicitly: what this pass did not finish goes first in the next one.
        carried_out = {ticker for ticker in tickers
                       if states.get(ticker, COVERAGE_FAILED) in (COVERAGE_BUDGET, COVERAGE_DEADLINE, COVERAGE_FAILED,
                                                                 COVERAGE_PARTIAL)}
        unsettled = sum(1 for ticker in tickers
                        if (coverage_after.get(ticker) or self.coverage.get(ticker)) is not None
                        and (coverage_after.get(ticker) or self.coverage.get(ticker)).tail_unsettled)
        closing_seconds = max(MINIMUM_CLOSING_SECONDS, int((pass_deadline - clock()).total_seconds()))
        closing_started = time.monotonic()
        with provider.transaction(APP_ROLE) as unit:
            cursor = unit.cursor
            cursor.execute(f"SET LOCAL statement_timeout = '{min(closing_seconds, 30)}s'")
            # The coverage after this pass, else the one before it (a Coverage is never falsy).
            rows, netting, revision = activity_rows_cursor(
                cursor, candidates, batch_id=batch_id, batch_sequence=sequence, session_date=session_date,
                fetch_to=fetch_to, window_end=window_end, states=states,
                coverage={**self.coverage, **coverage_after}, results=results, cancel_netting=self.cancel_netting)
            shadow = lane_shadow(rows, fetch_to=fetch_to)
            windows_unknown: dict[str, int] = {}
            for row in rows:
                for why in set(row["detail"]["window_unknown"].values()):
                    windows_unknown[why] = windows_unknown.get(why, 0) + 1
            unusable_reasons: dict[str, int] = {}
            for result in outcome.results:
                for reason, count in result.unusable_reasons.items():
                    unusable_reasons[reason] = unusable_reasons.get(reason, 0) + count
            detail = {
                "version": VERSION, "coverage_states": dict(sorted(state_counts.items())),
                "http_statuses": dict(sorted(outcome.statuses.items())), "stopped": outcome.stopped,
                "tasks": {kind.lower(): sum(1 for task in tasks if task.kind == kind)
                          for kind in ("INITIAL", "INCREMENTAL", "TAIL")},
                "unusable_rows": sum(result.unusable for result in outcome.results),
                "unusable_reasons": dict(sorted(unusable_reasons.items())),
                "late_arrival_max_seconds": round(store["lateness"], 1),
                "windows_unknown": dict(sorted(windows_unknown.items())),
                "tail_unsettled": unsettled,
                "carried_forward": {"in": carried_in, "out": len(carried_out), "not_started": outcome.not_started},
                "restored_coverage": restored,
                "shadow": {name: {key: gate[key] for key in ("pass", "fail", "unknown")}
                           for name, gate in shadow.items()},
                "load": {
                    "response_bytes": outcome.response_bytes, "max_in_flight": outcome.max_in_flight,
                    "peak_buffered_rows": store["peak"], "store_chunks": store["chunks"],
                    "store_seconds": round(store["seconds"], 3),
                    "ledger_transactions": ledger["transactions"], "ledger_seconds": round(ledger["seconds"], 3),
                    "ledger_max_seconds": round(ledger["max_seconds"], 3), "peak_rss_mib": _peak_rss_mib(),
                },
                "fetch_seconds": fetch_seconds,
            }
            if netting is not None:  # RB3c RECORD / ON only: OFF adds nothing
                detail["cancel_netting"] = netting
            # Stamped last: as close to the commit as the pass can read its own clock. Readers do not rely on it
            # (they store the batch ids they selected).
            committed_at = clock()
            insert_batch_cursor(cursor, {
                "batch_id": str(batch_id), "session_date": session_date, "batch_sequence": sequence,
                "equity_cutoff": equity_cutoff, "window_id": window_id,
                "state": "PARTIAL" if incomplete else "COMMITTED", "started_at": begun, "fetch_to": fetch_to,
                "complete_through": window_end, "committed_at": max(committed_at, begun),
                "candidates": len(candidates), "requests": outcome.requests, "trades_received": store["received"],
                "trades_new": store["new"], "late_arrivals": store["late"], "policy_sha256": self._policy_sha256,
                "feature_revision": revision, "detail": detail,
            })
            insert_activity_cursor(cursor, rows)
        self._sequence = sequence
        self.coverage.update(coverage_after)
        self.carried = carried_out
        seconds = round(time.monotonic() - started, 3)
        document = {
            "mode": self.mode.value, "session": str(session_date), "equity_cutoff": equity_cutoff.isoformat(),
            "window_id": window_id, "version": VERSION, "policy_sha256": self._policy_sha256, "applied": False,
            "batch_id": str(batch_id), "batch_sequence": sequence, "state": "PARTIAL" if incomplete else "COMMITTED",
            "fetch_to": fetch_to.isoformat(), "window_end": window_end.isoformat(), "candidates": len(candidates),
            "requests": outcome.requests, "trades_received": store["received"], "trades_new": store["new"],
            "late_arrivals": store["late"], **detail, "shadow": shadow,
            "closing_seconds": round(time.monotonic() - closing_started, 3),
            "over_pass_seconds": seconds > POLICY["pass_seconds"], "seconds": seconds,
        }
        if pacer is not None:  # r191: only when paced, so an unpaced line is byte for byte r190's
            document["pacing"] = {"max_requests_per_second": int(rate), "waits": pacer.waits,
                                  "wait_seconds": round(pacer.wait_seconds, 3)}
        self._emit(REST_TRADES_RECORD_EVENT, document)
        result = {"status": "RECORDED", "mode": self.mode.value, "applied": False, "batch_sequence": sequence,
                  "state": document["state"], "requests": outcome.requests, "trades_new": store["new"],
                  "late_arrivals": store["late"], "stopped": outcome.stopped, "carried_forward": len(carried_out),
                  "seconds": seconds}
        if self.trade_side is not None:
            # G106 RB12 RECORD (W10): side the executions this batch saw first and log one line; after the commit,
            # never fails the pass (OFF: no key here, nothing runs).
            result["trade_side"] = self.trade_side.record_batch(
                provider, session_date=session_date, batch_id=batch_id, batch_sequence=sequence, window_id=window_id,
                equity_cutoff=equity_cutoff, clock=clock, api_key=api_key, transport_factory=transport_factory,
                cohort_id=cohort_id, authorization_reference=authorization_reference,
                authorized_until=authorized_until)
        return result

    def _safe_emit(self, event, document) -> None:
        try:
            self._emit(event, document)
        except Exception:  # noqa: BLE001
            pass


def start_rest_trades(**kwargs) -> RestTradesRecorder:
    """The scheduler's start: the recorder, after its start line (always: the pass is permanent since switch batch 2;
    a REALTIME_V3_OPTIONS_REST_TRADES value still set is ignored)."""
    recorder = RestTradesRecorder(**kwargs)
    recorder.start()
    return recorder


__all__ = [
    "AGGREGATE_NETTED_SQL", "CANCEL_NETTING_POLICY", "CANCEL_NETTING_POLICY_SHA256", "CANCEL_NETTING_SETTING",
    "CANCEL_SCOPE_SQL", "CancelMatch", "CancelNetting", "CancelNettingMode", "FEATURE_REVISION_NETTED", "NETTING_SQL",
    "NettingTrade", "activity_rows_cursor", "cancel_netting_mode", "match_cancels", "net_cancels_cursor",
    "parse_cancel_netting_mode",
    "ActivityView", "Coverage", "FEATURE_REVISION", "FetchTask", "POLICY", "POLICY_SHA256",
    "REST_TRADES_RECORD_EVENT", "REST_TRADES_SETTING", "RestTrade", "RestTradesMode", "RestTradesRecorder",
    "TaskResult", "activity_row", "coverage_from_row", "fetch_tasks", "lane_shadow",
    "load_contract_activity_cursor", "parse_trades_page", "plan_fetch", "rest_trades_budget",
    "change_time", "restore_coverage_cursor", "session_request_ceiling", "start_rest_trades", "window_unknown_reason",
]
