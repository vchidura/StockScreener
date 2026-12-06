"""G106 X5 / RB10 (Nov 26 2026): bounded, persisted and pinned REST "as-of-cutoff" option quotes, in the Options window
role. Design: docs/g106/G106_REST_MARKS_AND_SUBSCRIBE_20261126.md section 2 and the X5 section of
docs/PERSONA_STRATEGY_DETECTOR_IMPLEMENTATION_PLAN.md.

The problem
- A package is priced at a cutoff mark: a streamed NBBO at or before the window's Options cutoff K and no more than 1 s
  old (`ADVANCED_NBBO_MAXIMUM_AGE_SECONDS`). A contract outside the bound set has no streamed quote, so RB5's REST
  activity can show that a live signal has participation on it (`needs_stream_promotion`) but it cannot be alerted.
- The chain snapshot's quote is no substitute: the capture runs ~92 s before K, its quotes are 43 / 98 / 186 s old at
  K (p10 / p50 / p90), none within 15 s (Nov 25).

What this module does (RECORD)
- After the window's first native assembly (which names RB5's `needs_stream_promotion` contracts) and before the native
  plan freezes, the window role builds the window's PROMOTION SET: the unbound legs of
    1. MONITORED: the legs of active packages of this cohort (created before K, not past their exit deadline) that the
       stream does not carry. Reserved first. (Before ON nothing can package an unbound contract, so this is empty in
       practice; the read is here so the reservation holds the day a REST-marked package exists.)
    2. NEEDS_STREAM_PROMOTION: RB5's contracts for this cutoff. OS participation packages one bought contract, so the
       request is that one leg.
    3. CHAIN_ONLY: the OS lanes' chain picks (`advanced_options_os_chain_price`, Nov 30 2026; REALTIME_V3_OS_CHAIN_PRICE,
       OFF = none). G106 RB9's picks would join here.
  Unique contracts across every unbound leg, capped (seed 20); a request is admitted whole or not at all, so 20
  contracts are never 20 two-leg packages. A leg the stream carries needs no REST quote and is not counted.
- For each contract: `GET /v3/quotes/{contract}?timestamp.lte=<K ns>&order=desc&sort=timestamp&limit=1`, at most 6 in
  flight, a per-window deadline (4 s from the step's start), every attempt (retries included) reserved in
  `rt.provider_request_ledger` under its own session scope (default 2,400 requests,
  `REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_SESSION_REQUEST_CEILING`, 100-5,000), charged to the shared 64,000 account
  ceiling. A 5xx is retried once (charged). A 429 stops scheduling at once. Budget, deadline and 429 exhaustion leave
  an explicit NOT_FETCHED_* outcome; a timeout leaves TIMEOUT. Nothing here waits on another window.
- A quote whose market time is after K is REJECTED_AFTER_CUTOFF (the query asks for <= K; this is the check). Receipt is
  always after K (the step does not run before K) and before the window's declared quote-evidence freeze.
- Every outcome is stored (`rt.option_rest_cutoff_quotes`, one row per contract, missing and failed ones too) and the
  window's selection pinned ONCE in the same transaction (`rt.option_rest_cutoff_quote_selections`: the quote ids, the
  policy, the promotion set, `freeze_at`). A window that already has a pin (a retry, another process, a restart) reads
  it and fetches nothing; every replay reads the quotes by the pinned ids. A later fetch can never change a pinned
  window.
- One `OPTIONS_REST_CUTOFF_QUOTES_RECORD` line per window: the promotion set, the fetch (requests, retries, statuses,
  stop reason, timings, budget) and the coverage: how many contracts have a valid quote within 1 / 5 / 15 s of K.
- The lanes, the native plan and every identity are untouched. The step never raises.

The cutoff mark rule (shared with ON)
- `cutoff_mark_reasons` is the stream's rule applied to a REST quote: market time at or before K and no more than the
  policy's maximum age before it (1 s, the stream's; the policy loader refuses any other value until a separately
  versioned REST-mark policy is evaluated), both sides positive, ask not below bid, both sizes positive, both exchanges.
- `rest_cutoff_mark` builds a mark labelled `REST_AS_OF_CUTOFF` from a PINNED quote only, its identity naming the pin.
- Cutoff eligibility, publication freshness and monitoring availability are separate checks:
  `rest_mark_publication_hold` keeps an alert on a REST mark unpublished, with explicit reasons, until the other two
  are established for it.

`REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES` (Options window role):
| OFF (default, unset, blank) | nothing: no file read, no SQL, no request, no line |
| RECORD | the above; needs REALTIME_V3_OS_ACTIVITY_INPUT and REALTIME_V3_OS_PARTICIPATION at RECORD or ON (RB5 names the
           contracts), migration 058, and the window role's provider key (POLYGON_API_KEY, supplied only through
           `run_realtime_v2_container.py --provider-key-file`) |
| ON | refused at the window service's start: NOT BUILT. Remaining: a REST mark evidence type beside the stream's
       `RealtimeQuoteEvidence` (which carries journal generation, stream session and offset a REST quote does not
       have), catalog validation of the unbound contract (instrument, contract and catalog version ids), lane admission
       and all-leg qualification on REST marks, the pin in the native input identity (with a discovery assembly before
       the freezing one), package evidence and publication with the freshness and monitoring checks above |
Anything else stops the window service at start.

G106 W1 (Dec 2 2026): `REALTIME_V3_REST_CUTOFF_MARK=RECORD` (`options_rest_cutoff_mark`, needs this switch at RECORD)
adds three sources after these (OS_PACKAGE_LEG, SIGNAL_ROUTE, O1_PACKAGE_LEG: the legs that block packages), skips only
legs with a fresh streamed mark, raises the unique-contract cap to its policy's 25 (within this policy's 30 requests a
window and the session ceiling) and writes one REST_CUTOFF_MARK_RECORD line after the pin. Unset / OFF: this step
exactly as above.

r207 route (Dec 4 2026) - the fetch's tail. Dec 3, the first session with W1's 25 requests a window (Dec 2: 0 or 1
request in 71 windows, so the step was ~0.004 s): the step took 0.17-0.27 s in 6 of 10 windows and 1.1-2.9 s in the
others, each time because ONE request of 25 answered late (0.8-2.9 s; the other 24 within 0.6 s). Six were in flight,
each worker thread kept its connection, nothing was retried and every answer was a 200: the step waits for its slowest
request, bounded only by the 3 s request timeout and the 4 s deadline, and 25 requests a window make a slow one likely.
`REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL` (Options window role; needs this switch at RECORD):
| OFF (default, unset, blank) | this step exactly as above (no new key, no new read) |
| RECORD | as OFF, and the line's `fetch.tail`: each request's latency, which requests would land after the tail budget
           (`REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL_SECONDS`, default 1.0, 0.5-3.5, from the fetch's start), the
           step time a cut would have given, and whether a slow request was its worker's first (a new connection) |
| ON | the fetch's deadline is the tail budget: nothing starts after it and a request in flight at it ends there as
       TIMEOUT (its connection's own timeout is the time left), so the step never waits past the budget. The request
       count never grows (a cut request is still one charged attempt; none is retried or repeated) |
Anything else, or RECORD / ON without this switch at RECORD, stops the window service at start.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence
from urllib.parse import quote as url_quote
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from .contracts import canonical_sha256

UTC = timezone.utc
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

SETTING = "REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES"
SETTING_EVENT = "OPTIONS_REST_CUTOFF_QUOTES_SETTING"
RECORD_EVENT = "OPTIONS_REST_CUTOFF_QUOTES_RECORD"
UNAVAILABLE_EVENT = "OPTIONS_REST_CUTOFF_QUOTES_UNAVAILABLE"
FAILED_FAULT = "OPTIONS_REST_CUTOFF_QUOTES_RECORD_FAILED"
SESSION_REQUEST_CEILING_ENV = "REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_SESSION_REQUEST_CEILING"
PROVIDER_KEY_ENV = "POLYGON_API_KEY"
VERSION = "options-rest-cutoff-quotes-record-v1"
CONSUMER = "REST_CUTOFF_QUOTES"
MARK_SOURCE = "REST_AS_OF_CUTOFF"
ENDPOINT_CLASS = "OPTIONS_QUOTES_AS_OF_CUTOFF"
BASE_URL = "https://api.massive.com"
POLICY_PATH = Path(__file__).resolve().parents[1] / "options" / "policies" / "options_rest_cutoff_quotes_v1.json"
TABLES = ("rt.option_rest_cutoff_quotes", "rt.option_rest_cutoff_quote_selections")
MIGRATION = "058_g106_option_rest_cutoff_quotes"
FAULT_SERVICE = "options-window"
LINE_BYTE_LIMIT = 15_000
READ_TIMEOUT_MS = 3_000
STORE_TIMEOUT = "10s"

SOURCE_MONITORED = "MONITORED"
SOURCE_PROMOTION = "NEEDS_STREAM_PROMOTION"
SOURCE_CHAIN_ONLY = "CHAIN_ONLY"
SOURCES = (SOURCE_MONITORED, SOURCE_PROMOTION, SOURCE_CHAIN_ONLY)

STATUS_OK = "OK"
STATUS_EMPTY = "EMPTY"
STATUS_AFTER_CUTOFF = "REJECTED_AFTER_CUTOFF"
STATUS_INVALID = "INVALID"
STATUS_TIMEOUT = "TIMEOUT"
STATUS_ERROR = "ERROR"
NOT_FETCHED_BUDGET = "NOT_FETCHED_BUDGET"
NOT_FETCHED_DEADLINE = "NOT_FETCHED_DEADLINE"
NOT_FETCHED_RATE_LIMIT = "NOT_FETCHED_RATE_LIMIT"
NOT_FETCHED_LATE_START = "NOT_FETCHED_LATE_START"
_STOP_STATUS = {"DEADLINE": NOT_FETCHED_DEADLINE, "WINDOW_REQUEST_CAP": NOT_FETCHED_BUDGET,
                "SESSION_BUDGET": NOT_FETCHED_BUDGET, "HTTP_429": NOT_FETCHED_RATE_LIMIT}

# Publication is a separate decision from cutoff eligibility (RB design section 2, row 5): an alert priced on a REST
# cutoff mark stays unpublished with these reasons until each check exists for REST-marked contracts.
HOLD_FRESHNESS = "REST_MARK_PUBLICATION_FRESHNESS_NOT_EVALUATED"
HOLD_MONITORING = "REST_MARK_MONITORING_UNAVAILABLE"
ON_NOT_BUILT = (
    f"{SETTING}=ON is not built (G106 X5): REST cutoff marks are not yet wired through catalog validation, lane "
    "admission, all-leg qualification, the native input identity, package evidence, publication freshness and "
    "monitoring availability; use RECORD"
)


# ---- the switch -------------------------------------------------------------------------------------------------------

class RestCutoffQuotesMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def parse_rest_cutoff_quotes_mode(raw: object) -> RestCutoffQuotesMode:
    if isinstance(raw, RestCutoffQuotesMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{SETTING} must be OFF, RECORD or ON, not {raw!r}")
    value = (raw or "").strip().upper() or RestCutoffQuotesMode.OFF.value
    try:
        return RestCutoffQuotesMode(value)
    except ValueError:
        raise ValueError(f"{SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def rest_cutoff_quotes_mode(environ: Mapping[str, str] | None = None) -> RestCutoffQuotesMode:
    """`REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    return parse_rest_cutoff_quotes_mode((os.environ if environ is None else environ).get(SETTING))


# ---- r207 route: the fetch's tail (REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL) --------------------------------------

TAIL_SETTING = "REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL"
TAIL_SECONDS_ENV = "REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL_SECONDS"
TAIL_VERSION = "options-rest-cutoff-quotes-tail-v1"
TAIL_SECONDS_DEFAULT = 1.0
TAIL_SECONDS_MINIMUM, TAIL_SECONDS_MAXIMUM = 0.5, 3.5
TAIL_SLOW_SECONDS = 0.5      # a request this slow is listed on the line
TAIL_LISTED = 8


class TailMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def tail_mode(environ: Mapping[str, str] | None = None) -> TailMode:
    """`REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    raw = (os.environ if environ is None else environ).get(TAIL_SETTING)
    value = (raw or "").strip().upper() or TailMode.OFF.value
    try:
        return TailMode(value)
    except ValueError:
        raise ValueError(f"{TAIL_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def tail_seconds(environ: Mapping[str, str] | None = None) -> float:
    """The tail budget from the fetch's start: `REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL_SECONDS`, unset = 1.0;
    a number of seconds in [0.5, 3.5] (inside the 4 s deadline and the live watcher's 3.5 s alarm), else it raises."""
    raw = (os.environ if environ is None else environ).get(TAIL_SECONDS_ENV)
    text = str(raw or "").strip()
    if not text:
        return TAIL_SECONDS_DEFAULT
    try:
        value = float(text)
    except ValueError:
        value = float("nan")
    if not (TAIL_SECONDS_MINIMUM <= value <= TAIL_SECONDS_MAXIMUM):  # NaN fails this too
        raise ValueError(f"{TAIL_SECONDS_ENV} must be a number of seconds in [{TAIL_SECONDS_MINIMUM}, "
                         f"{TAIL_SECONDS_MAXIMUM}], not {raw!r}")
    return round(value, 3)


def _tail_setting(environ: Mapping[str, str] | None) -> tuple[TailMode, float]:
    """(mode, budget) for a window; the start check refused anything invalid, so an error here is OFF. The budget is
    read only when the tail is RECORD or ON (r207 v2: OFF never parses it)."""
    try:
        mode = tail_mode(environ)
        return mode, (TAIL_SECONDS_DEFAULT if mode is TailMode.OFF else tail_seconds(environ))
    except ValueError:
        return TailMode.OFF, TAIL_SECONDS_DEFAULT


def tail_document(outcomes: Sequence["QuoteOutcome"], *, mode: TailMode, seconds: float, fetch_started_at: datetime,
                  fetch_seconds: float, worker_requests: Mapping[str, int] | None = None,
                  cutoff: datetime | None = None) -> dict:
    """The line's `fetch.tail` (RECORD / ON). Latency = receipt - request per answered attempt. RECORD: `would_cut` =
    the requests answered after the budget; ON: `cut` = the requests that ended at the budget (TIMEOUT) or never
    started (NOT_FETCHED_DEADLINE). `worker_request` = the request's place on its worker thread (1 = the thread's
    first, which opens the connection)."""
    deadline = fetch_started_at + timedelta(seconds=seconds)
    worker_requests = worker_requests or {}
    latencies, late, slow = [], [], []
    for outcome in outcomes:
        if not outcome.ledger_request_ids or outcome.requested_at is None or outcome.received_at is None:
            continue
        latency = (outcome.received_at - outcome.requested_at).total_seconds()
        latencies.append(latency)
        landed = (outcome.received_at - fetch_started_at).total_seconds()
        if outcome.received_at > deadline:
            late.append(outcome.contract_ticker)
        if latency >= TAIL_SLOW_SECONDS or outcome.status == STATUS_TIMEOUT:
            url = quotes_request(outcome.contract_ticker, cutoff)[0] if cutoff is not None else None
            slow.append({"contract": outcome.contract_ticker, "status": outcome.status,
                         "latency_s": round(latency, 3), "landed_after_fetch_start_s": round(landed, 3),
                         "attempt": outcome.attempts, "worker_request": worker_requests.get(url)})
    latencies.sort()

    def quantile(share: float):
        return None if not latencies else round(latencies[min(len(latencies) - 1, int(share * len(latencies)))], 3)

    slow.sort(key=lambda item: -item["latency_s"])
    document = {
        "mode": mode.value, "version": TAIL_VERSION, "budget_s": seconds,
        "latency_s": {"n": len(latencies), "p50": quantile(0.5), "p90": quantile(0.9),
                      "max": None if not latencies else round(latencies[-1], 3)},
        "slow": slow[:TAIL_LISTED], "slow_count": len(slow),
    }
    if mode is TailMode.ON:
        cut = [outcome.contract_ticker for outcome in outcomes
               if outcome.status in (STATUS_TIMEOUT, NOT_FETCHED_DEADLINE)]
        document.update(cut=len(cut), cut_contracts=cut[:TAIL_LISTED])
    else:
        document.update(would_cut=len(late), would_cut_contracts=late[:TAIL_LISTED],
                        fetch_seconds_if_cut=round(min(fetch_seconds, seconds), 3) if late else fetch_seconds)
    return document


# ---- the policy -------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class CutoffQuotePolicy:
    version: str
    sha256: str
    document: Mapping
    max_unique_contracts: int
    priority: tuple[str, ...]
    workers: int
    max_requests_per_window: int
    fetch_seconds: float
    request_timeout_seconds: float
    latest_start_after_cutoff_seconds: float
    response_byte_ceiling: int
    retry_statuses: frozenset
    retry_attempts: int
    stop_statuses: frozenset
    session_ceiling_default: int
    session_ceiling_minimum: int
    session_ceiling_maximum: int
    maximum_mark_age_seconds: int
    record_ages: tuple[int, ...]

    @property
    def accounted_response_bytes(self) -> int:
        return self.response_byte_ceiling + 1


def _whole_number(document: Mapping, name: str, low: int, high: int) -> int:
    value = document.get(name)
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"REST cutoff quote policy: {name} must be a whole number in [{low}, {high}], not {value!r}")
    return value


def policy_from_document(document: Mapping) -> CutoffQuotePolicy:
    """Validate the policy file. A broken file stops the window service at start, never a window."""
    from .advanced_options_mark_producer import ADVANCED_NBBO_MAXIMUM_AGE_SECONDS

    if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
        raise ValueError("REST cutoff quote policy: version is required")
    if document.get("applied") is not False:
        raise ValueError("REST cutoff quote policy: applied must be false (RECORD only)")
    promotion, fetch = document.get("promotion"), document.get("fetch")
    ceiling, mark = document.get("session_request_ceiling"), document.get("cutoff_mark")
    if not all(isinstance(item, Mapping) for item in (promotion, fetch, ceiling, mark)):
        raise ValueError("REST cutoff quote policy: promotion, fetch, session_request_ceiling, cutoff_mark are required")
    priority = tuple(str(value) for value in promotion.get("priority") or ())
    if priority != SOURCES:
        raise ValueError(f"REST cutoff quote policy: promotion.priority must be {list(SOURCES)}")
    retry = fetch.get("retry")
    if not isinstance(retry, Mapping):
        raise ValueError("REST cutoff quote policy: fetch.retry is required")
    statuses = retry.get("statuses")
    stops = fetch.get("stop_on_status")
    if (not isinstance(statuses, list) or not all(type(item) is int and 500 <= item <= 599 for item in statuses)
            or not isinstance(stops, list) or 429 not in stops
            or not all(type(item) is int and 400 <= item <= 599 for item in stops)):
        raise ValueError("REST cutoff quote policy: retry statuses must be 5xx and 429 must stop the fetch")
    # Keep the stream's 1 s cutoff mark until a separately versioned REST-mark policy is evaluated and enabled.
    maximum_age = _whole_number(mark, "maximum_age_seconds", 1, 3600)
    if maximum_age != ADVANCED_NBBO_MAXIMUM_AGE_SECONDS:
        raise ValueError(
            f"REST cutoff quote policy: cutoff_mark.maximum_age_seconds must be the stream's "
            f"{ADVANCED_NBBO_MAXIMUM_AGE_SECONDS} s; another age needs its own versioned policy")
    ages = document.get("record_ages_seconds")
    if (not isinstance(ages, list) or not ages or not all(type(item) is int and 1 <= item <= 3600 for item in ages)
            or maximum_age not in ages or sorted(set(ages)) != ages):
        raise ValueError("REST cutoff quote policy: record_ages_seconds must be ascending whole seconds incl. the mark age")
    minimum = _whole_number(ceiling, "minimum", 1, 100_000)
    maximum = _whole_number(ceiling, "maximum", minimum, 100_000)
    default = _whole_number(ceiling, "default", minimum, maximum)
    workers = _whole_number(fetch, "workers", 1, 6)
    contracts = _whole_number(promotion, "max_unique_contracts", 1, 100)
    requests = _whole_number(fetch, "max_requests_per_window", contracts, 400)
    fetch_seconds = _whole_number(fetch, "fetch_seconds", 1, 30)
    timeout = _whole_number(fetch, "request_timeout_seconds", 1, fetch_seconds)
    return CutoffQuotePolicy(
        version=str(document["version"]), sha256=canonical_sha256(dict(document)), document=dict(document),
        max_unique_contracts=contracts, priority=priority, workers=workers, max_requests_per_window=requests,
        fetch_seconds=float(fetch_seconds), request_timeout_seconds=float(timeout),
        latest_start_after_cutoff_seconds=float(_whole_number(fetch, "latest_start_after_cutoff_seconds", 1, 290)),
        response_byte_ceiling=_whole_number(fetch, "response_byte_ceiling", 1024, 2_000_000),
        retry_statuses=frozenset(statuses), retry_attempts=_whole_number(retry, "attempts", 1, 3),
        stop_statuses=frozenset(stops), session_ceiling_default=default, session_ceiling_minimum=minimum,
        session_ceiling_maximum=maximum, maximum_mark_age_seconds=maximum_age, record_ages=tuple(ages),
    )


_POLICY_CACHE: dict = {}


def load_policy(path: Path | str = POLICY_PATH) -> CutoffQuotePolicy:
    key = str(Path(path).resolve())
    cached = _POLICY_CACHE.get(key)
    if cached is None:
        cached = _POLICY_CACHE[key] = policy_from_document(json.loads(Path(path).read_text(encoding="utf-8")))
    return cached


def session_request_ceiling(policy: CutoffQuotePolicy, environ: Mapping[str, str] | None = None) -> int:
    raw = (os.environ if environ is None else environ).get(SESSION_REQUEST_CEILING_ENV)
    text = str(raw or "").strip()
    if not text:
        return policy.session_ceiling_default
    if not (text.isascii() and text.isdigit()) or not (
        policy.session_ceiling_minimum <= int(text) <= policy.session_ceiling_maximum
    ):
        raise ValueError(
            f"{SESSION_REQUEST_CEILING_ENV} must be a whole number of requests in "
            f"[{policy.session_ceiling_minimum}, {policy.session_ceiling_maximum}], not {raw!r}")
    return int(text)


def prepare_rest_cutoff_quotes(environ: Mapping[str, str] | None = None, *,
                               require_provider_key: bool = True) -> RestCutoffQuotesMode:
    """The window service's start check (raises when the setting cannot run). OFF: nothing is read. ON: refused (not
    built). RECORD: the policy file must load, the session ceiling be valid, RB5 must be on (it names the contracts) and
    the window role must hold the provider key (`require_provider_key`: the service itself; its health probe runs this
    check without the key file)."""
    environment = os.environ if environ is None else environ
    mode = rest_cutoff_quotes_mode(environment)
    # r207 route: the tail switch and its budget (unset: nothing to check); RECORD / ON need this switch at RECORD.
    tail = tail_mode(environment)
    if tail is not TailMode.OFF:   # r207 v2: the budget is parsed only when the tail runs (OFF / unset ignore it)
        tail_seconds(environment)
    if tail is not TailMode.OFF and mode is not RestCutoffQuotesMode.RECORD:
        raise ValueError(f"{TAIL_SETTING}={tail.value} needs {SETTING}=RECORD (it bounds that step's fetch)")
    if mode is RestCutoffQuotesMode.OFF:
        return mode
    if mode is RestCutoffQuotesMode.ON:
        raise ValueError(ON_NOT_BUILT)
    policy = load_policy()
    session_request_ceiling(policy, environment)
    from .advanced_options_activity_input import OS_ACTIVITY_INPUT_SETTING, OSActivityInputMode, os_activity_input_mode
    from .advanced_options_os_participation import OS_PARTICIPATION_SETTING, os_participation_mode

    if (os_activity_input_mode(environment) is OSActivityInputMode.OFF
            or os_participation_mode(environment).value == "OFF"):
        raise ValueError(f"{SETTING}={mode.value} needs {OS_ACTIVITY_INPUT_SETTING} and {OS_PARTICIPATION_SETTING} at "
                         "RECORD or ON (RB5 names the contracts that need a cutoff mark)")
    if require_provider_key and not str(environment.get(PROVIDER_KEY_ENV) or "").strip():
        raise ValueError(f"{SETTING}={mode.value} needs the window role's provider key: add "
                         "--provider-key-file /run/secrets/realtime_v2_provider_key and the realtime_v2_provider_key "
                         "secret to the Options window service")
    return mode


def _emit(event: str, document: Mapping[str, object]) -> None:
    text = json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))
    if len(event) + 1 + len(text.encode("utf-8")) > LINE_BYTE_LIMIT:
        trimmed = {key: value for key, value in document.items() if key not in ("contracts", "dropped")}
        trimmed["truncated"] = True
        text = json.dumps(trimmed, sort_keys=True, default=str, separators=(",", ":"))
    print(f"{event} {text}", file=sys.stderr, flush=True)


def log_rest_cutoff_quotes_setting(mode: RestCutoffQuotesMode, emit: Callable = _emit,
                                   environ: Mapping[str, str] | None = None) -> None:
    if mode is RestCutoffQuotesMode.OFF:
        return
    try:
        policy = load_policy()
        tail, budget = _tail_setting(environ)
        emit(SETTING_EVENT, {"mode": mode.value, "setting": SETTING, "version": VERSION, "applied": False,
                             "policy": policy.document, "policy_sha256": policy.sha256,
                             "session_request_ceiling": session_request_ceiling(policy, environ),
                             "mark_source": MARK_SOURCE, "consumer": CONSUMER,
                             # r207 route: only when the tail switch is not OFF (OFF: the line as before)
                             **({} if tail is TailMode.OFF else {"tail": {
                                 "mode": tail.value, "setting": TAIL_SETTING, "version": TAIL_VERSION,
                                 "budget_s": budget}})})
    except Exception:  # noqa: BLE001 - a setting line never stops the service (the start check already ran)
        pass


# ---- the promotion set (pure) -----------------------------------------------------------------------------------------

@dataclass(frozen=True)
class PromotionRequest:
    """One package a window would form: every required leg (bound or not), why, and how strongly it is wanted."""

    source: str
    key: str
    legs: tuple[str, ...]
    weight: int = 1
    ratio: float | None = None
    # r207 route (REALTIME_V3_REST_CUTOFF_MARK_FEED=RECORD only): the request's admission tier, ordered before the
    # source priority. Every request is tier 0 otherwise, so the order is the one before.
    tier: int = 0


@dataclass(frozen=True)
class PromotionSet:
    contracts: tuple[str, ...]                      # unique unbound legs, in admission order
    sources: Mapping[str, tuple[str, ...]]          # contract -> the sources that asked for it
    admitted: tuple[PromotionRequest, ...]
    dropped: tuple[tuple[PromotionRequest, str], ...]
    cap: int

    def document(self) -> dict:
        by_source: dict[str, int] = {}
        for request in self.admitted:
            by_source[request.source] = by_source.get(request.source, 0) + 1
        reasons: dict[str, int] = {}
        for _request, reason in self.dropped:
            reasons[reason] = reasons.get(reason, 0) + 1
        return {
            "cap": self.cap, "unique_contracts": len(self.contracts),
            "requests": len(self.admitted) + len(self.dropped), "admitted": len(self.admitted),
            "admitted_by_source": dict(sorted(by_source.items())), "dropped": dict(sorted(reasons.items())),
            "dropped_requests": [{"source": request.source, "key": request.key, "legs": list(request.legs),
                                  "reason": reason} for request, reason in self.dropped[:20]],
        }


def _ticker(value: object) -> str:
    return str(value or "").strip().upper()


def build_promotion_set(requests: Iterable[PromotionRequest], *, bound: Iterable[str], cap: int,
                        priority: Sequence[str] = SOURCES) -> PromotionSet:
    """The window's contracts that need a REST cutoff quote. A leg the stream carries (bound) is not fetched and not
    counted. Requests are merged per (source, legs), ordered by tier (r207 route; 0 for every request unless the W1
    feed v2 sets it), source priority, then weight, ratio and legs, and admitted whole while the unique unbound legs
    stay within `cap`: shared legs count once, across sources."""
    bound_set = {_ticker(value) for value in bound}
    merged: dict[tuple[str, tuple[str, ...]], PromotionRequest] = {}
    for request in requests:
        legs = tuple(dict.fromkeys(_ticker(leg) for leg in request.legs if _ticker(leg)))
        key = (str(request.source), legs)
        known = merged.get(key)
        tier = int(getattr(request, "tier", 0) or 0)
        if known is None:
            merged[key] = PromotionRequest(str(request.source), str(request.key), legs, int(request.weight),
                                           request.ratio, tier)
        else:
            ratios = [value for value in (known.ratio, request.ratio) if value is not None]
            merged[key] = PromotionRequest(known.source, min(known.key, str(request.key)), legs,
                                           known.weight + int(request.weight), max(ratios) if ratios else None,
                                           min(known.tier, tier))
    rank = {source: index for index, source in enumerate(priority)}
    ordered = sorted(merged.values(), key=lambda item: (
        item.tier, rank.get(item.source, len(rank)), -item.weight, -(item.ratio if item.ratio is not None else -1.0),
        item.legs, item.key))
    chosen: list[str] = []
    sources: dict[str, set[str]] = {}
    admitted: list[PromotionRequest] = []
    dropped: list[tuple[PromotionRequest, str]] = []
    for request in ordered:
        if request.source not in rank:
            dropped.append((request, "UNKNOWN_SOURCE"))
            continue
        if not request.legs:
            dropped.append((request, "NO_LEGS"))
            continue
        unbound = [leg for leg in request.legs if leg not in bound_set]
        if not unbound:
            dropped.append((request, "ALL_LEGS_STREAMED"))
            continue
        new = [leg for leg in unbound if leg not in chosen]
        if len(chosen) + len(new) > cap:
            dropped.append((request, "UNIQUE_CONTRACT_CAP"))
            continue
        chosen.extend(new)
        for leg in unbound:
            sources.setdefault(leg, set()).add(request.source)
        admitted.append(request)
    return PromotionSet(
        contracts=tuple(chosen),
        sources={leg: tuple(sorted(sources[leg], key=lambda value: rank.get(value, len(rank)))) for leg in chosen},
        admitted=tuple(admitted), dropped=tuple(dropped), cap=cap,
    )


def rb5_promotion_requests(cohort_id, cutoff: datetime) -> tuple[tuple[PromotionRequest, ...], dict]:
    """RB5's `needs_stream_promotion` contracts of this window, as the window's first native assembly left them
    (`advanced_options_activity_input` keeps the window's document in memory until its record line). OS participation
    packages one bought contract (`os_participation_package`), so each request is that one leg. Never raises."""
    try:
        from . import advanced_options_activity_input as activity

        state = getattr(activity, "_WINDOW", None) or {}
        key, document = state.get("key"), state.get("document")
        if not key or str(key[0]) != str(cohort_id) or key[1] != cutoff.isoformat() or not isinstance(document, Mapping):
            return (), {"status": "NO_RB5_DOCUMENT"}
        entries = [entry for entry in document.get("needs_stream_promotion") or () if _ticker(entry.get("contract"))]
        requests = tuple(
            PromotionRequest(SOURCE_PROMOTION, f"OS:{_ticker(entry['contract'])}", (_ticker(entry["contract"]),), 1,
                             None if entry.get("ratio") is None else float(entry["ratio"]))
            for entry in entries)
        count = int(document.get("needs_stream_promotion_count") or 0)
        return requests, {"status": str(document.get("status")), "count": count, "listed": len(entries),
                          "truncated": count > len(entries)}
    except Exception as error:  # noqa: BLE001
        return (), {"status": f"FAILED:{type(error).__name__}"}


def w2_activity_promotion_requests(
    cohort_id,
    cutoff: datetime,
    *,
    environ: Mapping[str, str] | None = None,
) -> tuple[tuple[PromotionRequest, ...], dict]:
    """W2 ON only: the shadow's non-bound O1/O3 legs join X5. OFF/RECORD make no request."""
    try:
        from .advanced_options_o3_activity_policy import (
            activity_promotion_requests,
            rest_activity_applied,
        )

        if not rest_activity_applied(environ):
            return (), {"status": "OFF"}
        return activity_promotion_requests(cohort_id, cutoff)
    except Exception as error:  # noqa: BLE001 - W2 never removes X5's existing requests
        return (), {"status": f"FAILED:{type(error).__name__}"}


def chain_only_requests(plan) -> tuple[tuple[PromotionRequest, ...], dict]:
    """The CHAIN_ONLY source (Nov 30 2026): the contracts the window's OS lanes asked a price for
    (`advanced_options_os_chain_price`, REALTIME_V3_OS_CHAIN_PRICE=RECORD): for a live OS signal without a streamed
    expression the chain contract the stock-only rule's seeds pick and its next strike out; for one with a streamed
    expression the next strike out. One leg a request, long legs weighted first; the builder ranks them after RB5's
    and drops what the cap does not hold. OFF (default): nothing. Never raises."""
    try:
        from . import advanced_options_os_chain_price as chain

        if chain.mode() == "OFF":
            return (), {"status": "OFF"}
        found = chain.window_requests(plan.control_plane.cohort_id, plan.cutoff)
        requests = tuple(PromotionRequest(SOURCE_CHAIN_ONLY, key, (_ticker(contract),), 2 if key.endswith(":L") else 1)
                         for key, contract in found)
        return requests, {"status": "OK", "requests": len(requests),
                          "long_legs": sum(1 for request in requests if request.weight == 2)}
    except Exception as error:  # noqa: BLE001
        return (), {"status": f"FAILED:{type(error).__name__}"}


MONITORED_LEGS_SQL = (
    "SELECT package.candidate_id::text AS candidate_id,leg.contract_ticker FROM rt.option_packages AS package "
    "JOIN rt.option_package_legs AS leg USING (candidate_id) "
    "WHERE package.cohort_id=%s AND package.created_at<%s AND package.entry_market_time>=%s "
    "AND package.entry_market_time<=%s AND (package.exit_deadline IS NULL OR package.exit_deadline>%s) "
    "ORDER BY package.candidate_id,leg.leg_index"
)


def monitored_requests_cursor(cursor, *, cohort_id, session_date: date, cutoff: datetime,
                              bound: Iterable[str]) -> tuple[PromotionRequest, ...]:
    """The active packages of this cohort (created before the cutoff, entered this session, not past their exit
    deadline) with a leg the stream does not carry: their legs are reserved first. Read-only."""
    session_start = datetime(session_date.year, session_date.month, session_date.day, tzinfo=UTC)
    cursor.execute(MONITORED_LEGS_SQL, (str(cohort_id), cutoff, session_start, cutoff, cutoff))
    legs: dict[str, list[str]] = {}
    for row in cursor.fetchall():
        candidate = str(row["candidate_id"] if isinstance(row, Mapping) else row[0])
        ticker = _ticker(row["contract_ticker"] if isinstance(row, Mapping) else row[1])
        legs.setdefault(candidate, []).append(ticker)
    bound_set = {_ticker(value) for value in bound}
    return tuple(
        PromotionRequest(SOURCE_MONITORED, f"PACKAGE:{candidate}", tuple(tickers), 1, None)
        for candidate, tickers in sorted(legs.items())
        if any(ticker not in bound_set for ticker in tickers))


# ---- one quote (pure) -------------------------------------------------------------------------------------------------

def to_ns(moment: datetime) -> int:
    delta = moment.astimezone(UTC) - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def from_ns(nanoseconds: int) -> datetime:
    return _EPOCH + timedelta(microseconds=nanoseconds // 1_000)


def quotes_request(contract_ticker: str, cutoff: datetime) -> tuple[str, dict[str, str]]:
    """The newest quote at or before the cutoff (the provider's historical quotes, descending, one row)."""
    return (f"{BASE_URL}/v3/quotes/{url_quote(contract_ticker, safe=':')}",
            {"timestamp.lte": str(to_ns(cutoff)), "order": "desc", "sort": "timestamp", "limit": "1"})


@dataclass
class QuoteOutcome:
    contract_ticker: str
    status: str = NOT_FETCHED_DEADLINE
    attempts: int = 0
    ledger_request_ids: list = field(default_factory=list)
    provider_request_id: str | None = None
    http_status: int | None = None
    sip_timestamp_ns: int | None = None
    sequence_number: int | None = None
    bid: Decimal | None = None
    ask: Decimal | None = None
    bid_size: int | None = None
    ask_size: int | None = None
    bid_exchange: int | None = None
    ask_exchange: int | None = None
    requested_at: datetime | None = None
    received_at: datetime | None = None
    response_bytes: int | None = None
    reason: str | None = None

    @property
    def quote_at(self) -> datetime | None:
        return None if self.sip_timestamp_ns is None else from_ns(self.sip_timestamp_ns)

    def as_row(self) -> dict:
        return {
            "contract_ticker": self.contract_ticker, "status": self.status, "sip_timestamp_ns": self.sip_timestamp_ns,
            "quote_at": self.quote_at, "bid": self.bid, "ask": self.ask, "bid_size": self.bid_size,
            "ask_size": self.ask_size, "bid_exchange": self.bid_exchange, "ask_exchange": self.ask_exchange,
            "received_at": self.received_at, "requested_at": self.requested_at,
        }


def _decimal(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def _integer(value) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def parse_quote_body(body: bytes, *, cutoff: datetime) -> dict:
    """One quotes response: {status, reason, provider_request_id, sip_timestamp_ns, ...}. OK = a quote at or before the
    cutoff with every field readable; EMPTY = no quote at or before it; REJECTED_AFTER_CUTOFF = the provider returned a
    later quote (kept for the record, never usable); INVALID = unreadable."""
    try:
        document = json.loads(body)
    except (ValueError, TypeError):
        return {"status": STATUS_INVALID, "reason": "UNREADABLE_JSON"}
    if not isinstance(document, Mapping):
        return {"status": STATUS_INVALID, "reason": "NOT_AN_OBJECT"}
    request_id = document.get("request_id")
    parsed: dict = {"provider_request_id": None if request_id is None else str(request_id)[:64]}
    results = document.get("results")
    if results is None or results == []:
        return {**parsed, "status": STATUS_EMPTY, "reason": None}
    if not isinstance(results, list) or not isinstance(results[0], Mapping):
        return {**parsed, "status": STATUS_INVALID, "reason": "RESULTS_NOT_A_LIST"}
    row = results[0]
    sip = _integer(row.get("sip_timestamp"))
    if sip is None or sip <= 0:
        return {**parsed, "status": STATUS_INVALID, "reason": "SIP_TIMESTAMP_UNREADABLE"}
    parsed.update(
        sip_timestamp_ns=sip, sequence_number=_integer(row.get("sequence_number")),
        bid=_decimal(row.get("bid_price")), ask=_decimal(row.get("ask_price")),
        bid_size=_integer(row.get("bid_size")), ask_size=_integer(row.get("ask_size")),
        bid_exchange=_integer(row.get("bid_exchange")), ask_exchange=_integer(row.get("ask_exchange")),
    )
    if sip > to_ns(cutoff):
        return {**parsed, "status": STATUS_AFTER_CUTOFF, "reason": "MARKET_TIME_AFTER_CUTOFF"}
    for name in ("bid_price", "ask_price", "bid_size", "ask_size"):
        if row.get(name) is not None and parsed[name.replace("_price", "")] is None:
            return {**parsed, "status": STATUS_INVALID, "reason": f"{name.upper()}_UNREADABLE"}
    return {**parsed, "status": STATUS_OK, "reason": None}


def quote_age_seconds(row: Mapping, cutoff: datetime) -> float | None:
    sip = row.get("sip_timestamp_ns")
    return None if sip is None else (to_ns(cutoff) - int(sip)) / 1e9


def cutoff_mark_reasons(row: Mapping, *, cutoff: datetime, maximum_age_seconds: float) -> tuple[str, ...]:
    """The stream's cutoff mark rule on a stored REST quote (empty = it can mark the contract at the cutoff)."""
    status = str(row.get("status"))
    if status != STATUS_OK:
        return (f"REST_QUOTE_{status}",)
    reasons = []
    age = quote_age_seconds(row, cutoff)
    if age is None or age < 0:
        reasons.append("REST_QUOTE_AFTER_CUTOFF")
    elif age > maximum_age_seconds:
        reasons.append("REST_QUOTE_STALE")
    bid, ask = row.get("bid"), row.get("ask")
    bid_size, ask_size = row.get("bid_size"), row.get("ask_size")
    if None in (bid, ask, bid_size, ask_size, row.get("bid_exchange"), row.get("ask_exchange")):
        reasons.append("REST_QUOTE_ONE_SIDED_OR_INVALID")
    elif bid <= 0 or ask <= 0 or ask < bid or int(bid_size) <= 0 or int(ask_size) <= 0:
        reasons.append("REST_QUOTE_CROSSED_OR_NONPOSITIVE")
    return tuple(reasons)


# ---- ON building blocks (pure; not wired: ON is refused at start) -----------------------------------------------------

@dataclass(frozen=True)
class RestCutoffMark:
    """A cutoff mark from a PINNED REST quote: a distinct mark source, never a streamed mark (no journal generation,
    stream session or offset), and its identity names the window's pin."""

    contract_ticker: str
    cutoff: datetime
    market_time: datetime
    observed_time: datetime
    bid: Decimal
    ask: Decimal
    midpoint: Decimal
    bid_size: int
    ask_size: int
    bid_exchange: int
    ask_exchange: int
    quote_id: UUID
    selection_sha256: str
    policy_sha256: str
    evidence_id: UUID
    payload_sha256: str
    mark_source: str = MARK_SOURCE


def rest_cutoff_mark(row: Mapping, *, cutoff: datetime, selection_sha256: str,
                     policy: CutoffQuotePolicy) -> tuple[RestCutoffMark | None, tuple[str, ...]]:
    """A mark only when the pinned quote meets the stream's rule at the policy's maximum age (1 s)."""
    reasons = cutoff_mark_reasons(row, cutoff=cutoff, maximum_age_seconds=policy.maximum_mark_age_seconds)
    if reasons:
        return None, reasons
    if row.get("quote_id") is None or row.get("received_at") is None or not selection_sha256:
        return None, ("REST_QUOTE_NOT_PINNED",)
    midpoint = (row["bid"] + row["ask"]) / Decimal(2)
    identity = {
        "mark_source": MARK_SOURCE, "consumer": CONSUMER, "policy_sha256": policy.sha256,
        "selection_sha256": selection_sha256, "quote_id": str(row["quote_id"]),
        "contract_ticker": _ticker(row["contract_ticker"]), "cutoff": cutoff,
    }
    payload = canonical_sha256({
        **identity, "sip_timestamp_ns": int(row["sip_timestamp_ns"]), "received_at": row["received_at"],
        "bid": row["bid"], "ask": row["ask"], "midpoint": midpoint, "bid_size": int(row["bid_size"]),
        "ask_size": int(row["ask_size"]), "bid_exchange": int(row["bid_exchange"]),
        "ask_exchange": int(row["ask_exchange"]),
    })
    return RestCutoffMark(
        contract_ticker=_ticker(row["contract_ticker"]), cutoff=cutoff, market_time=from_ns(int(row["sip_timestamp_ns"])),
        observed_time=row["received_at"], bid=row["bid"], ask=row["ask"], midpoint=midpoint,
        bid_size=int(row["bid_size"]), ask_size=int(row["ask_size"]), bid_exchange=int(row["bid_exchange"]),
        ask_exchange=int(row["ask_exchange"]), quote_id=UUID(str(row["quote_id"])), selection_sha256=selection_sha256,
        policy_sha256=policy.sha256,
        evidence_id=uuid5(NAMESPACE_URL, f"stockscreener:rest-cutoff-mark:{canonical_sha256(identity)}"),
        payload_sha256=payload,
    ), ()


def rest_mark_publication_hold(mark: RestCutoffMark | None, *, freshness_evaluated: bool = False,
                               monitoring_available: bool = False) -> tuple[str, ...]:
    """Cutoff eligibility does not imply publication: an alert on a REST cutoff mark stays unpublished with these
    reasons until freshness at publication and quote coverage for later monitoring are established for its contract.
    Neither check exists for REST-marked contracts yet, so the defaults hold."""
    if mark is None:
        return ()
    return tuple(reason for reason, held in ((HOLD_FRESHNESS, not freshness_evaluated),
                                              (HOLD_MONITORING, not monitoring_available)) if held)


# ---- the fetch (bounded; `http` on worker threads, the ledger on the caller's) ------------------------------------------

@dataclass(frozen=True)
class _Attempt:
    index: int
    attempt: int


@dataclass
class FetchReport:
    outcomes: list[QuoteOutcome]
    requests: int = 0
    retries: int = 0
    statuses: dict = field(default_factory=dict)
    stopped: str | None = None
    max_in_flight: int = 0
    not_started: int = 0


def _timeout(error: BaseException | None) -> bool:
    if error is None:
        return False
    try:
        from requests import Timeout

        if isinstance(error, Timeout):
            return True
    except Exception:  # noqa: BLE001
        pass
    return "Timeout" in type(error).__name__


def fetch_cutoff_quotes(
    contracts: Sequence[str],
    *,
    cutoff: datetime,
    http: Callable[[str, Mapping[str, str]], tuple],
    reserve: Callable[[Sequence[_Attempt]], Sequence[object]],
    finish: Callable[[Sequence[tuple]], None],
    clock: Callable[[], datetime],
    deadline: datetime,
    request_cap: int,
    workers: int,
    retry_statuses: frozenset = frozenset({500, 502, 503, 504}),
    retry_attempts: int = 2,
    stop_statuses: frozenset = frozenset({429}),
) -> FetchReport:
    """One as-of-cutoff quote per contract. `http(url, params)` -> (status, body, error, requested_at, received_at);
    `reserve(attempts)` -> one token per reserved attempt, in order (fewer = the session budget ended there);
    `finish([(token, attempt, outcome), ...])` closes the ledger rows. Scheduling stops at the deadline, the window's
    request cap, the session budget, and at once on a stop status (429): requests in flight finish, nothing new starts.
    A retry is a new, charged attempt and goes before any new first attempt."""
    outcomes = [QuoteOutcome(_ticker(ticker)) for ticker in contracts]
    report = FetchReport(outcomes)
    first: deque[_Attempt] = deque(_Attempt(index, 1) for index in range(len(outcomes)))
    retries: deque[_Attempt] = deque()
    in_flight: dict = {}
    workers = max(1, int(workers))

    def stop_reason() -> str | None:
        if clock() >= deadline:
            return "DEADLINE"
        if report.requests >= request_cap:
            return "WINDOW_REQUEST_CAP"
        return None

    def handle(attempt: _Attempt, response: tuple) -> QuoteOutcome:
        status, body, error, requested_at, received_at = response
        outcome = outcomes[attempt.index]
        key = str(status) if status is not None else (f"ERR:{type(error).__name__}" if error else "ERR")
        report.statuses[key] = report.statuses.get(key, 0) + 1
        outcome.attempts = attempt.attempt
        outcome.http_status = status
        outcome.requested_at, outcome.received_at = requested_at, max(received_at, requested_at)
        outcome.response_bytes = len(body or b"")
        if error is None and status == 200:
            parsed = parse_quote_body(body, cutoff=cutoff)
            for name in ("provider_request_id", "sip_timestamp_ns", "sequence_number", "bid", "ask", "bid_size",
                         "ask_size", "bid_exchange", "ask_exchange"):
                setattr(outcome, name, parsed.get(name))
            outcome.status, outcome.reason = parsed["status"], parsed.get("reason")
            return outcome
        if status in stop_statuses and report.stopped is None:
            report.stopped = f"HTTP_{status}"
        if _timeout(error):  # also a body read that timed out after a 200 header
            outcome.status, outcome.reason = STATUS_TIMEOUT, type(error).__name__
        elif status is not None and status != 200:
            outcome.status, outcome.reason = f"HTTP_{status}", None
        else:
            outcome.status, outcome.reason = STATUS_ERROR, None if error is None else type(error).__name__
        if status in retry_statuses and attempt.attempt < retry_attempts and report.stopped is None:
            retries.append(_Attempt(attempt.index, attempt.attempt + 1))
        return outcome

    with ThreadPoolExecutor(max_workers=workers) as pool:
        try:
            while True:
                while report.stopped is None and len(in_flight) < workers and (retries or first):
                    reason = stop_reason()
                    if reason is not None:
                        report.stopped = reason
                        break
                    room = min(workers - len(in_flight), request_cap - report.requests)
                    group: list[_Attempt] = []
                    while len(group) < room and (retries or first):
                        group.append(retries.popleft() if retries else first.popleft())
                    tokens = list(reserve(group))
                    if len(tokens) < len(group):
                        for attempt in reversed(group[len(tokens):]):
                            (retries if attempt.attempt > 1 else first).appendleft(attempt)
                        group = group[: len(tokens)]
                        report.stopped = "SESSION_BUDGET"
                    for token, attempt in zip(tokens, group):
                        outcomes[attempt.index].ledger_request_ids.append(token[0] if isinstance(token, tuple)
                                                                          else token)
                        url, params = quotes_request(outcomes[attempt.index].contract_ticker, cutoff)
                        in_flight[pool.submit(http, url, params)] = (token, attempt)
                    report.requests += len(group)
                    report.retries += sum(1 for attempt in group if attempt.attempt > 1)
                    report.max_in_flight = max(report.max_in_flight, len(in_flight))
                if not in_flight:
                    break
                done, _waiting = wait(in_flight, return_when=FIRST_COMPLETED)
                finished = []
                for future in done:
                    token, attempt = in_flight.pop(future)
                    try:
                        response = future.result()
                    except Exception as error:  # noqa: BLE001 - http is not expected to raise
                        now = clock()
                        response = (None, b"", error, now, now)
                    finished.append((token, attempt, handle(attempt, response)))
                finish(finished)
        finally:
            if in_flight:  # an error on the caller's thread: close the ledger rows of what was in flight
                leftover = []
                for future, (token, attempt) in list(in_flight.items()):
                    try:
                        response = future.result()
                    except Exception as error:  # noqa: BLE001
                        now = clock()
                        response = (None, b"", error, now, now)
                    leftover.append((token, attempt, handle(attempt, response)))
                in_flight.clear()
                try:
                    finish(leftover)
                except Exception:  # noqa: BLE001
                    pass
    stopped = report.stopped
    for attempt in list(retries) + list(first):
        report.not_started += 1
        outcome = outcomes[attempt.index]
        if outcome.attempts:  # a retry that did not start: the contract keeps its last answer
            continue
        outcome.status = _STOP_STATUS.get(stopped or "", NOT_FETCHED_DEADLINE)
        outcome.reason = stopped or "NOT_STARTED"
    return report


# ---- the store ----------------------------------------------------------------------------------------------------------

QUOTE_COLUMNS = (
    "session_date", "quote_id", "cohort_id", "cutoff", "window_id", "contract_ticker", "sources", "status", "attempts",
    "ledger_request_ids", "provider_request_id", "http_status", "sip_timestamp_ns", "quote_at", "sequence_number",
    "bid", "ask", "bid_size", "ask_size", "bid_exchange", "ask_exchange", "requested_at", "received_at",
    "response_bytes", "policy_sha256", "detail",
)
_SELECTION_COLUMNS = ("session_date,cohort_id,cutoff,consumer,window_id,policy_sha256,quote_ids::text[] AS quote_ids,"
                      "contract_tickers,selection_sha256,freeze_at,selected_at,detail")
SELECTION_SQL = (f"SELECT {_SELECTION_COLUMNS} FROM rt.option_rest_cutoff_quote_selections "
                 "WHERE session_date=%s AND cohort_id=%s AND cutoff=%s AND consumer=%s")
PIN_SQL = (
    "INSERT INTO rt.option_rest_cutoff_quote_selections (session_date,cohort_id,cutoff,consumer,window_id,"
    "policy_sha256,quote_ids,contract_tickers,selection_sha256,freeze_at,selected_at,detail) "
    "VALUES (%s,%s,%s,%s,%s,%s,%s::uuid[],%s::text[],%s,%s,clock_timestamp(),%s::jsonb) "
    "ON CONFLICT (session_date,cohort_id,cutoff,consumer) DO NOTHING"
)
QUOTES_BY_ID_SQL = (
    "SELECT quote_id::text AS quote_id,cutoff,contract_ticker,sources,status,attempts,sip_timestamp_ns,quote_at,"
    "sequence_number,bid,ask,bid_size,ask_size,bid_exchange,ask_exchange,requested_at,received_at,policy_sha256 "
    "FROM rt.option_rest_cutoff_quotes WHERE session_date=%s AND quote_id=ANY(%s::uuid[])"
)


def selection_sha256(*, session_date, cohort_id, cutoff: datetime, policy_sha256: str, contracts: Sequence[str],
                     quote_ids: Sequence[object], consumer: str = CONSUMER) -> str:
    return canonical_sha256({
        "consumer": consumer, "session_date": session_date, "cohort_id": str(cohort_id), "cutoff": cutoff,
        "policy_sha256": policy_sha256, "contracts": list(contracts), "quote_ids": [str(value) for value in quote_ids],
    })


def tables_missing_cursor(cursor) -> list[str]:
    cursor.execute("SELECT name FROM unnest(%s::text[]) AS name WHERE to_regclass(name) IS NULL", (list(TABLES),))
    return [str(row["name"] if isinstance(row, Mapping) else row[0]) for row in cursor.fetchall()]


def ensure_partitions_cursor(cursor, session_date: date) -> int:
    created = 0
    for name in TABLES:
        cursor.execute("SELECT rt.ensure_partitions(%s, %s)", (name, session_date))
        row = cursor.fetchone()
        created += int((next(iter(row.values())) if isinstance(row, Mapping) else row[0]) or 0)
    return created


def insert_quotes_cursor(cursor, rows: Sequence[Mapping]) -> None:
    if not rows:
        return
    from psycopg2.extras import execute_values

    template = "(" + ",".join(
        "%s::uuid[]" if name == "ledger_request_ids" else "%s::text[]" if name == "sources"
        else "%s::jsonb" if name == "detail" else "%s" for name in QUOTE_COLUMNS) + ")"
    execute_values(
        cursor, f"INSERT INTO rt.option_rest_cutoff_quotes ({','.join(QUOTE_COLUMNS)}) VALUES %s",
        [tuple(row[name] for name in QUOTE_COLUMNS) for row in rows], template=template, page_size=100)


def read_selection_cursor(cursor, *, session_date, cohort_id, cutoff: datetime, consumer: str = CONSUMER):
    cursor.execute(SELECTION_SQL, (session_date, str(cohort_id), cutoff, consumer))
    row = cursor.fetchone()
    if row is None:
        return None
    if not isinstance(row, Mapping):
        names = [item.strip().split(" AS ")[-1].split("::")[0] for item in _SELECTION_COLUMNS.split(",")]
        row = dict(zip(names, row))
    return dict(row)


@dataclass
class PinnedCutoffQuotes:
    status: str = "NOT_PINNED"
    selection_sha256: str | None = None
    policy_sha256: str | None = None
    freeze_at: datetime | None = None
    contracts: tuple[str, ...] = ()
    quotes: dict = field(default_factory=dict)   # contract -> stored row (with quote_id)
    error: str | None = None

    @property
    def usable(self) -> bool:
        return self.status == "OK"

    @property
    def identity(self) -> tuple:
        return (CONSUMER, self.policy_sha256, self.selection_sha256)


def read_pinned_cutoff_quotes_cursor(cursor, *, session_date, cohort_id, cutoff: datetime,
                                     consumer: str = CONSUMER) -> PinnedCutoffQuotes:
    """The window's pinned quotes, read by their stored ids (every assembly, restart and replay sees the same rows), in
    a savepoint under its own statement timeout. NOT_PINNED: no selection. PIN_INCONSISTENT: a selected row is missing,
    belongs to another contract or cutoff, or was received after the freeze. Never raises."""
    read = PinnedCutoffQuotes()
    try:
        cursor.execute("SAVEPOINT rest_cutoff_quotes")
    except Exception as error:  # noqa: BLE001
        read.status, read.error = f"READ_FAILED:{type(error).__name__}", str(error)[:160]
        return read
    try:
        cursor.execute("SHOW statement_timeout")
        row = cursor.fetchone()
        previous = next(iter(row.values())) if isinstance(row, Mapping) else row[0]
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{READ_TIMEOUT_MS}ms",))
        cursor.fetchone()
        head = read_selection_cursor(cursor, session_date=session_date, cohort_id=cohort_id, cutoff=cutoff,
                                     consumer=consumer)
        rows = []
        if head is not None and head["quote_ids"]:
            cursor.execute(QUOTES_BY_ID_SQL, (session_date, [str(value) for value in head["quote_ids"]]))
            rows = [dict(item) if isinstance(item, Mapping) else item for item in cursor.fetchall()]
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(previous),))
        cursor.fetchone()
        cursor.execute("RELEASE SAVEPOINT rest_cutoff_quotes")
    except Exception as error:  # noqa: BLE001
        try:
            cursor.execute("ROLLBACK TO SAVEPOINT rest_cutoff_quotes")
            cursor.execute("RELEASE SAVEPOINT rest_cutoff_quotes")
        except Exception:  # noqa: BLE001
            pass
        read.status = f"READ_FAILED:{type(error).__name__}"
        read.error = str(error).splitlines()[0][:160] if str(error) else None
        return read
    if head is None:
        return read
    read.selection_sha256, read.policy_sha256 = str(head["selection_sha256"]), str(head["policy_sha256"])
    read.freeze_at = head["freeze_at"]
    read.contracts = tuple(str(value) for value in head["contract_tickers"])
    by_id = {str(item["quote_id"]): item for item in rows if isinstance(item, Mapping)}
    consistent = len(by_id) == len(head["quote_ids"])
    for quote_id, ticker in zip(head["quote_ids"], read.contracts):
        stored = by_id.get(str(quote_id))
        if (stored is None or _ticker(stored["contract_ticker"]) != _ticker(ticker) or stored["cutoff"] != cutoff
                or (stored["received_at"] is not None and stored["received_at"] > read.freeze_at)):
            consistent = False
            continue
        read.quotes[_ticker(ticker)] = stored
    read.status = "OK" if consistent else "PIN_INCONSISTENT"
    return read


# ---- the window step --------------------------------------------------------------------------------------------------

def _now() -> datetime:
    return datetime.now(UTC)


def cutoff_quotes_budget(*, session_date: date, authorization_reference: str, provider_authorization_reference: str,
                         authorized_until: datetime, ceiling: int, policy: CutoffQuotePolicy):
    """This fetch's own session scope (a distinct quote budget), charged to the shared account ceiling."""
    from .acquisition_ledger import ProviderRequestLane
    from .provider_budget import (
        MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING, MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING, ProviderBudgetScope,
    )

    return ProviderBudgetScope(
        account_alias="MASSIVE_ADVANCED", session_date=session_date,
        authorization_reference=f"{authorization_reference}:REST_CUTOFF_QUOTES",
        provider_authorization_reference=provider_authorization_reference,
        expected_cost="G106 X5 as-of-cutoff option quotes for the window's promotion contracts",
        request_ceiling=ceiling, decoded_byte_ceiling=ceiling * policy.accounted_response_bytes,
        account_request_ceiling=MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
        account_decoded_byte_ceiling=MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
        lanes=frozenset({ProviderRequestLane.OPTIONS_ALIGNMENT}), authorized_until=authorized_until,
    )


_PROCESS: dict = {"unavailable_said": False, "partitions": set()}


def _coverage(outcomes: Sequence[QuoteOutcome], cutoff: datetime, policy: CutoffQuotePolicy) -> tuple[dict, list]:
    counts = {f"within_{age}s": 0 for age in policy.record_ages}
    listed, ages, failures = [], [], {}
    for outcome in outcomes:
        row = outcome.as_row()
        reasons = cutoff_mark_reasons(row, cutoff=cutoff, maximum_age_seconds=float("inf"))
        age = quote_age_seconds(row, cutoff) if outcome.status == STATUS_OK else None
        valid = not reasons
        if valid and age is not None:
            ages.append(age)
            for limit in policy.record_ages:
                if age <= limit:
                    counts[f"within_{limit}s"] += 1
        if outcome.status != STATUS_OK:
            failures[outcome.status] = failures.get(outcome.status, 0) + 1
        mark_reasons = cutoff_mark_reasons(row, cutoff=cutoff, maximum_age_seconds=policy.maximum_mark_age_seconds)
        spread = None
        if outcome.bid is not None and outcome.ask is not None and outcome.ask + outcome.bid > 0:
            spread = round(float((outcome.ask - outcome.bid) / ((outcome.ask + outcome.bid) / 2)), 4)
        listed.append({
            "contract": outcome.contract_ticker, "status": outcome.status, "reason": outcome.reason,
            "attempts": outcome.attempts, "age_s": None if age is None else round(age, 3),
            "bid": outcome.bid, "ask": outcome.ask, "spread_of_mid": spread,
            "cutoff_mark_1s": not mark_reasons, "mark_reasons": list(mark_reasons),
            "received_after_cutoff_s": (None if outcome.received_at is None
                                        else round((outcome.received_at - cutoff).total_seconds(), 3)),
        })
    ages.sort()
    summary = {
        "contracts": len(outcomes), "quoted": sum(1 for outcome in outcomes if outcome.status == STATUS_OK),
        "valid": len(ages), **counts,
        "cutoff_mark_eligible": sum(1 for item in listed if item["cutoff_mark_1s"]),
        "age_seconds": ({} if not ages else {"min": round(ages[0], 3), "p50": round(ages[len(ages) // 2], 3),
                                             "max": round(ages[-1], 3)}),
        "failures": dict(sorted(failures.items())),
    }
    return summary, listed


class _WindowStep:
    def __init__(self, provider, plan, *, window_id, environ, clock, transport_factory, emit, fault, policy, mode,
                 mark_context=None):
        self.provider, self.plan, self.window_id = provider, plan, window_id
        self.environ, self.clock, self.emit, self.fault = environ, clock, emit, fault
        self.transport_factory, self.policy, self.mode = transport_factory, policy, mode
        # G106 W1 (Dec 2): REALTIME_V3_REST_CUTOFF_MARK RECORD only (None = OFF: the step as before).
        self.mark_context = mark_context
        # r207 route: REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL (OFF: the fetch as before).
        self.tail_mode, self.tail_seconds = _tail_setting(environ)
        self.worker_requests: dict = {}
        control = plan.control_plane
        self.session_date, self.cohort_id, self.cutoff = control.session_date, control.cohort_id, plan.cutoff
        self.base = {"mode": mode.value, "version": VERSION, "policy_sha256": policy.sha256, "applied": False,
                     "session": str(self.session_date), "cutoff": self.cutoff.isoformat(),
                     "window_id": None if window_id is None else str(window_id), "consumer": CONSUMER}

    def line(self, document: Mapping) -> dict:
        record = {**self.base, **document}
        self.emit(RECORD_EVENT, record)
        return record

    def run(self) -> dict:
        from .database_access_v2 import APP_ROLE

        started_monotonic = time.monotonic()
        started = self.clock()
        after_cutoff = round((started - self.cutoff).total_seconds(), 3)
        if started < self.cutoff:
            # The as-of query is only meaningful after the cutoff; never pin a window from before it.
            return self.line({"status": "BEFORE_CUTOFF", "started_after_cutoff_s": after_cutoff})
        with self.provider.transaction(APP_ROLE, read_only=True, dict_cursor=True) as unit:
            missing = tables_missing_cursor(unit.cursor)
            existing = None if missing else read_selection_cursor(
                unit.cursor, session_date=self.session_date, cohort_id=self.cohort_id, cutoff=self.cutoff)
        if missing:
            if not _PROCESS["unavailable_said"]:
                _PROCESS["unavailable_said"] = True
                self.emit(UNAVAILABLE_EVENT, {**self.base, "reason": f"MIGRATION_{MIGRATION}_NOT_APPLIED",
                                              "missing": missing})
            return {"status": "UNAVAILABLE", "reason": f"MIGRATION_{MIGRATION}_NOT_APPLIED"}
        if existing is not None:
            # Pinned already (a retried attempt, another process, a restart): the stored selection is the window's.
            return self.line({"status": "KEPT", "pin": {
                "selection_sha256": existing["selection_sha256"], "freeze_at": existing["freeze_at"],
                "quotes": len(existing["quote_ids"]), "policy_sha256": existing["policy_sha256"]},
                "started_after_cutoff_s": after_cutoff, "seconds": round(time.monotonic() - started_monotonic, 3)})
        bound = tuple(_ticker(row.contract_ticker) for row in self.plan.enrollment.activity_selection.contracts)
        monitored, monitored_state = (), {"status": "OK"}
        try:
            with self.provider.transaction(APP_ROLE, read_only=True, dict_cursor=True) as unit:
                unit.cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{READ_TIMEOUT_MS}ms",))
                unit.cursor.fetchone()
                monitored = monitored_requests_cursor(unit.cursor, cohort_id=self.cohort_id,
                                                      session_date=self.session_date, cutoff=self.cutoff, bound=bound)
        except Exception as error:  # noqa: BLE001 - the reservation is then empty, said on the line
            monitored_state = {"status": f"READ_FAILED:{type(error).__name__}"}
        monitored_state["requests"] = len(monitored)
        promotion, rb5_state = rb5_promotion_requests(self.cohort_id, self.cutoff)
        chain_only, chain_state = chain_only_requests(self.plan)
        activity, activity_state = w2_activity_promotion_requests(
            self.cohort_id,
            self.cutoff,
            environ=self.environ,
        )
        # G106 W1 (Dec 2): REALTIME_V3_REST_CUTOFF_MARK=RECORD adds the contracts that block packages (OS / O1 debit
        # vertical legs, the stock-only chain picks, the RB9 route's kept-signal contracts) after X5's own sources,
        # within X5's caps, and skips only legs with a fresh streamed mark (a bound contract with a stale quote needs a
        # mark too). OFF (no context): exactly the set as before.
        documents = {
            "monitored": monitored_state,
            "rb5": rb5_state,
            "chain_only": chain_state,
            **({} if activity_state["status"] == "OFF" else {"w2_activity": activity_state}),
        }
        extra, set_bound, priority, cap = (), bound, self.policy.priority, self.policy.max_unique_contracts
        if self.mark_context is not None:
            extra, documents["rest_cutoff_mark"] = self.mark_context.feed_requests()
            set_bound, priority = tuple(self.mark_context.marked), self.mark_context.policy.priority
            cap = min(self.mark_context.policy.max_unique_contracts, self.policy.max_requests_per_window)
        if activity:
            priority = tuple(dict.fromkeys((*priority, "ACTIVITY_PROMOTION")))
        promotion_set = build_promotion_set((*monitored, *promotion, *chain_only, *extra, *activity), bound=set_bound,
                                            cap=cap, priority=priority)
        provider_budget = self.plan.control_plane.provider_budget
        ceiling = session_request_ceiling(self.policy, self.environ)
        budget = cutoff_quotes_budget(
            session_date=self.session_date, authorization_reference=provider_budget.authorization_reference,
            provider_authorization_reference=provider_budget.provider_authorization_reference,
            authorized_until=provider_budget.authorized_until, ceiling=ceiling, policy=self.policy)
        # r207 route v2: under the W1 feed v2 (REALTIME_V3_REST_CUTOFF_MARK_FEED=RECORD; its O1 detection ran above,
        # <= its 0.25 s budget) the fetch keeps its whole fetch_seconds: the deadline counts from here, so the step can
        # end at most that detection later than before, never with a shorter fetch. Otherwise from the step's start as
        # before.
        feed_v2 = getattr(getattr(self.mark_context, "feed", None), "value", None) == "RECORD"
        deadline_from = self.clock() if feed_v2 else started
        deadline = min(deadline_from + timedelta(seconds=self.policy.fetch_seconds), budget.authorized_until)
        late = (started - self.cutoff).total_seconds() > self.policy.latest_start_after_cutoff_seconds
        fetch_started = time.monotonic()
        tail_started_at = None
        if not promotion_set.contracts:
            report = FetchReport([])
        elif late or deadline <= deadline_from:
            report = FetchReport([QuoteOutcome(ticker, NOT_FETCHED_LATE_START if late else NOT_FETCHED_DEADLINE,
                                               reason="LATE_START" if late else "AFTER_AUTHORIZATION")
                                  for ticker in promotion_set.contracts])
        else:
            fetch_deadline = deadline
            if self.tail_mode is not TailMode.OFF:
                # r207 route: the tail budget runs from the fetch's start; ON makes it the fetch's deadline (never later
                # than X5's own), RECORD only measures against it.
                tail_started_at = self.clock()
                if self.tail_mode is TailMode.ON:
                    fetch_deadline = min(deadline, tail_started_at + timedelta(seconds=self.tail_seconds))
            report = self.fetch(promotion_set.contracts, budget=budget, deadline=fetch_deadline)
        fetch_seconds = round(time.monotonic() - fetch_started, 3)
        stored = self.store(promotion_set, report, budget=budget, documents=documents)
        coverage, listed = _coverage(report.outcomes, self.cutoff, self.policy)
        for item in listed:
            item["sources"] = list(promotion_set.sources.get(item["contract"], ()))
        receipts = [outcome.received_at for outcome in report.outcomes if outcome.received_at is not None]
        fetch_document = {
            "requests": report.requests, "retries": report.retries,
            "statuses": dict(sorted(report.statuses.items())), "stopped": report.stopped,
            "not_started": report.not_started, "max_in_flight": report.max_in_flight,
            "late_start": late, "started_after_cutoff_s": after_cutoff, "fetch_seconds": fetch_seconds,
            "deadline_after_cutoff_s": round((deadline - self.cutoff).total_seconds(), 3),
            "received_after_cutoff_s": ({} if not receipts else {
                "min": round((min(receipts) - self.cutoff).total_seconds(), 3),
                "max": round((max(receipts) - self.cutoff).total_seconds(), 3)})}
        if feed_v2:  # r207 route v2: only under the W1 feed v2 (otherwise no key)
            fetch_document["deadline_from"] = "FETCH_START"
            fetch_document["fetch_started_after_cutoff_s"] = round((deadline_from - self.cutoff).total_seconds(), 3)
        if self.tail_mode is not TailMode.OFF:  # r207 route: OFF adds no key
            fetch_document["tail"] = (
                {"mode": self.tail_mode.value, "version": TAIL_VERSION, "budget_s": self.tail_seconds,
                 "fetched": False} if tail_started_at is None else
                {**tail_document(report.outcomes, mode=self.tail_mode, seconds=self.tail_seconds,
                                 fetch_started_at=tail_started_at, fetch_seconds=fetch_seconds,
                                 worker_requests=self.worker_requests, cutoff=self.cutoff),
                 "deadline_after_cutoff_s": round(
                     (tail_started_at + timedelta(seconds=self.tail_seconds) - self.cutoff).total_seconds(), 3)})
        return self.line({
            "status": stored["status"], "pin": stored["pin"],
            "promotion": {**promotion_set.document(), "sources": documents,
                          "streamed_legs_skipped": sum(1 for _request, reason in promotion_set.dropped
                                                       if reason == "ALL_LEGS_STREAMED")},
            "fetch": fetch_document,
            "budget": {"window_request_cap": self.policy.max_requests_per_window, "session_request_ceiling": ceiling,
                       "session_requests_reserved": stored.get("session_requests_reserved"),
                       "account_request_ceiling": budget.effective_account_request_ceiling,
                       "scope_sha256": budget.sha256},
            "coverage": coverage, "contracts": listed,
            "store_seconds": stored.get("seconds"), "seconds": round(time.monotonic() - started_monotonic, 3),
        })

    def fetch(self, contracts: Sequence[str], *, budget, deadline: datetime) -> FetchReport:
        from .acquisition_ledger import (
            PriceBasis, ProviderRequestCompletion, ProviderRequestLane, ProviderRequestOutcome,
            ProviderRequestReservation, ProviderRequestState, RequestCompleteness, finish_provider_request_cursor,
        )
        from .database_access_v2 import APP_ROLE
        from .options_rest_trades import SessionPool
        from .provider_budget import ProviderBudgetExceeded, reserve_coordinated_provider_request_cursor

        api_key = str((os.environ if self.environ is None else self.environ).get(PROVIDER_KEY_ENV) or "").strip()
        if not api_key:
            raise RuntimeError("the window role has no provider key")  # the start check refuses this; never logged
        transport_factory = self.transport_factory
        if transport_factory is None:
            from options.data.polygon_http import SingleAttemptPolygonHttpTransport as transport_factory
        tickers = [_ticker(value) for value in contracts]
        window_uuid = None if self.window_id is None else UUID(str(self.window_id))

        def reserve(attempts):
            tokens = []
            with self.provider.transaction(APP_ROLE) as unit:
                for attempt in attempts:
                    reserved_at = self.clock()
                    url, params = quotes_request(tickers[attempt.index], self.cutoff)
                    reservation = ProviderRequestReservation(
                        request_id=uuid4(), account_alias=budget.account_alias,
                        lane=ProviderRequestLane.OPTIONS_ALIGNMENT, endpoint_class=ENDPOINT_CLASS,
                        request_sha256=canonical_sha256({
                            "policy": self.policy.sha256, "cohort": str(self.cohort_id), "cutoff": self.cutoff,
                            "contract": tickers[attempt.index], "attempt": attempt.attempt, "url": url,
                            "params": params, "window": None if window_uuid is None else str(window_uuid),
                        }),
                        reserved_at=reserved_at, attempt=attempt.attempt, cohort_id=UUID(str(self.cohort_id)),
                        window_id=window_uuid,
                    )
                    unit.cursor.execute("SAVEPOINT rest_cutoff_quote_reservation")
                    try:
                        reserve_coordinated_provider_request_cursor(
                            unit.cursor, budget, reservation,
                            reserved_response_bytes=self.policy.accounted_response_bytes, account_wide=True)
                    except ProviderBudgetExceeded:
                        unit.cursor.execute("ROLLBACK TO SAVEPOINT rest_cutoff_quote_reservation")
                        break
                    unit.cursor.execute("RELEASE SAVEPOINT rest_cutoff_quote_reservation")
                    tokens.append((reservation.request_id, reserved_at))
            return tokens

        def finish(finished):
            if not finished:
                return
            with self.provider.transaction(APP_ROLE) as unit:
                for (request_id, reserved_at), _attempt, outcome in finished:
                    ok = outcome.status in (STATUS_OK, STATUS_EMPTY)
                    ledger_outcome = (
                        ProviderRequestOutcome.OK if ok
                        else ProviderRequestOutcome.TIMEOUT if outcome.status == STATUS_TIMEOUT
                        else ProviderRequestOutcome.HTTP_429 if outcome.http_status == 429
                        else ProviderRequestOutcome.HTTP_ERROR if outcome.http_status not in (None, 200)
                        else ProviderRequestOutcome.INVALID
                    )
                    completed = max(outcome.received_at or self.clock(), reserved_at)
                    finish_provider_request_cursor(
                        unit.cursor, request_id,
                        ProviderRequestCompletion(
                            state=ProviderRequestState.COMPLETE if ok else ProviderRequestState.FAILED,
                            started_at=reserved_at, completed_at=completed, outcome=ledger_outcome,
                            http_status=outcome.http_status, response_bytes=outcome.response_bytes,
                            row_count=(1 if outcome.status == STATUS_OK else 0) if ok else None,
                            pages_fetched=int(outcome.http_status is not None), requested_to=self.cutoff,
                            price_basis=PriceBasis.NOT_APPLICABLE,
                            completeness=RequestCompleteness.COMPLETE if ok else RequestCompleteness.INCOMPLETE,
                            failure_code=None if ok else str(outcome.status)[:64],
                        ),
                    )

        sessions = SessionPool()
        # r207 route (the tail switch not OFF): each request's place on its worker thread (1 = the thread's first, which
        # opens its kept connection); OFF records nothing.
        worker = threading.local() if self.tail_mode is not TailMode.OFF else None

        def http(url, params):
            transport = None
            if worker is not None:
                worker.requests = getattr(worker, "requests", 0) + 1
                self.worker_requests[url] = worker.requests
            requested = self.clock()
            try:
                transport = transport_factory(api_key, maximum_response_bytes=self.policy.response_byte_ceiling,
                                              deadline=deadline, clock=self.clock, session_factory=sessions.session,
                                              timeout_seconds=self.policy.request_timeout_seconds)
                response = transport.get(url, params)
                return response.status_code, response.body, None, requested, self.clock()
            except Exception as error:  # noqa: BLE001 - one request never stops the window
                return getattr(transport, "http_status", None), b"", error, requested, self.clock()

        try:
            return fetch_cutoff_quotes(
                tickers, cutoff=self.cutoff, http=http, reserve=reserve, finish=finish, clock=self.clock,
                deadline=deadline, request_cap=self.policy.max_requests_per_window, workers=self.policy.workers,
                retry_statuses=self.policy.retry_statuses, retry_attempts=self.policy.retry_attempts,
                stop_statuses=self.policy.stop_statuses)
        finally:
            sessions.close()

    def store(self, promotion_set: PromotionSet, report: FetchReport, *, budget, documents: Mapping) -> dict:
        """The quote rows and the window's pin in one transaction: the pin exists with its rows or not at all. A pin
        another process stored first stays the window's (our rows are kept as unselected evidence)."""
        from .database_access_v2 import APP_ROLE
        from .provider_budget import provider_budget_status_cursor

        since = time.monotonic()
        if self.session_date not in _PROCESS["partitions"]:
            try:
                with self.provider.transaction(APP_ROLE) as unit:
                    ensure_partitions_cursor(unit.cursor, self.session_date)
                _PROCESS["partitions"].add(self.session_date)
            except Exception:  # noqa: BLE001 - the migration and the maintenance loop create them ahead
                pass
        quote_ids = [uuid4() for _ in report.outcomes]
        rows = []
        for quote_id, outcome in zip(quote_ids, report.outcomes):
            rows.append({
                "session_date": self.session_date, "quote_id": str(quote_id), "cohort_id": str(self.cohort_id),
                "cutoff": self.cutoff, "window_id": None if self.window_id is None else str(self.window_id),
                "contract_ticker": outcome.contract_ticker,
                "sources": list(promotion_set.sources.get(outcome.contract_ticker, (SOURCE_PROMOTION,))),
                "status": outcome.status, "attempts": len(outcome.ledger_request_ids),
                "ledger_request_ids": [str(value) for value in outcome.ledger_request_ids],
                "provider_request_id": outcome.provider_request_id, "http_status": outcome.http_status,
                "sip_timestamp_ns": outcome.sip_timestamp_ns, "quote_at": outcome.quote_at,
                "sequence_number": outcome.sequence_number, "bid": outcome.bid, "ask": outcome.ask,
                "bid_size": outcome.bid_size, "ask_size": outcome.ask_size, "bid_exchange": outcome.bid_exchange,
                "ask_exchange": outcome.ask_exchange,
                "requested_at": outcome.requested_at if outcome.ledger_request_ids else None,
                "received_at": outcome.received_at if outcome.ledger_request_ids else None,
                "response_bytes": outcome.response_bytes if outcome.ledger_request_ids else None,
                "policy_sha256": self.policy.sha256,
                "detail": json.dumps({"reason": outcome.reason, "version": VERSION}, sort_keys=True),
            })
        contracts = [outcome.contract_ticker for outcome in report.outcomes]
        # The declared quote-evidence freeze: after every receipt, before anything reads the selection.
        freeze_at = max([self.clock(), *(outcome.received_at for outcome in report.outcomes
                                         if outcome.received_at is not None and outcome.ledger_request_ids)])
        digest = selection_sha256(session_date=self.session_date, cohort_id=self.cohort_id, cutoff=self.cutoff,
                                  policy_sha256=self.policy.sha256, contracts=contracts, quote_ids=quote_ids)
        detail = {"version": VERSION, "promotion": promotion_set.document(), "sources": dict(documents),
                  "fetch": {"requests": report.requests, "retries": report.retries, "stopped": report.stopped,
                            "statuses": dict(sorted(report.statuses.items()))},
                  "budget_scope_sha256": budget.sha256}
        with self.provider.transaction(APP_ROLE) as unit:
            cursor = unit.cursor
            cursor.execute(f"SET LOCAL statement_timeout = '{STORE_TIMEOUT}'")
            insert_quotes_cursor(cursor, rows)
            cursor.execute(PIN_SQL, (self.session_date, str(self.cohort_id), self.cutoff, CONSUMER,
                                     None if self.window_id is None else str(self.window_id), self.policy.sha256,
                                     [str(value) for value in quote_ids], contracts, digest, freeze_at,
                                     json.dumps(detail, sort_keys=True, default=str)))
            pinned = bool(cursor.rowcount)
            reserved = provider_budget_status_cursor(cursor, budget).requests_reserved if report.requests else None
        return {"status": "PINNED" if pinned else "PIN_LOST_TO_EARLIER", "session_requests_reserved": reserved,
                "pin": {"selection_sha256": digest if pinned else None, "freeze_at": freeze_at.isoformat(),
                        "quotes": len(quote_ids)},
                "seconds": round(time.monotonic() - since, 3)}


def _rest_cutoff_mark_context(provider, plan, preflight, environ, clock):
    """W1 RECORD/ON feed context. OFF and before-cutoff return without reading."""
    try:
        from .options_rest_cutoff_mark import (
            FeedMode, RestCutoffMarkMode, feed_mode_or_off, rest_cutoff_mark_mode, window_context,
        )

        mark_mode = rest_cutoff_mark_mode(environ)
        if mark_mode is RestCutoffMarkMode.OFF or clock() < plan.cutoff:
            return None
        # r207 route: REALTIME_V3_REST_CUTOFF_MARK_FEED=RECORD orders the feed by tier (OFF: the call as before).
        feed = feed_mode_or_off(environ)
        return window_context(provider, plan, preflight, mode=mark_mode,
                              **({} if feed is FeedMode.OFF else {"feed": feed}))
    except Exception:  # noqa: BLE001 - the mark record is evidence only; X5 runs as before
        return None


def run_window_rest_cutoff_quotes(provider, plan, *, window_id=None, environ: Mapping[str, str] | None = None,
                                  clock: Callable[[], datetime] = _now, transport_factory=None,
                                  emit: Callable = _emit, fault: Callable | None = None,
                                  preflight=None) -> dict | None:
    """The window's step, after its first native assembly and before its plan freezes. OFF: None at once (nothing read,
    nothing fetched, no line). RECORD: fetch, store, pin, one line; the window and its lanes unchanged. Never raises.
    `preflight` (the first assembly) feeds REALTIME_V3_REST_CUTOFF_MARK=RECORD (OFF: not read)."""
    try:
        mode = rest_cutoff_quotes_mode(environ)
    except ValueError:
        return None  # the window service refused an invalid value at start
    if mode is RestCutoffQuotesMode.OFF:
        return None
    started = time.monotonic()
    try:
        policy = load_policy()
        if mode is RestCutoffQuotesMode.ON:  # refused at start; never acts if reached
            emit(RECORD_EVENT, {"mode": mode.value, "status": "ON_NOT_BUILT", "applied": False,
                                "cutoff": plan.cutoff.isoformat(), "window_id": None if window_id is None
                                else str(window_id)})
            return {"status": "ON_NOT_BUILT"}
        mark_context = _rest_cutoff_mark_context(provider, plan, preflight, environ, clock)
        step = _WindowStep(provider, plan, window_id=window_id, environ=environ, clock=clock,
                           transport_factory=transport_factory, emit=emit, fault=fault, policy=policy, mode=mode,
                           mark_context=mark_context)
        record = step.run()
        if mark_context is not None:  # G106 W1: one REST_CUTOFF_MARK_RECORD line after the pin; never raises
            from .options_rest_cutoff_mark import record_window

            record_window(mark_context, provider, plan, window_id=window_id, x5=record, emit=emit)
        return {"status": record.get("status"), "pin": record.get("pin"),
                "coverage": record.get("coverage"), "fetch": record.get("fetch")}
    except Exception as error:  # noqa: BLE001 - the step never fails a window
        detail = f"{type(error).__name__}: {str(error).splitlines()[0] if str(error) else ''}"[:300]
        try:
            emit(RECORD_EVENT, {"mode": mode.value, "status": "FAILED", "error": detail, "applied": False,
                                "cutoff": getattr(plan, "cutoff", None), "version": VERSION,
                                "window_id": None if window_id is None else str(window_id),
                                "seconds": round(time.monotonic() - started, 3)})
        except Exception:  # noqa: BLE001
            pass
        try:
            from .fault_journal import emit_fault

            (fault or emit_fault)(
                kind=FAILED_FAULT, severity="DEGRADED", recoverable=True, action="SKIP_WINDOW",
                service=FAULT_SERVICE, key=type(error).__name__,
                message=f"REST cutoff quotes failed at {getattr(plan, 'cutoff', None)}: {detail}"[:300],
                context={"window_id": None if window_id is None else str(window_id)})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "FAILED", "reason": detail[:160]}


__all__ = [
    "CONSUMER", "CutoffQuotePolicy", "FetchReport", "MARK_SOURCE", "PinnedCutoffQuotes", "PromotionRequest",
    "PromotionSet", "QuoteOutcome", "RECORD_EVENT", "RestCutoffMark", "RestCutoffQuotesMode", "SETTING",
    "build_promotion_set", "chain_only_requests", "cutoff_mark_reasons", "cutoff_quotes_budget",
    "fetch_cutoff_quotes", "load_policy", "log_rest_cutoff_quotes_setting", "monitored_requests_cursor",
    "parse_quote_body", "parse_rest_cutoff_quotes_mode", "policy_from_document", "prepare_rest_cutoff_quotes",
    "quote_age_seconds", "quotes_request", "rb5_promotion_requests", "read_pinned_cutoff_quotes_cursor",
    "rest_cutoff_mark", "rest_cutoff_quotes_mode", "rest_mark_publication_hold", "run_window_rest_cutoff_quotes",
    "selection_sha256", "session_request_ceiling", "w2_activity_promotion_requests",
    "TAIL_SETTING", "TAIL_SECONDS_ENV", "TailMode", "tail_document", "tail_mode", "tail_seconds",
]
