"""Portal API serving under many readers (Nov 24, evidence/pipeline-concurrency-20261124/DESIGN.md section 3).

Every switch unset leaves the API as it was:

- `REALTIME_V2_API_READ_SLOTS` (1-32): database transaction slots and a fixed-size connection pool of the same size
  (unset: 4 slots, pool 1-4).
- `REALTIME_V2_API_SLOT_WAIT_SECONDS` (1-60): how long a read waits for a slot before the R91 503 (unset: 30).
- `REALTIME_V2_API_NO_PARALLEL_QUERY` (OFF / ON): ON runs every API transaction without parallel workers, so one
  portal read never takes several cores from the windows.
- `REALTIME_V2_API_REQUEST_LOG` (OFF / ON): ON writes one line per request with its total, database and slot-wait
  times.
- `REALTIME_V2_API_RESPONSE_CACHE` (OFF / ON): ON shares one stored answer between identical GET requests (single
  flight), and answers `If-None-Match` with 304.

What a stored answer is keyed by: the path, the query exactly as sent, and the PUBLICATION IDENTITY at the time of the
request (per product: cohort, session, status, release and cutoff, read at most once a second). A new release, a new
session or a status change therefore never meets an answer stored before it. Within one publication an answer still
has a life in seconds, because some reads also follow the clock or the stream (quotes, the forming bar, breadth
captures); that life is the freshness contract of those reads. The current pointers themselves are never stored.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import sys
import time
from collections import OrderedDict
from contextvars import ContextVar
import threading

from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import Response

READ_SLOTS_SWITCH = "REALTIME_V2_API_READ_SLOTS"
SLOT_WAIT_SWITCH = "REALTIME_V2_API_SLOT_WAIT_SECONDS"
NO_PARALLEL_QUERY_SWITCH = "REALTIME_V2_API_NO_PARALLEL_QUERY"
REQUEST_LOG_SWITCH = "REALTIME_V2_API_REQUEST_LOG"
RESPONSE_CACHE_SWITCH = "REALTIME_V2_API_RESPONSE_CACHE"

DEFAULT_READ_SLOTS = 4
DEFAULT_SLOT_WAIT_SECONDS = 30.0
RESPONSE_CACHE_MAXIMUM_BYTES = 256 * 1024 * 1024
RESPONSE_CACHE_MAXIMUM_BODY_BYTES = 16 * 1024 * 1024
# While one reader refreshes an answer that has just run out, the others keep getting it for at most this long.
RESPONSE_CACHE_STALE_SECONDS = 30.0
# The publication identity is read at most this often; a new release is seen by every reader within this time.
PUBLICATION_IDENTITY_SECONDS = 1.0
REQUEST_LOGGER_NAME = "realtime.portal.request"

# The per-request record the database wrapper adds to: slot wait, time inside transactions, transaction count.
REQUEST_STATS: ContextVar[dict | None] = ContextVar("realtime_portal_request_stats", default=None)


def _on_off(name, environ=None) -> bool:
    raw = (os.environ if environ is None else environ).get(name)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{name} must be OFF or ON, not {raw!r}")
    return value == "ON"


def read_slots(environ=None) -> int | None:
    """`REALTIME_V2_API_READ_SLOTS`: unset or blank keeps 4 slots and the 1-4 pool; 1-32 sets both."""
    raw = ((os.environ if environ is None else environ).get(READ_SLOTS_SWITCH) or "").strip()
    if not raw:
        return None
    if not raw.isdigit() or not 1 <= int(raw) <= 32:
        raise ValueError(f"{READ_SLOTS_SWITCH} must be a whole number from 1 to 32, not {raw!r}")
    return int(raw)


def slot_wait_seconds(environ=None) -> float | None:
    """`REALTIME_V2_API_SLOT_WAIT_SECONDS`: unset or blank keeps 30 s; 1-60 sets it."""
    raw = ((os.environ if environ is None else environ).get(SLOT_WAIT_SWITCH) or "").strip()
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        value = 0.0
    if not 1.0 <= value <= 60.0:
        raise ValueError(f"{SLOT_WAIT_SWITCH} must be from 1 to 60 seconds, not {raw!r}")
    return value


def no_parallel_query_enabled(environ=None) -> bool:
    return _on_off(NO_PARALLEL_QUERY_SWITCH, environ)


def request_log_enabled(environ=None) -> bool:
    return _on_off(REQUEST_LOG_SWITCH, environ)


def response_cache_enabled(environ=None) -> bool:
    return _on_off(RESPONSE_CACHE_SWITCH, environ)


def record_transaction(wait_seconds: float, held_seconds: float) -> None:
    """Called by the API database wrapper after each transaction; a no-op outside a logged request."""
    stats = REQUEST_STATS.get()
    if stats is not None:
        stats["tx"] += 1
        stats["slot_wait"] += wait_seconds
        stats["db"] += held_seconds


# Seconds an identical GET may share one answer inside one publication. Only reads whose answer is the same for every
# reader are listed; anything not matched is never stored. Never stored: the current pointers and readiness reads
# (/api/realtime/portal/current, /api/equity/notification-window, /api/equity/materialization-status,
# /api/realtime/health), POST queries, and any failure.
_TICKER = r"[A-Za-z0-9.\-]{1,16}"
RESPONSE_CACHE_POLICY = tuple((re.compile(pattern), seconds) for pattern, seconds in (
    (rf"^/api/stock/{_TICKER}/quote$", 10.0),
    (r"^/api/stocks/quotes$", 15.0),
    (rf"^/api/stock/{_TICKER}/workspace-publication$", 5.0),
    (rf"^/api/stock/{_TICKER}/chart/forming$", 10.0),
    (rf"^/api/stock/{_TICKER}/(chart|chart-patterns|price-channel|trade-setup/multi)$", 20.0),
    (r"^/api/stocks/session-bars$", 30.0),
    (rf"^/api/(equity/security|options/calendar|chart-patterns/ticker)/{_TICKER}$", 20.0),
    (rf"^/api/stock/{_TICKER}/sessions$", 30.0),
    (r"^/api/(trading-sessions|tickers/sessions|chart-patterns/sessions)$", 30.0),
    (r"^/api/(tickers|tickers/overview|tickers/setup-summary|tickers/workspace-publication|latest-price-date)$", 10.0),
    (r"^/api/scan/[a-z\-]+$", 10.0),
    (r"^/api/(stocks/context|stocks/market-conditions|sector-intelligence|market-regime|chart-patterns/scan)$", 10.0),
    (r"^/api/stocks/(alert-view|alert-eod-review)$", 10.0),
    (r"^/api/stocks/screening/(catalog|status)$", 10.0),
    (r"^/api/strategies/daily$", 10.0),
    (r"^/api/options/(flow|exposure|gamma|iv-summary)$", 10.0),
    (r"^/api/options/alerts/(datasets|schedule|detector-runs|evaluations)$", 10.0),
))
# Dec 1 (r202, REALTIME_V2_API_READ_CACHE_V2=ON): also stored. The Market Board is built from the retained Ticker
# Workspace summary and the members' stored daily / monthly bars (one bulk read per cohort and session), the same inputs
# as /api/stocks/market-conditions; its board is already kept per summary snapshot (market_board.MarketBoardReader).
READ_CACHE_V2_POLICY = tuple((re.compile(pattern), seconds) for pattern, seconds in (
    (r"^/api/stocks/market-board$", 10.0),
))

# Dec 1 (r202, READ_CACHE_V2=ON): what part of the publication identity (equity, options) a stored answer is keyed by.
# Checked per route of the policy (Dec 1): every /api/stock*, /api/tickers*, /api/scan, /api/chart-patterns,
# /api/strategies, /api/sector-intelligence, /api/market-regime, /api/latest-price-date, /api/equity/security and
# /api/options/calendar read is served from the Equity cohort (the cohort middleware names it) and reads Equity
# publications, bars or Stock Alerts only; /api/options/flow and /api/options/alerts/* read the Options release of the
# Options cohort, and /api/options/(exposure|gamma|iv-summary) the stored chain captures (no release; their life is
# their seconds, as before). A read listed here depends on both products and keeps both parts (none of the stored
# routes today; the index band reads Equity bars and an Options chain).
BOTH_PRODUCTS_READS = tuple(re.compile(pattern) for pattern in (
    r"^/api/stocks/index-band$",
))


def response_cache_seconds(method: str, path: str, query_items, *, read_cache_v2: bool = False) -> float | None:
    """How long this request's answer may be shared, or None when it is never stored."""
    if method != "GET":
        return None
    names = [key for key, _value in query_items]
    if len(names) != len(set(names)):
        return None  # a repeated parameter is read by the route in its own order: never share its answer
    for key, value in query_items:
        if key == "refresh" and value.strip().lower() in ("1", "true", "yes", "on"):
            return None
    for pattern, seconds in RESPONSE_CACHE_POLICY + (READ_CACHE_V2_POLICY if read_cache_v2 else ()):
        if pattern.match(path):
            return seconds
    return None


def publication_scope(path: str, published, options_read):
    """Dec 1 (r202, READ_CACHE_V2=ON): the part of `published` (the (equity, options) publication identity) an answer
    of `path` depends on, tagged with its product: an Options read (`options_read(path)`, the cohort middleware's own
    rule) by the Options publication, a read of BOTH_PRODUCTS_READS by both, any other by the Equity publication. An
    identity of another shape is kept whole."""
    if not isinstance(published, tuple) or len(published) != 2:
        return published
    if any(pattern.match(path) for pattern in BOTH_PRODUCTS_READS):
        return ("BOTH", published)
    if options_read(path):
        return ("OPTIONS", published[1])
    return ("EQUITY", published[0])


class SharedResponseCache:
    """Answers stored by request (path + sorted query), bounded by total bytes, oldest use evicted first."""

    def __init__(self, maximum_bytes: int = RESPONSE_CACHE_MAXIMUM_BYTES, clock=None):
        self._swept = 0.0
        self._entries: OrderedDict = OrderedDict()
        self._locks: dict = {}
        self._bytes = 0
        self._maximum_bytes = maximum_bytes
        self._clock = clock if clock is not None else (lambda: time.monotonic())

    @staticmethod
    def key(path: str, query_items, publication=None):
        return path, tuple(sorted(query_items)), publication

    def sweep(self) -> None:
        """Drops what has run out. Answers of an earlier publication are never asked for again, so nothing else
        would remove them before the byte bound."""
        now = self._clock()
        if now - self._swept < 30.0:
            return
        self._swept = now
        for key in [key for key, entry in self._entries.items() if entry["stale_until"] <= now]:
            self._drop(key)

    def get(self, key):
        """The stored answer while it is fresh."""
        entry = self._entries.get(key)
        if entry is None:
            return None
        now = self._clock()
        if entry["expires"] <= now:
            if entry["stale_until"] <= now:
                self._drop(key)
            return None
        self._entries.move_to_end(key)
        return entry

    def get_stale(self, key):
        """The answer that has just run out, for readers arriving while another reader is refreshing it."""
        entry = self._entries.get(key)
        if entry is None or entry["stale_until"] <= self._clock():
            return None
        return entry

    def put(self, key, body: bytes, headers: dict, seconds: float):
        if len(body) > RESPONSE_CACHE_MAXIMUM_BODY_BYTES:
            return None
        self.sweep()
        self._drop(key)
        now = self._clock()
        entry = dict(body=body, headers=headers, etag='W/"' + hashlib.sha256(body).hexdigest()[:32] + '"',
                     stored=now, expires=now + seconds,
                     stale_until=now + seconds + min(RESPONSE_CACHE_STALE_SECONDS, 3 * seconds))
        self._entries[key] = entry
        self._bytes += len(body)
        while self._bytes > self._maximum_bytes and self._entries:
            self._drop(next(iter(self._entries)))
        return entry

    def lock(self, key) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = self._locks[key] = asyncio.Lock()
        return lock

    def release(self, key, lock: asyncio.Lock) -> None:
        if not lock.locked() and self._locks.get(key) is lock and not getattr(lock, "_waiters", None):
            self._locks.pop(key, None)

    def _drop(self, key) -> None:
        entry = self._entries.pop(key, None)
        if entry is not None:
            self._bytes -= len(entry["body"])

    @property
    def stored_bytes(self) -> int:
        return self._bytes

    def __len__(self) -> int:
        return len(self._entries)


_PATH_TEMPLATES = (
    (re.compile(rf"^/api/stock/{_TICKER}(/|$)"), r"/api/stock/{T}\1"),
    (re.compile(rf"^/api/(equity/security|options/calendar|chart-patterns/ticker)/{_TICKER}$"), r"/api/\1/{T}"),
    (re.compile(r"^/api/options/(candidates|alerts/preview)/[^/]+$"), r"/api/options/\1/{id}"),
    (re.compile(r"^/api/realtime/(tickers|options-v2/projections)/[^/]+$"), r"/api/realtime/\1/{id}"),
)


def route_label(path: str) -> str:
    for pattern, replacement in _PATH_TEMPLATES:
        if pattern.match(path):
            return pattern.sub(replacement, path)
    return path


def _request_logger() -> logging.Logger:
    logger = logging.getLogger(REQUEST_LOGGER_NAME)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


class PublicationIdentity:
    """The publication identity, read at most once per PUBLICATION_IDENTITY_SECONDS. A failed read raises to every
    caller and is not kept."""

    def __init__(self, read, seconds: float = PUBLICATION_IDENTITY_SECONDS, clock=None):
        self._read, self._seconds = read, seconds
        self._clock = clock if clock is not None else (lambda: time.monotonic())
        self._guard = threading.Lock()
        self._value, self._until = None, None

    def current(self):
        with self._guard:
            now = self._clock()
            if self._until is None or now >= self._until:
                self._value = self._read()
                self._until = now + self._seconds
            return self._value


def install_serving(app, environ=None, publication_identity=None, options_read=None) -> dict:
    """Adds the response cache and the request log to the portal app when their switches are ON. Returns what was
    installed. With both switches unset nothing is added. `publication_identity` is a callable naming the current
    publication (hashable); without one, or while it cannot be read, no answer is stored or served from the store.
    Dec 1 (r202): with REALTIME_V2_API_READ_CACHE_V2=ON (read here; an invalid value refuses the start) and
    `options_read` (path -> whether it is an Options read) an answer is keyed by its own product's part of a two-part
    (equity, options) identity (`publication_scope`), and READ_CACHE_V2_POLICY is stored too."""
    from .read_cache_v2 import read_cache_v2_enabled

    cache_on, log_on = response_cache_enabled(environ), request_log_enabled(environ)
    cache_v2 = read_cache_v2_enabled(environ)
    installed = {"response_cache": cache_on, "request_log": log_on}
    if cache_on:
        if cache_v2:
            installed["read_cache_v2"] = True
        cache = SharedResponseCache()
        app.state.shared_response_cache = cache
        publication = None if publication_identity is None else PublicationIdentity(publication_identity)
        scoped = cache_v2 and options_read is not None

        @app.middleware("http")
        async def shared_response_cache(request: Request, call_next):
            items = request.query_params.multi_items()
            seconds = response_cache_seconds(request.method, request.url.path, items, read_cache_v2=cache_v2)
            if seconds is None or publication is None:
                return await call_next(request)
            try:
                published = await run_in_threadpool(publication.current)
            except Exception:  # noqa: BLE001 - the publication cannot be named: the route answers for itself
                return await call_next(request)
            if scoped:
                published = publication_scope(request.url.path, published, options_read)
            key = cache.key(request.url.path, items, published)
            entry = cache.get(key)
            state = "HIT"
            if entry is None:
                lock = cache.lock(key)
                if lock.locked():
                    # Another reader is already refreshing this answer: keep serving the one that just ran out.
                    entry = cache.get_stale(key)
                    if entry is not None:
                        state = "STALE"
            if entry is None:
                try:
                    async with lock:
                        entry = cache.get(key)  # another reader may have stored it while this one waited
                        if entry is None:
                            state = "MISS"
                            response = await call_next(request)
                            body = b"".join([chunk async for chunk in response.body_iterator])
                            headers = {name: value for name, value in response.headers.items()
                                       if name.lower() not in ("content-length", "transfer-encoding")}
                            if response.status_code != 200:
                                return Response(body, status_code=response.status_code, headers=headers)
                            entry = cache.put(key, body, headers, seconds)
                            if entry is None:  # too large to keep
                                return Response(body, status_code=200, headers=headers)
                finally:
                    cache.release(key, lock)
            stats = REQUEST_STATS.get()
            if stats is not None:
                stats["cache"] = state
            headers = dict(entry["headers"])
            headers["ETag"] = entry["etag"]
            headers["Cache-Control"] = "private, no-cache"
            headers["X-Realtime-Cache"] = state
            if request.headers.get("if-none-match") == entry["etag"]:
                headers.pop("content-type", None)
                return Response(status_code=304, headers=headers)
            return Response(entry["body"], status_code=200, headers=headers)

    if log_on:
        logger = _request_logger()

        @app.middleware("http")
        async def request_log(request: Request, call_next):
            if request.url.path == "/api/realtime/health":
                return await call_next(request)
            stats = dict(tx=0, slot_wait=0.0, db=0.0, cache="-")
            token = REQUEST_STATS.set(stats)
            started = time.perf_counter()
            status = 500
            try:
                response = await call_next(request)
                status = response.status_code
                return response
            finally:
                REQUEST_STATS.reset(token)
                logger.info(json.dumps(dict(
                    event="api_request", method=request.method, route=route_label(request.url.path), status=status,
                    ms=round((time.perf_counter() - started) * 1000, 1), db_ms=round(stats["db"] * 1000, 1),
                    slot_wait_ms=round(stats["slot_wait"] * 1000, 1), tx=stats["tx"], cache=stats["cache"],
                ), separators=(",", ":")))

    return installed
