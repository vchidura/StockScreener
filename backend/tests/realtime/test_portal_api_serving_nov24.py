"""Nov 24 serving (evidence/pipeline-concurrency-20261124/DESIGN.md section 3): the quote read by instrument, the
read-slot settings, the request log, the shared response cache with single flight and 304, and the two batch routes.
Every switch unset leaves the API as it was."""
import json
import logging
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from realtime import portal_api_serving as serving
from realtime.database_access import RealtimeDatabaseRole
from realtime.portal_api import PortalReadCapacityTimeout, RealtimePortalRepositories, create_realtime_portal_app
from realtime.ticker_repository import (
    QUOTE_BY_INSTRUMENT_SWITCH, STORE_QUOTE_BY_INSTRUMENT_SQL, RealtimeTickerWorkspaceRepository,
    quote_by_instrument_enabled,
)
from scripts.run_realtime_v2_portal_api import V2ApiDatabase

NOW = datetime(2026, 11, 23, 15, 0, tzinfo=timezone.utc)
COHORT = UUID("46c22d1b-b5c6-5644-9144-a01e54f2c188")
SWITCHES = (serving.READ_SLOTS_SWITCH, serving.SLOT_WAIT_SWITCH, serving.NO_PARALLEL_QUERY_SWITCH,
            serving.REQUEST_LOG_SWITCH, serving.RESPONSE_CACHE_SWITCH, QUOTE_BY_INSTRUMENT_SWITCH)


@pytest.fixture(autouse=True)
def _switches_unset(monkeypatch):
    for name in SWITCHES:
        monkeypatch.delenv(name, raising=False)


# ---- switches

def test_unset_switches_keep_todays_values():
    assert serving.read_slots({}) is None and serving.slot_wait_seconds({}) is None
    assert not serving.no_parallel_query_enabled({}) and not serving.request_log_enabled({})
    assert not serving.response_cache_enabled({}) and not quote_by_instrument_enabled({})
    assert (serving.DEFAULT_READ_SLOTS, serving.DEFAULT_SLOT_WAIT_SECONDS) == (4, 30.0)


@pytest.mark.parametrize("name,read,bad", [
    (serving.READ_SLOTS_SWITCH, serving.read_slots, ("0", "33", "eight", "-1")),
    (serving.SLOT_WAIT_SWITCH, serving.slot_wait_seconds, ("0", "61", "soon")),
    (serving.NO_PARALLEL_QUERY_SWITCH, serving.no_parallel_query_enabled, ("YES", "1")),
    (serving.REQUEST_LOG_SWITCH, serving.request_log_enabled, ("TRUE",)),
    (serving.RESPONSE_CACHE_SWITCH, serving.response_cache_enabled, ("RECORD",)),
    (QUOTE_BY_INSTRUMENT_SWITCH, quote_by_instrument_enabled, ("V2",)),
])
def test_an_invalid_switch_value_refuses(name, read, bad):
    for value in bad:
        with pytest.raises(ValueError, match=name):
            read({name: value})


def test_valid_switch_values():
    assert serving.read_slots({serving.READ_SLOTS_SWITCH: " 8 "}) == 8
    assert serving.slot_wait_seconds({serving.SLOT_WAIT_SWITCH: "8"}) == 8.0
    assert serving.response_cache_enabled({serving.RESPONSE_CACHE_SWITCH: "on"})
    assert quote_by_instrument_enabled({QUOTE_BY_INSTRUMENT_SWITCH: "ON"})


# ---- the quote read

class _QuoteCursor:
    def __init__(self):
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchone(self):
        return {"close_price": 101.5, "bar_end": datetime(2026, 11, 23, 14, 55, tzinfo=timezone.utc)}


def _quote_repository(monkeypatch, value):
    if value is not None:
        monkeypatch.setenv(QUOTE_BY_INSTRUMENT_SWITCH, value)
    cursor = _QuoteCursor()

    @contextmanager
    def factory(*_a, **_k):
        yield cursor

    return RealtimeTickerWorkspaceRepository(factory, transaction_configured=True), cursor


STORED = {"ticker": "NVDA", "price": 100.0, "trade_date": "2026-11-20", "as_of": "2026-11-20T21:00:00+00:00",
          "source": "1d"}


def test_quote_read_unset_runs_the_query_as_it_was(monkeypatch):
    repository, cursor = _quote_repository(monkeypatch, None)
    quote = repository._store_quote("NVDA", STORED, NOW)
    sql, params = cursor.executed[-1]
    assert "instrument_id" not in sql and sql.startswith("SELECT close_price, bar_end FROM rt.bar_revisions WHERE ticker=%s")
    assert params == ("NVDA", "2026-11-23", NOW, NOW)
    assert (quote["price"], quote["source"], quote["trade_date"], quote["previous_close"]) == (101.5, "5m_store", "2026-11-23", 100.0)


def test_quote_read_on_adds_the_instrument_and_the_session_day_and_answers_the_same(monkeypatch):
    off, _ = _quote_repository(monkeypatch, None)
    expected = off._store_quote("NVDA", STORED, NOW)
    repository, cursor = _quote_repository(monkeypatch, "ON")
    assert repository._store_quote("NVDA", STORED, NOW) == expected
    sql, params = cursor.executed[-1]
    assert sql == STORE_QUOTE_BY_INSTRUMENT_SQL
    assert params == ("NVDA", "NVDA", "2026-11-23", NOW, NOW, "2026-11-23")
    for kept in ("ticker=%s", "provider_tier='MASSIVE_ADVANCED'", "interval='5m'", "adjustment_basis='RAW_UNADJUSTED'",
                 "session_scope='RTH'", "is_final", "session_date=%s", "bar_end<=%s", "observed_at<=%s",
                 "ORDER BY bar_end DESC, observed_at DESC LIMIT 1"):
        assert kept in sql


def test_quote_read_outside_a_session_reads_nothing(monkeypatch):
    repository, cursor = _quote_repository(monkeypatch, "ON")
    assert repository._store_quote("NVDA", STORED, datetime(2026, 11, 23, 22, 0, tzinfo=timezone.utc)) is None
    assert cursor.executed == []


# ---- the database wrapper

class _Provider:
    def __init__(self):
        self.statements = []

    @contextmanager
    def transaction(self, *_a, **_k):
        yield SimpleNamespace(cursor=SimpleNamespace(execute=self.statements.append))


def test_transactions_run_unchanged_without_the_parallel_switch_and_set_it_with():
    provider = _Provider()
    with V2ApiDatabase(provider, RealtimeDatabaseRole.READER).transaction():
        pass
    assert provider.statements == []
    with V2ApiDatabase(provider, RealtimeDatabaseRole.READER, no_parallel_query=True).transaction():
        pass
    assert provider.statements == ["SET LOCAL max_parallel_workers_per_gather = 0"]


def test_a_transaction_adds_to_the_requests_record_and_a_timeout_records_its_wait():
    stats = dict(tx=0, slot_wait=0.0, db=0.0)
    token = serving.REQUEST_STATS.set(stats)
    try:
        database = V2ApiDatabase(_Provider(), RealtimeDatabaseRole.READER, maximum_concurrent_transactions=1,
                                 acquire_timeout_seconds=0.05)
        with database.transaction():
            time.sleep(0.01)
            with pytest.raises(PortalReadCapacityTimeout):
                with database.transaction():
                    pass
    finally:
        serving.REQUEST_STATS.reset(token)
    assert stats["tx"] == 2 and stats["db"] >= 0.01 and stats["slot_wait"] >= 0.05


# ---- the response cache

def test_policy_names_shared_reads_only():
    seconds = serving.response_cache_seconds
    assert seconds("GET", "/api/stock/NVDA/quote", []) == 10.0
    assert seconds("GET", "/api/stocks/quotes", [("cohort_id", "x")]) == 15.0
    assert seconds("GET", "/api/stocks/session-bars", []) == 30.0
    assert seconds("GET", "/api/stock/NVDA/quote", [("cohort_id", "a"), ("cohort_id", "b")]) is None
    assert seconds("GET", "/api/options/flow", [("underlyer", "SPY")]) == 10.0
    assert seconds("GET", "/api/stock/BRK.B/sessions", []) == 30.0
    assert seconds("GET", "/api/stock/NVDA/quote", [("refresh", "true")]) is None
    assert seconds("POST", "/api/stocks/screening/query", []) is None
    for never in ("/api/realtime/health", "/api/equity/notification-window", "/api/options/quotes/current",
                  "/api/realtime/portal/current", "/api/equity/materialization-status",
                  "/api/options/candidates/abc", "/api/realtime/canary", "/api/stock/NVDA/unknown"):
        assert seconds("GET", never, []) is None


def test_cache_expires_and_evicts_the_oldest_use():
    now = [0.0]
    cache = serving.SharedResponseCache(maximum_bytes=10, clock=lambda: now[0])
    cache.put("a", b"12345", {}, 5.0)
    cache.put("b", b"12345", {}, 5.0)
    assert cache.get("a") is not None and cache.stored_bytes == 10
    cache.put("c", b"12345", {}, 5.0)            # over the bound: "b" is the oldest use
    assert cache.get("b") is None and cache.get("a") is not None and cache.get("c") is not None
    now[0] = 5.0                                  # run out: not fresh, still kept for readers behind a refresh
    assert cache.get("a") is None and cache.get_stale("a") is not None and cache.get_stale("c") is not None
    now[0] = 20.0                                 # 5 s + min(30, 3 x 5) later it is gone
    assert cache.get_stale("a") is None and cache.get("a") is None and cache.get("c") is None
    assert cache.stored_bytes == 0 and len(cache) == 0


def _counting_app(environ, delay=0.0, identity="default"):
    app = FastAPI()
    calls = {"n": 0, "status": 200, "publication": ("release-1",), "identity_reads": 0, "identity_error": None}
    guard = threading.Lock()

    @app.get("/api/tickers")
    def tickers(cohort_id: str = "", refresh: bool = False):
        with guard:
            calls["n"] += 1
            n = calls["n"]
        time.sleep(delay)
        if calls["status"] != 200:
            from fastapi import HTTPException
            raise HTTPException(calls["status"], "busy", headers={"Retry-After": "5"})
        return {"n": n, "cohort_id": cohort_id}

    @app.get("/api/realtime/health")
    def health():
        with guard:
            calls["n"] += 1
        return {"n": calls["n"]}

    def publication():
        calls["identity_reads"] += 1
        if calls["identity_error"] is not None:
            raise calls["identity_error"]
        return calls["publication"]

    installed = serving.install_serving(app, environ, publication_identity=publication if identity == "default" else identity)
    return app, calls, installed


def test_a_new_publication_never_meets_an_answer_stored_before_it(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(serving.time, "monotonic", lambda: now[0])
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    first = client.get("/api/tickers?cohort_id=a")
    assert first.json()["n"] == 1 and client.get("/api/tickers?cohort_id=a").json()["n"] == 1
    calls["publication"] = ("release-2",)            # a window publishes
    now[0] += serving.PUBLICATION_IDENTITY_SECONDS   # seen within the identity's one second
    after = client.get("/api/tickers?cohort_id=a", headers={"If-None-Match": first.headers["etag"]})
    assert after.status_code == 200 and after.json()["n"] == 2 and after.headers["x-realtime-cache"] == "MISS"
    assert after.headers["etag"] != first.headers["etag"]
    calls["publication"] = ("release-2", "FAILED")   # a status change is a new identity too
    now[0] += serving.PUBLICATION_IDENTITY_SECONDS
    assert client.get("/api/tickers?cohort_id=a").json()["n"] == 3


def test_the_publication_is_read_at_most_once_a_second(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(serving.time, "monotonic", lambda: now[0])
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    for _ in range(20):
        client.get("/api/tickers?cohort_id=a")
    assert calls["identity_reads"] == 1
    now[0] += 1.0
    client.get("/api/tickers?cohort_id=a")
    assert calls["identity_reads"] == 2


def test_without_a_readable_publication_nothing_is_stored_or_served_from_the_store():
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    calls["identity_error"] = RuntimeError("database busy")
    first, second = client.get("/api/tickers?cohort_id=a"), client.get("/api/tickers?cohort_id=a")
    assert (first.json()["n"], second.json()["n"]) == (1, 2) and "x-realtime-cache" not in second.headers
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"}, identity=None)
    client = TestClient(app)
    assert (client.get("/api/tickers").json()["n"], client.get("/api/tickers").json()["n"]) == (1, 2)


def test_a_repeated_parameter_is_never_shared():
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    one = client.get("/api/tickers?cohort_id=a&cohort_id=b")
    other = client.get("/api/tickers?cohort_id=b&cohort_id=a")
    assert (one.json()["n"], other.json()["n"]) == (1, 2) and "x-realtime-cache" not in one.headers


def test_answers_that_ran_out_are_swept():
    now = [0.0]
    cache = serving.SharedResponseCache(clock=lambda: now[0])
    for index in range(5):
        cache.put(cache.key("/api/tickers", [], ("release", index)), b"x" * 10, {}, 5.0)
    now[0] = 40.0
    cache.put(cache.key("/api/tickers", [], ("release", 9)), b"y" * 10, {}, 5.0)
    assert len(cache) == 1 and cache.stored_bytes == 10


def test_both_switches_unset_add_no_middleware():
    app, calls, installed = _counting_app({})
    assert installed == {"response_cache": False, "request_log": False} and app.user_middleware == []
    client = TestClient(app)
    first, second = client.get("/api/tickers"), client.get("/api/tickers")
    assert (first.json()["n"], second.json()["n"]) == (1, 2)
    assert "etag" not in first.headers and "x-realtime-cache" not in first.headers and "cache-control" not in first.headers


def test_identical_requests_share_one_answer_and_others_do_not():
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    first = client.get("/api/tickers?cohort_id=a")
    second = client.get("/api/tickers?cohort_id=a")
    assert first.content == second.content and calls["n"] == 1
    assert (first.headers["x-realtime-cache"], second.headers["x-realtime-cache"]) == ("MISS", "HIT")
    assert first.headers["etag"] == second.headers["etag"] and second.headers["cache-control"] == "private, no-cache"
    assert second.headers["content-type"] == "application/json"
    assert client.get("/api/tickers?cohort_id=b").json()["n"] == 2          # another query is another answer
    assert client.get("/api/tickers?cohort_id=a&refresh=true").json()["n"] == 3   # refresh is never shared
    assert client.get("/api/realtime/health").json()["n"] == 4 and client.get("/api/realtime/health").json()["n"] == 5


def test_if_none_match_answers_304_without_a_read():
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    etag = client.get("/api/tickers?cohort_id=a").headers["etag"]
    again = client.get("/api/tickers?cohort_id=a", headers={"If-None-Match": etag})
    assert again.status_code == 304 and again.content == b"" and again.headers["etag"] == etag and calls["n"] == 1
    assert client.get("/api/tickers?cohort_id=a", headers={"If-None-Match": 'W/"other"'}).status_code == 200


def test_a_failed_read_is_never_stored_and_keeps_its_headers():
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    calls["status"] = 503
    busy = client.get("/api/tickers?cohort_id=a")
    assert busy.status_code == 503 and busy.headers["retry-after"] == "5" and "etag" not in busy.headers
    calls["status"] = 200
    assert client.get("/api/tickers?cohort_id=a").status_code == 200 and calls["n"] == 2


def test_concurrent_identical_requests_run_the_read_once():
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"}, delay=0.3)
    results = []
    with TestClient(app) as client:
        def read():
            results.append(client.get("/api/tickers?cohort_id=a").json()["n"])
        threads = [threading.Thread(target=read) for _ in range(12)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    assert calls["n"] == 1 and results == [1] * 12


def test_an_answer_is_read_again_after_its_seconds(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(serving.time, "monotonic", lambda: now[0])
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"})
    client = TestClient(app)
    assert client.get("/api/tickers?cohort_id=a").json()["n"] == 1
    now[0] += 9.9
    assert client.get("/api/tickers?cohort_id=a").json()["n"] == 1
    now[0] += 0.2
    assert client.get("/api/tickers?cohort_id=a").json()["n"] == 2


def test_while_one_reader_refreshes_the_others_get_the_answer_that_just_ran_out(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(serving.time, "monotonic", lambda: now[0])
    app, calls, _ = _counting_app({serving.RESPONSE_CACHE_SWITCH: "ON"}, delay=0.4)
    with TestClient(app) as client:
        assert client.get("/api/tickers?cohort_id=a").json()["n"] == 1
        now[0] += 11.0                            # run out (10 s); the next reader refreshes it and takes 0.4 s
        seen = {}

        def read(name):
            response = client.get("/api/tickers?cohort_id=a")
            seen[name] = (response.json()["n"], response.headers["x-realtime-cache"])
        first = threading.Thread(target=read, args=("refresher",))
        first.start()
        time.sleep(0.15)
        others = [threading.Thread(target=read, args=(f"other{i}",)) for i in range(5)]
        started = time.perf_counter()
        for thread in others:
            thread.start()
        for thread in others:
            thread.join()
        waited = time.perf_counter() - started
        first.join()
        assert seen["refresher"] == (2, "MISS") and calls["n"] == 2
        assert all(seen[f"other{i}"] == (1, "STALE") for i in range(5)) and waited < 0.2
        assert client.get("/api/tickers?cohort_id=a").json()["n"] == 2      # the refreshed answer is now the stored one
        now[0] += 41.0                            # past 10 s + 30 s: nothing left to serve, every reader waits
        assert client.get("/api/tickers?cohort_id=a").json()["n"] == 3


def test_request_log_writes_one_line_per_request_with_times(caplog):
    app, calls, installed = _counting_app({serving.REQUEST_LOG_SWITCH: "ON", serving.RESPONSE_CACHE_SWITCH: "ON"})
    logger = logging.getLogger(serving.REQUEST_LOGGER_NAME)
    lines = []
    handler = logging.Handler()
    handler.emit = lambda record: lines.append(json.loads(record.getMessage()))
    logger.addHandler(handler)
    try:
        client = TestClient(app)
        client.get("/api/tickers?cohort_id=a")
        client.get("/api/tickers?cohort_id=a")
        client.get("/api/realtime/health")
    finally:
        logger.removeHandler(handler)
    assert installed == {"response_cache": True, "request_log": True, "read_cache_v2": True}  # r205: v2 permanent
    assert [(line["route"], line["status"], line["cache"]) for line in lines] == [
        ("/api/tickers", 200, "MISS"), ("/api/tickers", 200, "HIT")]
    assert set(lines[0]) == {"event", "method", "route", "status", "ms", "db_ms", "slot_wait_ms", "tx", "cache"}


def test_route_label_hides_tickers_and_ids():
    assert serving.route_label("/api/stock/NVDA/quote") == "/api/stock/{T}/quote"
    assert serving.route_label("/api/equity/security/BRK.B") == "/api/equity/security/{T}"
    assert serving.route_label("/api/options/candidates/123e4567") == "/api/options/candidates/{id}"
    assert serving.route_label("/api/tickers/overview") == "/api/tickers/overview"


# ---- the batch routes

class _Workspace:
    def __init__(self, fail=None):
        self.fail, self.reads = fail or {}, []

    def list_tickers(self, *, available_by, cohort_id=None):
        return ("AAPL", "MSFT", "NVDA")

    def read(self, ticker, contract, *, available_by, cohort_id=None, **params):
        self.reads.append((ticker, contract, cohort_id, tuple(sorted(params.items()))))
        if ticker in self.fail:
            raise self.fail[ticker]
        if contract == "quote":
            return {"ticker": ticker, "price": float(len(ticker))}
        return [{"time": 1, "close": float(len(ticker))}]


def _portal(workspace):
    return TestClient(create_realtime_portal_app(
        RealtimePortalRepositories(None, None, None, ticker_workspace=workspace), clock=lambda: NOW),
        raise_server_exceptions=False)


def test_batch_quotes_equal_the_per_ticker_route_for_every_member():
    workspace = _Workspace()
    client = _portal(workspace)
    batch = client.get(f"/api/stocks/quotes?cohort_id={COHORT}").json()
    assert batch["contract"] == "realtime-stock-quotes-v1" and batch["tickers"] == ["AAPL", "MSFT", "NVDA"]
    assert batch["unavailable"] == {} and batch["read_mode"] == "retained" and batch["read_at"] == NOW.isoformat()
    for ticker in batch["tickers"]:
        single = client.get(f"/api/stock/{ticker}/quote?read_mode=retained&cohort_id={COHORT}").json()
        assert batch["quotes"][ticker] == single
    assert workspace.reads[0] == ("AAPL", "quote", COHORT, (("read_mode", "retained"),))


def test_batch_bars_equal_the_per_ticker_one_day_chart():
    workspace = _Workspace()
    client = _portal(workspace)
    batch = client.get(f"/api/stocks/session-bars?cohort_id={COHORT}").json()
    assert (batch["contract"], batch["interval"], batch["period"]) == ("realtime-stock-session-bars-v1", "5m", "1d")
    for ticker in batch["tickers"]:
        single = client.get(f"/api/stock/{ticker}/chart?period=1d&interval=5m&read_mode=retained&cohort_id={COHORT}").json()
        assert batch["bars"][ticker] == single
    assert workspace.reads[0] == ("AAPL", "chart", COHORT, (("interval", "5m"), ("period", "1d"), ("read_mode", "retained")))
    assert client.get(f"/api/stocks/session-bars?interval=1d&cohort_id={COHORT}").status_code == 422


def test_one_failing_member_is_named_and_the_others_answer():
    client = _portal(_Workspace(fail={"MSFT": ValueError("drift")}))
    batch = client.get(f"/api/stocks/quotes?cohort_id={COHORT}").json()
    assert sorted(batch["quotes"]) == ["AAPL", "NVDA"] and batch["unavailable"] == {"MSFT": "ValueError"}


def test_a_busy_database_is_the_whole_batchs_503_with_retry_after():
    client = _portal(_Workspace(fail={"MSFT": PortalReadCapacityTimeout("timed out")}))
    response = client.get(f"/api/stocks/quotes?cohort_id={COHORT}")
    assert response.status_code == 503 and response.headers["retry-after"] == "5"


def test_no_available_member_is_a_503_and_a_missing_cohort_is_refused():
    failing = {ticker: ValueError("x") for ticker in ("AAPL", "MSFT", "NVDA")}
    assert _portal(_Workspace(fail=failing)).get(f"/api/stocks/quotes?cohort_id={COHORT}").status_code == 503
    assert _portal(_Workspace()).get("/api/stocks/quotes").status_code == 422


def test_the_portal_app_adds_no_middleware_beyond_todays_when_the_switches_are_unset():
    app = create_realtime_portal_app(RealtimePortalRepositories(None, None, None), clock=lambda: NOW)
    assert app.state.serving == {"response_cache": False, "request_log": False}
    assert len(app.user_middleware) == 1          # the current-publication middleware only
