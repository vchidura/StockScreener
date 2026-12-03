"""Dec 1 2026 (r202 read, design note Nov 30 section 3 "Phase 0"): the read cache v2, permanent since r205 (Dec 3; was
REALTIME_V2_API_READ_CACHE_V2=ON on the API, the key is no longer read and a value still set is ignored).

A stored answer is keyed by its own product's publication, the Market Board is stored, the summary's member part is
kept per summary snapshot and the Options page payloads per release, and the chart cache holds 320 ticker charts -
each read answering exactly what the uncached read answers. r205: the OFF / switch-parsing tests are removed."""
from contextlib import contextmanager
from datetime import timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import realtime.advanced_options_projection as projection
import realtime.portal_api_serving as serving
from realtime.portal_api import _is_options_read
from realtime.ticker_repository import (
    TICKER_CHART_CACHE_SIZE, RealtimeTickerWorkspaceRepository, TickerPublicationUnavailable,
)
from tests.realtime.test_options_portal_stored_read_correctness import (
    COHORT, NOW, RELEASE, SCOPE_SHA256, _PageCursor, _retained_page_rows,
)
from realtime.preflight import ProviderTier


READ_CACHE_V2_KEY = "REALTIME_V2_API_READ_CACHE_V2"  # removed in r205; a value still set is ignored


@pytest.mark.parametrize("value", ["OFF", "yes"])
def test_the_removed_key_still_set_is_ignored(value):
    installed = serving.install_serving(FastAPI(), {serving.RESPONSE_CACHE_SWITCH: "ON", READ_CACHE_V2_KEY: value})
    assert installed == {"response_cache": True, "request_log": False, "read_cache_v2": True}


# ---- the response cache: keyed by the product a read belongs to

EQUITY_PATHS = ("/api/stock/NVDA/quote", "/api/stocks/quotes", "/api/stocks/session-bars", "/api/tickers/sessions",
                "/api/tickers/workspace-publication", "/api/stocks/market-conditions", "/api/stocks/alert-view",
                "/api/options/calendar/NVDA", "/api/scan/gaps", "/api/strategies/daily", "/api/stocks/market-board",
                "/api/trading-sessions", "/api/equity/security/NVDA", "/api/chart-patterns/ticker/NVDA")
OPTIONS_PATHS = ("/api/options/flow", "/api/options/exposure", "/api/options/gamma", "/api/options/iv-summary",
                 "/api/options/alerts/datasets", "/api/options/alerts/evaluations")


def test_every_stored_read_is_keyed_by_its_own_product():
    published = (("equity-cohort", "2026-11-27", "CURRENT", "equity-release", "14:35"),
                 ("options-cohort", "2026-11-27", "CURRENT", "options-release", "14:40"))
    for path in EQUITY_PATHS:
        assert serving.response_cache_seconds("GET", path, []) is not None, path
        assert serving.publication_scope(path, published, _is_options_read) == ("EQUITY", published[0]), path
    for path in OPTIONS_PATHS:
        assert serving.response_cache_seconds("GET", path, []) is not None, path
        assert serving.publication_scope(path, published, _is_options_read) == ("OPTIONS", published[1]), path
    assert serving.publication_scope("/api/stocks/index-band", published, _is_options_read) == ("BOTH", published)
    assert serving.publication_scope("/api/stocks/quotes", ("one",), _is_options_read) == ("one",)
    assert serving.publication_scope("/api/stocks/quotes", (None, published[1]), _is_options_read) == ("EQUITY", None)


def test_the_market_board_is_stored():
    assert serving.response_cache_seconds("GET", "/api/stocks/market-board", []) == 10.0
    assert serving.response_cache_seconds("GET", "/api/stocks/market-board", [("refresh", "1")]) is None


def _two_product_app(environ):
    app = FastAPI()
    calls = {"equity": 0, "options": 0, "publication": ("equity-1", "options-1")}

    @app.get("/api/stocks/quotes")
    def quotes():
        calls["equity"] += 1
        return {"n": calls["equity"]}

    @app.get("/api/options/flow")
    def flow():
        calls["options"] += 1
        return {"n": calls["options"]}

    installed = serving.install_serving(app, environ, publication_identity=lambda: calls["publication"],
                                        options_read=_is_options_read)
    return TestClient(app), calls, installed


def test_an_options_release_drops_only_options_answers(monkeypatch):
    v2 = True  # r205: the product-scoped key is permanent
    now = [100.0]
    monkeypatch.setattr(serving.time, "monotonic", lambda: now[0])
    environ = {serving.RESPONSE_CACHE_SWITCH: "ON"}
    client, calls, installed = _two_product_app(environ)
    assert installed == {"response_cache": True, "request_log": False, "read_cache_v2": True}
    assert (client.get("/api/stocks/quotes").json()["n"], client.get("/api/options/flow").json()["n"]) == (1, 1)

    calls["publication"] = ("equity-1", "options-2")  # an off-grid Options release
    now[0] += serving.PUBLICATION_IDENTITY_SECONDS
    equity, options = client.get("/api/stocks/quotes"), client.get("/api/options/flow")
    assert options.json()["n"] == 2 and options.headers["x-realtime-cache"] == "MISS"
    assert equity.json()["n"] == (1 if v2 else 2), "ON keeps the Equity answer"
    assert equity.headers["x-realtime-cache"] == ("HIT" if v2 else "MISS")

    calls["publication"] = ("equity-2", "options-2")  # an Equity window
    now[0] += serving.PUBLICATION_IDENTITY_SECONDS
    assert client.get("/api/stocks/quotes").json()["n"] == (2 if v2 else 3)
    assert client.get("/api/options/flow").json()["n"] == (2 if v2 else 3), "ON keeps the Options answer"


# ---- the summary's member part, kept per summary snapshot

MEMBER_STATEMENT = "snapshot.payload->'multi' AS multi"


def _summary_reader(monkeypatch, value=None):
    from tests.realtime import test_api_batch_set_reads_nov28 as batch_tests

    _app, store, reader = batch_tests._app()
    return store, reader, batch_tests


@pytest.mark.parametrize("read_mode", ["current", "retained"])
def test_the_summary_member_part_is_read_once_per_summary_and_answers_the_same(monkeypatch, read_mode):
    store, first, batch_tests = _summary_reader(monkeypatch)
    expected = first.workspace_publication(available_by=batch_tests.OBSERVED_AT, cohort_id=batch_tests.COHORT_ID,
                                           read_mode=read_mode)  # a cold reader: the member part is read
    assert sum(MEMBER_STATEMENT in sql for sql in store.outer) == 1

    store, on, _ = _summary_reader(monkeypatch)
    answers = [on.workspace_publication(available_by=batch_tests.OBSERVED_AT + timedelta(seconds=second),
                                        cohort_id=batch_tests.COHORT_ID, read_mode=read_mode) for second in (0, 30)]
    assert sum(MEMBER_STATEMENT in sql for sql in store.outer) == 1, "ON reads them once per summary"
    assert answers[0] == expected, "the same answer at the same clock"
    later = answers[1]  # 30 s later: only the read clock differs
    assert later["publication"]["read_at"] == (batch_tests.OBSERVED_AT + timedelta(seconds=30)).isoformat()
    for name in ("overview", "workspaces", "setup_evidence_refs"):
        assert later[name] == expected[name], name
    assert dict(later["publication"], read_at=None) == dict(expected["publication"], read_at=None)
    answers[0]["setup_evidence_refs"].clear()  # a reader's change never reaches the kept part
    again = on.workspace_publication(available_by=batch_tests.OBSERVED_AT, cohort_id=batch_tests.COHORT_ID,
                                     read_mode=read_mode)
    assert again["setup_evidence_refs"] == expected["setup_evidence_refs"]
    (key,) = list(on._summary_member_cache._items)
    assert key[:3] == (str(batch_tests.COHORT_ID), expected["publication"]["snapshot_id"],
                       expected["publication"]["payload_sha256"])


def test_the_summary_identity_checks_still_run_on_every_read(monkeypatch):
    store, on, batch_tests = _summary_reader(monkeypatch)
    on.workspace_publication(available_by=batch_tests.OBSERVED_AT, cohort_id=batch_tests.COHORT_ID)
    store.action_drift = True  # a corporate action lands after the member part was kept
    with pytest.raises(TickerPublicationUnavailable, match="action evidence changed"):
        on.workspace_publication(available_by=batch_tests.OBSERVED_AT, cohort_id=batch_tests.COHORT_ID)
    retained = on.workspace_publication(available_by=batch_tests.OBSERVED_AT, cohort_id=batch_tests.COHORT_ID,
                                        read_mode="retained")
    assert retained["publication"]["action_status"] == "CHANGED"


def test_the_chart_cache_holds_more_than_two_charts_per_member(monkeypatch):
    @contextmanager
    def factory(*_a, **_k):
        yield None

    monkeypatch.delenv(READ_CACHE_V2_KEY, raising=False)
    assert RealtimeTickerWorkspaceRepository(factory)._chart_cache._limit == TICKER_CHART_CACHE_SIZE == 320 > 2 * 147
    monkeypatch.setenv(READ_CACHE_V2_KEY, "maybe")  # removed in r205: ignored, never refused
    assert RealtimeTickerWorkspaceRepository(factory)._chart_cache._limit == 320


# ---- the Options page payloads, kept per release

class _CountingCursor(_PageCursor):
    def __init__(self, rows):
        super().__init__(rows)
        self.count = 0

    def execute(self, statement, parameters):
        self.count += 1
        super().execute(statement, parameters)


@pytest.fixture
def page_cache():
    projection._PAGE_RELEASE_CACHE.clear()
    yield projection._PAGE_RELEASE_CACHE
    projection._PAGE_RELEASE_CACHE.clear()


def _load(cursor, kind, at=NOW, cutoff=None):
    return projection.load_advanced_options_page_release_cursor(
        cursor, cohort_id=COHORT, available_by=at, artifact_kind=kind, release_id=RELEASE, release_cutoff=cutoff)


def _identity():
    return dict(cohort_id=COHORT, provider_tier=ProviderTier.MASSIVE_ADVANCED, scope_sha256=SCOPE_SHA256)


def test_page_payloads_are_loaded_once_per_release_and_answer_the_same(monkeypatch, page_cache):
    rows, cutoff = _retained_page_rows()
    expected = {}
    for kind in ("FLOW", "SCREENER", "ALERTS"):  # each an uncached (first) load
        page_cache.clear()
        expected[kind] = _load(_CountingCursor(rows), kind, cutoff=cutoff)
    page_cache.clear()

    cursor = _CountingCursor(rows)
    for _ in range(2):
        for kind in ("FLOW", "SCREENER", "ALERTS"):
            publication, retained = _load(cursor, kind, cutoff=cutoff)
            assert retained == expected[kind][1]
            assert publication._payload == expected[kind][0]._payload
            assert type(publication) is type(expected[kind][0])
    assert cursor.count == 1, "one load for the release"
    flow, _ = _load(cursor, "FLOW", cutoff=cutoff)
    assert flow.read(underlyer="AAPL", **_identity()) == expected["FLOW"][0].read(underlyer="AAPL", **_identity())
    flow._payload["responses"].clear()  # each read has its own copy
    assert _load(cursor, "FLOW", cutoff=cutoff)[0]._payload["responses"]
    later = _load(cursor, "FLOW", at=NOW + timedelta(minutes=3), cutoff=cutoff)[1]
    assert later["checked_at"] == (NOW + timedelta(minutes=3)).isoformat()
    assert later["staleness_seconds"] == expected["FLOW"][1]["staleness_seconds"] + 180


def test_a_kept_release_is_not_served_before_its_cutoff_and_a_bad_release_is_not_kept(monkeypatch, page_cache):
    rows, cutoff = _retained_page_rows()
    _load(_CountingCursor(rows), "FLOW", cutoff=cutoff)
    assert _load(_CountingCursor(rows), "FLOW", at=cutoff - timedelta(seconds=1), cutoff=cutoff) is None
    page_cache.clear()
    assert _load(_CountingCursor([]), "FLOW", cutoff=cutoff) is None and not page_cache
    corrupt = [dict(row, payload=dict(row["payload"], scope_sha256="f" * 64)) for row in rows]
    with pytest.raises(projection.AdvancedOptionsPageUnavailable):
        _load(_CountingCursor(corrupt), "FLOW", cutoff=cutoff)
    assert not page_cache
    for index in range(projection.PAGE_RELEASE_CACHE_SIZE + 2):
        projection._keep_page_release(("c", str(index), cutoff), {"first": {"cutoff": cutoff}})
    assert len(page_cache) == projection.PAGE_RELEASE_CACHE_SIZE
