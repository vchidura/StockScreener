"""R91: a portal read that waited the whole acquire timeout for one of the API's database transaction slots is
answered with a 503 that says so and carries Retry-After, on every path (a route that maps errors to 503, a route that
does not, and the current-publication middleware). Every other error is answered as before. The slot count and the
acquire timeout are unchanged."""
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from realtime.database_access import RealtimeDatabaseRole
from realtime.portal_api import (
    PORTAL_READ_CAPACITY_DETAIL, PORTAL_READ_CAPACITY_RETRY_AFTER_SECONDS, PortalReadCapacityTimeout,
    RealtimePortalRepositories, create_realtime_portal_app,
)
from scripts.run_realtime_v2_portal_api import V2ApiDatabase

NOW = datetime(2026, 11, 23, 15, 0, tzinfo=timezone.utc)
RETRY = str(PORTAL_READ_CAPACITY_RETRY_AFTER_SECONDS)


class _Raises:
    def __init__(self, error):
        self.error = error

    def read(self, *_a, **_k):
        raise self.error

    def current(self, *_a, **_k):
        raise self.error


def _client(**repositories):
    return TestClient(create_realtime_portal_app(
        RealtimePortalRepositories(None, None, None, **repositories), clock=lambda: NOW),
        raise_server_exceptions=False)


def _busy(response):
    assert response.status_code == 503
    assert response.json() == {"detail": PORTAL_READ_CAPACITY_DETAIL}
    assert response.headers["retry-after"] == RETRY


def test_the_database_raises_the_capacity_error_as_a_runtime_error_with_the_same_message():
    class _Provider:
        @contextmanager
        def transaction(self, *_a, **_k):
            yield SimpleNamespace(cursor=object())

    database = V2ApiDatabase(_Provider(), RealtimeDatabaseRole.READER, maximum_concurrent_transactions=1,
                             acquire_timeout_seconds=0.05)
    assert issubclass(PortalReadCapacityTimeout, RuntimeError)
    holding, release = threading.Event(), threading.Event()

    def hold():
        with database.transaction():
            holding.set()
            release.wait(5)

    thread = threading.Thread(target=hold)
    thread.start()
    try:
        assert holding.wait(5)
        with pytest.raises(PortalReadCapacityTimeout, match="V2 API database transaction capacity timed out"):
            with database.transaction():
                pass
    finally:
        release.set()
        thread.join(5)
    with database.transaction() as cursor:  # the slot came back
        assert cursor is not None


def test_a_route_that_maps_errors_to_503_says_busy_and_when_to_retry():
    _busy(_client(ticker_workspace=_Raises(PortalReadCapacityTimeout("timed out"))).get("/api/stock/AAPL/quote"))


def test_a_route_that_does_not_map_every_error_says_busy_too():
    # portal_current handles a database error only; the capacity error used to leave as a bare 500.
    _busy(_client(portal_identity=_Raises(PortalReadCapacityTimeout("timed out"))).get("/api/realtime/portal/current"))


def test_the_current_publication_middleware_answers_busy_without_calling_the_route():
    workspace = _Raises(AssertionError("the route must not run"))
    client = _client(ticker_workspace=workspace, portal_identity=_Raises(PortalReadCapacityTimeout("timed out")))
    _busy(client.get("/api/stock/AAPL/quote"))


def test_any_other_error_is_answered_as_before():
    response = _client(ticker_workspace=_Raises(RuntimeError("something else"))).get("/api/stock/AAPL/quote")
    assert response.status_code == 503
    assert response.json() == {"detail": "Realtime portal projection unavailable: RuntimeError"}
    assert "retry-after" not in response.headers
    response = _client(portal_identity=_Raises(RuntimeError("something else"))).get("/api/realtime/portal/current")
    assert response.status_code == 500
