"""R89: response compression by the portal API itself (`REALTIME_V2_API_GZIP`).

Off (unset, blank, OFF: the default) no middleware is added and every response is byte for byte as before. ON, a body
of `API_GZIP_MINIMUM_BYTES` or more is gzip-compressed for a client that sends `Accept-Encoding: gzip`; a client that
does not ask, and a smaller body, get the same bytes as with the switch off. Any other value refuses to start.
The API has only plain JSON routes (no streaming, SSE or websocket route), which the last test pins."""
import gzip
import json
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient
from starlette.middleware.gzip import GZipMiddleware
from starlette.routing import WebSocketRoute

from realtime.portal_api import (
    API_GZIP_MINIMUM_BYTES, API_GZIP_SWITCH as SWITCH, RealtimePortalRepositories, api_gzip_enabled,
    create_realtime_portal_app,
)

NOW = datetime(2026, 11, 23, 15, 0, tzinfo=timezone.utc)
CHART = [{"time": 1795000000 + 300 * index, "open": 100.25, "high": 101.5, "low": 99.75, "close": 100.5,
          "volume": 12345 + index} for index in range(390)]
QUOTE = {"ticker": "AAPL", "price": 100.5}
LARGE, SMALL = "/api/stock/AAPL/chart?interval=5m&period=5d", "/api/stock/AAPL/quote"
ASK, DO_NOT_ASK = {"Accept-Encoding": "gzip"}, {"Accept-Encoding": "identity"}


class _Workspace:
    def read(self, ticker, contract, **_params):
        return CHART if contract == "chart" else QUOTE


def _client():
    return TestClient(create_realtime_portal_app(
        RealtimePortalRepositories(None, None, None, ticker_workspace=_Workspace()), clock=lambda: NOW))


def _raw(client, path, headers):
    """The bytes on the wire (the test client would otherwise decompress them)."""
    with client.stream("GET", path, headers=headers) as response:
        return response.status_code, dict(response.headers), b"".join(response.iter_raw())


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)


def test_the_switch_is_off_unless_on_and_anything_else_refuses_to_start(monkeypatch):
    assert SWITCH == "REALTIME_V2_API_GZIP"
    for value in ({}, {SWITCH: ""}, {SWITCH: "  "}, {SWITCH: "OFF"}, {SWITCH: "off"}):
        assert api_gzip_enabled(value) is False
    for value in ({SWITCH: "ON"}, {SWITCH: " on "}):
        assert api_gzip_enabled(value) is True
    for value in ("1", "true", "ENABLED", "GZIP"):
        with pytest.raises(ValueError, match="REALTIME_V2_API_GZIP must be OFF or ON"):
            api_gzip_enabled({SWITCH: value})
        monkeypatch.setenv(SWITCH, value)
        with pytest.raises(ValueError, match="REALTIME_V2_API_GZIP must be OFF or ON"):
            _client()
    monkeypatch.setenv(SWITCH, "ON")
    assert api_gzip_enabled() is True
    monkeypatch.delenv(SWITCH)
    assert api_gzip_enabled() is False


@pytest.mark.parametrize("value", [None, "", "OFF"])
def test_off_adds_no_middleware_and_never_encodes(monkeypatch, value):
    if value is not None:
        monkeypatch.setenv(SWITCH, value)
    client = _client()
    assert not any(item.cls is GZipMiddleware for item in client.app.user_middleware)
    for path, payload in ((LARGE, CHART), (SMALL, QUOTE)):
        status, headers, body = _raw(client, path, ASK)
        assert status == 200
        assert "content-encoding" not in headers and "vary" not in headers
        assert json.loads(body) == payload
        assert int(headers["content-length"]) == len(body)
    assert len(_raw(client, LARGE, ASK)[2]) > API_GZIP_MINIMUM_BYTES


def test_on_a_large_json_is_gzipped_for_a_client_that_asks_and_round_trips(monkeypatch):
    plain_status, plain_headers, plain = _raw(_client(), LARGE, ASK)
    monkeypatch.setenv(SWITCH, "ON")
    client = _client()
    assert any(item.cls is GZipMiddleware for item in client.app.user_middleware)
    status, headers, body = _raw(client, LARGE, ASK)
    assert status == plain_status == 200
    assert headers["content-encoding"] == "gzip"
    assert "accept-encoding" in headers["vary"].lower()
    assert headers["content-type"] == plain_headers["content-type"]
    assert int(headers["content-length"]) == len(body) < len(plain) // 2
    assert gzip.decompress(body) == plain
    # What a browser (and the test client) hands the page is the same document.
    decoded = client.get(LARGE, headers=ASK)
    assert decoded.content == plain and decoded.json() == CHART


def test_on_a_client_that_does_not_ask_gets_the_same_bytes_as_off(monkeypatch):
    plain = _raw(_client(), LARGE, DO_NOT_ASK)[2]
    monkeypatch.setenv(SWITCH, "ON")
    status, headers, body = _raw(_client(), LARGE, DO_NOT_ASK)
    assert status == 200 and "content-encoding" not in headers
    assert body == plain


def test_on_small_bodies_and_errors_are_not_encoded(monkeypatch):
    plain = _raw(_client(), SMALL, ASK)[2]
    monkeypatch.setenv(SWITCH, "ON")
    client = _client()
    status, headers, body = _raw(client, SMALL, ASK)
    assert status == 200 and "content-encoding" not in headers
    assert body == plain and len(body) < API_GZIP_MINIMUM_BYTES
    status, headers, body = _raw(client, "/api/stock/AAPL/chart?interval=2m", ASK)
    assert status == 422 and "content-encoding" not in headers
    assert "detail" in json.loads(body)


def test_on_the_current_publication_header_survives_compression(monkeypatch):
    """The cohort middleware sets its header on the response outside the compression."""
    from uuid import UUID

    from realtime import portal_api

    cohort = UUID(int=7)
    monkeypatch.setattr(portal_api, "_current_cohort", lambda *_a, **_k: cohort)
    monkeypatch.setenv(SWITCH, "ON")

    class _Identity:
        def current(self, *, available_by):
            return object()

    client = TestClient(create_realtime_portal_app(
        RealtimePortalRepositories(None, None, None, ticker_workspace=_Workspace(), portal_identity=_Identity()),
        clock=lambda: NOW))
    status, headers, body = _raw(client, LARGE, ASK)
    assert status == 200 and headers["content-encoding"] == "gzip"
    assert headers["x-realtime-cohort-id"] == str(cohort)
    assert json.loads(gzip.decompress(body)) == CHART


def test_the_api_has_no_streaming_or_websocket_route():
    """Compression buffers nothing for plain JSON; a streaming, SSE or websocket route would need a second look."""
    import inspect

    from realtime import portal_api

    app = create_realtime_portal_app(RealtimePortalRepositories(None, None, None), clock=lambda: NOW)
    assert not any(isinstance(route, WebSocketRoute) for route in app.routes)
    source = inspect.getsource(portal_api)
    for marker in ("StreamingResponse", "EventSourceResponse", "text/event-stream", "@app.websocket"):
        assert marker not in source
