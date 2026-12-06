"""Dec 5 2026 (user, Sector Intelligence): one bounded, cached read of a sector's earnings dates, from each stock's
published Ticker Workspace calendar (the API role does not read ref.market_event_* directly)."""
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

import realtime.sector_earnings as earnings
from realtime.portal_api import PortalReadCapacityTimeout, RealtimePortalRepositories, create_realtime_portal_app
from realtime.relation_registry import RELATIONS
from realtime.ticker_repository import TickerPublicationUnavailable

NOW = datetime(2026, 12, 5, 15, tzinfo=timezone.utc)


def _event(ticker, when, status="SCHEDULED", kind="EARNINGS"):
    return {"event_type": kind, "affected_underlying": None if kind != "EARNINGS" else ticker, "scheduled_time": when,
            "status": status, "source": "finnhub" if kind == "EARNINGS" else "federalreserve"}


def _coverage(ticker, end, kind="EARNINGS"):
    return {"event_type": kind, "affected_underlying": ticker if kind == "EARNINGS" else None, "window_start": "2026-12-04", "window_end": end,
            "source": "finnhub" if kind == "EARNINGS" else "federal_reserve"}


CALENDARS = {
    # A date in the window, and a Fed decision that is not an earnings event.
    "JPM": {"configured_source": "federal_reserve, finnhub", "events": [_event("JPM", "2027-01-14T12:00:00+00:00"), _event(None, "2026-12-09T19:00:00+00:00", kind="FED_RATE_DECISION")],
            "coverage": [_coverage("JPM", "2027-01-18"), _coverage(None, "2027-12-01", kind="FED_RATE_DECISION")]},
    # Covered, no date in the window; a canceled event is dropped.
    "GS": {"configured_source": "finnhub", "events": [_event("GS", "2026-12-20", "CANCELED")], "coverage": [_coverage("GS", "2027-01-18")]},
    # Reported last week, no coverage now: shown as past, and its state is unknown, not "no earnings".
    "MS": {"configured_source": "finnhub", "events": [_event("MS", "2026-12-01", "COMPLETED"), _event("MS", "2026-10-15", "COMPLETED")], "coverage": []},
    # The provider did not answer: only the Fed calendar.
    "WFC": {"configured_source": "finnhub", "events": [], "coverage": [_coverage(None, "2027-12-01", kind="FED_RATE_DECISION")]},
    "BAC": None,
}


def test_tickers_are_normalised_and_bounded():
    assert earnings.normalize_tickers(" jpm,GS,,jpm ") == ("GS", "JPM")
    assert earnings.normalize_tickers(["BRK.B", "bf-b"]) == ("BF-B", "BRK.B")
    for bad in (" , ", "JPM;DROP", [f"T{index}" for index in range(earnings.MAXIMUM_TICKERS + 1)]):
        with pytest.raises(ValueError):
            earnings.normalize_tickers(bad)
    assert len(earnings.normalize_tickers([f"T{index}" for index in range(earnings.MAXIMUM_TICKERS)])) == earnings.MAXIMUM_TICKERS


def test_each_member_gets_a_state_and_no_coverage_is_never_read_as_no_earnings():
    answer = earnings.summarize_calendars(CALENDARS, ("BAC", "GS", "JPM", "MS", "WFC"), cutoff=NOW, days_forward=45)
    assert answer["contract"] == "sector-earnings-v1" and answer["source"] == "finnhub"
    assert answer["window"] == {"start": "2026-11-28", "today": "2026-12-05", "end": "2027-01-19"}
    assert answer["events"] == [
        {"ticker": "MS", "date": "2026-12-01", "time_precision": "UNKNOWN", "status": "COMPLETED", "past": True},
        {"ticker": "JPM", "date": "2027-01-14", "time_precision": "UNKNOWN", "status": "SCHEDULED", "past": False},
    ]
    assert {ticker: value["state"] for ticker, value in answer["members"].items()} == {
        "BAC": "NOT_PUBLISHED", "GS": "NONE_IN_WINDOW", "JPM": "SCHEDULED", "MS": "NO_COVERAGE", "WFC": "NO_COVERAGE"}
    assert answer["members"]["GS"]["coverage_end"] == "2027-01-18"
    # A shorter window leaves JPM's date out: covered, nothing in the window.
    short = earnings.summarize_calendars(CALENDARS, ("JPM",), cutoff=NOW, days_forward=30)
    assert short["events"] == [] and short["members"]["JPM"]["state"] == "NONE_IN_WINDOW"
    with pytest.raises(ValueError):
        earnings.summarize_calendars(CALENDARS, ("JPM",), cutoff=NOW, days_forward=earnings.MAXIMUM_DAYS_FORWARD + 1)


def test_the_api_role_still_does_not_read_market_events_directly():
    # The read goes through the published calendars; this keeps it so (a grant would be a separate, approved change).
    assert RELATIONS["ref.market_event_revisions"].api is False and RELATIONS["ref.market_event_coverage"].api is False


def test_cache_keeps_an_answer_for_its_seconds_and_drops_the_oldest():
    clock = [0.0]
    cache = earnings.SectorEarningsCache(ttl=600, size=2, monotonic=lambda: clock[0])
    loads = []

    def load(name):
        return lambda: loads.append(name) or {"name": name}

    assert cache.read("a", load("a")) == {"name": "a"}
    assert cache.read("a", load("a")) == {"name": "a"} and loads == ["a"]
    clock[0] = 601
    cache.read("a", load("a"))
    cache.read("b", load("b"))
    cache.read("c", load("c"))
    cache.read("a", load("a"))  # "a" was the oldest of three when "c" came in, so it was dropped
    assert loads == ["a", "a", "b", "c", "a"] and len(cache._items) == 2


class _Workspace:
    def __init__(self, busy=False):
        self.reads, self.busy = [], busy

    def read(self, ticker, contract, *, available_by, cohort_id=None, days_forward=30, read_mode="current", **_):
        self.reads.append((ticker, contract, days_forward, read_mode))
        if self.busy:
            raise PortalReadCapacityTimeout("all read slots are busy")
        if CALENDARS.get(ticker) is None:
            raise TickerPublicationUnavailable("NO_WORKSPACE")
        return {"available": True, "data": CALENDARS[ticker]}


def _client(workspace):
    app = create_realtime_portal_app(RealtimePortalRepositories(None, None, None, ticker_workspace=workspace), clock=lambda: NOW)
    return TestClient(app, raise_server_exceptions=False)


def test_route_reads_each_published_calendar_once_per_ticker_set_and_refuses_unbounded_requests():
    workspace = _Workspace()
    with _client(workspace) as client:
        first = client.get("/api/stocks/earnings-calendar", params={"tickers": "jpm,GS,BAC", "days_forward": 45})
        again = client.get("/api/stocks/earnings-calendar", params={"tickers": "BAC,GS,JPM", "days_forward": 45})
        too_many = client.get("/api/stocks/earnings-calendar", params={"tickers": ",".join(f"T{i}" for i in range(151))})
        too_far = client.get("/api/stocks/earnings-calendar", params={"tickers": "JPM", "days_forward": 61})
        malformed = client.get("/api/stocks/earnings-calendar", params={"tickers": "JPM;1"})
    assert first.status_code == again.status_code == 200 and first.json() == again.json()
    assert [read[:2] for read in workspace.reads] == [("BAC", "calendar"), ("GS", "calendar"), ("JPM", "calendar")]
    assert {read[2:] for read in workspace.reads} == {(45, "current")}
    assert first.json()["members"]["BAC"]["state"] == "NOT_PUBLISHED", "one missing workspace never fails the others"
    assert first.json()["members"]["JPM"]["state"] == "SCHEDULED"
    assert too_many.status_code == too_far.status_code == malformed.status_code == 422


def test_route_busy_database_is_503_and_no_repository_is_503():
    with _client(_Workspace(busy=True)) as client:
        assert client.get("/api/stocks/earnings-calendar", params={"tickers": "JPM"}).status_code == 503
    with _client(None) as client:
        assert client.get("/api/stocks/earnings-calendar", params={"tickers": "JPM"}).status_code == 503
