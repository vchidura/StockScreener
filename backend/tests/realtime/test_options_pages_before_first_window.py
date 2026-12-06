"""Nov 21 (user's go, Nov 23 package): Options pages between the open and the session's first Options window.

`REALTIME_V2_OPTIONS_PAGES_BEFORE_FIRST_WINDOW` off (the default) reads exactly as before; ON, a current Flow / Activity
/ Screener read of the portal's current Options cohort after the open and before the session's first pinned release is
answered from the session's chain capture and streamed prints, with an explicit marker. A pinned release of the session,
the time before the open, an older named cohort, a named session or nothing stored yet all read as before."""
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from options.discovery import EligibleChainQuery
from realtime import options_pages_before_first_window as since_open
from realtime.portal_api import RealtimePortalRepositories, create_realtime_portal_app
from realtime.portal_compatibility_repository import (
    ReleaseView,
    RealtimeOptionFlowRepository,
    RealtimeOptionScreenerRepository,
)
from realtime.preflight import ProviderTier


UTC = timezone.utc
SESSION = date(2026, 11, 23)  # Monday; the regular session opens 14:30 UTC
PREVIOUS = date(2026, 11, 20)
OPEN = datetime(2026, 11, 23, 14, 30, tzinfo=UTC)
NOW = datetime(2026, 11, 23, 14, 45, tzinfo=UTC)
BEFORE_OPEN = datetime(2026, 11, 23, 14, 20, tzinfo=UTC)
PREVIOUS_CUTOFF = datetime(2026, 11, 20, 20, 48, 7, tzinfo=UTC)
CAPTURED = datetime(2026, 11, 23, 14, 38, 14, tzinfo=UTC)
COHORT = UUID("01ec2830-3bc6-5c43-93a5-b762a09ecd6d")  # the portal's current Options cohort (Nov 20)
OLDER_COHORT = UUID("76e179aa-a38f-5ad8-8c46-2646ce5b53ea")
SESSION_COHORT = UUID("0badc0de-0000-5000-8000-000000000123")  # the Nov 23 Options cohort, no release yet
RELEASE = UUID("02ba62a5-ac88-5e18-876e-3c89f75af5d9")
SWITCH = since_open.SWITCH


def _breadth(ticker, kind, strike, volume, oi):
    return {
        "session_date": SESSION, "contract_ticker": ticker, "underlying": "SPY", "contract_type": kind,
        "expiration_date": date(2026, 11, 25), "strike_price": Decimal(strike), "day_volume": volume,
        "open_interest": oi, "last_trade_price": Decimal("1.1"), "last_trade_at": CAPTURED, "bid": Decimal("1.00"),
        "ask": Decimal("1.20"), "quote_at": CAPTURED, "implied_volatility": 0.2, "delta": 0.3, "gamma": 0.01,
        "theta": -0.2, "vega": 0.3, "underlying_price": Decimal("600"), "spot": Decimal("600"),
        "equity_cutoff": CAPTURED, "observed_at": CAPTURED, "contract_id": None,
    }


BREADTH_ROWS = [
    _breadth("O:SPY261125C00610000", "call", "610", 1200, 300),
    _breadth("O:SPY261125P00590000", "put", "590", 800, 900),
]
CAPTURES = [
    {"underlying": "QQQ", "state": "FAILED", "observed_at": CAPTURED + timedelta(seconds=6), "contracts": 0,
     "reason": "ConnectTimeout"},
    {"underlying": "SPY", "state": "COMPLETE", "observed_at": CAPTURED, "contracts": 2, "reason": None},
]
PRINT_AT = datetime(2026, 11, 23, 14, 41, 3, tzinfo=UTC)
AGGREGATES = [
    {"event_id": UUID(int=1), "event_time": PRINT_AT, "first_event_time": PRINT_AT - timedelta(minutes=2),
     "contract_ticker": "O:NVDA261127P00140000", "contract_id": 202, "underlyer": "NVDA", "price": Decimal("2.10"),
     "size": 40, "multiplier": 100, "premium": Decimal("8400"), "prior_open_interest": 5000, "event_count": 3},
    {"event_id": UUID(int=2), "event_time": PRINT_AT, "first_event_time": PRINT_AT, "contract_ticker":
     "O:SPY261125C00610000", "contract_id": 101, "underlyer": "SPY", "price": Decimal("1.15"), "size": 10,
     "multiplier": 100, "premium": Decimal("1150"), "prior_open_interest": 300, "event_count": 1},
    # No catalog contract: left out, as the window's page source never carries one.
    {"event_id": UUID(int=3), "event_time": PRINT_AT, "first_event_time": PRINT_AT, "contract_ticker":
     "O:AMD261127C00150000", "contract_id": None, "underlyer": "AMD", "price": Decimal("1"), "size": 1,
     "multiplier": 100, "premium": Decimal("100"), "prior_open_interest": None, "event_count": 1},
]
DETAIL = [
    {key: row[key] for key in ("event_id", "event_time", "contract_ticker", "contract_id", "underlyer", "price", "size",
                               "multiplier", "premium", "prior_open_interest")}
    for row in AGGREGATES
]


class _Cursor:
    """Answers each statement by what it reads; `fail` names statements that raise (a database error)."""

    description = [("x",)]

    def __init__(self, *, pinned=(COHORT, PREVIOUS, PREVIOUS_CUTOFF), captures=CAPTURES, breadth=BREADTH_ROWS,
                 session_cohort=SESSION_COHORT, aggregates=AGGREGATES, detail=DETAIL, fail=()):
        self.pinned, self.captures, self.breadth = pinned, captures, breadth
        self.session_cohort, self.aggregates, self.detail, self.fail = session_cohort, aggregates, detail, fail
        self.statements, self._rows = [], []

    def execute(self, statement, parameters=()):
        self.statements.append(statement)
        if any(marker in statement for marker in self.fail):
            raise RuntimeError("database error")
        self._rows = self._answer(statement, tuple(parameters or ()))

    def _answer(self, statement, parameters):
        if "FROM rt.advanced_options_read_pins AS pin" in statement:
            if self.pinned is None:
                return []
            cohort, session, cutoff = self.pinned
            return [{"cohort_id": str(cohort), "cutoff": cutoff, "session_date": session}]
        if "SELECT DISTINCT underlying FROM rt.option_breadth_captures" in statement:
            return [{"underlying": row["underlying"]} for row in self.captures
                    if parameters[0] == SESSION and row["observed_at"] <= parameters[1]]
        if "DISTINCT ON (underlying)" in statement:
            complete_only = "state='COMPLETE'" in statement
            return [dict(row) for row in self.captures if parameters[0] == SESSION
                    and row["underlying"] in parameters[1] and (row["state"] == "COMPLETE" or not complete_only)]
        if "count(*) AS row_count" in statement:
            # The breadth row cache's identity read (R47, permanent since r189): one summary row per underlying.
            found = {}
            for row in self.breadth:
                if parameters[0] == SESSION and row["underlying"] in parameters[1]:
                    found.setdefault(row["underlying"], []).append(row["observed_at"])
            return [{"underlying": name, "row_count": len(seen), "catalog_count": len(seen),
                     "first_observed": min(seen), "last_observed": max(seen),
                     "observed_sum": sum(item.timestamp() for item in seen)} for name, seen in sorted(found.items())]
        if "FROM rt.option_breadth_current" in statement:
            return [dict(row) for row in self.breadth if parameters[0] == SESSION and row["underlying"] in parameters[1]]
        if "manifest.manifest_kind='MARKET_OPTIONS'" in statement:
            return [] if self.session_cohort is None else [{"cohort_id": str(self.session_cohort)}]
        if "FROM rt.option_flow_events" in statement:
            assert parameters[0] == str(SESSION_COHORT) and parameters[1] == SESSION
            return [dict(row) for row in (self.aggregates if "array_agg" in statement else self.detail)]
        if "manifest.option_underlying_count" in statement:
            return [{"option_underlying_count": 16}]
        return []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def since_open_reads(self):
        return [statement for statement in self.statements if any(marker in statement for marker in (
            "advanced_options_read_pins", "option_breadth", "option_flow_events", "MARKET_OPTIONS", "SAVEPOINT",
        ))]


@pytest.fixture(autouse=True)
def _empty_breadth_row_cache():
    from realtime import advanced_options_breadth

    advanced_options_breadth._BREADTH_ROW_CACHE.clear()
    yield
    advanced_options_breadth._BREADTH_ROW_CACHE.clear()


def _factory(cursor):
    @contextmanager
    def factory():
        yield cursor

    return factory


PREVIOUS_FLOW = {
    "available": True, "reason": None, "data_tier": "REAL-TIME ADVANCED RESEARCH DATA",
    "generated_at": PREVIOUS_CUTOFF.isoformat(), "as_of": PREVIOUS_CUTOFF.isoformat(), "observed_at": None,
    "policy_sha256": "b" * 64, "model_version": "advanced-options-v2",
    "data": {"underlyers": [], "selected": "SPY", "session_date": PREVIOUS.isoformat()},
}


@pytest.fixture
def release(monkeypatch):
    """The named cohort's pinned release (the previous session's by default) and its stored pages."""
    state = {"session_date": PREVIOUS, "cohort_id": COHORT, "pages": []}

    def pin(_cursor, *, cohort_id):
        assert str(cohort_id) == str(state["cohort_id"])
        return RELEASE, PREVIOUS_CUTOFF

    def load(*_args, **_kwargs):
        return ReleaseView(
            release_id=RELEASE, cohort_id=state["cohort_id"], provider_tier=ProviderTier.MASSIVE_ADVANCED.value,
            release_class="CURRENT", session_date=state["session_date"], cutoff=PREVIOUS_CUTOFF, entries={},
        )

    class Publication:
        provider_tier = ProviderTier.MASSIVE_ADVANCED
        _payload = {}

        def read(self, **_kwargs):
            return dict(PREVIOUS_FLOW)

        def query(self, _request, **_kwargs):
            return {"available": True, "reason": None, "data": {"rows": [], "session_date": None}}

    def pages(_cursor, **arguments):
        state["pages"].append(arguments["artifact_kind"])
        return Publication(), {
            "release_id": str(RELEASE), "cutoff": PREVIOUS_CUTOFF, "scope_sha256": "a" * 64,
            "retained_session_date": state["session_date"].isoformat(), "valid_until": None, "checked_at": None,
            "stale": False, "staleness_seconds": 0, "serving_latest_available": False,
        }

    monkeypatch.setattr("realtime.portal_compatibility_repository.load_enabled_advanced_options_release_cursor", pin)
    monkeypatch.setattr("realtime.portal_compatibility_repository.load_release", load)
    monkeypatch.setattr("realtime.advanced_options_projection.load_advanced_options_page_release_cursor", pages)
    return state


def _flow(cursor, *, now=NOW, cohort_id=COHORT, **arguments):
    repository = RealtimeOptionFlowRepository(
        _factory(cursor), transaction_configured=True, require_read_pin=True, reads_enabled=True,
    )
    return repository.flow(available_by=now, cohort_id=cohort_id, **arguments)


def _screener(cursor, request=None, *, now=NOW):
    repository = RealtimeOptionScreenerRepository(
        _factory(cursor), transaction_configured=True, require_read_pin=True, reads_enabled=True,
    )
    return repository.eligible_chain(request or EligibleChainQuery(), available_by=now, cohort_id=COHORT)


def _previous_flow_served(result, release):
    assert "phase" not in result and "since_open" not in result
    assert result["data"]["session_date"] == PREVIOUS.isoformat()
    assert result["release_id"] == str(RELEASE)
    assert "FLOW" in release["pages"]


# --- OFF: byte for byte as before -------------------------------------------------------------------------------------


@pytest.mark.parametrize("value", (None, "OFF", "off", "1", "true", ""))
def test_off_reads_flow_and_screener_exactly_as_before(monkeypatch, release, value):
    if value is None:
        monkeypatch.delenv(SWITCH, raising=False)
    else:
        monkeypatch.setenv(SWITCH, value)
    flow_cursor, screener_cursor = _Cursor(), _Cursor()

    flow = _flow(flow_cursor, underlyer="SPY")
    screener = _screener(screener_cursor)

    _previous_flow_served(flow, release)
    assert flow_cursor.since_open_reads() == [] and screener_cursor.since_open_reads() == []
    assert "phase" not in screener and screener["release_id"] == str(RELEASE)
    assert release["pages"] == ["FLOW", "SCREENER"]


def test_switch_reads_on_only():
    assert since_open.options_pages_before_first_window_enabled({}) is False
    assert since_open.options_pages_before_first_window_enabled({SWITCH: "OFF"}) is False
    assert since_open.options_pages_before_first_window_enabled({SWITCH: "yes"}) is False
    assert since_open.options_pages_before_first_window_enabled({SWITCH: " on "}) is True


def test_off_and_on_answer_the_same_once_the_first_release_is_pinned(monkeypatch, release):
    release["session_date"] = SESSION
    monkeypatch.delenv(SWITCH, raising=False)
    off_cursor = _Cursor(pinned=(COHORT, SESSION, NOW - timedelta(minutes=3)))
    off = _flow(off_cursor, underlyer="SPY")
    monkeypatch.setenv(SWITCH, "ON")
    on_cursor = _Cursor(pinned=(COHORT, SESSION, NOW - timedelta(minutes=3)))
    on = _flow(on_cursor, underlyer="SPY")

    assert on == off and "phase" not in on
    # The release's session is the opened one: decided before any SQL.
    assert on_cursor.since_open_reads() == [] and on_cursor.statements == off_cursor.statements


# --- ON: session open, no release of it yet ---------------------------------------------------------------------------


def test_flow_serves_the_session_since_the_open_with_the_marker(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor()

    result = _flow(cursor, underlyer="SPY")

    assert result["phase"] == since_open.PHASE == "SINCE_OPEN_BEFORE_FIRST_WINDOW"
    marker = result["since_open"]
    assert marker["session_date"] == SESSION.isoformat() and marker["session_open"] == OPEN.isoformat()
    assert marker["chain_captured_at"] == CAPTURED.isoformat() and marker["stream_as_of"] == PRINT_AT.isoformat()
    assert marker["options_cohort_id"] == str(SESSION_COHORT) and marker["alerts"] == "AWAIT_FIRST_WINDOW"
    assert marker["replaces_release"] == {"session_date": PREVIOUS.isoformat(), "cutoff": PREVIOUS_CUTOFF.isoformat()}
    data = result["data"]
    assert data["session_date"] == SESSION.isoformat() and data["selected"] == "SPY"
    assert [row["underlying"] for row in data["underlyers"]] == ["NVDA", "QQQ", "SPY"]  # captures + streamed prints
    assert data["coverage_source"] == "BREADTH" and data["breadth"]["breadth_state"] == "COMPLETE"
    assert data["breadth_fallback"] == {"selected": False, "streamed_only": ["NVDA", "QQQ"]}
    spy = data["selected_summary"]
    assert (spy["call_volume"], spy["put_volume"], spy["total_open_interest"]) == (1200, 800, 1200)
    nvda = next(row for row in data["underlyers"] if row["underlying"] == "NVDA")
    assert nvda["put_volume"] == 40 and nvda["contract_count"] == 1  # the streamed prints
    assert {row["contract_ticker"] for row in data["event_detail_page"]["rows"]} == {"O:SPY261125C00610000"}
    assert result["available"] is True and result["as_of"] == CAPTURED.isoformat()
    assert "release_id" not in result and release["pages"] == []  # the previous release is not read
    assert {read["read"]: read["status"] for read in data["optional_reads"]} == {
        "flow_breadth": "AVAILABLE", "flow_stream": "AVAILABLE",
    }


def test_activity_reads_every_ticker_and_selects_one_with_a_complete_chain(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")

    result = _flow(_Cursor())

    data = result["data"]
    assert result["phase"] == since_open.PHASE and data["selected"] == "SPY"
    board = {row["underlying"]: row for row in data["underlyers"]}
    assert board["SPY"]["coverage_source"] == "BREADTH" and board["SPY"]["total_volume"] == 2000
    assert board["NVDA"]["total_volume"] == 40 and "coverage_source" not in board["NVDA"]
    assert board["QQQ"]["contract_count"] == 0


def test_screener_serves_the_session_chain_capture_with_the_marker(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor()

    result = _screener(cursor, EligibleChainQuery(contract_type="CALL"))

    assert result["phase"] == since_open.PHASE and result["available"] is True
    assert result["since_open"]["session_date"] == SESSION.isoformat()
    assert result["since_open"]["chain_captured_at"] == CAPTURED.isoformat()
    rows = result["data"]["rows"]
    assert [row["contract_ticker"] for row in rows] == ["O:SPY261125C00610000"]
    assert rows[0]["coverage_source"] == "BREADTH" and rows[0]["day_volume"] == 1200
    coverage = {row["underlying"]: row for row in result["data"]["coverage"]}
    assert coverage["SPY"]["breadth_state"] == "COMPLETE" and coverage["SPY"]["retained"] == 2
    assert coverage["QQQ"]["breadth_state"] == "FAILED" and coverage["QQQ"]["retained"] == 0
    assert result["generated_at"] == NOW.isoformat() and release["pages"] == []
    assert {read["read"]: read["status"] for read in result["data"]["optional_reads"]} == {
        "screener_breadth": "AVAILABLE",
    }
    assert not any("option_flow_events" in statement for statement in cursor.statements)


def test_screener_screens_and_filters_the_capture_like_a_release(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    from options.discovery import ContractRange

    result = _screener(_Cursor(), EligibleChainQuery(
        filters=(ContractRange(field="day_volume", minimum=1000),), sort="open_interest",
    ))

    assert [row["contract_ticker"] for row in result["data"]["rows"]] == ["O:SPY261125C00610000"]
    assert result["data"]["total"] == 1


def test_the_stream_failing_serves_the_chain_capture_and_says_so(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor(fail=("FROM rt.option_flow_events",))

    result = _flow(cursor, underlyer="SPY")

    assert result["phase"] == since_open.PHASE and result["since_open"]["stream_as_of"] is None
    assert [row["underlying"] for row in result["data"]["underlyers"]] == ["QQQ", "SPY"]
    assert {read["read"]: read for read in result["data"]["optional_reads"]}["flow_stream"]["status"] == "FALLBACK"
    assert "ROLLBACK TO SAVEPOINT options_pages_since_open_stream" in cursor.statements


def test_streamed_prints_alone_serve_a_ticker_before_its_first_capture(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")

    result = _flow(_Cursor(), underlyer="NVDA")

    data = result["data"]
    assert result["phase"] == since_open.PHASE and data["selected"] == "NVDA"
    assert data["breadth_fallback"]["selected"] is True and data["selected_summary"]["put_volume"] == 40
    assert result["as_of"] == PRINT_AT.isoformat()


# --- ON: everything that reads as before ------------------------------------------------------------------------------


def test_before_the_open_reads_as_before(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor()

    result = _flow(cursor, now=BEFORE_OPEN, underlyer="SPY")

    _previous_flow_served(result, release)
    assert cursor.since_open_reads() == []


def test_a_weekend_reads_as_before(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor()

    result = _flow(cursor, now=datetime(2026, 11, 21, 16, 0, tzinfo=UTC), underlyer="SPY")

    _previous_flow_served(result, release)
    assert cursor.since_open_reads() == []


def test_an_explicit_older_cohort_is_never_substituted(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    release["cohort_id"] = OLDER_COHORT
    cursor = _Cursor()  # the newest pin is COHORT's

    result = _flow(cursor, cohort_id=OLDER_COHORT, underlyer="SPY")

    _previous_flow_served(result, release)
    assert not any("option_breadth" in statement for statement in cursor.statements)


def test_a_pinned_release_of_the_session_reads_as_before(monkeypatch, release):
    """The named cohort's pin still names the previous session, but a newer pin (the session's) exists."""
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor(pinned=(SESSION_COHORT, SESSION, NOW - timedelta(minutes=2)))

    result = _flow(cursor, underlyer="SPY")

    _previous_flow_served(result, release)


def test_nothing_stored_for_the_session_yet_reads_as_before(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor(captures=[], breadth=[], session_cohort=None)

    flow = _flow(cursor, underlyer="SPY")
    screener = _screener(_Cursor(captures=[], breadth=[], session_cohort=None))

    _previous_flow_served(flow, release)
    assert "phase" not in screener and screener["release_id"] == str(RELEASE)


def test_a_ticker_with_nothing_stored_yet_reads_as_before(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")

    result = _flow(_Cursor(), underlyer="TSLA")

    _previous_flow_served(result, release)


def test_a_named_session_or_retained_read_reads_as_before(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor()

    retained = _flow(cursor, underlyer="SPY", session_date=PREVIOUS, read_mode="retained")
    screener = _screener(cursor, EligibleChainQuery(session_date=PREVIOUS))

    _previous_flow_served(retained, release)
    assert "phase" not in screener
    assert cursor.since_open_reads() == []


def test_a_failed_since_open_read_serves_the_release(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor(fail=("SELECT DISTINCT underlying FROM rt.option_breadth_captures",))

    result = _flow(cursor, underlyer="SPY")

    _previous_flow_served(result, release)
    assert "ROLLBACK TO SAVEPOINT options_pages_since_open_read" in cursor.statements


def test_options_alert_pages_stay_release_bound(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    from realtime.portal_compatibility_repository import RealtimeOptionsAlertsPageRepository

    cursor = _Cursor()
    repository = RealtimeOptionsAlertsPageRepository(
        _factory(cursor), transaction_configured=True, require_read_pin=True, reads_enabled=True,
    )
    try:
        repository.read("datasets", available_by=NOW, cohort_id=COHORT)
    except Exception:  # noqa: BLE001 - the stub release has no alert pages; only what was read matters here
        pass
    assert not any(
        "advanced_options_read_pins AS pin" in statement or "options_pages_since_open" in statement
        for statement in cursor.statements
    )


# --- Overview (exposure): already the newest capture; ON adds the marker only -----------------------------------------


def _exposure(monkeypatch, cursor, session, *, now=NOW):
    monkeypatch.setattr(
        "realtime.options_exposure_read.exposure_from_breadth_cursor",
        lambda *_args, **_kwargs: {"available": True, "session_date": session.isoformat(),
                                   "observed_at": CAPTURED.isoformat(), "underlyer": "SPY"},
    )
    repository = RealtimeOptionFlowRepository(_factory(cursor), transaction_configured=True)
    return repository.exposure(available_by=now, underlyer="SPY")


def test_exposure_is_marked_only_on_and_only_for_the_opened_session_before_its_release(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    off_cursor = _Cursor()
    off = _exposure(monkeypatch, off_cursor, SESSION)
    assert "phase" not in off and off_cursor.statements == []

    monkeypatch.setenv(SWITCH, "ON")
    on = _exposure(monkeypatch, _Cursor(), SESSION)
    assert on["phase"] == since_open.PHASE and on["since_open"]["chain_captured_at"] == CAPTURED.isoformat()
    assert {key: on[key] for key in off} == off

    released = _exposure(monkeypatch, _Cursor(pinned=(SESSION_COHORT, SESSION, NOW - timedelta(minutes=2))), SESSION)
    assert "phase" not in released
    previous_cursor = _Cursor()
    previous = _exposure(monkeypatch, previous_cursor, PREVIOUS)  # no capture of the session yet
    assert "phase" not in previous and previous_cursor.statements == []
    early_cursor = _Cursor()
    assert "phase" not in _exposure(monkeypatch, early_cursor, PREVIOUS, now=BEFORE_OPEN)
    assert early_cursor.statements == []


def test_exposure_marker_failure_serves_the_read_unmarked(monkeypatch):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _Cursor(fail=("advanced_options_read_pins",))

    result = _exposure(monkeypatch, cursor, SESSION)

    assert "phase" not in result and result["session_date"] == SESSION.isoformat()
    assert "ROLLBACK TO SAVEPOINT options_pages_since_open_check" in cursor.statements


# --- Routes: the JSON the portal receives -----------------------------------------------------------------------------


def _client(cursor):
    flow = RealtimeOptionFlowRepository(
        _factory(cursor), transaction_configured=True, require_read_pin=True, reads_enabled=True,
    )
    screener = RealtimeOptionScreenerRepository(
        _factory(cursor), transaction_configured=True, require_read_pin=True, reads_enabled=True,
    )
    app = create_realtime_portal_app(
        RealtimePortalRepositories(None, None, None, option_flow=flow, option_screener=screener),
        clock=lambda: NOW, advanced_options_v2_enabled=True,
    )
    return TestClient(app)


def test_routes_carry_the_marker_as_json(monkeypatch, release):
    monkeypatch.setenv(SWITCH, "ON")
    with _client(_Cursor()) as client:
        flow = client.get("/api/options/flow", params={"cohort_id": str(COHORT), "underlyer": "SPY"})
        activity = client.get("/api/options/flow", params={"cohort_id": str(COHORT)})
        screener = client.post("/api/options/eligible-chain/query", params={"cohort_id": str(COHORT)}, json={})

    for response in (flow, activity, screener):
        assert response.status_code == 200
        body = response.json()
        assert body["phase"] == "SINCE_OPEN_BEFORE_FIRST_WINDOW"
        assert body["since_open"]["session_date"] == "2026-11-23"
    assert flow.json()["data"]["session_date"] == "2026-11-23"
    assert screener.json()["data"]["rows"][0]["underlying"] == "SPY"


def test_routes_off_carry_no_marker(monkeypatch, release):
    monkeypatch.delenv(SWITCH, raising=False)
    with _client(_Cursor()) as client:
        flow = client.get("/api/options/flow", params={"cohort_id": str(COHORT), "underlyer": "SPY"})

    assert flow.status_code == 200 and "phase" not in flow.json()
    assert flow.json()["data"]["session_date"] == PREVIOUS.isoformat()


# --- Open interest change in the Screener (REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE, Nov 21) --------------------------------

OI_SWITCH = "REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE"
OI_FIELDS = ("open_interest_previous", "open_interest_change", "open_interest_change_fraction")
# The previous session's close snapshot: the call had 200 open (300 today), the put none (900 today).
DAILY = [
    {"contract_ticker": "O:SPY261125C00610000", "open_interest": 200},
    {"contract_ticker": "O:SPY261125P00590000", "open_interest": 0},
]


class _OiCursor(_Cursor):
    def __init__(self, *, daily=DAILY, names=("QQQ", "SPY"), **arguments):
        super().__init__(**arguments)
        self.daily, self.names = daily, list(names)

    def _answer(self, statement, parameters):
        if "FROM rt.option_breadth_daily" in statement:
            if "max(session_date)" in statement:
                assert parameters == (SESSION,)
                return [{"previous_session": PREVIOUS}]
            assert parameters == (PREVIOUS, self.names)
            return [dict(row) for row in self.daily]
        return super()._answer(statement, parameters)

    def oi_reads(self):
        return [statement for statement in self.statements
                if "option_breadth_daily" in statement or "options_screen_oi_change" in statement]


@pytest.fixture
def oi_change(monkeypatch):
    from realtime import portal_compatibility_repository as repository

    repository._SCREEN_PREVIOUS_OPEN_INTEREST._items.clear()
    monkeypatch.setenv(OI_SWITCH, "ON")
    yield
    repository._SCREEN_PREVIOUS_OPEN_INTEREST._items.clear()


def _oi(result):
    return {row["contract_ticker"][-9:-8]: tuple(row[key] for key in OI_FIELDS) for row in result["data"]["rows"]}


@pytest.mark.parametrize("value", (None, "", "OFF", "off"))
def test_oi_change_off_reads_nothing_more_and_serves_the_rows_as_before(monkeypatch, release, value):
    from realtime.advanced_options_breadth import breadth_screener_row

    monkeypatch.setenv(SWITCH, "ON")
    monkeypatch.delenv(OI_SWITCH, raising=False)
    before = _OiCursor()
    expected = _screener(before)
    from realtime import advanced_options_breadth

    advanced_options_breadth._BREADTH_ROW_CACHE.clear()  # both reads build their rows (R47 cache, permanent)
    if value is not None:
        monkeypatch.setenv(OI_SWITCH, value)
    cursor = _OiCursor()

    result = _screener(cursor)

    assert result == expected and cursor.statements == before.statements and cursor.oi_reads() == []
    # The served row is the chain capture's row and its day premium: no key of the open interest change.
    assert [set(row) for row in result["data"]["rows"]] == [
        set(breadth_screener_row(row)) | {"day_premium", "spread_fraction"} for row in BREADTH_ROWS]
    assert [read["read"] for read in result["data"]["optional_reads"]] == ["screener_breadth"]
    # The release path the same: the page is asked exactly as before.
    asked = {}
    monkeypatch.delenv(SWITCH)
    monkeypatch.setattr(
        "realtime.advanced_options_projection.AdvancedOptionsScreenerPagePublication.query",
        lambda _self, _request, **arguments: asked.update(arguments) or {"available": True, "data": {"rows": []}},
    )
    released = _OiCursor()
    _release_screener(monkeypatch, released)
    assert set(asked) == {"cohort_id", "provider_tier", "scope_sha256", "breadth_rows", "breadth_coverage"}
    assert released.oi_reads() == []


def test_oi_change_on_since_open_rows_carry_the_change(monkeypatch, release, oi_change):
    from options.discovery import OiChangeEligibleChainQuery

    monkeypatch.setenv(SWITCH, "ON")
    cursor = _OiCursor()

    result = _screener(cursor, OiChangeEligibleChainQuery(sort="open_interest_change"))

    assert result["phase"] == since_open.PHASE
    # Sorted by the change: the put (0 -> 900, no fraction of 0) before the call (200 -> 300, +50%).
    assert _oi(result) == {"P": (0, 900, None), "C": (200, 100, 0.5)}
    assert [row["contract_type"] for row in result["data"]["rows"]] == ["PUT", "CALL"]
    assert {read["read"]: read["status"] for read in result["data"]["optional_reads"]} == {
        "screener_breadth": "AVAILABLE", "screener_open_interest_change": "AVAILABLE",
    }
    assert cursor.oi_reads() == [
        "SAVEPOINT options_screen_oi_change",
        "SELECT max(session_date) AS previous_session FROM rt.option_breadth_daily WHERE session_date<%s",
        "SELECT contract_ticker,open_interest FROM rt.option_breadth_daily WHERE session_date=%s AND underlying=ANY(%s)",
        "RELEASE SAVEPOINT options_screen_oi_change",
    ]
    filtered = _screener(_OiCursor(), OiChangeEligibleChainQuery(
        filters=({"field": "open_interest_change_fraction", "minimum": 0.25},)))
    assert _oi(filtered) == {"C": (200, 100, 0.5)}
    # Neither contract moved by 1000: the screen is known and selects nothing.
    screened = _screener(_OiCursor(), OiChangeEligibleChainQuery(screen_id="oi-change-opened"))
    assert screened["data"]["rows"] == [] and screened["data"]["screen"]["id"] == "oi-change-opened"


@pytest.mark.parametrize("fail", ("max(session_date)", "SELECT contract_ticker,open_interest"))
def test_oi_change_read_failure_serves_the_rows_with_the_fields_null(monkeypatch, release, oi_change, fail):
    monkeypatch.setenv(SWITCH, "ON")
    cursor = _OiCursor(fail=(fail,))

    result = _screener(cursor)

    assert result["phase"] == since_open.PHASE and result["available"] is True
    assert _oi(result) == {"C": (None, None, None), "P": (None, None, None)}
    reads = {read["read"]: read for read in result["data"]["optional_reads"]}
    assert reads["screener_breadth"]["status"] == "AVAILABLE"
    assert reads["screener_open_interest_change"] == {
        "read": "screener_open_interest_change", "status": "FALLBACK",
        "reason_code": "OPEN_INTEREST_CHANGE_UNAVAILABLE", "serving_source": "NOT_SERVED",
    }
    assert cursor.oi_reads()[-1] == "ROLLBACK TO SAVEPOINT options_screen_oi_change"
    assert "ROLLBACK TO SAVEPOINT options_pages_since_open_read" not in cursor.statements


def test_oi_change_with_no_earlier_close_snapshot_serves_nulls_as_available(monkeypatch, release, oi_change):
    monkeypatch.setenv(SWITCH, "ON")

    result = _screener(_Cursor())  # this cursor answers the unknown statement with no row

    assert _oi(result) == {"C": (None, None, None), "P": (None, None, None)}
    assert {read["read"]: read["status"] for read in result["data"]["optional_reads"]} == {
        "screener_breadth": "AVAILABLE", "screener_open_interest_change": "AVAILABLE",
    }


def _release_screener(monkeypatch, cursor, request=None):
    """The Screener over a pinned release of the session (after its first window): the release's own page."""
    from realtime import advanced_options_projection as projection

    monkeypatch.setattr(projection, "_validate_page_identity", lambda *_a, **_k: None)
    publication = projection.AdvancedOptionsScreenerPagePublication({
        "provider_tier": ProviderTier.MASSIVE_ADVANCED.value, "scope_sha256": "a" * 64,
        "session_date": SESSION.isoformat(), "underlyers": ["SPY"], "filter_values": {},
        "rows": [{
            "contract_ticker": "O:SPY261125C00600000", "underlying": "SPY", "contract_type": "CALL", "calendar_dte": 2,
            "day_volume": 50, "open_interest": 4000, "mark": "3.00", "model_mark": "3.00", "contract_id": 7,
            "volume_open_interest_ratio": "0.0125", "expiration_date": "2026-11-25", "strike": "600",
        }],
        "coverage": [{"underlying": "SPY", "market_time": CAPTURED.isoformat(), "observed_time": CAPTURED.isoformat()}],
        "published_at": NOW.isoformat(), "policy_sha256": "p" * 64,
    })
    release = {
        "release_id": str(RELEASE), "cutoff": PREVIOUS_CUTOFF, "scope_sha256": "a" * 64,
        "retained_session_date": SESSION.isoformat(), "valid_until": None, "checked_at": None, "stale": False,
        "staleness_seconds": 0, "serving_latest_available": False,
    }
    monkeypatch.setattr(
        "realtime.advanced_options_projection.load_advanced_options_page_release_cursor",
        lambda _cursor, **_arguments: (publication, release),
    )
    return _screener(cursor, request)


def test_oi_change_on_release_rows_published_and_chain_carry_the_change(monkeypatch, release, oi_change):
    from options.discovery import OiChangeEligibleChainQuery

    daily = [*DAILY, {"contract_ticker": "O:SPY261125C00600000", "open_interest": 2500}]
    cursor = _OiCursor(daily=daily, names=("SPY",))

    result = _release_screener(monkeypatch, cursor, OiChangeEligibleChainQuery(sort="open_interest_change"))

    assert "phase" not in result and result["release_id"] == str(RELEASE)
    rows = {row["contract_ticker"]: tuple(row[key] for key in OI_FIELDS) for row in result["data"]["rows"]}
    assert rows == {
        "O:SPY261125C00600000": (2500, 1500, 0.6),   # the release's published row
        "O:SPY261125P00590000": (0, 900, None),      # chain rows
        "O:SPY261125C00610000": (200, 100, 0.5),
    }
    assert list(rows)[0] == "O:SPY261125C00600000"
    assert {read["read"]: read["status"] for read in result["data"]["optional_reads"]} == {
        "screener_breadth": "AVAILABLE", "screener_open_interest_change": "AVAILABLE",
    }
    screened = _release_screener(monkeypatch, _OiCursor(daily=daily, names=("SPY",)),
                                 OiChangeEligibleChainQuery(screen_id="oi-change-opened"))
    assert [row["contract_ticker"] for row in screened["data"]["rows"]] == ["O:SPY261125C00600000"]
    failed = _release_screener(monkeypatch, _OiCursor(daily=daily, names=("SPY",), fail=("max(session_date)",)))
    assert all(row[key] is None for row in failed["data"]["rows"] for key in OI_FIELDS)
    assert len(failed["data"]["rows"]) == 3
    assert {read["read"]: read["status"] for read in failed["data"]["optional_reads"]} == {
        "screener_breadth": "AVAILABLE", "screener_open_interest_change": "FALLBACK",
    }


def test_oi_change_switch_with_another_value_raises(monkeypatch, release):
    monkeypatch.setenv(OI_SWITCH, "RECORD")
    with pytest.raises(ValueError, match=OI_SWITCH):
        _screener(_Cursor())
    with pytest.raises(ValueError, match=OI_SWITCH):
        _client(_Cursor())
