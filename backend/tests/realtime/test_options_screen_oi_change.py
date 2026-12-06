"""Nov 21: day-over-day open interest change in the Options Screener (`REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE`).

Off (unset, blank, OFF: the default) the catalog, the request contract and the rows are exactly as before and nothing
more is read. ON, every Screener row carries `open_interest_previous`, `open_interest_change` and
`open_interest_change_fraction` (the chain's open interest minus the previous session's close snapshot, matched per
contract; null where it cannot be computed), the two change fields can be filtered and sorted, and two screens over
them are listed. A failed read of the previous session serves the rows with the fields null. Any other value raises.
The repository reads (since-open and release paths) are tested in test_options_pages_before_first_window.py."""
from datetime import date, datetime, timezone
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from options.discovery import (
    CONTRACT_FILTERS, OI_CHANGE_CONTRACT_FILTERS, OPTIONS_SCREEN_OI_CHANGE_SWITCH as SWITCH, SCREENER_EXTRA_FILTERS, ContractRange,
    EligibleChainQuery, OiChangeEligibleChainQuery, contract_filter_sql, contract_filters,
    options_screen_oi_change_enabled,
)
from options.screens import (
    available_screens, builtin_screen_catalog, builtin_screens, derive_screen_fields, evaluate_screen,
    oi_change_screens, open_interest_change_fields,
)
from options.strategies.registry import build_discovery_catalog
from realtime import portal_compatibility_repository as repository
from realtime.portal_api import RealtimePortalRepositories, create_realtime_portal_app

NOW = datetime(2026, 11, 23, 15, 0, tzinfo=timezone.utc)
SESSION, PREVIOUS = date(2026, 11, 23), date(2026, 11, 20)
COHORT = UUID(int=1)
OI_FIELDS = ("open_interest_previous", "open_interest_change", "open_interest_change_fraction")
OI_SCREENS = ("oi-change-opened", "oi-change-closed")


def _row(ticker, underlying="SPY", kind="CALL", *, oi=1000, volume=100):
    return {"contract_ticker": ticker, "underlying": underlying, "contract_type": kind, "calendar_dte": 10,
            "day_volume": volume, "open_interest": oi, "mark": "2.00", "model_mark": "2.00",
            "volume_open_interest_ratio": None if not oi else str(volume / oi), "expiration_date": "2026-12-04",
            "strike": "600", "contract_id": 0}


def _publication(monkeypatch, rows=()):
    from realtime import advanced_options_projection as projection

    monkeypatch.setattr(projection, "_validate_page_identity", lambda *_a, **_k: None)
    return projection.AdvancedOptionsScreenerPagePublication({
        "provider_tier": "MASSIVE_ADVANCED", "scope_sha256": "s" * 64, "rows": list(rows),
        "coverage": [{"underlying": name, "market_time": NOW.isoformat(), "observed_time": NOW.isoformat()}
                     for name in ("SPY", "NVDA")],
        "underlyers": ["SPY", "NVDA"], "filter_values": {}, "published_at": NOW.isoformat(), "policy_sha256": "p" * 64,
    })


def _query(publication, request, **arguments):
    return publication.query(request, cohort_id=COHORT, provider_tier="MASSIVE_ADVANCED", scope_sha256="s" * 64,
                             **arguments)["data"]


def _app():
    return create_realtime_portal_app(RealtimePortalRepositories(None, None, None), clock=lambda: NOW)


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    repository._SCREEN_PREVIOUS_OPEN_INTEREST._items.clear()


# --- the switch -------------------------------------------------------------------------------------------------------


def test_the_switch_is_off_unless_on_and_anything_else_raises(monkeypatch):
    assert SWITCH == "REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE"
    for value in ({}, {SWITCH: ""}, {SWITCH: "  "}, {SWITCH: "OFF"}, {SWITCH: "off"}):
        assert options_screen_oi_change_enabled(value) is False
    for value in ("ON", "on", " On "):
        assert options_screen_oi_change_enabled({SWITCH: value}) is True
    for value in ("1", "true", "RECORD", "yes", "ONN"):
        with pytest.raises(ValueError, match=SWITCH):
            options_screen_oi_change_enabled({SWITCH: value})
        monkeypatch.setenv(SWITCH, value)
        with pytest.raises(ValueError, match=SWITCH):
            repository._options_screen_oi_change()
        with pytest.raises(ValueError, match=SWITCH):
            _app()
    monkeypatch.setenv(SWITCH, "ON")
    assert repository._options_screen_oi_change() is True
    monkeypatch.delenv(SWITCH)
    assert repository._options_screen_oi_change() is False


# --- OFF: as before ---------------------------------------------------------------------------------------------------


def test_off_the_catalog_fields_and_screens_are_as_before():
    assert not set(OI_CHANGE_CONTRACT_FILTERS) & set(CONTRACT_FILTERS)
    assert contract_filters() is CONTRACT_FILTERS
    assert available_screens() is builtin_screens() and not set(OI_SCREENS) & set(builtin_screens())
    assert not set(OI_SCREENS) & {item["id"] for item in builtin_screen_catalog()}
    with TestClient(_app()) as client:
        served = client.get("/api/options/discovery-catalog", params={"cohort_id": str(COHORT)})
    assert served.status_code == 200
    body = served.json()
    # Dec 6: the realtime Screener's catalog adds its own fields (spread, IV rank, IV percentile) after the contract
    # filters; with the switch off it still has no open interest change field or screen.
    assert {key: value for key, value in body.items() if key != "contract_filters"} == {
        **build_discovery_catalog(), "screens": builtin_screen_catalog(),
    }
    assert list(body["contract_filters"]) == [*CONTRACT_FILTERS, *SCREENER_EXTRA_FILTERS]
    assert all(body["contract_filters"][key] == value for key, value in CONTRACT_FILTERS.items())
    assert list(served.json()["contract_filters"]) == [*CONTRACT_FILTERS, *SCREENER_EXTRA_FILTERS]


@pytest.mark.parametrize("value", (None, "", "OFF", "off"))
def test_off_a_request_naming_the_new_fields_is_refused_like_any_unknown_field(monkeypatch, value):
    if value is not None:
        monkeypatch.setenv(SWITCH, value)

    def refused(body, name):
        with TestClient(_app()) as client:
            response = client.post("/api/options/eligible-chain/query", params={"cohort_id": str(COHORT)}, json=body)
        assert response.status_code == 422
        return [{**item, "input": item["input"] if item["input"] != name else "<field>"}
                for item in response.json()["detail"]]

    for name in OI_CHANGE_CONTRACT_FILTERS:
        assert refused({"sort": name}, name) == refused({"sort": "not_a_field"}, "not_a_field")
        assert refused({"filters": [{"field": name, "minimum": 1}]}, name) == refused(
            {"filters": [{"field": "not_a_field", "minimum": 1}]}, "not_a_field")
        with pytest.raises(ValidationError):
            EligibleChainQuery(sort=name)
        with pytest.raises(ValidationError):
            ContractRange(field=name, minimum=1)


def test_off_the_rows_carry_no_new_keys_and_the_new_screens_are_unknown(monkeypatch):
    published, breadth = [_row("O:SPY_A", oi=4000)], [_row("O:SPY_B", oi=2000), _row("O:NVDA_A", "NVDA", oi=600)]
    publication = _publication(monkeypatch, published)
    data = _query(publication, EligibleChainQuery(sort="open_interest"), breadth_rows=breadth)
    # Exactly what the page served before: the stored row and its derived day premium, nothing else.
    assert data["rows"] == [{**row, **derive_screen_fields(row)} for row in (*published, *breadth)]
    assert not any(key in row for row in data["rows"] for key in OI_FIELDS)
    for screen_id in OI_SCREENS:
        with pytest.raises(ValueError, match="Unknown Options screen"):
            _query(publication, EligibleChainQuery(screen_id=screen_id), breadth_rows=breadth)


# --- ON: the fields ---------------------------------------------------------------------------------------------------


def test_the_change_is_todays_open_interest_minus_the_previous_sessions():
    previous = {"O:A": 1000, "O:B": 0, "O:C": 4000, "O:E": 500}
    assert open_interest_change_fields({"contract_ticker": "O:A", "open_interest": 1500}, previous) == {
        "open_interest_previous": 1000, "open_interest_change": 500, "open_interest_change_fraction": 0.5}
    # A previous open interest of 0: the change is known, its fraction is not.
    assert open_interest_change_fields({"contract_ticker": "O:B", "open_interest": 1200}, previous) == {
        "open_interest_previous": 0, "open_interest_change": 1200, "open_interest_change_fraction": None}
    assert open_interest_change_fields({"contract_ticker": "O:C", "open_interest": "1000"}, previous) == {
        "open_interest_previous": 4000, "open_interest_change": -3000, "open_interest_change_fraction": -0.75}
    # Not in the previous session's snapshot, or no open interest today: every key present, null where unknown.
    assert open_interest_change_fields({"contract_ticker": "O:D", "open_interest": 900}, previous) == {
        "open_interest_previous": None, "open_interest_change": None, "open_interest_change_fraction": None}
    assert open_interest_change_fields({"contract_ticker": "O:E", "open_interest": None}, previous) == {
        "open_interest_previous": 500, "open_interest_change": None, "open_interest_change_fraction": None}
    assert open_interest_change_fields({"contract_ticker": "O:A", "open_interest": 1500}, {}) == dict.fromkeys(OI_FIELDS)


def test_on_published_and_chain_rows_carry_the_change_and_it_filters_and_sorts(monkeypatch):
    publication = _publication(monkeypatch, [_row("O:SPY_A", oi=4000)])
    breadth = [_row("O:SPY_B", oi=2000), _row("O:SPY_C", oi=300), _row("O:NVDA_A", "NVDA", oi=600),
               _row("O:NVDA_B", "NVDA", oi=None)]
    previous = {"O:SPY_A": 1000, "O:SPY_B": 2500, "O:SPY_C": 0, "O:NVDA_B": 50}
    request = OiChangeEligibleChainQuery(sort="open_interest_change")
    rows = {row["contract_ticker"]: row for row in _query(
        publication, request, breadth_rows=breadth, open_interest_previous=previous)["rows"]}
    assert {name: tuple(row[key] for key in OI_FIELDS) for name, row in rows.items()} == {
        "O:SPY_A": (1000, 3000, 3.0), "O:SPY_B": (2500, -500, -0.2), "O:SPY_C": (0, 300, None),
        "O:NVDA_A": (None, None, None), "O:NVDA_B": (50, None, None),
    }
    # Sorted by the change; rows without one come last, and never pass a filter on it.
    assert list(rows) == ["O:SPY_A", "O:SPY_C", "O:SPY_B", "O:NVDA_A", "O:NVDA_B"]
    ascending = _query(publication, OiChangeEligibleChainQuery(sort="open_interest_change_fraction", descending=False),
                       breadth_rows=breadth, open_interest_previous=previous)["rows"]
    assert [row["contract_ticker"] for row in ascending][:2] == ["O:SPY_B", "O:SPY_A"]
    narrowed = _query(
        publication,
        OiChangeEligibleChainQuery(filters=({"field": "open_interest_change", "minimum": -500, "maximum": 300},)),
        breadth_rows=breadth, open_interest_previous=previous,
    )
    assert sorted(row["contract_ticker"] for row in narrowed["rows"]) == ["O:SPY_B", "O:SPY_C"]
    assert narrowed["filters"] == [{"field": "open_interest_change", "minimum": -500.0, "maximum": 300.0}]
    fraction = _query(
        publication,
        OiChangeEligibleChainQuery(filters=({"field": "open_interest_change_fraction", "maximum": -0.1},)),
        breadth_rows=breadth, open_interest_previous=previous,
    )
    assert [row["contract_ticker"] for row in fraction["rows"]] == ["O:SPY_B"]
    # A whole number of contracts, as for the other counts.
    with pytest.raises(ValidationError, match="whole number"):
        OiChangeEligibleChainQuery(filters=({"field": "open_interest_change", "minimum": 0.5},))
    with pytest.raises(ValidationError):
        OiChangeEligibleChainQuery(sort="not_a_field")


def test_on_a_failed_read_serves_every_row_with_the_fields_null(monkeypatch):
    publication = _publication(monkeypatch, [_row("O:SPY_A", oi=4000)])
    rows = _query(publication, OiChangeEligibleChainQuery(sort="open_interest_change"),
                  breadth_rows=[_row("O:SPY_B", oi=2000)], open_interest_previous={})["rows"]
    assert [row["contract_ticker"] for row in rows] == ["O:SPY_A", "O:SPY_B"]
    assert all(row[key] is None for row in rows for key in OI_FIELDS)
    filtered = _query(
        publication, OiChangeEligibleChainQuery(filters=({"field": "open_interest_change", "minimum": 0},)),
        breadth_rows=[_row("O:SPY_B", oi=2000)], open_interest_previous={},
    )
    assert filtered["rows"] == [] and filtered["total"] == 0


def test_a_row_without_the_keys_reads_as_no_value_when_filtered_or_sorted():
    """A producer that does not compare with the previous session (the delayed-tier Screener) stores no such keys."""
    from options.analytics.eligible_chain_projection import query_stored_eligible_chain

    rows = (dict(underlying="SPY", expiration_date="2026-12-04", strike=600, contract_type="CALL", contract_id=1,
                 day_premium=None),)
    coverage = (dict(underlying="SPY", market_time=NOW.isoformat(), observed_time=NOW.isoformat()),)
    sorted_by = query_stored_eligible_chain(
        OiChangeEligibleChainQuery(sort="open_interest_change"), rows=rows, coverage=coverage, underlyers=("SPY",))
    assert sorted_by["data"]["total"] == 1
    filtered = query_stored_eligible_chain(
        OiChangeEligibleChainQuery(filters=({"field": "open_interest_change_fraction", "minimum": 0},)),
        rows=rows, coverage=coverage, underlyers=("SPY",))
    assert filtered["data"]["total"] == 0
    with pytest.raises(KeyError):  # any other field missing from a stored row fails as before
        query_stored_eligible_chain(EligibleChainQuery(sort="open_interest"), rows=rows, coverage=coverage,
                                    underlyers=("SPY",))


# --- ON: the catalog and the screens ----------------------------------------------------------------------------------


def test_on_the_catalog_lists_the_fields_and_the_two_screens(monkeypatch):
    monkeypatch.setenv(SWITCH, "ON")
    with TestClient(_app()) as client:
        served = client.get("/api/options/discovery-catalog", params={"cohort_id": str(COHORT)}).json()
        accepted = client.post("/api/options/eligible-chain/query", params={"cohort_id": str(COHORT)}, json={
            "sort": "open_interest_change", "filters": [{"field": "open_interest_change_fraction", "minimum": -0.5}],
        })
        unknown = client.post("/api/options/eligible-chain/query", params={"cohort_id": str(COHORT)},
                              json={"sort": "not_a_field"})
    assert accepted.status_code == 503 and unknown.status_code == 422  # accepted: past validation, no repository here
    assert list(served["contract_filters"]) == [*CONTRACT_FILTERS, *SCREENER_EXTRA_FILTERS, *OI_CHANGE_CONTRACT_FILTERS]
    assert served["contract_filters"]["open_interest_change"] == {
        "label": "OI change", "unit": "contracts", "integer": True}
    assert served["contract_filters"]["open_interest_change_fraction"]["unit"] == "fraction"
    assert all(item["label"] and item["unit"] for item in OI_CHANGE_CONTRACT_FILTERS.values())
    assert [item["id"] for item in served["screens"]] == [*builtin_screens(), *OI_SCREENS]
    assert served["screens"] == builtin_screen_catalog(oi_change=True)
    assert served["screens"][:len(builtin_screens())] == builtin_screen_catalog()
    assert contract_filters(oi_change=True) == {**CONTRACT_FILTERS, **OI_CHANGE_CONTRACT_FILTERS}
    opened = next(item for item in served["screens"] if item["id"] == "oi-change-opened")
    assert opened["rules"] == ["OI change >= 1000", "Relative OI change >= 0.25"]
    assert opened["criteria"] == [
        {"field": "open_interest_change", "op": ">=", "negated": False, "value": 1000},
        {"field": "open_interest_change_fraction", "op": ">=", "negated": False, "value": 0.25},
    ]
    assert (opened["sort"], opened["descending"], opened["caps"], opened["tiers"]) == (
        "open_interest_change", True, {"per_underlying": 5, "total": 40}, None)
    for screen in oi_change_screens().values():
        assert "what was" in screen.summary and "PREVIOUS session" in screen.summary
        assert "does not say who traded or in which direction" in screen.summary
        assert screen.summary.endswith("information only, not a trade recommendation.")
    # The legacy SQL screener has no such columns and never sees the fields.
    with pytest.raises(ValidationError):
        contract_filter_sql(EligibleChainQuery(filters=({"field": "open_interest_change", "minimum": 1},)))


def test_the_two_screens_select_what_was_opened_and_what_was_closed():
    def row(ticker, underlying, today, before):
        base = _row(ticker, underlying, oi=today)
        return {**base, **open_interest_change_fields(base, {} if before is None else {ticker: before})}

    rows = [
        row("O:SPY_UP", "SPY", 6000, 4000),        # +2000, +50%: opened
        row("O:SPY_EDGE", "SPY", 5000, 4000),      # +1000, +25%: opened (both minimums are inclusive)
        row("O:SPY_SMALL", "SPY", 4999, 4000),     # +999: under 1000 contracts
        row("O:SPY_THIN", "SPY", 11000, 10000),    # +1000 but +10%
        row("O:XYZ_UP", "XYZ", 9000, 3000),        # +6000, +200%: any name is screened
        row("O:SPY_NEW", "SPY", 5000, 0),          # previous 0: no fraction, in neither screen
        row("O:SPY_UNMATCHED", "SPY", 5000, None),  # not in the previous snapshot
        row("O:SPY_DOWN", "SPY", 1000, 4000),      # -3000, -75%: closed
        row("O:QQQ_EDGE", "QQQ", 3000, 4000),      # -1000, -25%: closed
        row("O:QQQ_THIN", "QQQ", 9000, 10000),     # -1000 but -10%
        row("O:SPY_FLAT", "SPY", 4000, 4000),
    ]
    screens = oi_change_screens()
    assert set(screens) == set(OI_SCREENS)
    opened, note = evaluate_screen(screens["oi-change-opened"], rows)
    assert [item["contract_ticker"] for item in opened] == ["O:XYZ_UP", "O:SPY_UP", "O:SPY_EDGE"]
    assert note["untiered_underlyings"] == [] and note["caps"] == {"per_underlying": 5, "total": 40}
    closed, note = evaluate_screen(screens["oi-change-closed"], rows)
    assert [item["contract_ticker"] for item in closed] == ["O:SPY_DOWN", "O:QQQ_EDGE"]  # the largest fall first
    assert note["caps"] == {"per_underlying": 5, "total": 40}
    many = [row(f"O:SPY_{index}", "SPY", 9000 + index, 4000) for index in range(8)]
    assert len(evaluate_screen(screens["oi-change-opened"], many)[0]) == 5


def test_on_the_screener_runs_the_screens_beside_the_users_filters(monkeypatch):
    publication = _publication(monkeypatch, [_row("O:SPY_A", oi=4000)])
    breadth = [_row("O:SPY_B", oi=1000), _row("O:NVDA_A", "NVDA", oi=9000)]
    previous = {"O:SPY_A": 2000, "O:SPY_B": 3000, "O:NVDA_A": 3000}
    opened = _query(publication, OiChangeEligibleChainQuery(screen_id="oi-change-opened", sort="open_interest_change"),
                    breadth_rows=breadth, open_interest_previous=previous)
    assert [row["contract_ticker"] for row in opened["rows"]] == ["O:NVDA_A", "O:SPY_A"]
    assert opened["screen"]["id"] == "oi-change-opened" and opened["screen"]["untiered_underlyings"] == []
    closed = _query(publication, OiChangeEligibleChainQuery(screen_id="oi-change-closed"),
                    breadth_rows=breadth, open_interest_previous=previous)
    assert [row["contract_ticker"] for row in closed["rows"]] == ["O:SPY_B"]
    # The page's edit of a minimum reaches the screen like any built-in's.
    from options.discovery import ScreenOverrides

    edited = _query(
        publication, OiChangeEligibleChainQuery(
            screen_id="oi-change-opened", screen_overrides=ScreenOverrides(minimums={"open_interest_change": 5000})),
        breadth_rows=breadth, open_interest_previous=previous,
    )
    assert [row["contract_ticker"] for row in edited["rows"]] == ["O:NVDA_A"]
    # The built-in screens run as before on rows that carry the change.
    assert _query(publication, OiChangeEligibleChainQuery(screen_id="o1-activity-observation"),
                  breadth_rows=breadth, open_interest_previous=previous)["rows"] == []


# --- ON: the read of the previous session -----------------------------------------------------------------------------


class _Daily:
    """A cursor over the close snapshots: `mapping` chooses dict or tuple rows; `fail` names statements that raise."""

    def __init__(self, rows, *, previous=PREVIOUS, mapping=True, fail=()):
        self.rows, self.previous, self.mapping, self.fail = rows, previous, mapping, fail
        self.statements, self.parameters, self._rows = [], [], []

    def execute(self, statement, parameters=()):
        self.statements.append(statement)
        self.parameters.append(tuple(parameters or ()))
        if any(marker in statement for marker in self.fail):
            raise RuntimeError("database error")
        if "max(session_date)" in statement:
            self._rows = [{"previous_session": self.previous} if self.mapping else (self.previous,)]
        elif "FROM rt.option_breadth_daily" in statement:
            found = [row for row in self.rows if row[1] in parameters[1]]
            self._rows = [{"contract_ticker": row[0], "open_interest": row[2]} if self.mapping else (row[0], row[2])
                          for row in found]
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def reads(self):
        return [statement for statement in self.statements if "rt.option_breadth_daily" in statement]


DAILY = [("O:SPY_A", "SPY", 1000), ("O:SPY_B", "SPY", 0), ("O:SPY_C", "SPY", None), ("O:NVDA_A", "NVDA", 300),
         ("O:TSLA_A", "TSLA", 700)]


@pytest.mark.parametrize("mapping", (True, False))
def test_the_previous_session_is_the_newest_close_snapshot_before_the_session_for_the_names(mapping):
    cursor = _Daily(DAILY, mapping=mapping)
    found = repository._previous_open_interest(cursor, session_date=SESSION, underlyings=("SPY", "NVDA"))
    assert found == {"O:SPY_A": 1000, "O:SPY_B": 0, "O:NVDA_A": 300}
    assert cursor.statements[0] == "SAVEPOINT options_screen_oi_change"
    assert cursor.statements[-1] == "RELEASE SAVEPOINT options_screen_oi_change"
    assert cursor.statements[1] == (
        "SELECT max(session_date) AS previous_session FROM rt.option_breadth_daily WHERE session_date<%s")
    assert cursor.parameters[1] == (SESSION,) and cursor.parameters[2] == (PREVIOUS, ["NVDA", "SPY"])
    assert len(cursor.reads()) == 2 and all(statement.startswith(("SAVEPOINT", "SELECT", "RELEASE"))
                                            for statement in cursor.statements)


def test_the_previous_session_is_read_once_per_session_and_names():
    first, again, other = _Daily(DAILY), _Daily(DAILY), _Daily(DAILY)
    found = repository._previous_open_interest(first, session_date=SESSION, underlyings=("SPY", "NVDA"))
    assert repository._previous_open_interest(again, session_date=SESSION, underlyings=("NVDA", "SPY")) == found
    # The newest stored session is still asked for on every read; its rows are not read again.
    assert len(first.reads()) == 2 and len(again.reads()) == 1
    assert repository._previous_open_interest(other, session_date=SESSION, underlyings=("TSLA",)) == {"O:TSLA_A": 700}
    assert len(other.reads()) == 2
    # A later close snapshot (the next session's previous) is a different entry.
    later = _Daily(DAILY, previous=SESSION)
    repository._previous_open_interest(later, session_date=date(2026, 11, 24), underlyings=("SPY", "NVDA"))
    assert len(later.reads()) == 2
    # Nothing stored for the names yet is not kept: the next read looks again.
    empty = _Daily([])
    assert repository._previous_open_interest(empty, session_date=SESSION, underlyings=("AMD",)) == {}
    filled = _Daily([("O:AMD_A", "AMD", 5)])
    assert repository._previous_open_interest(filled, session_date=SESSION, underlyings=("AMD",)) == {"O:AMD_A": 5}


def test_no_earlier_session_serves_an_empty_map_without_reading_rows():
    cursor = _Daily(DAILY, previous=None)
    assert repository._previous_open_interest(cursor, session_date=SESSION, underlyings=("SPY",)) == {}
    assert len(cursor.reads()) == 1 and cursor.statements[-1] == "RELEASE SAVEPOINT options_screen_oi_change"


@pytest.mark.parametrize("fail", ("max(session_date)", "SELECT contract_ticker,open_interest"))
def test_a_failed_read_rolls_back_to_its_savepoint_and_answers_none(fail):
    cursor = _Daily(DAILY, fail=(fail,))
    assert repository._previous_open_interest(cursor, session_date=SESSION, underlyings=("SPY",)) is None
    assert cursor.statements[-1] == "ROLLBACK TO SAVEPOINT options_screen_oi_change"
    # Nothing was kept from the failed read.
    assert repository._previous_open_interest(_Daily(DAILY), session_date=SESSION, underlyings=("SPY",)) == {
        "O:SPY_A": 1000, "O:SPY_B": 0}
    assert repository._open_interest_change_read(None) == {
        "read": "screener_open_interest_change", "status": "FALLBACK",
        "reason_code": "OPEN_INTEREST_CHANGE_UNAVAILABLE", "serving_source": "NOT_SERVED"}
    assert repository._open_interest_change_read({})["status"] == "AVAILABLE"
