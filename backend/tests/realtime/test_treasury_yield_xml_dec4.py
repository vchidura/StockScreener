"""r206 (Dec 3 2026): Treasury's documented Atom feed answers HTTP 404 + an HTML "Page not found" page, so every
Options Treasury curve refresh failed with "Treasury curve response contains no rates". The refresh now tries the
Atom feed, records why it is unusable, and falls back to the weekly rolling yield.xml on the same host; from yield.xml
every valid date up to the required one is stored. The fixture is the real file fetched Dec 3 14:43 UTC
(sha256 1f15b14f... = its X-Amz-Meta-Sha256 header; Last-Modified Wed, 02 Dec 2026 21:00:27 GMT)."""
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from options.model_inputs import (
    TREASURY_CURVE_SOURCE,
    TREASURY_CURVE_URL,
    TREASURY_TENORS,
    TREASURY_YIELD_XML_URL,
    DividendCashFlow,
    RiskFreeRateObservation,
    parse_treasury_curve,
    parse_treasury_yield_xml,
    prepare_expiration_valuation_candidate,
)
from realtime import advanced_options_reference_producer as producer
from realtime import treasury_refresh as treasury
from realtime.advanced_options_reference_state import rate_reference_from_observation
from realtime.reference_transports import (
    ReferenceHttpResponse,
    TreasuryFeedError,
    TreasuryReferenceTransport,
)
from scripts import backfill_realtime_v2_treasury_curve as cli


UTC = timezone.utc
FIXTURE = Path(__file__).with_name("fixtures") / "treasury_yield_xml_20261202.xml"
YIELD_XML = FIXTURE.read_text(encoding="utf-8")
LAST_MODIFIED = "Wed, 02 Dec 2026 21:00:27 GMT"
PUBLISHED = datetime(2026, 12, 2, 21, 0, 27, tzinfo=UTC)
DEC1, DEC2, DEC3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)
RECEIVED = datetime(2026, 12, 3, 14, 43, 40, tzinfo=UTC)
ATOM_URL = TREASURY_CURVE_URL.format(year=2026)
NOT_FOUND = (
    b"<!DOCTYPE html>\n<html lang=\"en\" dir=\"ltr\"><head><title>Page not found | U.S. Department of the Treasury"
    b"</title></head><body>" + b"x" * 57_200 + b"</body></html>"
)
DEC1_VALUES = {
    "BC_1MONTH": "4.3", "BC_1_5MONTH": "4.32", "BC_2MONTH": "4.3", "BC_3MONTH": "4.32", "BC_4MONTH": "4.41",
    "BC_6MONTH": "4.52", "BC_1YEAR": "4.69", "BC_2YEAR": "4.84", "BC_3YEAR": "4.85", "BC_5YEAR": "4.89",
    "BC_7YEAR": "4.96", "BC_10YEAR": "5.06", "BC_20YEAR": "5.46", "BC_30YEAR": "5.41",
}
DEC2_VALUES = {
    "BC_1MONTH": "4.29", "BC_1_5MONTH": "4.31", "BC_2MONTH": "4.3", "BC_3MONTH": "4.33", "BC_4MONTH": "4.45",
    "BC_6MONTH": "4.52", "BC_1YEAR": "4.72", "BC_2YEAR": "4.86", "BC_3YEAR": "4.88", "BC_5YEAR": "4.91",
    "BC_7YEAR": "4.98", "BC_10YEAR": "5.07", "BC_20YEAR": "5.46", "BC_30YEAR": "5.42",
}


def _atom(*dates, updated="2026-12-02T22:00:00Z"):
    entries = "".join(
        "<entry><content><m:properties>"
        f"<d:NEW_DATE>{day.isoformat()}T00:00:00Z</d:NEW_DATE>"
        + "".join(f"<d:{field}>4.20</d:{field}>" for field in TREASURY_TENORS)
        + "</m:properties></content></entry>"
        for day in dates
    )
    return (
        '<feed xmlns="http://www.w3.org/2005/Atom" '
        'xmlns:d="http://schemas.microsoft.com/ado/2007/08/dataservices" '
        'xmlns:m="http://schemas.microsoft.com/ado/2007/08/dataservices/metadata">'
        f"<updated>{updated}</updated>{entries}</feed>"
    ).encode()


def _yield_day(day, values=None, bid=None):
    values = DEC1_VALUES if values is None else values
    bid = bid or day.strftime("%d-%b-%y").upper()
    return (
        f"<G_NEW_DATE><BID_CURVE_DATE>{bid}</BID_CURVE_DATE><DAY_OF_WEEK>X</DAY_OF_WEEK><LIST_G_BC_CAT><G_BC_CAT>"
        + "".join(f"<{field}>{value}</{field}>" for field, value in values.items())
        + f"<BOND_MKT_UNAVAIL></BOND_MKT_UNAVAIL></G_BC_CAT></LIST_G_BC_CAT>"
        f"<NEW_DATE>{day.strftime('%m-%d-%Y')}</NEW_DATE></G_NEW_DATE>"
    )


def _yield(*days):
    return (
        "<QR_BC_CM><LIST_G_WEEK_OF_MONTH><G_WEEK_OF_MONTH><LIST_G_NEW_DATE>"
        + "".join(days)
        + "</LIST_G_NEW_DATE><SUM_1MONTH>9.9</SUM_1MONTH></G_WEEK_OF_MONTH></LIST_G_WEEK_OF_MONTH>"
        "<CF_YEARHIGH_1MONTH_RATE>   4.30</CF_YEARHIGH_1MONTH_RATE></QR_BC_CM>"
    ).encode()


class FeedHttp:
    """Fake bounded HTTP: one scripted answer per URL; same counters as BoundedTreasuryHttp."""

    def __init__(self, answers, *, received_at=RECEIVED, **kwargs):
        self.answers = answers
        self.received_at = received_at
        self.kwargs = kwargs
        self.requests = 0
        self.response_bytes = 0
        self.http_status = None
        self.urls = []

    def get(self, url, params, headers):
        self.requests += 1
        self.urls.append(url)
        answer = self.answers[url]
        if isinstance(answer, BaseException):
            raise answer
        status, body, headers_out = answer
        self.http_status = status
        self.response_bytes += len(body)
        return ReferenceHttpResponse(status, body, headers_out)


HTML_404 = (404, NOT_FOUND, (("Content-Type", "text/html; charset=UTF-8"),))
YIELD_OK = (200, YIELD_XML.encode(), (("Content-Type", "application/xml"), ("Last-Modified", LAST_MODIFIED)))


def _collect(answers, required=DEC2, report=None, feeds=treasury.TREASURY_FEEDS, received_at=RECEIVED):
    http = FeedHttp(answers, received_at=received_at)
    facts = treasury.collect_treasury_facts(
        required_rate_date=required, http=http, checked_at=lambda: received_at,
        feeds=feeds, report=report,
    )
    return facts, http


def _by_date(facts):
    rows = {}
    for fact in facts:
        row = dict(fact.values)
        rows.setdefault(row["rate_date"], []).append(row)
    return rows


# --- the parser on the real file ---------------------------------------------------------------------------------

def test_real_yield_xml_parses_dec1_and_dec2_exactly_and_ignores_summary_blocks():
    rows = parse_treasury_yield_xml(YIELD_XML, received_at=RECEIVED, source_observed_at=PUBLISHED)
    assert len(rows) == 28
    tenor_by_field = TREASURY_TENORS
    for day, values in ((DEC1, DEC1_VALUES), (DEC2, DEC2_VALUES)):
        day_rows = {row.tenor_days: row for row in rows if row.rate_date == day}
        assert set(day_rows) == set(TREASURY_TENORS.values())
        for field, text in values.items():
            row = day_rows[tenor_by_field[field]]
            assert row.annual_rate == float(text) / 100.0
            payload = {"rate_date": day.isoformat(), "field": field, "value": text, "feed": "yield_xml"}
            digest = hashlib.sha256(
                json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("ascii")
            ).hexdigest()
            assert row.payload_sha256 == digest
            assert row.source == TREASURY_CURVE_SOURCE == "us_treasury_par_yield_v1"
            assert row.source_key == f"{day.isoformat()}:{row.tenor_days}d"
            assert row.source_observed_at == PUBLISHED and row.first_observed_at == RECEIVED
    assert {row.availability_mode for row in rows if row.rate_date == DEC2} == {"LIVE_OBSERVED"}
    assert {row.availability_mode for row in rows if row.rate_date == DEC1} == {"HISTORICAL_RECONSTRUCTED"}
    # SUM_ / AVERAGE_ / year and all-time high-low blocks never become rates (e.g. the 16.53 all-time 3-month high).
    assert max(row.annual_rate for row in rows) == pytest.approx(0.0546)
    assert min(row.annual_rate for row in rows) == pytest.approx(0.0429)


def test_yield_xml_receipt_is_the_observed_time_without_a_publication_time():
    rows = parse_treasury_yield_xml(YIELD_XML, received_at=RECEIVED)
    assert {row.source_observed_at for row in rows} == {RECEIVED}


@pytest.mark.parametrize("body, message", [
    (b"<feed/>", "root is not QR_BC_CM"),
    (_yield(), "contains no rates"),
    (_yield(_yield_day(DEC1), _yield_day(DEC1)), "repeats a curve date"),
    (_yield(_yield_day(DEC1, bid="02-DEC-26")), "disagree"),
    (_yield(_yield_day(DEC1).replace("12-01-2026", "2026-12-01")), "MM-DD-YYYY"),
])
def test_yield_xml_parser_refuses_odd_documents(body, message):
    with pytest.raises(ValueError, match=message):
        parse_treasury_yield_xml(body.decode(), received_at=RECEIVED)


def test_bond_market_unavailable_day_is_skipped():
    flagged = _yield_day(DEC1).replace("<BOND_MKT_UNAVAIL></BOND_MKT_UNAVAIL>", "<BOND_MKT_UNAVAIL>Y</BOND_MKT_UNAVAIL>")
    rows = parse_treasury_yield_xml(_yield(flagged, _yield_day(DEC2, DEC2_VALUES)).decode(), received_at=RECEIVED)
    assert {row.rate_date for row in rows} == {DEC2}


# --- the transport: causes named -----------------------------------------------------------------------------------

def test_atom_404_html_is_reported_as_such_never_as_no_rates():
    transport = TreasuryReferenceTransport(FeedHttp({ATOM_URL: HTML_404}))
    with pytest.raises(TreasuryFeedError) as caught:
        transport.fetch_feed("atom", 2026)
    assert str(caught.value) == f"Treasury Atom feed HTTP 404 text/html ({len(NOT_FOUND)} bytes)"
    assert "no rates" not in str(caught.value)


@pytest.mark.parametrize("answer, expected", [
    ((404, NOT_FOUND, ()), "Treasury Atom feed HTTP 404 text/html"),  # no header: sniffed
    ((200, NOT_FOUND, (("Content-Type", "text/html"),)), "is an HTML page"),
    ((200, NOT_FOUND, ()), "is an HTML page"),
    ((200, YIELD_XML.encode(), (("Content-Type", "application/xml"),)), "XML root QR_BC_CM is not"),
    ((200, b"\xff\xfe", ()), "not UTF-8"),
    ((200, b"rate,date", (("Content-Type", "text/csv"),)), "text/csv body is not XML"),
    ((503, b"", ()), r"HTTP 503 unknown \(0 bytes\)"),
    ((403, b"denied", ()), "HTTP 403"),
])
def test_atom_answer_that_is_not_a_feed_names_its_cause(answer, expected):
    transport = TreasuryReferenceTransport(FeedHttp({ATOM_URL: answer}))
    with pytest.raises(TreasuryFeedError, match=expected):
        transport.fetch_feed("atom", 2026)


@pytest.mark.parametrize("headers", [(), (("Content-Type", "text/html"),), (("Content-Type", "application/xml"),)])
def test_atom_xml_answer_is_returned_unchanged_by_the_feed_fetch(headers):
    body = _atom(DEC2)  # judged by the body: an odd Content-Type on a real feed changes nothing
    document = TreasuryReferenceTransport(FeedHttp({ATOM_URL: (200, body, headers)})).fetch_feed("atom", 2026)
    assert document.text == body.decode() and document.feed == "atom"


# --- collect: fallback order, both-fail message, stored dates ------------------------------------------------------

def test_fallback_order_atom_first_then_yield_xml_and_the_week_is_stored():
    report = {}
    facts, http = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: YIELD_OK}, report=report)
    assert http.urls == [ATOM_URL, TREASURY_YIELD_XML_URL]
    assert http.requests == 2
    rows = _by_date(facts)
    assert set(rows) == {DEC1, DEC2} and all(len(day) == 14 for day in rows.values())
    assert report == {
        "feed": "yield_xml",
        "feed_failures": [f"Treasury Atom feed HTTP 404 text/html ({len(NOT_FOUND)} bytes)"],
        "rate_dates": ["2026-12-01", "2026-12-02"],
        "skipped_rate_dates": {},
        "source_observed_at_basis": "http_last_modified",
    }
    assert {row["source_observed_at"] for day in rows.values() for row in day} == {PUBLISHED}
    assert {row["received_at"] for day in rows.values() for row in day} == {RECEIVED}


def test_dates_after_the_required_one_are_never_stored():
    report = {}
    facts, _ = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: YIELD_OK}, required=DEC1, report=report)
    assert set(_by_date(facts)) == {DEC1}
    assert report["skipped_rate_dates"] == {"2026-12-02": "after the required rate date"}


def test_an_incomplete_backfill_day_is_skipped_but_the_required_day_is_stored():
    partial = dict(DEC1_VALUES)
    partial.pop("BC_1_5MONTH")
    body = _yield(_yield_day(DEC1, partial), _yield_day(DEC2, DEC2_VALUES))
    report = {}
    facts, _ = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: (200, body, ())}, report=report)
    assert set(_by_date(facts)) == {DEC2}
    assert "incomplete" in report["skipped_rate_dates"]["2026-12-01"]
    assert report["source_observed_at_basis"] == "receipt"


def test_both_feeds_failing_names_both_causes_in_order():
    with pytest.raises(treasury.TreasuryCurveUnavailable) as caught:
        _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: (404, b"<html>gone</html>", ())})
    message = str(caught.value)
    assert message == (
        "Treasury curve unavailable from every feed: "
        f"Treasury Atom feed HTTP 404 text/html ({len(NOT_FOUND)} bytes); "
        "Treasury yield.xml HTTP 404 text/html (17 bytes)"
    )
    assert "no rates" not in message
    assert isinstance(caught.value, ValueError)


def test_yield_xml_without_the_required_date_names_the_dates_it_has():
    with pytest.raises(treasury.TreasuryCurveUnavailable, match=(
        r"Treasury yield.xml: no curve for 2026-12-03 \(dates 2026-12-01..2026-12-02\)"
    )):
        _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: YIELD_OK}, required=DEC3)


def test_an_atom_feed_without_the_required_date_also_falls_back():
    report = {}
    facts, http = _collect(
        {ATOM_URL: (200, _atom(DEC1, updated="2026-12-01T22:00:00Z"), ()), TREASURY_YIELD_XML_URL: YIELD_OK},
        report=report,
    )
    assert http.requests == 2 and report["feed"] == "yield_xml"
    assert report["feed_failures"] == ["Treasury Atom feed: no curve for 2026-12-02 (dates 2026-12-01..2026-12-01)"]
    assert DEC2 in _by_date(facts)


def test_network_errors_propagate_without_fallback_as_before():
    with pytest.raises(TimeoutError):
        _collect({ATOM_URL: TimeoutError("fixture"), TREASURY_YIELD_XML_URL: YIELD_OK})


def test_working_atom_feed_is_unchanged_one_request_required_date_only():
    body = _atom(DEC1, DEC2)
    report = {}
    facts, http = _collect({ATOM_URL: (200, body, ())}, report=report)
    assert http.urls == [ATOM_URL]
    assert set(_by_date(facts)) == {DEC2} and len(facts) == 14
    expected = [
        row for row in parse_treasury_curve(body.decode(), received_at=RECEIVED) if row.rate_date == DEC2
    ]
    assert [dict(fact.values)["observation_id"] for fact in facts] == [row.rate_observation_id for row in expected]
    assert [dict(fact.values)["payload_sha256"] for fact in facts] == [row.payload_sha256 for row in expected]
    assert report["feed"] == "atom" and report["feed_failures"] == []


def test_last_modified_is_ignored_when_not_usable():
    for header in ("not a date", "Thu, 03 Dec 2026 15:00:00 GMT", "Tue, 01 Dec 2026 21:00:00 GMT"):
        report = {}
        answer = (200, YIELD_XML.encode(), (("Last-Modified", header),))
        facts, _ = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: answer}, report=report)
        assert report["source_observed_at_basis"] == "receipt"
        assert {dict(fact.values)["source_observed_at"] for fact in facts} == {RECEIVED}


# --- provenance end to end: refresh checks, stored-row reader, reference state, valuation --------------------------

class StoredCursor:
    """A ref.risk_free_rate_observations stand-in answering the DISTINCT ON (tenor_days) newest-receipt queries."""

    def __init__(self, rows):
        self.rows = list(rows)
        self.result = []
        self.queries = []

    def execute(self, query, parameters=None):
        self.queries.append((query, parameters))
        if "DISTINCT ON (tenor_days)" not in query:
            self.result = []
            return
        if "WHERE source=%s AND rate_date=%s" in query:
            eligible = [row for row in self.rows if row["rate_date"] == parameters[1]]
        else:  # the producer / forward-binding latest-curve query
            limit = parameters[-2] if len(parameters) == 3 else parameters[0]
            known = parameters[-1]
            eligible = [row for row in self.rows if row["rate_date"] <= limit and row["received_at"] <= known]
            if eligible:
                latest = max(row["rate_date"] for row in eligible)
                eligible = [row for row in eligible if row["rate_date"] == latest]
        newest = {}
        for row in sorted(eligible, key=lambda row: (row["received_at"], str(row["observation_id"])), reverse=True):
            newest.setdefault(row["tenor_days"], row)
        self.result = [newest[tenor] for tenor in sorted(newest)]

    def fetchall(self):
        return self.result


def test_end_to_end_provenance_is_accepted_by_every_treasury_check():
    facts, _ = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: YIELD_OK})
    stored = [dict(fact.values) for fact in facts]
    cursor = StoredCursor(stored)
    for session, required in ((date(2026, 12, 3), DEC2), (DEC2, DEC1)):
        report = treasury.verify_treasury_curve_cursor(cursor, session_date=session, checked_at=RECEIVED)
        assert report["status"] == "VERIFIED", report["reason"]
        assert report["required_rate_date"] == required.isoformat() and report["tenor_count"] == 14
    # The Options reference producer's curve load for the Dec 3 session (known at 14:45 UTC): the expected curve.
    known = datetime(2026, 12, 3, 14, 45, tzinfo=UTC)
    plan = SimpleNamespace(control_plane=SimpleNamespace(session_date=DEC3), known_at=known,
                           valid_until=known + timedelta(hours=7))
    evidence = []
    curve, rate_date = producer._load_treasury_curve(cursor, plan, evidence)
    assert rate_date == DEC2 and len(curve) == 14 and evidence[0].reason_codes == ()
    # Reference-state rows and the valuation candidate's provenance checks.
    references = [rate_reference_from_observation(row) for row in curve]
    assert {reference.source for reference in references} == {TREASURY_CURVE_SOURCE}
    candidate = prepare_expiration_valuation_candidate(
        curve=curve, expected_rate_date=DEC2, valuation_date=DEC3, expiration_date=date(2026, 12, 18),
        spot=Decimal("100"), selected_at=known, maximum_age_seconds=86_400,
        cash_flows=(DividendCashFlow(date(2026, 12, 10), Decimal("0.25")),),
        dividend_coverage_start=DEC3, dividend_coverage_end=date(2027, 1, 30),
        dividend_coverage_complete=True, dividend_received_at=known,
        dividend_source_key="fixture:declared-cash-flows", dividend_payload_sha256="a" * 64,
    )
    assert candidate.rate_date == DEC2
    assert candidate.risk_free_rate == pytest.approx(0.0429)  # 15 days -> the 1-month point, Dec 2 BC_1MONTH 4.29
    assert set(candidate.rate_payload_sha256) == {row["payload_sha256"] for row in stored if row["rate_date"] == DEC2}


def test_old_and_new_source_rows_for_one_date_never_collide_or_double_count():
    atom_facts, _ = _collect({ATOM_URL: (200, _atom(DEC2), ())}, received_at=RECEIVED - timedelta(hours=1))
    yield_facts, _ = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: YIELD_OK})
    atom_rows = [dict(fact.values) for fact in atom_facts]
    yield_rows = [dict(fact.values) for fact in yield_facts if dict(fact.values)["rate_date"] == DEC2]
    # The table's keys: observation_id (PK) and (source, source_key, received_at) differ between the two receipts.
    assert not {row["observation_id"] for row in atom_rows} & {row["observation_id"] for row in yield_rows}
    assert not ({(row["source"], row["source_key"], row["received_at"]) for row in atom_rows}
                & {(row["source"], row["source_key"], row["received_at"]) for row in yield_rows})
    # The feed is named in the hashed payload: same date and tenor, different digest.
    assert not {row["payload_sha256"] for row in atom_rows} & {row["payload_sha256"] for row in yield_rows}
    # Every reader takes the newest receipt per tenor: one complete generation, never 28 rows.
    cursor = StoredCursor(atom_rows + yield_rows)
    rows = treasury._stored_curve_rows(cursor, DEC2)
    assert len(rows) == 14 and {row["received_at"] for row in rows} == {RECEIVED}
    treasury.validate_treasury_rows(rows, required_rate_date=DEC2, checked_at=RECEIVED)


def test_already_verified_backfill_dates_are_not_stored_twice():
    first, _ = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: YIELD_OK}, required=DEC1)
    cursor = StoredCursor([dict(fact.values) for fact in first])
    later = RECEIVED + timedelta(minutes=5)
    facts, _ = _collect({ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: YIELD_OK}, received_at=later)
    kept, already = treasury.drop_stored_backfill_facts(cursor, facts, required_rate_date=DEC2, checked_at=later)
    assert already == ["2026-12-01"]
    assert {dict(fact.values)["rate_date"] for fact in kept} == {DEC2} and len(kept) == 14


# --- the refresh owner -----------------------------------------------------------------------------------------------

class OwnerStore:
    def __init__(self):
        self.rows = []
        self.reservations = {}
        self.states = {}
        self.completions = {}
        self.cursor = StoredCursor(self.rows)

    @contextmanager
    def transaction(self, *args, **kwargs):
        self.cursor.rows = self.rows
        yield SimpleNamespace(cursor=self.cursor)


@pytest.fixture
def owner(monkeypatch):
    store = OwnerStore()
    clock = [datetime(2026, 12, 4, 9, 20, tzinfo=UTC)]
    https = []
    answers = {ATOM_URL: HTML_404, TREASURY_YIELD_XML_URL: (
        200, _yield(_yield_day(DEC1), _yield_day(DEC2, DEC2_VALUES), _yield_day(DEC3, DEC2_VALUES)),
        (("Content-Type", "application/xml"), ("Last-Modified", "Thu, 03 Dec 2026 21:00:30 GMT")),
    )}

    def http_factory(**kwargs):
        http = FeedHttp(answers, received_at=clock[0], **kwargs)
        https.append(http)
        return http

    def reserve(cursor, reservation):
        store.reservations[reservation.request_id] = reservation
        store.states[reservation.request_id] = "RESERVED"

    def finish(cursor, request_id, completion):
        store.states[request_id] = completion.state.value
        store.completions[request_id] = completion

    def persist(cursor, facts):
        store.rows.extend(dict(fact.values) for fact in facts)

    monkeypatch.setattr(treasury, "reserve_provider_request_cursor", reserve)
    monkeypatch.setattr(treasury, "finish_provider_request_cursor", finish)
    monkeypatch.setattr(treasury, "persist_reference_facts_cursor", persist)
    monkeypatch.setattr(treasury, "claim_lifecycle_lease_cursor", lambda *_, **kw: SimpleNamespace(
        resource_key=kw["resource_key"], owner_id=kw["owner_id"], owner_epoch=1))
    monkeypatch.setattr(treasury, "release_lifecycle_lease_cursor", lambda *_: True)
    return SimpleNamespace(store=store, clock=clock, https=https, answers=answers,
                           make=lambda: treasury.TreasuryRefreshOwner(
                               store, owner_id=uuid4(), clock=lambda: clock[0], http_factory=http_factory))


def test_owner_falls_back_stores_dec1_to_dec3_and_reports_the_atom_cause(owner):
    result = owner.make().tick(date(2026, 12, 4))
    assert result["status"] == "REFRESHED", result
    assert result["required_rate_date"] == "2026-12-03"
    assert result["feed"] == "yield_xml"
    assert result["rate_dates"] == ["2026-12-01", "2026-12-02", "2026-12-03"]
    assert result["database_writes"] == 42 and result["provider_requests_this_cycle"] == 2
    assert result["feed_failures"] == [f"Treasury Atom feed HTTP 404 text/html ({len(NOT_FOUND)} bytes)"]
    assert result["source_observed_at_basis"] == "http_last_modified"
    json.dumps(result)
    assert owner.https[0].kwargs["maximum_requests"] == treasury.TREASURY_MAXIMUM_REQUESTS_PER_ATTEMPT == 2
    reservation = next(iter(owner.store.reservations.values()))
    old_scope = treasury.canonical_sha256({"source": TREASURY_CURVE_SOURCE, "required_rate_date": DEC3})
    assert reservation.request_sha256 != old_scope  # r205's exhausted Atom-only attempts do not block r206
    assert reservation.reserved_response_bytes == treasury.TREASURY_RESPONSE_BYTE_LIMIT
    completion = next(iter(owner.store.completions.values()))
    assert completion.http_status == 200 and completion.row_count == 42
    owner.clock[0] += timedelta(minutes=2)
    assert owner.make().tick(date(2026, 12, 4))["status"] == "VERIFIED"


def test_owner_failure_carries_both_causes_and_a_distinct_failure_code(owner):
    owner.answers[TREASURY_YIELD_XML_URL] = (404, b"<html>gone</html>", ())
    result = owner.make().tick(date(2026, 12, 4))
    assert result["status"] == "FAILED" and result["error_type"] == "TreasuryCurveUnavailable"
    assert result["cause"].startswith("Treasury curve unavailable from every feed: Treasury Atom feed HTTP 404")
    assert result["cause"].endswith("Treasury yield.xml HTTP 404 text/html (17 bytes)")
    completion = next(iter(owner.store.completions.values()))
    assert completion.failure_code == "TREASURY_TREASURYCURVEUNAVAILABLE" and completion.http_status == 404


# --- bounded HTTP ------------------------------------------------------------------------------------------------------

class _Session:
    def __init__(self, body=b"<QR_BC_CM/>", headers=None):
        self.body = body
        self.status_code = 200
        self.headers = headers or {"Content-Type": "application/xml", "Last-Modified": LAST_MODIFIED,
                                   "Set-Cookie": "never-kept"}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def get(self, url, **kwargs):
        return self

    def iter_content(self, **kwargs):
        yield self.body


def test_bounded_http_allows_exactly_its_request_budget_and_keeps_two_headers():
    now = datetime(2026, 12, 4, 9, 20, tzinfo=UTC)
    http = treasury.BoundedTreasuryHttp(
        authorized_until=now + timedelta(minutes=1), clock=lambda: now,
        session_factory=lambda: _Session(), maximum_requests=2,
    )
    response = http.get(TREASURY_YIELD_XML_URL, {}, {})
    assert dict(response.headers) == {"Content-Type": "application/xml", "Last-Modified": LAST_MODIFIED}
    http.get(TREASURY_YIELD_XML_URL, {}, {})
    with pytest.raises(RuntimeError):
        http.get(TREASURY_YIELD_XML_URL, {}, {})
    assert http.requests == 2
    for bad in (0, 3, "2"):
        with pytest.raises(ValueError):
            treasury.BoundedTreasuryHttp(authorized_until=now, maximum_requests=bad)


def test_bounded_http_byte_budget_covers_both_requests_together():
    now = datetime(2026, 12, 4, 9, 20, tzinfo=UTC)
    half = b"x" * (treasury.TREASURY_RESPONSE_BYTE_LIMIT // 2 + 1)
    http = treasury.BoundedTreasuryHttp(
        authorized_until=now + timedelta(minutes=1), clock=lambda: now,
        session_factory=lambda: _Session(half), maximum_requests=2,
    )
    http.get(ATOM_URL, {}, {})
    with pytest.raises(ValueError, match="byte/time budget"):
        http.get(TREASURY_YIELD_XML_URL, {}, {})


# --- the repair CLI ------------------------------------------------------------------------------------------------

class _CliProvider(OwnerStore):
    pass


def _cli_args(*extra, feed="yield-xml", requests="1", session=DEC3):
    return [
        "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
        "--session-date", session.isoformat(), "--feed", feed,
        "--authorized-until", (RECEIVED + timedelta(minutes=30)).isoformat(),
        "--maximum-provider-requests", requests, "--response-byte-limit", "2000000",
        "--authorization-reference", "bounded-offline-test",
        "--report-path", str(Path(__file__).with_name("treasury-unused-dec4-report.json")), *extra,
    ]


class _FixedDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return RECEIVED


def test_cli_yield_xml_execute_stores_the_week_up_to_the_required_date(monkeypatch, capsys):
    provider = _CliProvider()
    http = FeedHttp({TREASURY_YIELD_XML_URL: YIELD_OK})
    monkeypatch.setattr(cli, "datetime", _FixedDatetime)
    monkeypatch.setattr(cli, "_provider", lambda: (provider, SimpleNamespace(closeall=lambda: None)))
    monkeypatch.setattr(cli, "BoundedTreasuryHttp", lambda **kwargs: http)
    monkeypatch.setattr(cli, "write_report", lambda *args: None)
    monkeypatch.setattr(cli, "persist_reference_facts_cursor",
                        lambda cursor, facts: provider.rows.extend(dict(fact.values) for fact in facts))
    assert cli.main(_cli_args("--execute")) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "COMPLETE" and report["verification"]["status"] == "VERIFIED"
    assert report["feeds"] == ["yield_xml"] and report["feed"] == "yield_xml"
    assert report["stored_rate_dates"] == ["2026-12-01", "2026-12-02"]
    assert report["database_writes"] == 28 and report["provider_requests"] == 1
    assert http.urls == [TREASURY_YIELD_XML_URL]


def test_cli_plan_is_the_default_and_budgets_match_the_feed_count(monkeypatch, capsys):
    monkeypatch.setattr(cli, "datetime", _FixedDatetime)
    monkeypatch.setattr(cli, "_provider", lambda: pytest.fail("database access"))
    monkeypatch.setattr(cli, "BoundedTreasuryHttp", lambda **_: pytest.fail("provider call"))
    monkeypatch.setattr(cli, "write_report", lambda *args: None)
    assert cli.main(_cli_args()) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "PLANNED" and report["provider_requests"] == report["database_writes"] == 0
    assert cli.main(_cli_args(feed="auto", requests="2")) == 0
    capsys.readouterr()
    for feed, requests in (("yield-xml", "2"), ("auto", "1"), ("atom", "2")):
        with pytest.raises(SystemExit):
            cli.parse_args(_cli_args(feed=feed, requests=requests))


# --- the legacy V1 worker -------------------------------------------------------------------------------------------

def test_v1_model_input_worker_falls_back_to_yield_xml(monkeypatch):
    from scripts import run_option_model_input_worker as worker

    class Response:
        def __init__(self, status, text, content_type):
            self.status_code = status
            self.text = text
            self.headers = {"Content-Type": content_type}

        def raise_for_status(self):
            if self.status_code != 200:
                raise RuntimeError(self.status_code)

    urls = []

    class Session:
        def get(self, url, timeout):
            urls.append(url)
            if url == TREASURY_YIELD_XML_URL:
                return Response(200, YIELD_XML, "application/xml")
            return Response(404, NOT_FOUND.decode(), "text/html; charset=UTF-8")

    monkeypatch.setattr(worker, "get_session", lambda: Session())
    rows = worker._fetch_rates(RECEIVED)
    assert urls == [ATOM_URL, TREASURY_YIELD_XML_URL]
    assert {row.rate_date for row in rows} == {DEC1, DEC2}
    assert all(isinstance(row, RiskFreeRateObservation) for row in rows)
