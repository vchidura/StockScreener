"""r207 small [2] (Dec 4 2026): the reference seed's Treasury source (`TreasuryReferenceAdapter`, wired by
`build_live_reference_service` for the forward bootstrap, `refresh_realtime_v2_references`, the SPY reference refresh
and the reference bootstrap) was still Atom-only, and failed the whole seed run while home.treasury.gov answers the
Atom feed with HTTP 404 + HTML. It now reads the curve atom-then-yield-xml with r206's transport (`fetch_feed`),
parsers and cause naming. Fakes only: no request leaves this process. The yield.xml body is r206's real fixture
(fetched Dec 3 14:43 UTC; Last-Modified Wed, 02 Dec 2026 21:00:27 GMT)."""
from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from options.model_inputs import (
    TREASURY_CURVE_URL,
    TREASURY_TENORS,
    TREASURY_YIELD_XML_URL,
    parse_treasury_curve,
    parse_treasury_yield_xml,
)
from realtime import reference_transports as transports
from realtime import treasury_refresh
from realtime.contracts import CANARY_UNIVERSE
from realtime.reference_adapters import TreasuryReferenceAdapter
from realtime.reference_seed import ReferenceKind, SeedStatus
from realtime.reference_service import ReferenceSeedRequest
from realtime.reference_transports import (
    TREASURY_SEED_FALLBACK_REQUESTS,
    ReferenceHttpResponse,
    ReferenceTransportLimits,
    TreasuryCurveUnavailable,
    TreasuryReferenceTransport,
    build_live_reference_service,
    treasury_seed_fallback_indexes,
)
from scripts import refresh_realtime_v2_advanced_spy_reference as spy_script
from scripts import refresh_realtime_v2_references as references_script
from test_reference_transports import RoutingHttp, _treasury_xml

UTC = timezone.utc
NOW = datetime(2026, 12, 3, 22, 0, tzinfo=UTC)
FIXTURE = Path(__file__).with_name("fixtures") / "treasury_yield_xml_20261202.xml"
YIELD_XML = FIXTURE.read_bytes()
LAST_MODIFIED = "Wed, 02 Dec 2026 21:00:27 GMT"
PUBLISHED = datetime(2026, 12, 2, 21, 0, 27, tzinfo=UTC)
ATOM_URL = TREASURY_CURVE_URL.format(year=2026)
NOT_FOUND = (
    b"<!DOCTYPE html>\n<html lang=\"en\" dir=\"ltr\"><head><title>Page not found | U.S. Department of the Treasury"
    b"</title></head><body>" + b"x" * 57_200 + b"</body></html>"
)
ATOM_NOT_FOUND = f"Treasury Atom feed HTTP 404 text/html ({len(NOT_FOUND)} bytes)"


def _request(session_date=date(2026, 12, 3)):
    return ReferenceSeedRequest(CANARY_UNIVERSE, session_date, NOW, NOW + timedelta(minutes=1), NOW + timedelta(hours=6))


def _atom_full(day="2026-12-02", updated="2026-12-02T22:00:00Z"):
    return (
        '<feed xmlns="http://www.w3.org/2005/Atom" '
        'xmlns:d="http://schemas.microsoft.com/ado/2007/08/dataservices" '
        'xmlns:m="http://schemas.microsoft.com/ado/2007/08/dataservices/metadata">'
        f"<updated>{updated}</updated><entry><content><m:properties>"
        f"<d:NEW_DATE>{day}T00:00:00Z</d:NEW_DATE>"
        + "".join(f"<d:{field}>4.20</d:{field}>" for field in TREASURY_TENORS)
        + "</m:properties></content></entry></feed>"
    ).encode()


class TreasuryHttp:
    """Scripted Treasury answers by URL (an exception is raised); every request is logged in order."""

    def __init__(self, answers):
        self.answers = answers
        self.urls = []

    def get(self, url, params, headers):
        self.urls.append(url)
        answer = self.answers[url]
        if isinstance(answer, BaseException):
            raise answer
        status, body, headers_out = answer
        return ReferenceHttpResponse(status, body, headers_out)


class SeedHttp(RoutingHttp):
    """test_reference_transports' fake providers, with scripted Treasury answers."""

    def __init__(self, treasury_answers):
        super().__init__()
        self.treasury = TreasuryHttp(treasury_answers)

    def get(self, url, params, headers):
        if urlsplit(url).hostname == "home.treasury.gov":
            self.calls.append((url, dict(params), dict(headers)))
            return self.treasury.get(url, params, headers)
        return super().get(url, params, headers)


def _adapter(answers, *, limits=ReferenceTransportLimits()):
    http = TreasuryHttp(answers)
    transport = TreasuryReferenceTransport(http, limits=limits)
    return TreasuryReferenceAdapter(transport.fetch_xml, metrics=transport, read_curve=transport.read_curve), http


def _fact_values(generation):
    return [dict(fact.values) for fact in generation.facts]


# --- parity: a working Atom answer -----------------------------------------------------------------------------------


@pytest.mark.parametrize("body", [_treasury_xml(), _atom_full()])
def test_a_working_atom_answer_is_one_request_and_identical_to_the_atom_only_adapter(body):
    answers = {ATOM_URL: (200, body, ())}
    new, http = _adapter(answers)
    old_http = TreasuryHttp(answers)
    old_transport = TreasuryReferenceTransport(old_http)
    old = TreasuryReferenceAdapter(old_transport.fetch_xml, metrics=old_transport)
    request = _request()
    after, before = new.collect(request), old.collect(request)
    assert http.urls == [ATOM_URL] and old_http.urls == [ATOM_URL]
    assert after == before  # same generation sha, member, counters (1 request, same bytes) and facts
    assert (after.provider_requests, after.response_bytes) == (1, len(body))


def test_the_live_service_with_a_working_atom_feed_is_unchanged():
    def run(read_curve_wired):
        http = SeedHttp({ATOM_URL: (200, _treasury_xml(), ())})
        service = build_live_reference_service(
            massive_api_key="massive-secret", finnhub_api_key="finnhub-secret",
            etf_tickers=frozenset({"SPY", "QQQ", "IWM"}), http=http,
            limits=ReferenceTransportLimits(maximum_requests=44), finnhub_sleep=lambda _seconds: None,
        )
        if not read_curve_wired:
            treasury_source = service.sources[-1]
            treasury_source.read_curve = None
        request = ReferenceSeedRequest(CANARY_UNIVERSE, date(2026, 10, 5), datetime(2026, 10, 5, 12, tzinfo=UTC),
                                       datetime(2026, 10, 5, 12, 1, tzinfo=UTC), datetime(2026, 10, 5, 18, tzinfo=UTC))
        return service.run_once(request), http

    (new, new_http), (old, old_http) = run(True), run(False)
    assert new.manifest.seed_sha256 == old.manifest.seed_sha256
    assert new.manifest.status is SeedStatus.READY and len(new.manifest.members) == 42
    assert (new.provider_requests, new.response_bytes) == (old.provider_requests, old.response_bytes) == (
        44, old.response_bytes)
    assert new.facts == old.facts
    assert new_http.calls == old_http.calls


# --- fallback --------------------------------------------------------------------------------------------------------


def test_atom_404_html_falls_back_to_yield_xml_latest_curve(caplog):
    adapter, http = _adapter({
        ATOM_URL: (404, NOT_FOUND, (("Content-Type", "text/html; charset=UTF-8"),)),
        TREASURY_YIELD_XML_URL: (200, YIELD_XML, (("Content-Type", "application/xml"), ("Last-Modified", LAST_MODIFIED))),
    })
    with caplog.at_level(logging.WARNING):
        generation = adapter.collect(_request())
    assert http.urls == [ATOM_URL, TREASURY_YIELD_XML_URL]
    assert (generation.provider_requests, generation.response_bytes) == (2, len(NOT_FOUND) + len(YIELD_XML))
    (member,) = generation.members
    assert (member.kind, member.key) == (ReferenceKind.RATE_CURVE, "USD")
    values = _fact_values(generation)
    assert {row["rate_date"] for row in values} == {date(2026, 12, 2)}  # the newest curve in the week, as from Atom
    assert sorted(row["tenor_days"] for row in values) == sorted(TREASURY_TENORS.values())
    expected = [row for row in parse_treasury_yield_xml(YIELD_XML.decode(), received_at=NOW, source_observed_at=PUBLISHED)
                if row.rate_date == date(2026, 12, 2)]
    assert [(row["observation_id"], row["payload_sha256"]) for row in values] == [
        (row.rate_observation_id, row.payload_sha256) for row in expected]
    assert {row["source_observed_at"] for row in values} == {PUBLISHED}
    assert {row["received_at"] for row in values} == {NOW}
    assert {row["source"] for row in values} == {"us_treasury_par_yield_v1"}
    (line,) = [r.getMessage() for r in caplog.records if "treasury_curve_feed_fallback" in r.getMessage()]
    assert "scope=reference_seed" in line and "feed=yield_xml" in line and "latest_rate_date=2026-12-02" in line
    assert ATOM_NOT_FOUND in line


def test_yield_xml_without_a_usable_last_modified_uses_the_receipt():
    adapter, _http = _adapter({
        ATOM_URL: (404, NOT_FOUND, ()),
        TREASURY_YIELD_XML_URL: (200, YIELD_XML, ()),
    })
    assert {row["source_observed_at"] for row in _fact_values(adapter.collect(_request()))} == {NOW}


@pytest.mark.parametrize(
    ("atom_answer", "cause"),
    [
        ((200, NOT_FOUND, (("Content-Type", "text/html"),)), "is an HTML page"),
        ((200, b'<feed xmlns="http://www.w3.org/2005/Atom"><updated>2026-12-02T00:00:00Z</updated></feed>', ()),
         "Treasury Atom feed: Treasury curve response contains no rates"),
        ((503, b"busy", ()), "Treasury Atom feed HTTP 503"),
        ((403, b"denied", ()), "Treasury Atom feed HTTP 403"),
    ],
)
def test_other_unusable_atom_answers_fall_back(atom_answer, cause, caplog):
    adapter, http = _adapter({ATOM_URL: atom_answer, TREASURY_YIELD_XML_URL: (200, YIELD_XML, ())})
    with caplog.at_level(logging.WARNING):
        generation = adapter.collect(_request())
    assert http.urls == [ATOM_URL, TREASURY_YIELD_XML_URL] and generation.provider_requests == 2
    assert {row["rate_date"] for row in _fact_values(generation)} == {date(2026, 12, 2)}
    assert cause in " ".join(r.getMessage() for r in caplog.records)


def test_both_feeds_unusable_names_each_cause():
    adapter, http = _adapter({
        ATOM_URL: (404, NOT_FOUND, (("Content-Type", "text/html"),)),
        TREASURY_YIELD_XML_URL: (404, NOT_FOUND, (("Content-Type", "text/html"),)),
    })
    with pytest.raises(TreasuryCurveUnavailable) as caught:
        adapter.collect(_request())
    assert str(caught.value) == (
        f"Treasury curve unavailable from every feed: {ATOM_NOT_FOUND}; "
        f"Treasury yield.xml HTTP 404 text/html ({len(NOT_FOUND)} bytes)"
    )
    assert isinstance(caught.value, ValueError) and len(http.urls) == 2
    assert treasury_refresh.TreasuryCurveUnavailable is TreasuryCurveUnavailable  # one error class for both paths


def test_a_request_error_propagates_without_a_fallback():
    adapter, http = _adapter({ATOM_URL: ConnectionError("reset"), TREASURY_YIELD_XML_URL: (200, YIELD_XML, ())})
    with pytest.raises(ConnectionError):
        adapter.collect(_request())
    assert http.urls == [ATOM_URL]


def test_the_transport_request_limit_still_bounds_the_fallback():
    adapter, http = _adapter(
        {ATOM_URL: (404, NOT_FOUND, ()), TREASURY_YIELD_XML_URL: (200, YIELD_XML, ())},
        limits=ReferenceTransportLimits(maximum_requests=1),
    )
    with pytest.raises(ValueError, match="request limit"):
        adapter.collect(_request())
    assert http.urls == [ATOM_URL]


def test_the_atom_only_adapter_is_kept_when_no_reader_is_wired():
    adapter = TreasuryReferenceAdapter(lambda _year: _treasury_xml().decode())
    assert adapter.read_curve is None
    generation = adapter.collect(_request())
    assert generation.provider_requests == 1
    assert [row["rate_date"] for row in _fact_values(generation)] == [date(2026, 10, 5)] * 2


def test_the_live_service_reads_yield_xml_when_the_atom_feed_is_dead():
    http = SeedHttp({
        ATOM_URL: (404, NOT_FOUND, (("Content-Type", "text/html"),)),
        TREASURY_YIELD_XML_URL: (200, YIELD_XML, (("Last-Modified", LAST_MODIFIED),)),
    })
    service = build_live_reference_service(
        massive_api_key="massive-secret", finnhub_api_key="finnhub-secret",
        etf_tickers=frozenset({"SPY", "QQQ", "IWM"}), http=http,
        limits=ReferenceTransportLimits(maximum_requests=44), finnhub_sleep=lambda _seconds: None,
    )
    result = service.run_once(_request())
    assert result.manifest.status is SeedStatus.READY and len(result.manifest.members) == 42
    assert result.provider_requests == 45  # 44 as before + the yield.xml request
    rate_dates = {
        dict(fact.values)["rate_date"] for fact in result.facts if fact.member_kind == ReferenceKind.RATE_CURVE.value
    }
    assert rate_dates == {date(2026, 12, 2)}
    assert [urlsplit(call[0]).hostname for call in http.calls][-2:] == ["home.treasury.gov"] * 2


# --- the exact request contracts of the two refresh scripts ---------------------------------------------------------


def _log(*rows):
    return [{"host": host, "path": path, "status_code": status, "response_bytes": 10} for host, path, status in rows]


MASSIVE = ("api.massive.com", "/v3/reference/tickers/SPY", 200)
ATOM_404 = ("home.treasury.gov", urlsplit(ATOM_URL).path, 404)
ATOM_200 = ("home.treasury.gov", urlsplit(ATOM_URL).path, 200)
YIELD_200 = ("home.treasury.gov", urlsplit(TREASURY_YIELD_XML_URL).path, 200)
YIELD_404 = ("home.treasury.gov", urlsplit(TREASURY_YIELD_XML_URL).path, 404)


def test_fallback_indexes():
    assert treasury_seed_fallback_indexes(_log(MASSIVE, ATOM_200)) == frozenset()
    assert treasury_seed_fallback_indexes(_log(MASSIVE, ATOM_404, YIELD_200)) == frozenset({1})
    assert treasury_seed_fallback_indexes(_log(MASSIVE, ATOM_200, YIELD_200)) == frozenset({1})  # 200 HTML / no rates
    assert treasury_seed_fallback_indexes(_log(MASSIVE, ATOM_404, YIELD_404)) == frozenset()
    assert treasury_seed_fallback_indexes(_log(ATOM_404, MASSIVE, YIELD_200)) == frozenset()
    assert treasury_seed_fallback_indexes(_log(MASSIVE, YIELD_200)) == frozenset()
    assert TREASURY_SEED_FALLBACK_REQUESTS == 1


def _result(requests, members=29, status=SeedStatus.READY, spy=True):
    member_rows = [SimpleNamespace(kind=SimpleNamespace(value="SECURITY"), key="SPY" if spy else "QQQ")]
    member_rows += [SimpleNamespace(kind=SimpleNamespace(value="X"), key=str(i)) for i in range(members - 1)]
    return SimpleNamespace(provider_requests=requests, manifest=SimpleNamespace(status=status, members=member_rows))


def test_v2_reference_refresh_contract_accepts_only_the_treasury_fallback():
    contract = references_script.request_contract_holds
    exact = _log(*([MASSIVE] * 30), ATOM_200)
    assert contract(_result(31), exact)  # as before
    fallback = _log(*([MASSIVE] * 30), ATOM_404, YIELD_200)
    assert contract(_result(32), fallback)
    assert not contract(_result(31), _log(*([MASSIVE] * 30), ATOM_404))  # an unreplaced 404
    assert not contract(_result(32), _log(*([MASSIVE] * 31), ATOM_200))  # an extra request that is no fallback
    assert not contract(_result(32), _log(*([MASSIVE] * 29), ("api.massive.com", "/x", 500), ATOM_404, YIELD_200))
    assert not contract(_result(32, members=28), fallback)
    assert not contract(_result(32, status=SeedStatus.UNAVAILABLE), fallback)
    assert not contract(_result(31), fallback)  # counts must agree


def test_spy_reference_refresh_contract_accepts_only_the_treasury_fallback():
    contract = spy_script.request_contract_holds
    assert contract(_result(5, members=5), _log(MASSIVE, MASSIVE, MASSIVE, MASSIVE, ATOM_200))
    assert contract(_result(6, members=5), _log(MASSIVE, MASSIVE, MASSIVE, MASSIVE, ATOM_404, YIELD_200))
    assert contract(_result(13, members=5), _log(*([MASSIVE] * 11), ATOM_404, YIELD_200))
    assert not contract(_result(13, members=5), _log(*([MASSIVE] * 12), ATOM_200))
    assert not contract(_result(5, members=5), _log(MASSIVE, MASSIVE, MASSIVE, MASSIVE, ATOM_404))
    assert not contract(_result(6, members=5, spy=False), _log(MASSIVE, MASSIVE, MASSIVE, MASSIVE, ATOM_404, YIELD_200))
