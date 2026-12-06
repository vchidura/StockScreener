import json
from datetime import date, datetime, timezone
from urllib.parse import urlsplit

import pytest

from options.model_inputs import (
    TREASURY_CURVE_URL,
    TREASURY_HISTORICAL_CSV_URL,
    parse_treasury_historical_csv,
)
from realtime.historical_reference_backfill import (
    TREASURY_SOURCE_ATOM,
    TREASURY_SOURCE_CSV,
    HistoricalReferenceBackfillPlan,
    acquire_historical_reference_backfill,
    decode_historical_reference_artifact,
    encode_historical_reference_artifact,
    historical_treasury_sources,
)
from realtime.reference_facts import ReferenceFactRelation
from realtime.reference_transports import ReferenceHttpResponse


UTC = timezone.utc
ACQUIRED = datetime(2026, 10, 9, 12, 0, tzinfo=UTC)
CSV_BY_YEAR = {
    2025: (
        "Date,1 Mo,1 Yr,10 Yr\r\n"
        "08/25/2025,4.25,4.00,3.75\r\n"
        "12/31/2025,N/A,3.90,3.70\r\n"
    ),
    2026: (
        "Date,1 Mo,1 Yr,10 Yr\r\n"
        "01/02/2026,4.10,3.85,3.65\r\n"
        "10/08/2026,3.95,3.70,3.50\r\n"
    ),
}



def _atom(entries):
    rows = "".join(
        f"""<entry><content type="application/xml"><m:properties>
        <d:NEW_DATE m:type="Edm.DateTime">{day}T00:00:00</d:NEW_DATE>
        <d:BC_1MONTH m:type="Edm.Double">{rate}</d:BC_1MONTH>
        </m:properties></content></entry>"""
        for day, rate in entries
    )
    return (
        '<feed xmlns="http://www.w3.org/2005/Atom" '
        'xmlns:m="http://schemas.microsoft.com/ado/2007/08/dataservices/metadata" '
        'xmlns:d="http://schemas.microsoft.com/ado/2007/08/dataservices">'
        "<updated>2026-10-09T00:00:00Z</updated>" + rows + "</feed>"
    )


ATOM_BY_YEAR = {
    2025: _atom((("2025-08-25", "4.20"), ("2025-12-31", "4.00"))),
    2026: _atom((("2026-01-02", "4.05"), ("2026-10-08", "3.90"))),
}


class HistoricalHttp:
    """csv: year -> (status, body) override for the CSV download; atom: year -> (status, body) override for Atom."""

    def __init__(self, csv=None, atom=None):
        self.calls = []
        self.csv = csv or {}
        self.atom = atom or {}

    def get(self, url, params, headers):
        self.calls.append((url, dict(params), dict(headers)))
        parsed = urlsplit(url)
        if parsed.hostname == "finnhub.io":
            body = json.dumps({"earningsCalendar": []}).encode()
        elif parsed.hostname == "www.federalreserve.gov":
            body = b"""
            <h4><a>2026 FOMC Meetings</a></h4>
            <div class="fomc-meeting__month"><strong>September</strong></div>
            <div class="fomc-meeting__date">15-16</div>
            <div id="lastUpdate">Last Update: October 1, 2026</div>
            """
        elif parsed.hostname == "home.treasury.gov" and parsed.path.endswith("/pages/xml"):
            year = int(dict(part.split("=") for part in parsed.query.split("&"))["field_tdr_date_value"])
            status, body = self.atom.get(year, (200, ATOM_BY_YEAR[year].encode()))
            if isinstance(status, Exception):
                raise status
            return ReferenceHttpResponse(status, body)
        elif parsed.hostname == "home.treasury.gov":
            year = int(parsed.path.split("/")[-2])
            status, body = self.csv.get(year, (200, CSV_BY_YEAR[year].encode()))
            if isinstance(status, Exception):
                raise status
            return ReferenceHttpResponse(status, body)
        else:
            raise AssertionError(f"unexpected fake request: {url}")
        return ReferenceHttpResponse(200, body)


def test_historical_treasury_csv_parser_preserves_dates_tenors_and_rates():
    rows = parse_treasury_historical_csv(
        CSV_BY_YEAR[2025],
        year=2025,
        received_at=ACQUIRED,
    )

    rates = {
        (row.rate_date, row.tenor_days): row.annual_rate
        for row in rows
    }
    assert set(rates) == {
        (date(2025, 8, 25), 30),
        (date(2025, 8, 25), 365),
        (date(2025, 8, 25), 3650),
        (date(2025, 12, 31), 365),
        (date(2025, 12, 31), 3650),
    }
    assert tuple(rates.values()) == pytest.approx(
        (0.0425, 0.04, 0.0375, 0.039, 0.037)
    )
    assert all(
        row.source_observed_at == ACQUIRED
        and row.first_observed_at == ACQUIRED
        for row in rows
    )


@pytest.mark.parametrize(
    "document, message",
    (
        ("Date,1 Yr\n01/02/2024,4.00\n", "outside its year"),
        (
            "Date,1 Yr\n01/02/2025,4.00\n01/02/2025,4.01\n",
            "repeats a curve date",
        ),
    ),
)
def test_historical_treasury_csv_rejects_cross_year_and_duplicate_rows(
    document,
    message,
):
    with pytest.raises(ValueError, match=message):
        parse_treasury_historical_csv(
            document,
            year=2025,
            received_at=ACQUIRED,
        )


def test_historical_backfill_downloads_one_treasury_csv_per_year_on_fakes():
    http = HistoricalHttp()
    result = acquire_historical_reference_backfill(
        HistoricalReferenceBackfillPlan(),
        finnhub_api_key="fixture-key",
        http=http,
        clock=lambda: ACQUIRED,
        sleep=lambda _seconds: None,
    )

    treasury_calls = [
        call
        for call in http.calls
        if urlsplit(call[0]).hostname == "home.treasury.gov"
    ]
    assert [call[0] for call in treasury_calls] == [
        TREASURY_HISTORICAL_CSV_URL.format(year=2025),
        TREASURY_HISTORICAL_CSV_URL.format(year=2026),
    ]
    assert [call[1] for call in treasury_calls] == [
        {
            "type": "daily_treasury_yield_curve",
            "field_tdr_date_value": str(year),
            "page": "",
            "_format": "csv",
        }
        for year in (2025, 2026)
    ]
    assert result.provider_requests == 17
    rates = [
        dict(fact.values)
        for fact in result.facts
        if fact.relation is ReferenceFactRelation.RATE_OBSERVATION
    ]
    assert min(row["rate_date"] for row in rates) == date(2025, 8, 25)
    assert max(row["rate_date"] for row in rates) == date(2026, 10, 8)
    assert not any(
        urlsplit(call[0]).path.endswith("/pages/xml")
        for call in http.calls
    )
    assert result.treasury_sources == (
        (2025, TREASURY_SOURCE_CSV, ""),
        (2026, TREASURY_SOURCE_CSV, ""),
    )
    assert decode_historical_reference_artifact(
        encode_historical_reference_artifact(result)
    ) == result


def test_csv_parser_tolerates_quoted_known_headers_and_spelling_variants():
    document = (
        '\ufeff"Date","1 Mo","1.5 Month","2 Mo","4 Mo","30 Yr","Extra"\r\n'
        '"03/02/2026","4.30","4.29","4.28","4.20","4.90","x"\r\n'
    )
    rows = parse_treasury_historical_csv(document, year=2026, received_at=ACQUIRED)
    assert sorted(row.tenor_days for row in rows) == [30, 45, 60, 122, 10950]
    variant = "Date, 1 Month ,1.5 Mo,10 Year\n2026-03-02,4.30,4.29,4.10\n"
    rows = parse_treasury_historical_csv(variant, year=2026, received_at=ACQUIRED)
    assert sorted(row.tenor_days for row in rows) == [30, 45, 3650]
    with pytest.raises(ValueError, match="header is invalid"):
        parse_treasury_historical_csv(
            "<html>not a csv</html>", year=2026, received_at=ACQUIRED,
        )


def _acquire(http):
    return acquire_historical_reference_backfill(
        HistoricalReferenceBackfillPlan(),
        finnhub_api_key="fixture-key",
        http=http,
        clock=lambda: ACQUIRED,
        sleep=lambda _seconds: None,
    )


def _rates(result):
    return {
        (row["rate_date"], row["tenor_days"]): row["annual_rate"]
        for fact in result.facts
        if fact.relation is ReferenceFactRelation.RATE_OBSERVATION
        for row in (dict(fact.values),)
    }


@pytest.mark.parametrize(
    "csv_answer, failure",
    (
        ((404, b"<html>Page not found</html>"), "HTTP 404"),
        ((200, b"<html>maintenance</html>"), "header is invalid"),
        ((200, b"Date,1 Mo\r\n"), "no rates"),
        # 01/02/2025 lies before the Aug 25 2025 window start
        ((200, b"Date,1 Mo\r\n01/02/2025,4.10\r\n"), "no rate inside the window"),
        ((ConnectionError("reset by peer"), None), "reset by peer"),
    ),
)
def test_csv_failure_falls_back_to_atom_for_that_year_only(csv_answer, failure):
    year = 2025  # the 2025 CSV fails; 2026 stays on its CSV
    http = HistoricalHttp(csv={year: csv_answer})
    result = _acquire(http)

    treasury_paths = [
        urlsplit(call[0]).path.rsplit("/", 2)[-2:]
        for call in http.calls
        if urlsplit(call[0]).hostname == "home.treasury.gov"
    ]
    assert treasury_paths == [[str(year), "all"], ["pages", "xml"], ["2026", "all"]]
    (first, second) = result.treasury_sources
    assert first[:2] == (2025, TREASURY_SOURCE_ATOM) and failure in first[2]
    assert second == (2026, TREASURY_SOURCE_CSV, "")
    expected_requests = 17 if isinstance(csv_answer[0], Exception) else 18
    assert result.provider_requests == expected_requests
    rates = _rates(result)
    assert rates[(date(2025, 8, 25), 30)] == pytest.approx(0.042)  # Atom value
    assert rates[(date(2026, 10, 8), 30)] == pytest.approx(0.0395)  # CSV value
    assert historical_treasury_sources(result)[0]["source"] == TREASURY_SOURCE_ATOM
    assert decode_historical_reference_artifact(
        encode_historical_reference_artifact(result)
    ) == result


def test_both_treasury_sources_failing_raises_the_atom_error_as_r208():
    http = HistoricalHttp(
        csv={2025: (404, b"<html>Page not found</html>")},
        atom={2025: (404, b"<html>Page not found</html>")},
    )
    with pytest.raises(ValueError, match="HTTP 404") as raised:
        _acquire(http)
    assert "HTTP 404" in str(raised.value.__cause__)


def test_r208_artifact_without_source_record_still_decodes():
    result = _acquire(HistoricalHttp())
    text = encode_historical_reference_artifact(result)
    payload = json.loads(text)["payload"]
    payload.pop("treasury_sources")
    from realtime.contracts import canonical_sha256

    legacy = json.dumps({"payload": payload, "payload_sha256": canonical_sha256(payload)})
    decoded = decode_historical_reference_artifact(legacy)
    assert decoded.treasury_sources == ()
    assert decoded.facts == result.facts
