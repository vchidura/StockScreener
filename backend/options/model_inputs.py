from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from xml.etree import ElementTree
from uuid import NAMESPACE_URL, UUID, uuid5


TREASURY_CURVE_SOURCE = "us_treasury_par_yield_v1"
TREASURY_RECEIPT_AGE_POLICY = "treasury-receipt-age-v1"
TREASURY_PRIOR_SESSION_PUBLICATION_POLICY = (
    "treasury-prior-xnys-session-publication-v1"
)


def bond_market_holiday(day: date) -> bool:
    """Nov 12 2026: days the US Treasury market is closed while stocks and listed options trade, so Treasury publishes
    no par yield curve: Columbus Day (second Monday of October) and Veterans Day (Nov 11; observed Friday when it falls
    on a Saturday, Monday when on a Sunday). Nov 11 2026 left the Nov 12 Options reference state without its curve."""
    if day.month == 10 and day.weekday() == 0 and 8 <= day.day <= 14:
        return True
    if day.month == 11:
        observed = date(day.year, 11, 11)
        if observed.weekday() == 5:
            observed -= timedelta(days=1)
        elif observed.weekday() == 6:
            observed += timedelta(days=1)
        return day == observed
    return False


def treasury_rate_date_for_session(session_date: date, calendar) -> date:
    """The Treasury curve date an Options session values with: the previous XNYS session, stepping back over Treasury
    market holidays (policy `treasury-prior-xnys-session-publication-v1`, unchanged otherwise)."""
    day = calendar.previous_session_date(session_date)
    while bond_market_holiday(day):
        day = calendar.previous_session_date(day)
    return day
TREASURY_CURVE_URL = (
    "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
    "pages/xml?data=daily_treasury_yield_curve&field_tdr_date_value={year}"
)
# r206 (Dec 3 2026): the Atom feed above answers HTTP 404 + an HTML page since about Dec 1; the same dataset is
# published on the same host as a weekly rolling file (current week only) - see parse_treasury_yield_xml.
TREASURY_YIELD_XML_URL = (
    "https://home.treasury.gov/sites/default/files/interest-rates/yield.xml"
)
# r209: the per-year CSV download behind the "Download CSV" link of the Treasury daily par yield curve page, e.g.
# .../daily-treasury-rates.csv/2025/all?type=daily_treasury_yield_curve&field_tdr_date_value=2025&page&_format=csv
# (query from treasury_historical_csv_parameters). A second historical parser beside the Atom feed above.
TREASURY_HISTORICAL_CSV_URL = (
    "https://home.treasury.gov/resource-center/data-chart-center/"
    "interest-rates/daily-treasury-rates.csv/{year}/all"
)


def treasury_historical_csv_parameters(year: int) -> dict[str, str]:
    """Query of the per-year CSV download, in the order Treasury's own link carries it."""
    return {
        "type": "daily_treasury_yield_curve",
        "field_tdr_date_value": str(int(year)),
        "page": "",
        "_format": "csv",
    }
TREASURY_TENORS = {
    "BC_1MONTH": 30,
    "BC_1_5MONTH": 45,
    "BC_2MONTH": 60,
    "BC_3MONTH": 91,
    "BC_4MONTH": 122,
    "BC_6MONTH": 183,
    "BC_1YEAR": 365,
    "BC_2YEAR": 730,
    "BC_3YEAR": 1095,
    "BC_5YEAR": 1825,
    "BC_7YEAR": 2555,
    "BC_10YEAR": 3650,
    "BC_20YEAR": 7300,
    "BC_30YEAR": 10950,
}
# Known CSV headers ("1 Mo", "1.5 Month", "2 Mo", ..., "30 Yr"); _csv_tenor_field also accepts spelling variants
# ("1 Month", "1.5 Mo", "2 Yrs", "10 Year") and ignores unknown columns.
TREASURY_HISTORICAL_CSV_TENORS = {
    "1 Mo": "BC_1MONTH",
    "1.5 Month": "BC_1_5MONTH",
    "2 Mo": "BC_2MONTH",
    "3 Mo": "BC_3MONTH",
    "4 Mo": "BC_4MONTH",
    "6 Mo": "BC_6MONTH",
    "1 Yr": "BC_1YEAR",
    "2 Yr": "BC_2YEAR",
    "3 Yr": "BC_3YEAR",
    "5 Yr": "BC_5YEAR",
    "7 Yr": "BC_7YEAR",
    "10 Yr": "BC_10YEAR",
    "20 Yr": "BC_20YEAR",
    "30 Yr": "BC_30YEAR",
}
_CSV_TENOR_PATTERN = re.compile(
    r"^(\d+(?:\.\d+)?)\s*(mo|mos|mon|month|months|yr|yrs|year|years)\.?$"
)
_ATOM = "{http://www.w3.org/2005/Atom}"
_DATA = "{http://schemas.microsoft.com/ado/2007/08/dataservices}"
_METADATA = "{http://schemas.microsoft.com/ado/2007/08/dataservices/metadata}"


@dataclass(frozen=True, slots=True)
class RiskFreeRateObservation:
    rate_observation_id: UUID
    rate_date: date
    tenor_days: int
    annual_rate: float
    source: str
    source_key: str
    source_observed_at: datetime | None
    first_observed_at: datetime
    availability_mode: str
    replay_available_at: datetime | None
    payload_sha256: str


@dataclass(frozen=True, slots=True)
class DividendCashFlow:
    ex_date: date
    cash_amount: Decimal

    def __post_init__(self) -> None:
        if self.cash_amount <= 0:
            raise ValueError("dividend cash amount must be positive")


@dataclass(frozen=True, slots=True)
class ExpirationValuationCandidate:
    valuation_date: date
    expiration_date: date
    spot: Decimal
    risk_free_rate: float
    dividend_yield: float
    rate_date: date
    rate_observation_ids: tuple[UUID, ...]
    rate_payload_sha256: tuple[str, ...]
    dividend_cash_flows: tuple[DividendCashFlow, ...]
    dividend_coverage_start: date
    dividend_coverage_end: date
    dividend_source_key: str
    dividend_payload_sha256: str
    selected_at: datetime


@dataclass(frozen=True, slots=True)
class DefaultedExpirationValuationInput:
    risk_free_rate: float
    dividend_yield: float

    def __post_init__(self) -> None:
        # r205: [0, 1] stays. This input only ever carries the configured default (OPTION_DEFAULT_DIVIDEND_YIELD,
        # an annual yield bounded [0, 1] in OptionSettings) when no dividend coverage is read. An equivalent yield
        # derived from cash dividends (ExpirationValuationCandidate, may legitimately exceed one) never lands here.
        if (not math.isfinite(self.risk_free_rate)
                or not math.isfinite(self.dividend_yield)
                or not 0 <= self.dividend_yield <= 1):
            raise ValueError("defaulted expiration valuation inputs must be finite")


def prepare_expiration_valuation_candidate(
    *, curve: tuple[RiskFreeRateObservation, ...], expected_rate_date: date,
    valuation_date: date, expiration_date: date, spot: Decimal, selected_at: datetime,
    maximum_age_seconds: int, cash_flows: tuple[DividendCashFlow, ...],
    dividend_coverage_start: date, dividend_coverage_end: date,
    dividend_coverage_complete: bool, dividend_received_at: datetime,
    dividend_source_key: str, dividend_payload_sha256: str,
    treasury_freshness_policy: str = TREASURY_RECEIPT_AGE_POLICY,
    dividend_maximum_age_seconds: int | None = None,
) -> ExpirationValuationCandidate:
    selected = _utc(selected_at)
    dividend_received = _utc(dividend_received_at)
    dividend_maximum_age = (
        maximum_age_seconds
        if dividend_maximum_age_seconds is None
        else dividend_maximum_age_seconds
    )
    if (type(maximum_age_seconds) is not int or maximum_age_seconds <= 0
            or type(dividend_maximum_age) is not int or dividend_maximum_age <= 0
            or valuation_date > expiration_date or expected_rate_date > valuation_date
            or valuation_date > selected.date()
            or not spot.is_finite() or spot <= 0
            or treasury_freshness_policy not in {
                TREASURY_RECEIPT_AGE_POLICY,
                TREASURY_PRIOR_SESSION_PUBLICATION_POLICY,
            }):
        raise ValueError("valuation candidate requires finite spot, valid dates and explicit freshness")
    if (dividend_coverage_complete is not True
            or not dividend_coverage_start <= valuation_date <= expiration_date <= dividend_coverage_end):
        raise ValueError("dividend/distribution coverage is unavailable for the full expiry window")
    if (not dividend_source_key.strip() or len(dividend_payload_sha256) != 64
            or any(character not in "0123456789abcdef" for character in dividend_payload_sha256)):
        raise ValueError("dividend/distribution provenance is missing")
    if not 0 <= (selected - dividend_received).total_seconds() <= dividend_maximum_age:
        raise ValueError("dividend/distribution observation is stale or future")
    rates = tuple(row for row in curve if row.rate_date == expected_rate_date)
    if not rates or len({row.tenor_days for row in rates}) != len(rates):
        raise ValueError("required Treasury curve is missing or ambiguous")
    for row in rates:
        if (row.source != TREASURY_CURVE_SOURCE or row.availability_mode != "LIVE_OBSERVED"
            or row.source_key != f"{expected_rate_date.isoformat()}:{row.tenor_days}d"
                or row.replay_available_at is not None or row.tenor_days <= 0
                or not math.isfinite(row.annual_rate) or row.source_observed_at is None
                or not _utc(row.source_observed_at) <= _utc(row.first_observed_at) <= selected
                or (
                    treasury_freshness_policy
                    == TREASURY_RECEIPT_AGE_POLICY
                    and not 0
                    <= (
                        selected - _utc(row.first_observed_at)
                    ).total_seconds()
                    <= maximum_age_seconds
                )
                or len(row.payload_sha256) != 64
                or any(character not in "0123456789abcdef" for character in row.payload_sha256)):
            raise ValueError("Treasury source/availability/freshness provenance is invalid")
    if any(not flow.cash_amount.is_finite() or flow.cash_amount <= 0 for flow in cash_flows):
        raise ValueError("dividend/distribution amount must be finite and positive")
    rate = interpolate_rate(rates, max((expiration_date - valuation_date).days, 1))
    # r205 (replaces the r196b cap min(q, 1)): q is not capped. A cash dividend just before a near expiry gives
    # q > 1 (BAC $0.32 ex Dec 4 at 49.17: 1.19 on Dec 2, 2.38 on Dec 3) and that q is exact: over the whole-day T
    # it was derived for, S*exp(-q*T) = S - PV(dividends). The cap understated the dividend (about 0.27 of the
    # 0.32). Still rejected: PV >= spot and a non-finite q (equivalent_continuous_dividend_yield raises).
    yield_value = equivalent_continuous_dividend_yield(spot=spot, valuation_date=valuation_date,
        expiration_date=expiration_date, risk_free_rate=rate, cash_flows=cash_flows)
    return ExpirationValuationCandidate(valuation_date, expiration_date, spot, rate, yield_value,
        expected_rate_date, tuple(row.rate_observation_id for row in rates),
        tuple(row.payload_sha256 for row in rates), cash_flows,
        dividend_coverage_start, dividend_coverage_end, dividend_source_key,
        dividend_payload_sha256, selected)


def parse_treasury_curve(
    xml: str,
    *,
    received_at: datetime,
) -> tuple[RiskFreeRateObservation, ...]:
    received = _utc(received_at)
    root = ElementTree.fromstring(xml)
    updated_node = root.find(f"{_ATOM}updated")
    source_observed_at = (
        _parse_datetime(updated_node.text) if updated_node is not None else None
    )
    parsed: list[tuple[date, int, float, dict[str, object]]] = []
    for entry in root.findall(f"{_ATOM}entry"):
        properties = entry.find(f"{_ATOM}content/{_METADATA}properties")
        if properties is None:
            continue
        date_node = properties.find(f"{_DATA}NEW_DATE")
        if date_node is None or not date_node.text:
            continue
        rate_date = datetime.fromisoformat(
            date_node.text.replace("Z", "+00:00")
        ).date()
        for field, tenor_days in TREASURY_TENORS.items():
            node = properties.find(f"{_DATA}{field}")
            if node is None or not node.text:
                continue
            annual_rate = float(node.text) / 100.0
            if not math.isfinite(annual_rate):
                raise ValueError("Treasury rate must be finite")
            parsed.append((
                rate_date,
                tenor_days,
                annual_rate,
                {"rate_date": rate_date.isoformat(), "field": field, "value": node.text},
            ))
    if not parsed:
        raise ValueError("Treasury curve response contains no rates")
    return _treasury_observations(parsed, received=received, source_observed_at=source_observed_at)


def _csv_tenor_field(header: str) -> str | None:
    """Map one CSV column header to its Treasury field ("1.5 Month" / "1.5 Mo" -> BC_1_5MONTH); None if not a tenor."""
    match = _CSV_TENOR_PATTERN.match(" ".join(str(header or "").split()).lower())
    if match is None:
        return None
    number, unit = match.groups()
    suffix = "MONTH" if unit.startswith("mo") else "YEAR"
    field = f"BC_{number.replace('.', '_')}{suffix}"
    return field if field in TREASURY_TENORS else None


_CSV_DATE_FORMATS = ("%m/%d/%Y", "%Y-%m-%d", "%m/%d/%y")


def _csv_rate_date(text: str) -> date:
    for pattern in _CSV_DATE_FORMATS:
        try:
            return datetime.strptime(text, pattern).date()
        except ValueError:
            continue
    raise ValueError("Treasury historical CSV Date is not MM/DD/YYYY")


def parse_treasury_historical_csv(
    document: str,
    *,
    year: int,
    received_at: datetime,
) -> tuple[RiskFreeRateObservation, ...]:
    """Parse one Treasury annual CSV download (a second historical parser beside the Atom reader)."""
    if year < 2000 or year > 2100:
        raise ValueError("Treasury curve year is outside the supported range")
    received = _utc(received_at)
    reader = csv.reader(io.StringIO(document.lstrip("\ufeff")))
    header = next(reader, None)
    if header is None:
        raise ValueError("Treasury historical CSV header is invalid")
    names = [" ".join(str(name).split()) for name in header]
    date_index = next((index for index, name in enumerate(names) if name.lower() == "date"), None)
    tenor_columns = tuple(
        (index, field)
        for index, field in ((index, _csv_tenor_field(name)) for index, name in enumerate(names))
        if field is not None
    )
    if date_index is None or not tenor_columns:
        raise ValueError("Treasury historical CSV header is invalid")
    if len({field for _, field in tenor_columns}) != len(tenor_columns):
        raise ValueError("Treasury historical CSV repeats a tenor column")
    parsed: list[tuple[date, int, float, dict[str, object]]] = []
    seen: set[date] = set()
    for row in reader:
        date_text = (row[date_index] if date_index < len(row) else "").strip()
        if not date_text:
            continue
        rate_date = _csv_rate_date(date_text)
        if rate_date.year != year:
            raise ValueError("Treasury historical CSV contains a date outside its year")
        if rate_date in seen:
            raise ValueError("Treasury historical CSV repeats a curve date")
        seen.add(rate_date)
        for index, field in tenor_columns:
            text = (row[index] if index < len(row) else "").strip()
            if not text or text.upper() in {"N/A", "NA", "ND"}:
                continue
            annual_rate = float(text) / 100.0
            if not math.isfinite(annual_rate):
                raise ValueError("Treasury rate must be finite")
            parsed.append((
                rate_date,
                TREASURY_TENORS[field],
                annual_rate,
                {
                    "rate_date": rate_date.isoformat(),
                    "field": field,
                    "value": text,
                    "feed": "historical_csv",
                },
            ))
    if not parsed:
        raise ValueError("Treasury historical CSV contains no rates")
    return _treasury_observations(
        parsed,
        received=received,
        source_observed_at=received,
    )


_YIELD_XML_MONTHS = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}


def _yield_xml_text(node) -> str:
    return "" if node is None or node.text is None else node.text.strip()


def parse_treasury_yield_xml(
    xml: str,
    *,
    received_at: datetime,
    source_observed_at: datetime | None = None,
) -> tuple[RiskFreeRateObservation, ...]:
    """r206 (Dec 3 2026): the Daily Treasury Par Yield Curve from the weekly rolling file TREASURY_YIELD_XML_URL
    (root QR_BC_CM, one G_NEW_DATE per business day of the current week). Same dataset, tenor map, rate/100, row
    identity and source (`us_treasury_par_yield_v1`) as the Atom feed parse; the hashed payload also carries
    "feed": "yield_xml", so a row's digest names the document it came from. Only the per-day curves under
    LIST_G_WEEK_OF_MONTH/G_WEEK_OF_MONTH/LIST_G_NEW_DATE/G_NEW_DATE are read: the weekly SUM_/AVERAGE_ fields and the
    CF_/CP_ year and all-time high/low blocks are ignored. NEW_DATE (MM-DD-YYYY) is the rate date and must agree with
    BID_CURVE_DATE (DD-MON-YY) when present; a date flagged BOND_MKT_UNAVAIL=Y is skipped (an empty tenor is skipped
    field by field, so an incomplete day never passes the 14-tenor check downstream). The file carries no
    publication time, so `source_observed_at` is the caller's (HTTP Last-Modified when usable), else the receipt."""
    received = _utc(received_at)
    observed = received if source_observed_at is None else _utc(source_observed_at)
    root = ElementTree.fromstring(xml)
    if root.tag != "QR_BC_CM":
        raise ValueError("Treasury yield.xml root is not QR_BC_CM")
    parsed: list[tuple[date, int, float, dict[str, object]]] = []
    seen: set[date] = set()
    for day in root.findall(
        "LIST_G_WEEK_OF_MONTH/G_WEEK_OF_MONTH/LIST_G_NEW_DATE/G_NEW_DATE"
    ):
        date_text = _yield_xml_text(day.find("NEW_DATE"))
        if not date_text:
            continue
        try:
            rate_date = datetime.strptime(date_text, "%m-%d-%Y").date()
        except ValueError as exc:
            raise ValueError("Treasury yield.xml NEW_DATE is not MM-DD-YYYY") from exc
        bid_text = _yield_xml_text(day.find("BID_CURVE_DATE")).upper()
        if bid_text:
            parts = bid_text.split("-")
            if (len(parts) != 3 or parts[1] not in _YIELD_XML_MONTHS
                    or not parts[0].isdigit() or not parts[2].isdigit()
                    or (int(parts[0]), _YIELD_XML_MONTHS[parts[1]], 2000 + int(parts[2]))
                    != (rate_date.day, rate_date.month, rate_date.year)):
                raise ValueError("Treasury yield.xml BID_CURVE_DATE and NEW_DATE disagree")
        if rate_date in seen:
            raise ValueError("Treasury yield.xml repeats a curve date")
        seen.add(rate_date)
        if _yield_xml_text(day.find("LIST_G_BC_CAT/G_BC_CAT/BOND_MKT_UNAVAIL")).upper() in {
            "Y", "YES", "TRUE", "1",
        }:
            continue
        categories = day.findall("LIST_G_BC_CAT/G_BC_CAT")
        if len(categories) != 1:
            raise ValueError("Treasury yield.xml curve date has no single G_BC_CAT")
        for field, tenor_days in TREASURY_TENORS.items():
            text = _yield_xml_text(categories[0].find(field))
            if not text:
                continue
            annual_rate = float(text) / 100.0
            if not math.isfinite(annual_rate):
                raise ValueError("Treasury rate must be finite")
            parsed.append((
                rate_date,
                tenor_days,
                annual_rate,
                {"rate_date": rate_date.isoformat(), "field": field, "value": text,
                 "feed": "yield_xml"},
            ))
    if not parsed:
        raise ValueError("Treasury yield.xml contains no rates")
    return _treasury_observations(parsed, received=received, source_observed_at=observed)


def _treasury_observations(
    parsed: list[tuple[date, int, float, dict[str, object]]],
    *,
    received: datetime,
    source_observed_at: datetime | None,
) -> tuple[RiskFreeRateObservation, ...]:
    latest_date = max(row[0] for row in parsed)
    results = []
    for rate_date, tenor_days, annual_rate, payload in parsed:
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode("ascii")).hexdigest()
        source_key = f"{rate_date.isoformat()}:{tenor_days}d"
        availability_mode = (
            "LIVE_OBSERVED" if rate_date == latest_date else "HISTORICAL_RECONSTRUCTED"
        )
        results.append(RiskFreeRateObservation(
            rate_observation_id=uuid5(
                NAMESPACE_URL,
                f"option-rate:{TREASURY_CURVE_SOURCE}:{source_key}:{received.isoformat()}:{digest}",
            ),
            rate_date=rate_date,
            tenor_days=tenor_days,
            annual_rate=annual_rate,
            source=TREASURY_CURVE_SOURCE,
            source_key=source_key,
            source_observed_at=source_observed_at,
            first_observed_at=received,
            availability_mode=availability_mode,
            replay_available_at=(received if availability_mode == "HISTORICAL_RECONSTRUCTED" else None),
            payload_sha256=digest,
        ))
    return tuple(results)


def interpolate_rate(
    curve: tuple[RiskFreeRateObservation, ...],
    maturity_days: int,
) -> float:
    if maturity_days <= 0:
        raise ValueError("maturity_days must be positive")
    if not curve:
        raise ValueError("risk-free curve is empty")
    dates = {row.rate_date for row in curve}
    if len(dates) != 1:
        raise ValueError("risk-free curve must share one rate date")
    ordered = sorted(curve, key=lambda row: row.tenor_days)
    if maturity_days <= ordered[0].tenor_days:
        return ordered[0].annual_rate
    if maturity_days >= ordered[-1].tenor_days:
        return ordered[-1].annual_rate
    lower = max(
        (row for row in ordered if row.tenor_days <= maturity_days),
        key=lambda row: row.tenor_days,
    )
    upper = min(
        (row for row in ordered if row.tenor_days >= maturity_days),
        key=lambda row: row.tenor_days,
    )
    if lower.tenor_days == upper.tenor_days:
        return lower.annual_rate
    weight = (maturity_days - lower.tenor_days) / (
        upper.tenor_days - lower.tenor_days
    )
    return lower.annual_rate + weight * (upper.annual_rate - lower.annual_rate)


def equivalent_continuous_dividend_yield(
    *,
    spot: Decimal,
    valuation_date: date,
    expiration_date: date,
    risk_free_rate: float,
    cash_flows: tuple[DividendCashFlow, ...],
    maturity_years: float | None = None,
) -> float:
    """Continuous yield q with S*(1-exp(-q*T)) equal to the present value of the cash dividends.

    By default T is the date-based maturity (legacy, `black_scholes_european_v1`). Pass the solver's own
    timestamp-based `maturity_years` so q is applied over exactly the T it was derived for; with the
    date-based T the dividend effect is mis-scaled by up to a day over T (about 2 volatility points at
    one day to expiry for an index ETF, 0.06 at ten days).

    q has no upper bound (r205). q*T = -ln(1 - PV/S) is the dividend's log discount, so a dividend close to a
    near expiry gives a large q (BAC $0.32 at 49.17 with one day left: q = 2.38; a 0.6 % dividend with hours
    left: q near 100) with a small, exact q*T. Black-Scholes reads q only through exp(-q*T) (prices, IV and
    vega equal the discrete cash-dividend forward model exactly), so any finite q >= 0 is valid. Raised:
    PV >= spot (no positive forward) and a non-finite q. Apply q over the same T it was derived for, or rescale
    it with `rescale_equivalent_dividend_yield`.
    """
    if spot <= 0:
        raise ValueError("spot must be positive")
    maturity_days = (expiration_date - valuation_date).days
    if maturity_days <= 0:
        return 0.0
    if maturity_years is not None and maturity_years <= 0:
        return 0.0
    maturity_years = maturity_days / 365.0 if maturity_years is None else maturity_years
    present_value = 0.0
    for flow in cash_flows:
        days = (flow.ex_date - valuation_date).days
        if not 0 < days <= maturity_days:
            continue
        present_value += float(flow.cash_amount) * math.exp(
            -risk_free_rate * days / 365.0
        )
    if present_value <= 0:
        return 0.0
    ratio = present_value / float(spot)
    if not ratio < 1:
        raise ValueError("dividend present value must be below spot")
    yield_value = -math.log1p(-ratio) / maturity_years
    if not math.isfinite(yield_value) or yield_value < 0:
        raise ValueError("equivalent dividend yield must be finite and non-negative")
    return yield_value


def rescale_equivalent_dividend_yield(
    dividend_yield: float,
    *,
    derived_years: float,
    applied_years: float,
) -> float:
    """The equivalent yield to apply over `applied_years` when `dividend_yield` was derived over `derived_years`.

    Keeps q*T (the dividends' log discount) unchanged, so the forward stays S - PV(dividends). A q applied over
    another T mis-scales the dividend by applied/derived (30 h over a 24 h whole day near expiry: +25 %).
    Unchanged when q is zero or either T is not positive (an expired or same-day leg carries no dividend)."""
    if (dividend_yield == 0 or not derived_years > 0 or not applied_years > 0
            or derived_years == applied_years):
        return dividend_yield
    scaled = dividend_yield * derived_years / applied_years
    if not math.isfinite(scaled):
        raise ValueError("equivalent dividend yield must be finite")
    return scaled


def nearest_expiry_dividend_yield(
    dividend_yield: float,
    *,
    valuation_date: date,
    source_expiration: date,
    target_expiration: date,
) -> float:
    """r205: the yield for `target_expiration` when only `source_expiration`'s equivalent yield is stored (a
    nearest-expiry fallback). Both count whole days from `valuation_date`, as the yield is derived and applied.

    - Same-day target: 0. Only ex-dates after the valuation date count, so no dividend precedes today's expiry.
    - Later target: the source's log discount q*T is kept (q x source days / target days): every dividend before
      the source expiry also precedes the target; one in between is unknown and not added. The source's q applied
      unchanged extrapolates a discrete dividend as a continuous yield: BAC Dec 4 on Dec 3 (q = 2.38 over one day)
      borrowed by Dec 11 priced the $0.32 dividend eightfold (with the old cap at one, 3.4-fold).
    - Earlier target: unchanged, the source's q over the shorter T (a share of its dividend; whether the ex-date
      precedes the target expiry is unknown here)."""
    target_days = (target_expiration - valuation_date).days
    source_days = (source_expiration - valuation_date).days
    if target_days <= 0:
        return 0.0
    if source_days <= 0 or target_days <= source_days:
        return dividend_yield
    return rescale_equivalent_dividend_yield(
        dividend_yield, derived_years=source_days / 365.0, applied_years=target_days / 365.0)


def _parse_datetime(value: str | None) -> datetime:
    if not value:
        raise ValueError("Treasury timestamp is missing")
    return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(timezone.utc)