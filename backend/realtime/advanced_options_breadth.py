"""G75 breadth (docs/OPTIONS_COVERAGE_TASK.md; the user's decision of Nov 6): the option chain beside the stream.

At each Options window the scheduler takes REST chain snapshots of every in-scope contract of each Options underlying
(expiring within 60 days, strikes within 20% of spot, same-day contracts included) and keeps one current row per
contract: day volume, open interest, NBBO, IV and Greeks. The stream still covers only the frozen contract set; breadth
feeds the Options Screener and O1 over the whole chain.

Breadth never decides a window. Each underlying is captured on its own: a provider error, a page ceiling or the
deadline leaves that underlying's previous rows in place and records the capture as PARTIAL or FAILED with a reason,
which the pages show as the rows' freshness. Every request is reserved and finished in rt.provider_request_ledger under
its own session budget; response bodies are not kept (measured Nov 7 on Friday's chains: SPY 19 pages, 4,746
contracts, 4.5 MB; about 65 requests and 15 MB per window at 9 underlyings).
"""
from __future__ import annotations

import json
import logging
import os
import re
import sys
import threading
from collections import OrderedDict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Callable, Mapping, Sequence
from urllib.parse import quote, urlsplit
from uuid import UUID, uuid4

from psycopg2.extras import execute_values

from .acquisition_ledger import (
    PriceBasis, ProviderRequestCompletion, ProviderRequestLane, ProviderRequestOutcome, ProviderRequestReservation,
    ProviderRequestState, RequestCompleteness, finish_provider_request_cursor,
)
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE
from .fault_journal import emit_fault
from .options_breadth_spot import (
    SOURCE_BAR, BreadthSpotMode, ParitySpot, ProviderSpot, SpotChoice, breadth_spot_mode, choose_breadth_spot,
    log_record, record_document, spot_effect,
)
from .provider_budget import (
    MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING, MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING, ProviderBudgetExceeded,
    ProviderBudgetScope, reserve_coordinated_provider_request_cursor,
)

UTC = timezone.utc
_LOGGER = logging.getLogger(__name__)

BREADTH_POLICY = {
    "version": "options-breadth-v1",
    "minimum_dte": 0,
    "maximum_dte": 60,
    "moneyness_fraction": "0.20",
    "page_limit": 250,
}
BREADTH_POLICY_SHA256 = canonical_sha256(BREADTH_POLICY)
BASE_URL = "https://api.massive.com"
APPROVED_HOSTS = frozenset({"api.massive.com", "api.polygon.io"})
ENDPOINT_CLASS = "OPTIONS_CHAIN_SNAPSHOT"
MAXIMUM_PAGES_PER_UNDERLYING = 40
RESPONSE_BYTE_CEILING = 4_000_000
ACCOUNTED_RESPONSE_BYTE_CEILING = RESPONSE_BYTE_CEILING + 1
SESSION_REQUEST_CEILING = 12_000
# Nov 23 (user: Options underlyings 16 -> 25 from Nov 24): the breadth scope's per-session request ceiling, settable on
# the Options scheduler (the only role that captures breadth). Unset / blank = SESSION_REQUEST_CEILING: the scope, its
# sha256 and every reservation exactly as before. Otherwise a whole number in [MINIMUM, MAXIMUM]; anything else stops
# the scheduler at start. The decoded-byte ceiling follows (requests x ACCOUNTED_RESPONSE_BYTE_CEILING) as before; the
# provider account ceilings (`provider_budget`, 1,000,000 requests since Nov 26 - was 64,000 - / 512 GiB) are not changed. The scope's sha256 includes
# its ceiling, so a value changed mid-session starts a new breadth scope count (the requests already made still count
# against the account ceiling): set it before the first window.
SESSION_REQUEST_CEILING_ENV = "REALTIME_V3_BREADTH_SESSION_REQUEST_CEILING"
SESSION_REQUEST_CEILING_SETTING_EVENT = "OPTIONS_BREADTH_REQUEST_CEILING_SETTING"
MINIMUM_SESSION_REQUEST_CEILING = 1_000
# Nov 26 2026 (user: the data package sets no API request limit): was 32,000 (half of the old 64,000 account
# ceiling). Now half of the 1,000,000 runaway guard, so the setting can follow need; the default stays 12,000.
MAXIMUM_SESSION_REQUEST_CEILING = 500_000


def session_request_ceiling(environ=None) -> int:
    """The breadth scope's request ceiling from REALTIME_V3_BREADTH_SESSION_REQUEST_CEILING (unset or blank = 12,000);
    a value that is not a whole number in [1,000, 500,000] raises."""
    raw = (os.environ if environ is None else environ).get(SESSION_REQUEST_CEILING_ENV)
    text = str(raw or "").strip()
    if not text:
        return SESSION_REQUEST_CEILING
    if not (text.isascii() and text.isdigit()) or not (
        MINIMUM_SESSION_REQUEST_CEILING <= int(text) <= MAXIMUM_SESSION_REQUEST_CEILING
    ):
        raise ValueError(
            f"{SESSION_REQUEST_CEILING_ENV} must be a whole number of requests in "
            f"[{MINIMUM_SESSION_REQUEST_CEILING}, {MAXIMUM_SESSION_REQUEST_CEILING}], not {raw!r}"
        )
    return int(text)


def announce_session_request_ceiling(environ=None) -> int:
    """The scheduler's start: validate (an invalid value raises here) and log one setting line only when the key is set,
    so unset stays silent as before."""
    environment = os.environ if environ is None else environ
    ceiling = session_request_ceiling(environment)
    if str(environment.get(SESSION_REQUEST_CEILING_ENV) or "").strip():
        print(
            f"{SESSION_REQUEST_CEILING_SETTING_EVENT} "
            + json.dumps(
                {
                    "setting": SESSION_REQUEST_CEILING_ENV,
                    "request_ceiling": ceiling,
                    "default": SESSION_REQUEST_CEILING,
                    "decoded_byte_ceiling": ceiling * ACCOUNTED_RESPONSE_BYTE_CEILING,
                    "account_request_ceiling": MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
    return ceiling


class BreadthPageError(ValueError):
    """A page that cannot be used; the underlying's capture ends with what it has."""


@dataclass(frozen=True, slots=True)
class BreadthRow:
    contract_ticker: str
    underlying: str
    contract_type: str
    expiration_date: date
    strike_price: Decimal
    day_volume: int | None
    open_interest: int | None
    last_trade_price: Decimal | None
    last_trade_at: datetime | None
    bid: Decimal | None
    ask: Decimal | None
    quote_at: datetime | None
    implied_volatility: float | None
    delta: float | None
    gamma: float | None
    theta: float | None
    vega: float | None
    underlying_price: Decimal | None
    # G106 OV1-F2: when the provider's underlying price was last updated and whether it is real-time; read only by the
    # quote spot (`options_breadth_spot`), never stored.
    underlying_price_at: datetime | None = None
    underlying_timeframe: str | None = None
    # G106 RB: the day block's VWAP and when the provider last updated the block. Read only by the versioned
    # observations (`options_broad_scan`); rt.option_breadth_current does not store them.
    day_vwap: Decimal | None = None
    day_last_updated: datetime | None = None


@dataclass(frozen=True, slots=True)
class UnderlyingBreadth:
    underlying: str
    rows: tuple[BreadthRow, ...]
    pages: int
    skipped_rows: int
    response_bytes: int
    state: str
    reason: str | None


def _decimal(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() and number >= 0 else None


def _count(value) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = int(value)
    return number if number >= 0 and number == value else None


def _ratio(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if number == number and abs(number) != float("inf") else None


def _nanoseconds(value) -> datetime | None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    try:
        return datetime.fromtimestamp(value / 1_000_000_000, tz=UTC)
    except (OverflowError, OSError, ValueError):  # an absurd provider timestamp is a missing one, not a failed capture
        return None


# R14 (Nov 11): since Nov 10 the chain also lists other products under an underlying (`O:B1SPY...`, `O:B1VDA...`); the
# Options preparation rejects them (R11, NON_STANDARD_ROOT) and breadth now does too: the ticker's root (the letters
# before the expiry digits) must be the underlying. Index roots that differ from their index (SPXW for SPX) come with G87.
_TICKER_ROOT = re.compile(r"^O:([A-Z.\-]+)\d")


def _standard_root(ticker: str, underlying: str) -> bool:
    match = _TICKER_ROOT.match(ticker)
    return match is not None and match.group(1) == str(underlying).strip().upper()


def parse_breadth_page(document: Mapping[str, object], *, underlying: str) -> tuple[list[BreadthRow], int]:
    """Rows of one chain snapshot page and the number of rows that could not be used."""
    results = document.get("results") if isinstance(document, Mapping) else None
    if not isinstance(results, list):
        raise BreadthPageError("chain snapshot page has no results list")
    rows, skipped = [], 0
    for raw in results:
        details = raw.get("details") if isinstance(raw, Mapping) else None
        if not isinstance(details, Mapping):
            skipped += 1
            continue
        ticker = str(details.get("ticker") or "").strip().upper()
        kind = str(details.get("contract_type") or "").strip().lower()
        strike = _decimal(details.get("strike_price"))
        try:
            expiration = date.fromisoformat(str(details.get("expiration_date")))
        except ValueError:
            expiration = None
        if (not ticker.startswith("O:") or not _standard_root(ticker, underlying) or kind not in {"call", "put"}
                or not strike or expiration is None):
            skipped += 1
            continue
        day = raw.get("day") if isinstance(raw.get("day"), Mapping) else {}
        trade = raw.get("last_trade") if isinstance(raw.get("last_trade"), Mapping) else {}
        quote_row = raw.get("last_quote") if isinstance(raw.get("last_quote"), Mapping) else {}
        greeks = raw.get("greeks") if isinstance(raw.get("greeks"), Mapping) else {}
        asset = raw.get("underlying_asset") if isinstance(raw.get("underlying_asset"), Mapping) else {}
        rows.append(BreadthRow(
            contract_ticker=ticker,
            underlying=underlying,
            contract_type=kind,
            expiration_date=expiration,
            strike_price=strike,
            day_volume=_count(day.get("volume")),
            open_interest=_count(raw.get("open_interest")),
            last_trade_price=_decimal(trade.get("price")),
            last_trade_at=_nanoseconds(trade.get("sip_timestamp")),
            bid=_decimal(quote_row.get("bid")),
            ask=_decimal(quote_row.get("ask")),
            quote_at=_nanoseconds(quote_row.get("last_updated")),
            implied_volatility=_ratio(raw.get("implied_volatility")),
            delta=_ratio(greeks.get("delta")),
            gamma=_ratio(greeks.get("gamma")),
            theta=_ratio(greeks.get("theta")),
            vega=_ratio(greeks.get("vega")),
            underlying_price=_decimal(asset.get("price")),
            underlying_price_at=_nanoseconds(asset.get("last_updated")),
            underlying_timeframe=(str(asset.get("timeframe")).strip().upper()[:16] or None)
            if asset.get("timeframe") is not None else None,
            day_vwap=_decimal(day.get("vwap")),
            day_last_updated=_nanoseconds(day.get("last_updated")),
        ))
    return rows, skipped


def breadth_query(underlying: str, spot: Decimal, session_date: date) -> tuple[str, dict[str, str]]:
    if not isinstance(spot, Decimal) or not spot > 0:
        raise ValueError("breadth needs a positive spot")
    band = Decimal(BREADTH_POLICY["moneyness_fraction"])
    cents = Decimal("0.01")
    return (
        f"{BASE_URL}/v3/snapshot/options/{quote(underlying, safe='')}",
        {
            "expiration_date.gte": (session_date + timedelta(days=BREADTH_POLICY["minimum_dte"])).isoformat(),
            "expiration_date.lte": (session_date + timedelta(days=BREADTH_POLICY["maximum_dte"])).isoformat(),
            "strike_price.gte": str((spot * (1 - band)).quantize(cents)),
            "strike_price.lte": str((spot * (1 + band)).quantize(cents)),
            "limit": str(BREADTH_POLICY["page_limit"]),
            "sort": "ticker",
            "order": "asc",
        },
    )


def fetch_underlying_breadth(
    transport,
    *,
    underlying: str,
    spot: Decimal,
    session_date: date,
    deadline: datetime,
    clock: Callable[[], datetime],
    before_request: Callable[[int, str], object],
    after_request: Callable[..., None],
    maximum_pages: int = MAXIMUM_PAGES_PER_UNDERLYING,
) -> UnderlyingBreadth:
    """Every page of one underlying's chain (see `_fetch_underlying_breadth`). G106 OP11 (Nov 20):
    REALTIME_V3_BREADTH_STALE_DAY_VOLUME (OFF = no object: the capture as before, byte for byte); RECORD / ON: one
    BREADTH_STALE_DAY_VOLUME_RECORD line per capture, ON also stores a stale row's day volume as 0
    (`options_breadth_stale_day_volume`). An invalid value raises here (the scheduler refuses to start with one)."""
    from .options_breadth_stale_day_volume import StaleDayVolume

    stale = StaleDayVolume.for_capture(underlying, session_date)
    try:
        captured = _fetch_underlying_breadth(
            transport, underlying=underlying, spot=spot, session_date=session_date, deadline=deadline, clock=clock,
            before_request=before_request, after_request=after_request, maximum_pages=maximum_pages, stale=stale,
        )
    except Exception as error:
        if stale is not None:
            stale.log(status=f"RAISED:{type(error).__name__}", rows=0)
        raise
    if stale is not None:
        stale.log(status=captured.state, rows=len(captured.rows))
    return captured


def _fetch_underlying_breadth(
    transport,
    *,
    underlying: str,
    spot: Decimal,
    session_date: date,
    deadline: datetime,
    clock: Callable[[], datetime],
    before_request: Callable[[int, str], object],
    after_request: Callable[..., None],
    maximum_pages: int = MAXIMUM_PAGES_PER_UNDERLYING,
    stale=None,
) -> UnderlyingBreadth:
    """Every page of one underlying's chain. `before_request(page, url)` reserves the request (and may raise to stop);
    `after_request(token, status=, response_bytes=, rows=, error=)` finishes it."""
    url, params = breadth_query(underlying, spot, session_date)
    rows: dict[str, BreadthRow] = {}
    pages = skipped = response_bytes = 0
    seen: set[str] = set()
    while url is not None:
        if pages >= maximum_pages:
            return UnderlyingBreadth(underlying, tuple(rows.values()), pages, skipped, response_bytes, "PARTIAL",
                                     "PAGE_CEILING")
        if clock() >= deadline:
            return UnderlyingBreadth(underlying, tuple(rows.values()), pages, skipped, response_bytes, "PARTIAL",
                                     "DEADLINE")
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https" or parsed.netloc not in APPROVED_HOSTS or parsed.fragment
            or not parsed.path.startswith("/v3/snapshot/options/") or url in seen
        ):
            raise BreadthPageError("chain snapshot next_url is not approved")
        seen.add(url)
        token = before_request(pages, url)
        try:
            response = transport.get(url, params)
        except Exception as error:
            after_request(token, status=getattr(transport, "http_status", None),
                          response_bytes=getattr(transport, "response_bytes", 0), rows=None, error=error)
            raise
        pages += 1
        response_bytes += len(response.body)
        if response.status_code != 200:
            error = BreadthPageError(f"HTTP {response.status_code}")
            after_request(token, status=response.status_code, response_bytes=len(response.body), rows=None,
                          error=error)
            raise error
        try:
            document = json.loads(response.body)
            page_rows, page_skipped = parse_breadth_page(document, underlying=underlying)
            if stale is not None:  # G106 OP11: RECORD keeps the rows as parsed; ON stores stale day volume as 0
                page_rows = stale.apply(document, page_rows)
        except (ValueError, TypeError) as error:
            after_request(token, status=200, response_bytes=len(response.body), rows=None, error=error)
            raise BreadthPageError(f"unreadable page: {type(error).__name__}") from error
        after_request(token, status=200, response_bytes=len(response.body), rows=len(page_rows), error=None)
        skipped += page_skipped
        for row in page_rows:
            rows[row.contract_ticker] = row
        next_url = document.get("next_url")
        url, params = (str(next_url), {}) if next_url else (None, {})
    return UnderlyingBreadth(underlying, tuple(rows.values()), pages, skipped, response_bytes, "COMPLETE", None)


_COLUMNS = (
    "session_date,contract_ticker,underlying,contract_type,expiration_date,strike_price,day_volume,open_interest,"
    "last_trade_price,last_trade_at,bid,ask,quote_at,implied_volatility,delta,gamma,theta,vega,underlying_price,"
    "local_iv,local_delta,local_gamma,local_theta_per_day,local_vega_per_vol_point,local_rho_per_rate_point,spot,"
    "risk_free_rate,dividend_yield,valuation_basis,greeks_reason,equity_cutoff,observed_at"
)
_LOCAL_FIELDS = (
    "local_iv", "local_delta", "local_gamma", "local_theta_per_day", "local_vega_per_vol_point",
    "local_rho_per_rate_point", "spot", "risk_free_rate", "dividend_yield", "valuation_basis", "greeks_reason",
)


def load_valuation_inputs_cursor(cursor, *, session_date: date, known_by: datetime) -> tuple[Mapping, ...]:
    """The session's stored rate and dividend inputs (per ticker and expiration), the ones the Options window uses."""
    cursor.execute(
        "SELECT state_document->'valuation_inputs' FROM rt.advanced_options_reference_states "
        "WHERE session_date=%s AND known_at<=%s ORDER BY known_at DESC,created_at DESC LIMIT 1",
        (session_date, known_by),
    )
    row = cursor.fetchone()
    value = None if row is None else row[0]
    return tuple(item for item in value if isinstance(item, Mapping)) if isinstance(value, list) else ()


def breadth_local_greeks(
    rows: Sequence[BreadthRow],
    *,
    spot: Decimal | None,
    valuation_inputs: Sequence[Mapping],
    observed_at: datetime,
) -> dict[str, dict[str, object]]:
    """Our IV and Greeks for breadth contracts: the solver the streamed contracts use, on the quote midpoint, our spot
    and the session's stored inputs. An expiration without its own input takes the ticker's nearest stored expiration
    (valuation_basis NEAREST_EXPIRY). A row the solver cannot price says why in greeks_reason."""
    from options.analytics.greeks import OptionValuationInput, solve_local_greeks
    from options.domain import ContractType

    from .advanced_options_projection import _time_to_expiration_years

    by_ticker: dict[str, list[tuple[date, Mapping]]] = {}
    for item in valuation_inputs:
        try:
            by_ticker.setdefault(str(item["ticker"]), []).append(
                (date.fromisoformat(str(item["expiration_date"])), item)
            )
        except (KeyError, ValueError):
            continue
    local: dict[str, dict[str, object]] = {}
    requests = []
    for row in rows:
        result = {name: None for name in _LOCAL_FIELDS}
        local[row.contract_ticker] = result
        result["spot"] = spot
        mark = (
            (row.bid + row.ask) / 2
            if row.bid is not None and row.ask is not None and row.ask >= row.bid and row.ask > 0
            else None
        )
        years = _time_to_expiration_years(row.expiration_date, observed_at)
        choices = by_ticker.get(row.underlying) or []
        chosen = min(
            choices, key=lambda item: (abs((item[0] - row.expiration_date).days), item[0]), default=None,
        )
        if spot is None or not spot > 0:
            result["greeks_reason"] = "SPOT_UNAVAILABLE"
            continue
        if mark is None or not mark > 0:
            result["greeks_reason"] = "QUOTE_UNAVAILABLE"
            continue
        if years is None:
            result["greeks_reason"] = "EXPIRED"
            continue
        if chosen is None:
            result["greeks_reason"] = "VALUATION_INPUT_UNAVAILABLE"
            continue
        try:
            rate, dividend = float(chosen[1]["risk_free_rate"]), float(chosen[1]["dividend_yield"])
        except (KeyError, TypeError, ValueError):
            result["greeks_reason"] = "VALUATION_INPUT_UNAVAILABLE"
            continue
        if chosen[0] != row.expiration_date and dividend == dividend and abs(dividend) != float("inf"):
            # r205: a borrowed yield keeps the dividend its own expiry priced (see nearest_expiry_dividend_yield).
            from options.model_inputs import nearest_expiry_dividend_yield

            dividend = nearest_expiry_dividend_yield(
                dividend, valuation_date=observed_at.date(), source_expiration=chosen[0],
                target_expiration=row.expiration_date)
        result.update(
            risk_free_rate=rate, dividend_yield=dividend,
            valuation_basis="EXACT_EXPIRY" if chosen[0] == row.expiration_date else "NEAREST_EXPIRY",
        )
        requests.append((result, OptionValuationInput(
            contract_type=ContractType.CALL if row.contract_type == "call" else ContractType.PUT,
            spot=spot, strike=row.strike_price, model_mark=mark, time_to_expiration_years=years,
            risk_free_rate=rate, dividend_yield=dividend,
        )))
    if requests:
        solved_rows = solve_local_greeks(tuple(item[1] for item in requests))
        for (result, _input), solved in zip(requests, solved_rows):
            result.update(
                local_iv=solved.local_iv, local_delta=solved.local_delta, local_gamma=solved.local_gamma,
                local_theta_per_day=solved.local_theta_per_day,
                local_vega_per_vol_point=solved.local_vega_per_vol_point,
                local_rho_per_rate_point=solved.local_rho_per_rate_point,
                greeks_reason=None if solved.failure_reason is None else solved.failure_reason.value[:48],
            )
    return local


def persist_breadth_cursor(
    cursor,
    *,
    session_date: date,
    equity_cutoff: datetime,
    started_at: datetime,
    observed_at: datetime,
    captured: UnderlyingBreadth,
    local: Mapping[str, Mapping[str, object]] | None = None,
) -> UUID:
    """Replace the underlying's current rows with this capture's (a later capture never loses to an earlier one) and
    record the capture."""
    if captured.rows:
        execute_values(
            cursor,
            f"INSERT INTO rt.option_breadth_current ({_COLUMNS}) VALUES %s "
            "ON CONFLICT (session_date,contract_ticker) DO UPDATE SET "
            + ",".join(f"{name}=EXCLUDED.{name}" for name in _COLUMNS.split(",")[2:])
            + " WHERE rt.option_breadth_current.observed_at<=EXCLUDED.observed_at",
            [
                (
                    session_date, row.contract_ticker, row.underlying, row.contract_type, row.expiration_date,
                    row.strike_price, row.day_volume, row.open_interest, row.last_trade_price, row.last_trade_at,
                    row.bid, row.ask, row.quote_at, row.implied_volatility, row.delta, row.gamma, row.theta,
                    row.vega, row.underlying_price,
                    *(((local or {}).get(row.contract_ticker) or {}).get(name) for name in _LOCAL_FIELDS),
                    equity_cutoff, observed_at,
                )
                for row in captured.rows
            ],
            page_size=1000,
        )
    capture_id = uuid4()
    cursor.execute(
        "INSERT INTO rt.option_breadth_captures (capture_id,session_date,underlying,equity_cutoff,started_at,"
        "observed_at,state,pages,contracts,skipped_rows,response_bytes,reason) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
        (
            str(capture_id), session_date, captured.underlying, equity_cutoff, started_at, observed_at,
            captured.state, captured.pages, len(captured.rows), captured.skipped_rows, captured.response_bytes,
            None if captured.reason is None else captured.reason[:160],
        ),
    )
    return capture_id


def breadth_budget(
    *, session_date: date, authorization_reference: str, authorized_until: datetime, environ=None,
) -> ProviderBudgetScope:
    # Unset REALTIME_V3_BREADTH_SESSION_REQUEST_CEILING = SESSION_REQUEST_CEILING: the same scope as before.
    request_ceiling = session_request_ceiling(environ)
    return ProviderBudgetScope(
        account_alias="MASSIVE_ADVANCED",
        session_date=session_date,
        authorization_reference=f"{authorization_reference}:BREADTH",
        provider_authorization_reference=authorization_reference,
        expected_cost="G75 option chain breadth snapshots at each Options window",
        request_ceiling=request_ceiling,
        decoded_byte_ceiling=request_ceiling * ACCOUNTED_RESPONSE_BYTE_CEILING,
        account_request_ceiling=MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
        account_decoded_byte_ceiling=MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
        lanes=frozenset({ProviderRequestLane.OPTIONS_CHAIN}),
        authorized_until=authorized_until,
    )


def capture_options_breadth(
    provider,
    *,
    session_date: date,
    underlyings: Sequence[str],
    spots: Mapping[str, Decimal],
    equity_cutoff: datetime,
    cohort_id: UUID,
    authorization_reference: str,
    authorized_until: datetime,
    transport,
    deadline: datetime,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    observer: Callable[..., object] | None = None,
) -> dict[str, object]:
    """Capture each underlying's chain; never raises for one underlying's failure. `observer` (G106 RB, None when
    REALTIME_V3_OPTIONS_BROAD_SCAN is OFF: nothing below changes) is called after each stored capture with
    `(captured, capture_id=, started_at=, observed_at=, equity_cutoff=)`; it never raises into the capture."""
    budget = breadth_budget(
        session_date=session_date, authorization_reference=authorization_reference,
        authorized_until=authorized_until,
    )
    summary: dict[str, object] = {}

    def before_request(underlying):
        def reserve(page, url):
            reserved_at = clock()
            reservation = ProviderRequestReservation(
                request_id=uuid4(), account_alias=budget.account_alias, lane=ProviderRequestLane.OPTIONS_CHAIN,
                endpoint_class=ENDPOINT_CLASS,
                request_sha256=canonical_sha256({
                    "policy": BREADTH_POLICY_SHA256, "underlying": underlying, "page": page, "url": url,
                    "equity_cutoff": equity_cutoff.isoformat(),
                }),
                reserved_at=reserved_at, cohort_id=cohort_id,
            )
            with provider.transaction(APP_ROLE) as unit:
                reserve_coordinated_provider_request_cursor(
                    unit.cursor, budget, reservation,
                    reserved_response_bytes=ACCOUNTED_RESPONSE_BYTE_CEILING, account_wide=True,
                )
            return reservation.request_id, reserved_at
        return reserve

    def after_request(token, *, status, response_bytes, rows, error):
        request_id, started = token
        completed = clock()
        outcome = (
            ProviderRequestOutcome.OK if error is None
            else ProviderRequestOutcome.HTTP_ERROR if status not in (None, 200)
            else ProviderRequestOutcome.INVALID
        )
        with provider.transaction(APP_ROLE) as unit:
            finish_provider_request_cursor(
                unit.cursor, request_id,
                ProviderRequestCompletion(
                    state=ProviderRequestState.COMPLETE if error is None else ProviderRequestState.FAILED,
                    started_at=started, completed_at=completed, outcome=outcome, http_status=status,
                    response_bytes=response_bytes, row_count=rows, pages_fetched=int(status is not None),
                    price_basis=PriceBasis.NOT_APPLICABLE,
                    completeness=(
                        RequestCompleteness.COMPLETE if error is None else RequestCompleteness.INCOMPLETE
                    ),
                    failure_code=None if error is None else type(error).__name__[:96],
                ),
            )

    try:
        with provider.transaction(APP_ROLE, read_only=True) as unit:
            valuation_inputs = load_valuation_inputs_cursor(unit.cursor, session_date=session_date, known_by=clock())
    except Exception as error:  # noqa: BLE001 - our Greeks then read VALUATION_INPUT_UNAVAILABLE
        _LOGGER.warning("options_breadth_valuation_inputs_unavailable error=%s", error)
        valuation_inputs = ()
    spot_mode = _spot_mode()
    for underlying in underlyings:
        started = clock()
        spot = spots.get(underlying)
        try:
            if spot is None:
                captured = UnderlyingBreadth(underlying, (), 0, 0, 0, "FAILED", "SPOT_UNAVAILABLE")
            else:
                captured = fetch_underlying_breadth(
                    transport, underlying=underlying, spot=spot, session_date=session_date, deadline=deadline,
                    clock=clock, before_request=before_request(underlying), after_request=after_request,
                )
        except ProviderBudgetExceeded as error:
            captured = UnderlyingBreadth(underlying, (), 0, 0, 0, "FAILED", f"BUDGET: {str(error)[:120]}")
        except Exception as error:  # noqa: BLE001 - one underlying never stops the others or the window
            _LOGGER.warning("options_breadth_capture_failed underlying=%s error=%s", underlying, error)
            captured = UnderlyingBreadth(underlying, (), 0, 0, 0, "FAILED", f"{type(error).__name__}: {error}"[:160])
        observed = clock()
        # G106 OV1-F2: REALTIME_V3_BREADTH_SPOT_SOURCE. BAR (the default) solves at the bar spot exactly as before;
        # RECORD and QUOTE also work out the quote spot (`options_breadth_spot`), and QUOTE solves at it.
        choice = None
        if spot_mode is not BreadthSpotMode.BAR and captured.rows:
            choice = _choose_spot(captured, spot, valuation_inputs, max(observed, started))
        solve_spot = (
            choice.quote_spot
            if choice is not None and spot_mode is BreadthSpotMode.QUOTE and choice.quote_spot is not None else spot
        )
        try:
            local = breadth_local_greeks(
                captured.rows, spot=solve_spot, valuation_inputs=valuation_inputs, observed_at=max(observed, started),
            ) if captured.rows else {}
        except Exception as error:  # noqa: BLE001 - the provider's values still store; ours read unavailable
            _LOGGER.warning("options_breadth_local_greeks_failed underlying=%s error=%s", underlying, error)
            local = {}
            if solve_spot is not spot:
                # The quote spot never costs us our values: solve again at the bar spot.
                solve_spot, choice = spot, _bar_fallback(choice, f"QUOTE_SOLVE_FAILED:{type(error).__name__}")
                try:
                    local = breadth_local_greeks(
                        captured.rows, spot=spot, valuation_inputs=valuation_inputs,
                        observed_at=max(observed, started),
                    )
                except Exception as retry:  # noqa: BLE001
                    _LOGGER.warning("options_breadth_local_greeks_failed underlying=%s error=%s", underlying, retry)
                    local = {}
        if choice is not None:
            _record_spot(
                spot_mode, captured, choice, local=local, used_spot=solve_spot, valuation_inputs=valuation_inputs,
                session_date=session_date, equity_cutoff=equity_cutoff, observed_at=max(observed, started),
            )
        try:
            with provider.transaction(APP_ROLE) as unit:
                capture_id = persist_breadth_cursor(
                    unit.cursor, session_date=session_date, equity_cutoff=equity_cutoff, started_at=started,
                    observed_at=max(observed, started), captured=captured, local=local,
                )
        except Exception as error:  # noqa: BLE001
            _LOGGER.warning("options_breadth_persist_failed underlying=%s error=%s", underlying, error)
            summary[underlying] = {"state": "FAILED", "reason": f"PERSIST: {type(error).__name__}"}
            _report_capture_fault(underlying, equity_cutoff, summary[underlying])
            continue
        if observer is not None:
            try:
                observer(captured, capture_id=capture_id, started_at=started, observed_at=max(observed, started),
                         equity_cutoff=equity_cutoff)
            except Exception as error:  # noqa: BLE001 - the versioned observations never fail a capture
                _LOGGER.warning("options_breadth_observer_failed underlying=%s error=%s", underlying, error)
        summary[underlying] = {
            "state": captured.state, "contracts": len(captured.rows), "pages": captured.pages,
            "seconds": round((observed - started).total_seconds(), 1),
            **({"reason": captured.reason} if captured.reason else {}),
            **({"spot_source": choice.source} if choice is not None and spot_mode is BreadthSpotMode.QUOTE else {}),
        }
        if captured.state != "COMPLETE":
            _report_capture_fault(underlying, equity_cutoff, summary[underlying])
    return summary


def _spot_mode() -> BreadthSpotMode:
    """The OV1-F2 switch; the scheduler refuses an invalid value at start, so here it only falls back to BAR."""
    try:
        return breadth_spot_mode()
    except ValueError as error:
        _LOGGER.warning("options_breadth_spot_source_invalid error=%s", error)
        return BreadthSpotMode.BAR


def _choose_spot(captured, bar_spot, valuation_inputs, observed_at) -> SpotChoice:
    try:
        return choose_breadth_spot(
            captured.rows, underlying=captured.underlying, bar_spot=bar_spot, valuation_inputs=valuation_inputs,
            observed_at=observed_at,
        )
    except Exception as error:  # noqa: BLE001 - never fails a capture: the bar spot remains
        return SpotChoice(spot=bar_spot, source=SOURCE_BAR, reason=f"CHOICE_FAILED:{type(error).__name__}"[:160],
                          bar_spot=bar_spot, parity=ParitySpot(spot=None), provider=ProviderSpot(spot=None))


def _bar_fallback(choice: SpotChoice, reason: str) -> SpotChoice:
    return SpotChoice(spot=choice.bar_spot, source=SOURCE_BAR, reason=reason[:160], bar_spot=choice.bar_spot,
                      parity=choice.parity, provider=choice.provider)


def _record_spot(mode, captured, choice, *, local, used_spot, valuation_inputs, session_date, equity_cutoff,
                 observed_at) -> None:
    """One BREADTH_SPOT_RECORD line per underlying and capture (RECORD and QUOTE): the bar and quote spots and what
    the quote spot changes, from a second solve at the spot that was not used. Never raises."""
    started = datetime.now(UTC)
    effect, error = None, None
    try:
        if choice.quote_spot is not None:
            other_spot = choice.bar_spot if used_spot == choice.quote_spot else choice.quote_spot
            other = breadth_local_greeks(captured.rows, spot=other_spot, valuation_inputs=valuation_inputs,
                                         observed_at=observed_at)
            before, after = (other, local) if used_spot == choice.quote_spot else (local, other)
            effect = spot_effect(captured.rows, before, after, choice=choice, session_date=session_date)
    except Exception as failure:  # noqa: BLE001 - recording never fails a capture
        error = f"{type(failure).__name__}: {failure}"[:200]
    try:
        log_record(record_document(
            mode=mode, underlying=captured.underlying, session_date=session_date, equity_cutoff=equity_cutoff,
            observed_at=observed_at, choice=choice, used_spot=used_spot, effect=effect,
            seconds=(datetime.now(UTC) - started).total_seconds(), error=error,
        ))
    except Exception:  # noqa: BLE001
        _LOGGER.warning("options_breadth_spot_record_failed underlying=%s", captured.underlying)


def _report_capture_fault(underlying, equity_cutoff, outcome) -> None:
    """R53 (Nov 12: 19:08-19:38 provider slowdown seen only in plain log lines): a FAILED or PARTIAL capture becomes
    one DEGRADED fault per underlying and window in the fault journal. Flow keeps serving that name's last COMPLETE
    chain (R48), so the action is LAST_GOOD_CHAIN. Reporting only; nothing else changes."""
    emit_fault(
        kind="BREADTH_CAPTURE_FAILED", severity="DEGRADED", recoverable=True, action="LAST_GOOD_CHAIN",
        service="options-scheduler", key=f"{underlying}",
        message=f"{underlying} chain capture {outcome.get('state')} at {equity_cutoff}: {outcome.get('reason', '-')}"[:300],
        context={"underlying": underlying, "equity_cutoff": str(equity_cutoff), **outcome},
    )


# ---- reads (Options Screener) -------------------------------------------------------------------------------------

BREADTH_QUALITY_FLAGS = ("BREADTH_SNAPSHOT", "NOT_DETECTOR_EVALUATED")


def _text(value) -> str | None:
    return None if value is None else format(Decimal(str(value)).normalize(), "f")


def _iso(value) -> str | None:
    return None if value is None else value.isoformat()


def breadth_screener_row(row: Mapping[str, object]) -> dict[str, object]:
    """One breadth contract in the Options Screener's row shape; the mark is the quote midpoint. Our IV and Greeks
    are in `local_*` (computed at capture), the provider's in `provider_*`; one never stands in for the other."""
    bid, ask = row.get("bid"), row.get("ask")
    mark = (Decimal(str(bid)) + Decimal(str(ask))) / 2 if bid is not None and ask is not None and ask >= bid else None
    spot = row.get("spot") or row.get("underlying_price")
    strike = Decimal(str(row["strike_price"]))
    kind = "CALL" if row["contract_type"] == "call" else "PUT"
    otm = None
    if spot:
        spot = Decimal(str(spot))
        otm = (strike - spot) / spot if kind == "CALL" else (spot - strike) / spot
    volume, open_interest = row.get("day_volume"), row.get("open_interest")
    ratio = (
        (Decimal(volume) / Decimal(open_interest)).quantize(Decimal("0.0001"))
        if volume is not None and open_interest
        else None
    )
    observed = row["observed_at"]
    return {
        "snapshot_id": str(UUID(canonical_sha256({
            "breadth": str(row["session_date"]), "contract": row["contract_ticker"],
        })[:32])),
        "contract_id": int(row.get("contract_id") or 0),
        "contract_ticker": str(row["contract_ticker"]),
        "underlying": str(row["underlying"]),
        "contract_type": kind,
        "expiration_date": row["expiration_date"].isoformat(),
        "strike": format(strike.normalize(), "f"),
        "calendar_dte": max(0, (row["expiration_date"] - row["session_date"]).days),
        "spot": _text(spot),
        "model_mark": _text(mark),
        "mark": _text(mark),
        "display_mark": _text(mark),
        # `local_*` is only ever our model's value; the provider's values are carried beside it, never in its place.
        "absolute_delta": None if row.get("local_delta") is None else abs(float(row["local_delta"])),
        "local_delta": row.get("local_delta"),
        "local_iv": row.get("local_iv"),
        "local_gamma": row.get("local_gamma"),
        "local_theta_per_day": row.get("local_theta_per_day"),
        "local_vega_per_vol_point": row.get("local_vega_per_vol_point"),
        "local_rho_per_rate_point": row.get("local_rho_per_rate_point"),
        "greeks_reason": (row.get("greeks_reason") or "NOT_COMPUTED") if row.get("local_iv") is None else None,
        "valuation_basis": row.get("valuation_basis"),
        "provider_iv": row.get("implied_volatility"),
        "provider_delta": row.get("delta"),
        "provider_gamma": row.get("gamma"),
        "provider_theta": row.get("theta"),
        "provider_vega": row.get("vega"),
        "bid": _text(bid),
        "ask": _text(ask),
        "mark_market_data_time": _iso(row.get("quote_at")) or observed.isoformat(),
        "day_volume": volume,
        "open_interest": open_interest,
        "volume_open_interest_ratio": _text(ratio),
        "otm_fraction": _text(otm),
        "market_data_time": observed.isoformat(),
        "first_observed_at": observed.isoformat(),
        "mark_source": "BREADTH_QUOTE_MIDPOINT" if mark is not None else "UNAVAILABLE",
        "quality_flags": [
            *BREADTH_QUALITY_FLAGS,
            *(["VALUATION_INPUT_NEAREST_EXPIRY"] if row.get("valuation_basis") == "NEAREST_EXPIRY" else []),
            *([f"LOCAL_GREEKS_UNAVAILABLE:{row.get('greeks_reason') or 'NOT_COMPUTED'}"] if row.get("local_iv") is None else []),
        ],
        "asset_type": "ETF" if str(row["underlying"]) in {"SPY", "QQQ", "IWM", "DIA"} else "EQUITY",
        "batch_id": None,
        "matrix_id": None,
        "time_to_expiration_years": None,
        "risk_free_rate": None if row.get("risk_free_rate") is None else str(row["risk_free_rate"]),
        "dividend_yield": None if row.get("dividend_yield") is None else str(row["dividend_yield"]),
        "model_version": None if row.get("local_iv") is None else "black-scholes-merton-v1",
        "valuation_policy_version": BREADTH_POLICY["version"],
        "valuation_policy_sha256": BREADTH_POLICY_SHA256,
        "coverage_source": "BREADTH",
        "last_trade_price": _text(row.get("last_trade_price")),
        "last_trade_at": _iso(row.get("last_trade_at")),
    }


# R47 (Nov 12) breadth row cache: the built rows are kept per process and reused while the stored rows are unchanged.
# Permanent since r189 (Nov 26 2026); was REALTIME_V2_FLOW_BREADTH_CACHE=ON.
_BREADTH_ROW_CACHE_SIZE = 2
_BREADTH_ROW_CACHE: "OrderedDict[tuple, tuple]" = OrderedDict()
_BREADTH_ROW_CACHE_LOCK = threading.Lock()


def _breadth_rows_identity(cursor, session_date, underlyings, available_by) -> tuple:
    """What the stored rows are at `available_by`, per underlying: a capture replaces its underlying's rows with a later
    `observed_at` in one statement (`persist_breadth_cursor`), so the row count, the matched catalog ids and the
    observed_at range and sum change whenever the rows do."""
    cursor.execute(
        "SELECT breadth.underlying,count(*) AS row_count,count(catalog.contract_id) AS catalog_count,"
        "min(breadth.observed_at) AS first_observed,max(breadth.observed_at) AS last_observed,"
        "sum(extract(epoch FROM breadth.observed_at)) AS observed_sum "
        "FROM rt.option_breadth_current AS breadth "
        "LEFT JOIN ref.option_contracts AS catalog ON catalog.contract_ticker=breadth.contract_ticker "
        "WHERE breadth.session_date=%s AND breadth.underlying=ANY(%s) AND breadth.observed_at<=%s "
        "GROUP BY breadth.underlying ORDER BY breadth.underlying",
        (session_date, list(underlyings), available_by),
    )
    names = ("underlying", "row_count", "catalog_count", "first_observed", "last_observed", "observed_sum")
    found = []
    for values in cursor.fetchall():
        item = dict(values) if isinstance(values, Mapping) else dict(zip(names, values))
        found.append(tuple(str(item[name]) for name in names))
    return tuple(found)


def _breadth_row_cache_get(key):
    with _BREADTH_ROW_CACHE_LOCK:
        rows = _BREADTH_ROW_CACHE.get(key)
        if rows is not None:
            _BREADTH_ROW_CACHE.move_to_end(key)
        return rows


def _breadth_row_cache_put(key, rows) -> None:
    with _BREADTH_ROW_CACHE_LOCK:
        _BREADTH_ROW_CACHE[key] = rows
        _BREADTH_ROW_CACHE.move_to_end(key)
        while len(_BREADTH_ROW_CACHE) > _BREADTH_ROW_CACHE_SIZE:
            _BREADTH_ROW_CACHE.popitem(last=False)


def load_breadth_screener_rows_cursor(
    cursor,
    *,
    session_date: date,
    underlyings: Sequence[str],
    available_by: datetime,
) -> tuple[list[dict[str, object]], dict[str, dict[str, object]]]:
    """The breadth rows visible at `available_by` and, per underlying, its latest capture (for the freshness label).

    R47 (Nov 12): the built rows are kept per process and reused while the stored rows are unchanged (one build per
    capture instead of one per page poll). Permanent since r189 (Nov 26 2026); was REALTIME_V2_FLOW_BREADTH_CACHE=ON.
    R55 (Nov 12 night): the current-rows table keeps rows of contracts that left the band in earlier captures (4-86 per
    name at the Nov 12 close), so only each underlying's latest capture is read (the rows sharing its newest
    `observed_at`; a FAILED/PARTIAL capture writes no rows, R48, so that is the last COMPLETE one). Permanent since
    r189 (Nov 26 2026); was REALTIME_V2_BREADTH_LATEST_CAPTURE_ONLY=ON."""
    cache_key = (session_date, tuple(sorted({str(item) for item in underlyings})),
                 _breadth_rows_identity(cursor, session_date, underlyings, available_by))
    cached = _breadth_row_cache_get(cache_key)
    rows = None if cached is None else list(cached)
    if rows is None:
        cursor.execute(
            "SELECT breadth.*,catalog.contract_id FROM rt.option_breadth_current AS breadth "
            "LEFT JOIN ref.option_contracts AS catalog ON catalog.contract_ticker=breadth.contract_ticker "
            "WHERE breadth.session_date=%s AND breadth.underlying=ANY(%s) AND breadth.observed_at<=%s"
            # R55: one uncorrelated (hashed) subquery for every underlying's latest capture; a correlated max() per row
            # rescanned the underlying's rows for each row (no observed_at index): SPY 24 s cold on the r99 copy.
            " AND (breadth.underlying,breadth.observed_at) IN (SELECT latest.underlying,max(latest.observed_at) "
            "FROM rt.option_breadth_current AS latest WHERE latest.session_date=%s AND latest.underlying=ANY(%s) "
            "AND latest.observed_at<=%s GROUP BY latest.underlying)",
            (session_date, list(underlyings), available_by, session_date, list(underlyings), available_by),
        )
        # The API reads with a dict cursor; other callers with a tuple cursor. Both shapes give the same rows.
        columns = [column[0] for column in cursor.description]
        rows = [
            breadth_screener_row(dict(values) if isinstance(values, Mapping) else dict(zip(columns, values)))
            for values in cursor.fetchall()
        ]
        _breadth_row_cache_put(cache_key, tuple(rows))
        _LOGGER.info("advanced_options_breadth_rows_built rows=%d underlyings=%d", len(rows), len(cache_key[1]))
    names = ("underlying", "state", "observed_at", "contracts", "reason")

    def latest(complete_only):
        cursor.execute(
            "SELECT DISTINCT ON (underlying) underlying,state,observed_at,contracts,reason "
            "FROM rt.option_breadth_captures WHERE session_date=%s AND underlying=ANY(%s) AND observed_at<=%s "
            + ("AND state='COMPLETE' " if complete_only else "")
            + "ORDER BY underlying,observed_at DESC",
            (session_date, list(underlyings), available_by),
        )
        found = {}
        for values in cursor.fetchall():
            item = dict(values) if isinstance(values, Mapping) else dict(zip(names, values))
            found[str(item["underlying"])] = item
        return found

    def label(item):
        return {
            "breadth_state": item["state"], "breadth_observed_at": item["observed_at"].isoformat(),
            "breadth_contracts": int(item["contracts"]), "breadth_reason": item["reason"],
        }

    # R48 (Nov 11): a failed or partial capture writes no rows over the last good ones (`persist_breadth_cursor`), so
    # the last COMPLETE capture still describes the stored chain; it is served, and a later capture that was not
    # COMPLETE is named beside it so the page can say so.
    newest, complete = latest(False), latest(True)
    captures = {}
    for underlying, item in newest.items():
        good = complete.get(underlying)
        if good is None:
            captures[underlying] = label(item)
            continue
        captures[underlying] = label(good)
        if item["observed_at"] > good["observed_at"]:
            captures[underlying].update(
                latest_capture_state=item["state"], latest_capture_at=item["observed_at"].isoformat(),
                latest_capture_reason=item["reason"],
            )
    return rows, captures
