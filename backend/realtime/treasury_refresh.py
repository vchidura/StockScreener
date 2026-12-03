"""Exact-session Treasury refresh and bounded ownership in the resident lifecycle."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
import logging
import math
import time
from uuid import NAMESPACE_URL, UUID, uuid5
from xml.etree import ElementTree

import requests

from options.calendar import OptionExchangeCalendar
from options.model_inputs import (
    TREASURY_CURVE_SOURCE,
    TREASURY_TENORS,
    parse_treasury_curve,
    parse_treasury_yield_xml,
    treasury_rate_date_for_session,
)

from .acquisition_ledger import (
    ProviderRequestCompletion,
    ProviderRequestLane,
    ProviderRequestOutcome,
    ProviderRequestReservation,
    ProviderRequestState,
    RequestCompleteness,
    finish_provider_request_cursor,
    reserve_provider_request_cursor,
)
from .advanced_equity_lifecycle import (
    claim_lifecycle_lease_cursor,
    release_lifecycle_lease_cursor,
)
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE, WriteFenceRejected
from .reference_facts import ReferenceFact, ReferenceFactRelation
from .reference_repository import persist_reference_facts_cursor
from .reference_transports import (
    TREASURY_FEED_ATOM,
    TREASURY_FEED_LABELS,
    TREASURY_FEED_YIELD_XML,
    ReferenceHttpResponse,
    ReferenceTransportLimits,
    TreasuryFeedError,
    TreasuryReferenceTransport,
)


UTC = timezone.utc
TREASURY_RESPONSE_BYTE_LIMIT = 2_000_000
TREASURY_MAXIMUM_ATTEMPTS = 6
TREASURY_ACCOUNT = "treasury_public_v1"
TREASURY_ENDPOINT = "treasury_par_yield"
# r206 (Dec 3 2026): the documented Atom feed first, then the weekly yield.xml on the same host when the Atom feed's
# answer is not the required curve (it answers HTTP 404 + HTML since about Dec 1). One attempt = at most these two
# requests, still at most TREASURY_RESPONSE_BYTE_LIMIT decoded bytes in total. The attempt ledger scope carries the
# feed order: r205's Atom-only attempts for a rate date (six failures overnight) do not exhaust r206's budget.
TREASURY_FEEDS = (TREASURY_FEED_ATOM, TREASURY_FEED_YIELD_XML)
TREASURY_MAXIMUM_REQUESTS_PER_ATTEMPT = len(TREASURY_FEEDS)
TREASURY_REQUEST_SCOPE = "atom-then-yield-xml-v1"
_LOGGER = logging.getLogger(__name__)
_COLUMNS = (
    "observation_id", "rate_date", "tenor_days", "annual_rate", "source",
    "source_key", "source_observed_at", "received_at", "payload_sha256",
)


def _utc(value):
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Treasury evidence clock must be timezone-aware")
    return value.astimezone(UTC)


def required_treasury_rate_date(session_date, *, calendar=None):
    # Nov 12: the previous session, stepping back over Treasury market holidays (Columbus Day, Veterans Day).
    return treasury_rate_date_for_session(session_date, calendar or OptionExchangeCalendar())


def validate_treasury_rows(rows, *, required_rate_date, checked_at):
    checked = _utc(checked_at)
    if len(rows) != len(TREASURY_TENORS) or {
        row["tenor_days"] for row in rows
    } != set(TREASURY_TENORS.values()):
        raise ValueError("Treasury curve tenor coverage is incomplete or ambiguous")
    receipts = set()
    observations = set()
    for row in rows:
        received = _utc(row["received_at"])
        observed = _utc(row["source_observed_at"])
        digest = str(row["payload_sha256"])
        key = f"{required_rate_date.isoformat()}:{row['tenor_days']}d"
        identity = uuid5(
            NAMESPACE_URL,
            f"option-rate:{TREASURY_CURVE_SOURCE}:{key}:{received.isoformat()}:{digest}",
        )
        if (
            row["source"] != TREASURY_CURVE_SOURCE
            or row["rate_date"] != required_rate_date
            or row["source_key"] != key
            or not math.isfinite(float(row["annual_rate"]))
            or not required_rate_date <= observed.date()
            or not observed <= received <= checked
            or len(digest) != 64
            or any(character not in "0123456789abcdef" for character in digest)
            or UUID(str(row["observation_id"])) != identity
        ):
            raise ValueError("Treasury curve source, hash identity, or clocks are invalid")
        receipts.add(received)
        observations.add(observed)
    if len(receipts) != 1 or len(observations) != 1:
        raise ValueError("Treasury curve combines different response generations")


def _stored_curve_rows(cursor, rate_date):
    cursor.execute(
        "SELECT DISTINCT ON (tenor_days) " + ",".join(_COLUMNS)
        + " FROM ref.risk_free_rate_observations "
        "WHERE source=%s AND rate_date=%s "
        "ORDER BY tenor_days,received_at DESC,observation_id LIMIT 65",
        (TREASURY_CURVE_SOURCE, rate_date),
    )
    return tuple(
        dict(row) if isinstance(row, Mapping) else dict(zip(_COLUMNS, row))
        for row in cursor.fetchall()
    )


def verify_treasury_curve_cursor(cursor, *, session_date, checked_at, calendar=None):
    required = required_treasury_rate_date(session_date, calendar=calendar)
    rows = _stored_curve_rows(cursor, required)
    reason = None
    try:
        validate_treasury_rows(rows, required_rate_date=required, checked_at=checked_at)
    except (ValueError, TypeError, AttributeError) as error:
        reason = str(error)
    return {
        "status": "VERIFIED" if reason is None else "MISSING_OR_INVALID",
        "session_date": session_date.isoformat(),
        "required_rate_date": required.isoformat(),
        "checked_at": _utc(checked_at).isoformat(),
        "source": TREASURY_CURVE_SOURCE,
        "reason": reason,
        "tenor_count": len(rows),
        "required_tenors": sorted(TREASURY_TENORS.values()),
        "curve_sha256": canonical_sha256(rows),
        # Original XML is not retained in this relation: verify digest format and
        # its observation-ID binding, not a reconstruction of the raw payload.
        "payload_hash_verification": "FORMAT_AND_OBSERVATION_ID_BINDING",
        "observations": [
            {
                key: value.isoformat() if isinstance(value, (date, datetime))
                else str(value) if isinstance(value, (UUID, Decimal)) else value
                for key, value in row.items()
            }
            for row in rows
        ],
    }


class BoundedTreasuryHttp:
    """`maximum_requests` HTTP attempts (default one; the refresh owner allows its two feeds), no adapter
    retries/redirects, bounded decoded body over all requests together."""

    def __init__(self, *, authorized_until, clock=None, session_factory=None, maximum_requests=1):
        if (type(maximum_requests) is not int
                or not 1 <= maximum_requests <= TREASURY_MAXIMUM_REQUESTS_PER_ATTEMPT):
            raise ValueError("Treasury request budget is invalid")
        self.deadline = _utc(authorized_until)
        self.clock = clock or (lambda: datetime.now(UTC))
        self.session_factory = session_factory or requests.Session
        self.maximum_requests = maximum_requests
        self.requests = 0
        self.response_bytes = 0
        self.http_status = None
        self.received_at = None

    def get(self, url, params, headers):
        if self.requests >= self.maximum_requests or _utc(self.clock()) > self.deadline:
            raise RuntimeError("Treasury request budget or authorization expired")
        self.requests += 1
        started = time.monotonic()
        with self.session_factory() as session:
            with session.get(
                url, params=dict(params), headers=dict(headers),
                timeout=(5, 30), allow_redirects=False, stream=True,
            ) as response:
                self.http_status = response.status_code
                body = bytearray()
                for chunk in response.iter_content(chunk_size=65_536):
                    self.response_bytes += len(chunk)
                    if (
                        self.response_bytes > TREASURY_RESPONSE_BYTE_LIMIT
                        or time.monotonic() - started > 45
                        or _utc(self.clock()) > self.deadline
                    ):
                        raise ValueError("Treasury response exceeded its byte/time budget")
                    body.extend(chunk)
                self.received_at = _utc(self.clock())
                if self.received_at > self.deadline:
                    raise ValueError("Treasury response arrived after authorization expired")
                # r206: Content-Type names an HTML error page in the cause; Last-Modified dates yield.xml.
                response_headers = getattr(response, "headers", None) or {}
                return ReferenceHttpResponse(
                    response.status_code,
                    bytes(body),
                    tuple(
                        (str(key), str(value))
                        for key, value in response_headers.items()
                        if str(key).lower() in {"content-type", "last-modified"}
                    ),
                )


class TreasuryCurveUnavailable(ValueError):
    """No feed answered with the required curve; the message names each feed's cause in order."""

    def __init__(self, causes):
        self.causes = tuple(causes)
        super().__init__(
            "Treasury curve unavailable from every feed: " + "; ".join(self.causes)
        )


def _fact_row(row):
    return {
        "observation_id": row.rate_observation_id,
        "rate_date": row.rate_date,
        "tenor_days": row.tenor_days,
        "annual_rate": row.annual_rate,
        "source": row.source,
        "source_key": row.source_key,
        "source_observed_at": row.source_observed_at,
        "received_at": row.first_observed_at,
        "payload_sha256": row.payload_sha256,
    }


def _yield_xml_observed_at(last_modified, *, received, newest_rate_date):
    """The file's HTTP Last-Modified as its publication time, when it is a valid timezone-aware time on or after the
    newest curve date in the file and not after our receipt; otherwise None (the receipt is used)."""
    if not last_modified:
        return None
    try:
        value = parsedate_to_datetime(last_modified)
    except (TypeError, ValueError, IndexError):
        return None
    if value is None or value.tzinfo is None or value.utcoffset() is None:
        return None
    value = value.astimezone(UTC)
    if value > received or value.date() < newest_rate_date:
        return None
    return value


def _feed_rows_by_date(document, received):
    if document.feed == TREASURY_FEED_ATOM:
        observations = parse_treasury_curve(document.text, received_at=received)
        basis = "atom_updated"
    else:
        observations = parse_treasury_yield_xml(document.text, received_at=received)
        observed = _yield_xml_observed_at(
            document.last_modified, received=received,
            newest_rate_date=max(row.rate_date for row in observations),
        )
        basis = "receipt"
        if observed is not None:
            observations = parse_treasury_yield_xml(
                document.text, received_at=received, source_observed_at=observed,
            )
            basis = "http_last_modified"
    by_date = {}
    for row in observations:
        by_date.setdefault(row.rate_date, []).append(_fact_row(row))
    return {day: tuple(rows) for day, rows in by_date.items()}, basis


def _cause_text(error):
    return " ".join(str(error).split())[:200] or type(error).__name__


def collect_treasury_facts(*, required_rate_date, http, checked_at, feeds=TREASURY_FEEDS, report=None):
    """The required date's validated curve from the first feed that has it (Atom feed, then yield.xml). A feed whose
    answer is unusable (non-200, HTML, not the feed's XML, no rates, no valid required curve) is recorded and the
    next one tried; request errors (network, byte / time budget, authorization) propagate as before. From yield.xml
    (the current week) every other complete, valid date BEFORE the required one is returned too, so the first good
    run back-fills the week; a date after the required one is never stored (the session's reference state would
    refuse a curve newer than expected). The Atom path returns the required date only, exactly as before."""
    feeds = tuple(feeds)
    if not feeds or len(set(feeds)) != len(feeds) or not set(feeds) <= set(TREASURY_FEEDS):
        raise ValueError("Treasury feed order is invalid")
    transport = TreasuryReferenceTransport(
        http,
        limits=ReferenceTransportLimits(
            maximum_requests=len(feeds),
            maximum_response_bytes=TREASURY_RESPONSE_BYTE_LIMIT,
            maximum_total_bytes=TREASURY_RESPONSE_BYTE_LIMIT,
            maximum_rows=1_000,
            maximum_pages=1,
        ),
    )
    causes = []
    for feed in feeds:
        label = TREASURY_FEED_LABELS[feed]
        try:
            document = transport.fetch_feed(feed, required_rate_date.year)
        except TreasuryFeedError as error:
            causes.append(_cause_text(error))
            continue
        received = _utc(http.received_at)
        try:
            by_date, basis = _feed_rows_by_date(document, received)
            rows = by_date.get(required_rate_date, ())
            if not rows:
                raise ValueError(
                    f"no curve for {required_rate_date.isoformat()} "
                    f"(dates {min(by_date).isoformat()}..{max(by_date).isoformat()})"
                )
            validate_treasury_rows(
                rows, required_rate_date=required_rate_date, checked_at=checked_at(),
            )
        except (ValueError, TypeError, AttributeError, ElementTree.ParseError) as error:
            causes.append(f"Treasury {label}: {_cause_text(error)}")
            continue
        rate_dates = [required_rate_date]
        skipped = {}
        if feed == TREASURY_FEED_YIELD_XML:
            for day in sorted(by_date):
                if day == required_rate_date:
                    continue
                if day > required_rate_date:
                    skipped[day.isoformat()] = "after the required rate date"
                    continue
                try:
                    validate_treasury_rows(
                        by_date[day], required_rate_date=day, checked_at=checked_at(),
                    )
                except (ValueError, TypeError, AttributeError) as error:
                    skipped[day.isoformat()] = _cause_text(error)
                    continue
                rows = rows + by_date[day]
                rate_dates.append(day)
        if report is not None:
            report.update({
                "feed": feed,
                "feed_failures": list(causes),
                "rate_dates": sorted(day.isoformat() for day in rate_dates),
                "skipped_rate_dates": skipped,
                "source_observed_at_basis": basis,
            })
        if causes:
            _LOGGER.warning(
                "treasury_curve_feed_fallback feed=%s rate_dates=%s failures=%s",
                feed, ",".join(sorted(day.isoformat() for day in rate_dates)), " | ".join(causes),
            )
        return tuple(
            ReferenceFact.build(
                ReferenceFactRelation.RATE_OBSERVATION, "RATE_CURVE", "USD", **row,
            )
            for row in rows
        )
    raise TreasuryCurveUnavailable(causes)


def drop_stored_backfill_facts(cursor, facts, *, required_rate_date, checked_at):
    """Leave out back-fill dates (any date but the required one) whose stored curve already verifies, so a re-read of
    the weekly file adds no second generation for them. The required date is always kept: it is only fetched when its
    stored curve does not verify. Returns (facts to persist, sorted ISO dates left out)."""
    dates = sorted({dict(fact.values)["rate_date"] for fact in facts} - {required_rate_date})
    stored = set()
    for day in dates:
        try:
            validate_treasury_rows(
                _stored_curve_rows(cursor, day), required_rate_date=day, checked_at=checked_at,
            )
        except (ValueError, TypeError, AttributeError):
            continue
        stored.add(day)
    return (
        tuple(fact for fact in facts if dict(fact.values)["rate_date"] not in stored),
        sorted(day.isoformat() for day in stored),
    )


@dataclass(frozen=True)
class TreasuryAuthorizationFence:
    authorized_until: datetime

    def verify(self, cursor):
        cursor.execute("SELECT clock_timestamp()<=%s", (self.authorized_until,))
        if not cursor.fetchone()[0]:
            raise WriteFenceRejected("Treasury refresh authorization expired")


@dataclass(frozen=True)
class TreasuryRefreshFence:
    lease: object
    authorized_until: datetime

    def verify(self, cursor):
        cursor.execute(
            "SELECT owner_epoch FROM rt.worker_leases "
            "WHERE resource_key=%s AND owner_id=%s AND owner_epoch=%s "
            "AND lease_until>clock_timestamp() AND clock_timestamp()<=%s FOR UPDATE",
            (
                self.lease.resource_key, str(self.lease.owner_id),
                self.lease.owner_epoch, self.authorized_until,
            ),
        )
        if cursor.fetchone() is None:
            raise WriteFenceRejected("Treasury refresh lease or authorization expired")


def treasury_retry_at(reserved_at, attempt):
    return reserved_at + timedelta(minutes=min(240, 15 * 2 ** (attempt - 1)))


class TreasuryRefreshOwner:
    """Durable six-attempt budget per rate date, shared across restarts/replicas."""

    def __init__(self, provider, *, owner_id, clock=None, calendar=None, http_factory=None):
        self.provider = provider
        self.owner_id = owner_id
        self.clock = clock or (lambda: datetime.now(UTC))
        self.calendar = calendar or OptionExchangeCalendar()
        self.http_factory = http_factory or BoundedTreasuryHttp
        self._required = None
        self._next_check = None
        self._last = None
        self._cycle_http = None

    def tick(self, session_date):
        now = _utc(self.clock())
        required = required_treasury_rate_date(session_date, calendar=self.calendar)
        if self._required == required and self._next_check is not None and now < self._next_check:
            return {
                **self._last, "provider_requests_this_cycle": 0,
                "provider_response_bytes": 0, "database_writes": 0, "cached": True,
            }
        self._required = required
        self._next_check = now + timedelta(minutes=1)
        self._cycle_http = None
        try:
            result = self._refresh(session_date, required, now)
        except Exception as error:
            # Do not print provider/connection exception strings, which may contain secrets.
            result = {
                "status": "ERROR", "error_type": type(error).__name__,
                "provider_requests_this_cycle": (
                    0 if self._cycle_http is None else self._cycle_http.requests
                ),
            }
        result.setdefault("provider_requests_this_cycle", 0)
        result["required_rate_date"] = required.isoformat()
        self._last = result
        return result

    def _refresh(self, session_date, required, now):
        if now < self.calendar.session_close(required):
            return {"status": "WAITING_FOR_SESSION_CLOSE"}
        request_hash = canonical_sha256({
            "source": TREASURY_CURVE_SOURCE, "required_rate_date": required,
            "feeds": TREASURY_REQUEST_SCOPE,
        })
        resource = f"treasury-curve:{required.isoformat()}"
        with self.provider.transaction(APP_ROLE) as unit:
            unit.cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (resource,),
            )
            verification = verify_treasury_curve_cursor(
                unit.cursor, session_date=session_date, checked_at=now, calendar=self.calendar,
            )
            if verification["status"] == "VERIFIED":
                return {"status": "VERIFIED", "curve_sha256": verification["curve_sha256"]}
            unit.cursor.execute(
                "SELECT attempt,reserved_at,state FROM rt.provider_request_ledger "
                "WHERE account_alias=%s AND endpoint_class=%s AND request_sha256=%s "
                "ORDER BY attempt DESC LIMIT 7",
                (TREASURY_ACCOUNT, TREASURY_ENDPOINT, request_hash),
            )
            attempts = tuple(unit.cursor.fetchall())
            attempt = max((row[0] for row in attempts), default=0) + 1
            if len(attempts) >= TREASURY_MAXIMUM_ATTEMPTS or attempt > TREASURY_MAXIMUM_ATTEMPTS:
                return {"status": "BUDGET_EXHAUSTED", "attempts": attempt - 1}
            if attempts:
                retry_at = treasury_retry_at(attempts[0][1], attempts[0][0])
                if now < retry_at:
                    return {"status": "RETRY_WAIT", "attempts": attempt - 1,
                            "next_retry_at": retry_at.isoformat()}
            lease = claim_lifecycle_lease_cursor(
                unit.cursor, owner_id=self.owner_id, checked_at=now,
                lease_seconds=120, resource_key=resource,
            )
            if lease is None:
                return {"status": "OTHER_OWNER"}
            reservation = ProviderRequestReservation(
                request_id=uuid5(NAMESPACE_URL, f"{resource}:{TREASURY_REQUEST_SCOPE}:{attempt}"),
                account_alias=TREASURY_ACCOUNT, lane=ProviderRequestLane.REFERENCE,
                endpoint_class=TREASURY_ENDPOINT, request_sha256=request_hash,
                reserved_at=now, attempt=attempt,
                budget_scope_sha256=request_hash, budget_session_date=required,
                authorization_reference=f"continuous-options-lifecycle:{required}",
                reserved_response_bytes=TREASURY_RESPONSE_BYTE_LIMIT,
                account_request_ceiling=TREASURY_MAXIMUM_ATTEMPTS,
                account_decoded_byte_ceiling=(
                    TREASURY_MAXIMUM_ATTEMPTS * TREASURY_RESPONSE_BYTE_LIMIT
                ),
            )
            reserve_provider_request_cursor(unit.cursor, reservation)
        deadline = now + timedelta(seconds=60)
        http = self.http_factory(
            authorized_until=deadline, clock=self.clock,
            maximum_requests=TREASURY_MAXIMUM_REQUESTS_PER_ATTEMPT,
        )
        self._cycle_http = http
        feed_report = {}
        try:
            facts = collect_treasury_facts(
                required_rate_date=required, http=http, checked_at=self.clock,
                report=feed_report,
            )
            with self.provider.transaction(
                APP_ROLE, fence=TreasuryRefreshFence(lease, deadline),
            ) as unit:
                facts, already_stored = drop_stored_backfill_facts(
                    unit.cursor, facts, required_rate_date=required,
                    checked_at=_utc(self.clock()),
                )
                persist_reference_facts_cursor(unit.cursor, facts)
                finish_provider_request_cursor(
                    unit.cursor, reservation.request_id,
                    ProviderRequestCompletion(
                        state=ProviderRequestState.COMPLETE, started_at=now,
                        completed_at=_utc(self.clock()), outcome=ProviderRequestOutcome.OK,
                        http_status=http.http_status, response_bytes=http.response_bytes,
                        row_count=len(facts), pages_fetched=1,
                        completeness=RequestCompleteness.COMPLETE,
                    ),
                )
            result = {
                "status": "REFRESHED", "attempts": attempt, "database_writes": len(facts),
                "feed": feed_report.get("feed"),
                "rate_dates": sorted({dict(fact.values)["rate_date"].isoformat() for fact in facts}),
                "already_stored_rate_dates": already_stored,
                "feed_failures": feed_report.get("feed_failures", []),
                "skipped_rate_dates": feed_report.get("skipped_rate_dates", {}),
                "source_observed_at_basis": feed_report.get("source_observed_at_basis"),
            }
        except Exception as error:
            with self.provider.transaction(APP_ROLE) as unit:
                finish_provider_request_cursor(
                    unit.cursor, reservation.request_id,
                    ProviderRequestCompletion(
                        state=ProviderRequestState.FAILED, started_at=now,
                        completed_at=_utc(self.clock()), outcome=ProviderRequestOutcome.INVALID,
                        http_status=http.http_status, response_bytes=http.response_bytes,
                        failure_code=f"TREASURY_{type(error).__name__.upper()}"[:64],
                    ),
                )
            result = {"status": "FAILED", "attempts": attempt,
                      "error_type": type(error).__name__,
                      "next_retry_at": treasury_retry_at(now, attempt).isoformat()}
            if isinstance(error, TreasuryCurveUnavailable):
                # Only our own cause strings (HTTP status, media type, sizes, parse/check messages): never a
                # provider/connection exception text.
                result["cause"] = str(error)
        finally:
            with self.provider.transaction(APP_ROLE) as unit:
                release_lifecycle_lease_cursor(unit.cursor, lease)
        return {**result, "provider_requests_this_cycle": http.requests,
                "provider_response_bytes": http.response_bytes}
