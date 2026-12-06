"""Keep earnings dates current when Finnhub is available, and never depend on it.

The user's decision on Nov 5: use Finnhub if it answers, and do not treat it as mandatory.
Stock alerts evaluate with the event gate NOT_APPLICABLE when no valid coverage exists, so a
missing key or a failed fetch costs a warning label and nothing else. Like the Fed calendar,
this runs once after each close in the preparation role's idle slot. Earnings dates move more
often than Fed meetings, so coverage is valid for 3 days rather than a week.

G92 (Nov 10, user: "if Finnhub returns use it, otherwise that ticker is N/A without blocking the
detectors and still part of the evaluation"):
- the universe is the current desired revision's Equity members, not a fixed list (the 16 tickers
  added Nov 6 had no calendar);
- one Finnhub request per company: the market-wide call returns at most 1,500 rows, newest first,
  so busy weeks silently lost their earliest days and read as "no earnings";
- a company Finnhub does not answer gets no coverage (N/A), never "no earnings", and the others
  still refresh;
- due per member, with a retry backoff so a symbol that keeps failing cannot flood the provider.

r206 maint (row 9, Dec 3 2026; user yes ~10:15) - `REALTIME_V2_EARNINGS_CALENDAR_V2` (OFF / unset = exactly as before):
ON looks 98 days ahead instead of 45 (100-day window, 4 x 30-day requests per company: 154 companies of the Dec 3
universe = 616 requests, 1,024 cap -> at most 256 companies; above the cap this run keeps the 45-day window and says so),
keeps each company's last reported date visible by re-asserting the newest stored past event as COMPLETED (no provider
request; only a date we saw confirmed: observed on / after the day before the event), and does not write an event
revision identical to one already stored with the same or a later validity. Daily identical revisions stay: the
revisions are immutable and readers need valid_until > now, so each refresh's row is the event's keep-alive; every
reader already takes the newest revision per event (DISTINCT ON source, event_key).
"""
from __future__ import annotations

import math
import os
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid5

from options.calendar import OptionExchangeCalendar

from .contracts import EQUITY_VALIDATION_UNIVERSE, UniverseManifest, canonical_sha256
from .database_access_v2 import APP_ROLE
from .fed_calendar_refresh import coming_session_close, coverage_valid_until, latest_completed_session_close
from .historical_reference_backfill import ETF_TICKERS
from .reference_adapters import FinnhubReferenceAdapter
from .reference_facts import ReferenceFact, ReferenceFactRelation
from .reference_repository import persist_reference_facts_cursor
from .reference_seed import ReferenceKind
from .reference_service import ReferenceSeedRequest
from .reference_transports import (
    FinnhubReferenceTransport,
    ReferenceTransportLimits,
    RequestsReferenceHttpTransport,
)

EARNINGS_CALENDAR_VALIDITY = timedelta(days=3)
EARNINGS_CALENDAR_SOURCE = "finnhub"
FINNHUB_KEY_FILE = Path("/run/secrets/realtime_v2_finnhub_key")
# A company Finnhub did not answer is retried after this long, not on every idle loop.
EARNINGS_RETRY_BACKOFF = timedelta(minutes=15)
# R60 (Nov 13): per-symbol calls over the 47-day window are two 30-day requests per company; the transport's default
# cap of 64 refused the 33rd company onward (35 companies at 07:26 and 07:44: WFC, WMT, XOM N/A). Sized for 400 names.
EARNINGS_MAXIMUM_REQUESTS = 1024
_DESIRED_STATE_SCOPE = "ADVANCED_REALTIME"  # advanced_realtime_desired_state_repository.DESIRED_STATE_SCOPE
_last_attempt: dict[str, datetime] = {}

# r206 maint (row 9): the calendar v2 switch and its sizes.
EARNINGS_CALENDAR_V2_SETTING = "REALTIME_V2_EARNINGS_CALENDAR_V2"
EARNINGS_BASE_LOOKAHEAD_DAYS = 45
EARNINGS_V2_LOOKAHEAD_DAYS = 98
EARNINGS_REQUEST_WINDOW_DAYS = 30  # FinnhubReferenceTransport.maximum_window_days
# The last reported date is carried from stored revisions of events at most this old, and only events before
# yesterday (the provider window still starts the day before, and the Stock Alerts event gate looks back one day).
EARNINGS_LAST_REPORTED_LOOKBACK_DAYS = 120
EARNINGS_CARRY_MINIMUM_AGE_DAYS = 2


def earnings_calendar_v2_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V2_EARNINGS_CALENDAR_V2`: OFF (unset, blank) or ON; anything else raises."""
    raw = (os.environ if environ is None else environ).get(EARNINGS_CALENDAR_V2_SETTING)
    value = (raw or "").strip().upper()
    if value in ("", "OFF"):
        return "OFF"
    if value == "ON":
        return "ON"
    raise ValueError(f"{EARNINGS_CALENDAR_V2_SETTING} must be OFF or ON, not {raw!r}")


def earnings_requests_per_company(lookahead_days: int) -> int:
    """Finnhub requests per company for the window [day before, day + lookahead] in 30-day pieces."""
    return math.ceil((lookahead_days + 2) / EARNINGS_REQUEST_WINDOW_DAYS)


def earnings_lookahead_for(companies: int, mode: str) -> tuple[int, str | None]:
    """The look-ahead this run uses and, when ON had to fall back, why."""
    if mode != "ON":
        return EARNINGS_BASE_LOOKAHEAD_DAYS, None
    if companies * earnings_requests_per_company(EARNINGS_V2_LOOKAHEAD_DAYS) > EARNINGS_MAXIMUM_REQUESTS:
        return EARNINGS_BASE_LOOKAHEAD_DAYS, "V2_WINDOW_OVER_REQUEST_CAP"
    return EARNINGS_V2_LOOKAHEAD_DAYS, None


_STORED_PAST_EVENTS = (
    "SELECT DISTINCT ON (event.source,event.event_key) event.revision_id,event.security_id,event.event_key,"
    "event.event_date,event.event_timezone,event.time_precision,event.status,event.observed_at "
    "FROM ref.market_event_revisions AS event WHERE event.security_id=ANY(%s::uuid[]) "
    "AND event.event_type='EARNINGS' AND event.source=%s AND event.event_date BETWEEN %s AND %s "
    "AND event.observed_at<=%s "
    "ORDER BY event.source,event.event_key,event.observed_at DESC,event.revision_id"
)
_STORED_NEWEST_PAYLOADS = (
    "SELECT DISTINCT ON (source,event_key) event_key,payload_sha256,valid_until FROM ref.market_event_revisions "
    "WHERE source=%s AND event_key=ANY(%s) AND observed_at<=%s ORDER BY source,event_key,observed_at DESC,revision_id"
)


def _fact_value(fact: ReferenceFact, name: str):
    return dict(fact.values)[name]


def _row(row, index: int, name: str):
    return row[name] if isinstance(row, Mapping) else row[index]


def carried_last_reported_facts_cursor(
    cursor,
    *,
    tickers: Mapping[str, UUID],
    generated: Sequence[ReferenceFact],
    now: datetime,
    valid_until: datetime,
) -> tuple[ReferenceFact, ...]:
    """ON: per company with no past event in this generation, the newest stored past event (within
    EARNINGS_LAST_REPORTED_LOOKBACK_DAYS, before yesterday) re-asserted as COMPLETED with this refresh's validity.
    Only a date seen confirmed is carried: the stored observation is COMPLETED or was made on / after the day before
    the event; an older estimate is left to the one-time back-fill (scripts/backfill_earnings_history.py)."""
    today = now.date()
    with_past = {
        str(_fact_value(fact, "security_id"))
        for fact in generated
        if fact.relation is ReferenceFactRelation.MARKET_EVENT and _fact_value(fact, "event_date") < today
    }
    # An event key this generation already carries (re-dated into the window) is never carried a second time.
    generated_keys = {str(_fact_value(fact, "event_key")) for fact in generated
                      if fact.relation is ReferenceFactRelation.MARKET_EVENT}
    wanted = {str(security): ticker for ticker, security in tickers.items() if str(security) not in with_past}
    if not wanted:
        return ()
    cursor.execute(_STORED_PAST_EVENTS, (
        sorted(wanted), EARNINGS_CALENDAR_SOURCE,
        today - timedelta(days=EARNINGS_LAST_REPORTED_LOOKBACK_DAYS),
        today - timedelta(days=EARNINGS_CARRY_MINIMUM_AGE_DAYS), now,
    ))
    newest: dict[str, tuple] = {}
    for row in cursor.fetchall():
        security = str(_row(row, 1, "security_id"))
        event_date = _row(row, 3, "event_date")
        status = str(_row(row, 6, "status"))
        observed_at = _row(row, 7, "observed_at")
        if status == "CANCELED" or str(_row(row, 2, "event_key")) in generated_keys:
            continue
        if status != "COMPLETED" and observed_at.date() < event_date - timedelta(days=1):
            continue  # an estimate made well before the day: not a confirmed date
        current = newest.get(security)
        if current is None or (event_date, observed_at) > (current[3], current[7]):
            newest[security] = tuple(_row(row, index, name) for index, name in enumerate(
                ("revision_id", "security_id", "event_key", "event_date", "event_timezone", "time_precision",
                 "status", "observed_at")))
    facts = []
    for security, stored in sorted(newest.items()):
        ticker = wanted[security]
        payload = {
            "source_key": str(stored[2]), "event_type": "EARNINGS", "affected_underlying": ticker,
            "event_date": stored[3].isoformat(), "status": "COMPLETED", "upstream_source": "finnhub",
            "carried_from_revision_id": str(stored[0]),
        }
        digest = canonical_sha256(payload)
        facts.append(ReferenceFact.build(
            ReferenceFactRelation.MARKET_EVENT,
            ReferenceKind.EARNINGS_COVERAGE.value,
            ticker,
            revision_id=uuid5(NAMESPACE_URL, f"realtime-market-event:{EARNINGS_CALENDAR_SOURCE}:{stored[2]}:"
                                             f"{now.isoformat()}:{digest}"),
            security_id=UUID(security),
            event_key=str(stored[2]),
            event_type="EARNINGS",
            event_date=stored[3],
            announced_at=None,
            event_timezone=str(stored[4]),
            time_precision=str(stored[5]),
            status="COMPLETED",
            source=EARNINGS_CALENDAR_SOURCE,
            observed_at=now,
            received_at=now,
            valid_until=valid_until,
            payload_sha256=digest,
            supersedes_revision_id=UUID(str(stored[0])),
        ))
    return tuple(facts)


def without_stored_duplicates_cursor(cursor, facts: Sequence[ReferenceFact], *, now: datetime) -> tuple[
        tuple[ReferenceFact, ...], int]:
    """ON: drop an event revision identical (payload hash) to the newest stored one of its event when that one is
    valid at least as long; returns (facts to write, dropped)."""
    events = [fact for fact in facts if fact.relation is ReferenceFactRelation.MARKET_EVENT]
    if not events:
        return tuple(facts), 0
    cursor.execute(_STORED_NEWEST_PAYLOADS, (
        EARNINGS_CALENDAR_SOURCE, sorted({str(_fact_value(fact, "event_key")) for fact in events}), now))
    stored = {str(_row(row, 0, "event_key")): (str(_row(row, 1, "payload_sha256")), _row(row, 2, "valid_until"))
              for row in cursor.fetchall()}
    kept = []
    dropped = 0
    for fact in facts:
        if fact.relation is ReferenceFactRelation.MARKET_EVENT:
            previous = stored.get(str(_fact_value(fact, "event_key")))
            if (previous is not None and previous[0] == _fact_value(fact, "payload_sha256")
                    and previous[1] >= _fact_value(fact, "valid_until")):
                dropped += 1
                continue
        kept.append(fact)
    return tuple(kept), dropped


def desired_equity_members_cursor(cursor) -> tuple[tuple[str, str], ...]:
    """(ticker, member kind) of the current desired revision's enabled Equity and sector ETF members."""
    cursor.execute(
        "SELECT intent.ticker,intent.member_kind FROM rt.realtime_desired_current AS current "
        "JOIN rt.realtime_desired_member_intents AS intent USING(revision_id) "
        "WHERE current.scope_key=%s AND intent.enabled "
        "AND intent.member_kind IN ('EQUITY','SECTOR_ETF') ORDER BY intent.ticker",
        (_DESIRED_STATE_SCOPE,),
    )
    return tuple(
        (str(row[0] if not isinstance(row, Mapping) else row["ticker"]).strip().upper(),
         str(row[1] if not isinstance(row, Mapping) else row["member_kind"]))
        for row in cursor.fetchall()
    )


def _universe(members: Sequence[tuple[str, str]]) -> tuple[UniverseManifest, frozenset[str]]:
    if not members:
        return EQUITY_VALIDATION_UNIVERSE, ETF_TICKERS
    tickers = tuple(sorted({ticker for ticker, _kind in members}))
    etfs = frozenset(ETF_TICKERS | {ticker for ticker, kind in members if kind == "SECTOR_ETF"})
    return UniverseManifest(
        version="advanced-equity-earnings-calendar-v2",
        equity_tickers=tickers,
        option_underlyings=(),
    ), etfs


def earnings_calendar_refresh_due_cursor(
    cursor,
    *,
    now: datetime,
    calendar: OptionExchangeCalendar,
    companies: Sequence[str] | None = None,
    coverage_only: bool = False,
) -> bool:
    """Due when nothing was fetched since the last close (not with `coverage_only`, r209 pre-open check), or when the
    coverage, or (`companies` given) one company's, ends before the coming close. The caller applies the retry backoff."""
    cursor.execute(
        "SELECT MAX(checked_at),MAX(valid_until) "
        "FROM ref.market_event_coverage "
        "WHERE event_type='EARNINGS' AND source=%s "
        "AND verdict IN ('COVERED','KNOWN_NO_EVENT') AND checked_at<=%s",
        (EARNINGS_CALENDAR_SOURCE, now),
    )
    row = cursor.fetchone()
    checked_at, valid_until = (row[0], row[1]) if row is not None else (None, None)
    # Nov 30: due also when the coverage ends before the coming close (see fed_calendar_refresh.COVERAGE_CLOSE_MARGIN).
    coming_close = coming_session_close(now, calendar)
    if checked_at is None or valid_until is None or valid_until <= coming_close:
        return True
    if not coverage_only and checked_at < latest_completed_session_close(now, calendar):
        return True
    if not companies:
        return False
    cursor.execute(
        "SELECT revision.ticker FROM ref.security_revisions AS revision "
        "WHERE revision.active AND revision.ticker=ANY(%s) AND NOT EXISTS ("
        "SELECT 1 FROM ref.market_event_coverage AS coverage "
        "WHERE coverage.security_id=revision.security_id AND coverage.event_type='EARNINGS' "
        "AND coverage.source=%s AND coverage.verdict IN ('COVERED','KNOWN_NO_EVENT') "
        "AND coverage.checked_at<=%s AND coverage.valid_until>%s)",
        (list(companies), EARNINGS_CALENDAR_SOURCE, now, coming_close),
    )
    return bool(cursor.fetchall())


def refresh_earnings_calendar(
    provider,
    *,
    clock: Callable[[], datetime],
    fetch: Callable[..., Sequence[Mapping[str, object]]],
    calendar: OptionExchangeCalendar | None = None,
    per_symbol: bool = True,
    v2_mode: str | None = None,
    coverage_only: bool = False,
) -> dict[str, object]:
    exchange = calendar or OptionExchangeCalendar("XNYS")
    mode = earnings_calendar_v2_mode() if v2_mode is None else earnings_calendar_v2_mode({
        EARNINGS_CALENDAR_V2_SETTING: v2_mode})
    now = clock()
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        universe, etfs = _universe(desired_equity_members_cursor(unit.cursor))
        companies = tuple(ticker for ticker in universe.equity_tickers if ticker not in etfs)
        due = earnings_calendar_refresh_due_cursor(
            unit.cursor,
            now=now,
            calendar=exchange,
            companies=companies,
            coverage_only=coverage_only,
        )
    if not due:
        return {"earnings_calendar": "CURRENT"}
    previous = _last_attempt.get("finnhub")
    if previous is not None and now - previous < EARNINGS_RETRY_BACKOFF:
        return {"earnings_calendar": "BACKOFF", "retry_after": (previous + EARNINGS_RETRY_BACKOFF).isoformat()}
    _last_attempt["finnhub"] = now
    valid_until = coverage_valid_until(now, exchange, EARNINGS_CALENDAR_VALIDITY)
    lookahead, fallback = earnings_lookahead_for(len(companies), mode)
    adapter = (
        FinnhubReferenceAdapter(fetch, etf_tickers=etfs, per_symbol=per_symbol)
        if mode == "OFF"
        else FinnhubReferenceAdapter(fetch, etf_tickers=etfs, per_symbol=per_symbol, lookahead_days=lookahead)
    )
    generation = adapter.collect(
        ReferenceSeedRequest(
            universe,
            now.date(),
            now,
            now,
            valid_until,
        )
    )
    unanswered = sorted(
        member.key for member in generation.members
        if any(str(reason).startswith("FINNHUB_SYMBOL_UNAVAILABLE") for reason in member.reason_codes)
    )
    if not generation.facts or (companies and len(unanswered) == len(companies)):
        raise ValueError("Finnhub earnings calendar produced no coverage")
    if mode == "OFF":
        with provider.transaction(APP_ROLE) as unit:
            persist_reference_facts_cursor(unit.cursor, generation.facts)
        return {
            "earnings_calendar": "REFRESHED" if not unanswered else "PARTIAL",
            "members": len(universe.equity_tickers),
            "companies": len(companies),
            "not_answered": unanswered,
            "facts": len(generation.facts),
            "valid_until": valid_until.isoformat(),
        }
    answered = {ticker: _security_uuid(ticker) for ticker in companies if ticker not in unanswered}
    with provider.transaction(APP_ROLE) as unit:
        carried = carried_last_reported_facts_cursor(
            unit.cursor, tickers=answered, generated=generation.facts, now=now, valid_until=valid_until)
        facts, duplicates = without_stored_duplicates_cursor(unit.cursor, (*generation.facts, *carried), now=now)
        persist_reference_facts_cursor(unit.cursor, facts)
    return {
        "earnings_calendar": "REFRESHED" if not unanswered else "PARTIAL",
        "members": len(universe.equity_tickers),
        "companies": len(companies),
        "not_answered": unanswered,
        "facts": len(facts),
        "valid_until": valid_until.isoformat(),
        "calendar_v2": {
            "lookahead_days": lookahead,
            "window_end": (now + timedelta(days=lookahead)).date().isoformat(),
            "requests": len(companies) * earnings_requests_per_company(lookahead),
            "fallback": fallback,
            "last_reported_carried": len(carried),
            "identical_revisions_skipped": duplicates,
        },
    }


def _security_uuid(ticker: str) -> UUID:
    """The adapter's security id for a ticker (reference_adapters._security_id)."""
    return uuid5(NAMESPACE_URL, f"realtime-security:{ticker.upper()}")


def run_earnings_calendar_refresh(
    provider,
    *,
    clock: Callable[[], datetime],
    key_file: Path = FINNHUB_KEY_FILE,
    fetch: Callable[..., Sequence[Mapping[str, object]]] | None = None,
    v2_mode: str | None = None,
    coverage_only: bool = False,
) -> dict[str, object]:
    """The maintenance slot's entry. Nothing here can stop the role, and only an error's
    type is reported, so the key cannot reach a log."""
    try:
        if fetch is None:
            if not key_file.is_file():
                return {"earnings_calendar": "NOT_CONFIGURED"}
            key = key_file.read_text(encoding="utf-8").strip()
            if not key:
                return {"earnings_calendar": "NOT_CONFIGURED"}
            fetch = FinnhubReferenceTransport(
                key,
                RequestsReferenceHttpTransport(),
                limits=ReferenceTransportLimits(maximum_requests=EARNINGS_MAXIMUM_REQUESTS),
            ).fetch
        extra = {"coverage_only": True} if coverage_only else {}
        if v2_mode is None:
            return refresh_earnings_calendar(provider, clock=clock, fetch=fetch, **extra)
        return refresh_earnings_calendar(provider, clock=clock, fetch=fetch, v2_mode=v2_mode, **extra)
    except Exception as error:  # noqa: BLE001 - see above
        return {
            "earnings_calendar": "FAILED",
            "error_type": type(error).__name__,
        }
