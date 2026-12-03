#!/usr/bin/env python3
"""One-time back-fill of each company's last reported earnings date (r206 maint, row 9). Not part of any service start.

Modes (the default touches neither the provider nor the database's rows):
  (default) PLAN    read-only: the companies with no visible last reported date (earnings completeness check) and
                    the Finnhub requests a fetch would make. 0 provider requests, 0 writes.
  --fetch           also asks Finnhub for [today - lookback, today - 2] per company, one 30-day piece per request
                    (a piece the plan does not answer costs that piece only), and prints what would be written. 0 writes.
  --execute         --fetch, then writes the past events found (status COMPLETED: they lie before the observation) to
                    ref.market_event_revisions in one transaction. Never a coverage row (coverage claims the forward
                    window only), never a revision identical to a stored one valid as long.

After it, REALTIME_V2_EARNINGS_CALENDAR_V2=ON keeps the newest of them visible by carrying it every refresh.
Run by the live session with the user's yes:
    python scripts/backfill_earnings_history.py --dsn-file /run/secrets/realtime_v2_app_dsn [--fetch | --execute]
"""
from __future__ import annotations

import argparse
import json
import sys
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import psycopg2  # noqa: E402

from market_events import build_public_calendar_document  # noqa: E402
from options.calendar import OptionExchangeCalendar  # noqa: E402
from realtime.contracts import UniverseManifest  # noqa: E402
from realtime.earnings_calendar_refresh import (  # noqa: E402
    EARNINGS_CALENDAR_VALIDITY,
    EARNINGS_MAXIMUM_REQUESTS,
    EARNINGS_REQUEST_WINDOW_DAYS,
    FINNHUB_KEY_FILE,
    without_stored_duplicates_cursor,
)
from realtime.earnings_completeness import GAP_NO_LAST_REPORTED, assess_earnings_completeness_cursor  # noqa: E402
from realtime.fed_calendar_refresh import coverage_valid_until  # noqa: E402
from realtime.reference_adapters import _calendar_facts  # noqa: E402
from realtime.reference_facts import ReferenceFactRelation  # noqa: E402
from realtime.reference_repository import persist_reference_facts_cursor  # noqa: E402
from realtime.reference_seed import ReferenceKind  # noqa: E402
from realtime.reference_service import ReferenceSeedRequest  # noqa: E402

DEFAULT_LOOKBACK_DAYS = 120


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn-file", type=Path, required=True, help="app-role DSN file (never printed)")
    parser.add_argument("--key-file", type=Path, default=FINNHUB_KEY_FILE)
    parser.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    parser.add_argument("--ticker", action="append", default=[], help="limit to these tickers (repeatable)")
    parser.add_argument("--all-companies", action="store_true",
                        help="every company, not only those without a visible last reported date")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--fetch", action="store_true", help="ask Finnhub, print what would be written, write nothing")
    mode.add_argument("--execute", action="store_true", help="ask Finnhub and write the past events found")
    args = parser.parse_args(argv)
    if not 3 <= args.lookback_days <= 400:
        parser.error("--lookback-days must be within 3..400")
    return args


def pieces(today: date, lookback_days: int) -> tuple[tuple[date, date], ...]:
    """[today - lookback, today - 2] in 30-day pieces, newest first (the last report is usually in the first)."""
    end = today - timedelta(days=2)
    start = today - timedelta(days=lookback_days)
    found = []
    while end >= start:
        piece_start = max(start, end - timedelta(days=EARNINGS_REQUEST_WINDOW_DAYS - 1))
        found.append((piece_start, end))
        end = piece_start - timedelta(days=1)
    return tuple(found)


def plan_cursor(cursor, *, now: datetime, lookback_days: int, tickers: tuple[str, ...], all_companies: bool):
    report = assess_earnings_completeness_cursor(cursor, now=now)
    companies = [member for member in report.members if member.applicable]
    if not all_companies:
        companies = [member for member in companies if GAP_NO_LAST_REPORTED in member.gaps]
    if tickers:
        wanted = {ticker.strip().upper() for ticker in tickers}
        companies = [member for member in companies if member.ticker in wanted]
    chosen = tuple(member.ticker for member in companies)
    requests = len(chosen) * len(pieces(now.date(), lookback_days))
    return report, chosen, requests


def fetch_history(fetch, tickers, *, today: date, lookback_days: int):
    """Rows per ticker and the pieces that failed ({ticker: [error type ...]}); one piece never loses another."""
    rows: list[dict] = []
    failed: dict[str, list[str]] = {}
    answered: set[str] = set()
    for ticker in tickers:
        for start, end in pieces(today, lookback_days):
            try:
                rows.extend(dict(row) for row in fetch(start, end, symbol=ticker))
                answered.add(ticker)
            except Exception as error:  # noqa: BLE001 - a refused piece (plan history limit) is reported, not fatal
                failed.setdefault(ticker, []).append(f"{start.isoformat()}:{type(error).__name__}")
    return rows, answered, failed


def history_facts(rows, answered, *, now: datetime, valid_until: datetime, lookback_days: int):
    """The MARKET_EVENT facts of the past events found (COMPLETED); no coverage facts."""
    # The same fiscal period can come back from two pieces only when Finnhub moved its date across a piece edge:
    # keep the latest date (the document refuses duplicate fiscal periods).
    latest: dict[tuple[str, int, int], dict] = {}
    for row in rows:
        key = (str(row.get("symbol") or "").strip().upper(), int(row.get("year")), int(row.get("quarter")))
        if key not in latest or str(row.get("date") or "") > str(latest[key].get("date") or ""):
            latest[key] = row
    universe = UniverseManifest(version="earnings-history-backfill-v1", equity_tickers=tuple(sorted(answered)),
                                option_underlyings=())
    request = ReferenceSeedRequest(universe, now.date(), now, now, valid_until)
    document = build_public_calendar_document(
        company_tickers=tuple(sorted(answered)),
        window_start=now - timedelta(days=lookback_days),
        window_end=now - timedelta(days=1),
        observed_at=now,
        earnings_rows=tuple(latest.values()),
        fomc=None,
    )
    facts = _calendar_facts(document, request, source="finnhub", member_kind=ReferenceKind.EARNINGS_COVERAGE)
    return tuple(fact for fact in facts if fact.relation is ReferenceFactRelation.MARKET_EVENT)


def _set_role(cursor) -> None:
    cursor.execute(
        "SELECT r.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid "
        "WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = session_user) ORDER BY 1")
    granted = [row[0] for row in cursor.fetchall()]
    if len(granted) == 1:
        from psycopg2 import sql

        cursor.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(granted[0])))


def run(args, *, connect=psycopg2.connect, fetch=None, clock=lambda: datetime.now(timezone.utc)) -> dict:
    now = clock()
    dsn = args.dsn_file.read_text(encoding="utf-8").strip()
    with closing(connect(dsn, application_name="backfill_earnings_history")) as connection:
        connection.autocommit = False
        try:
            with connection.cursor() as cursor:
                _set_role(cursor)
                report, tickers, requests = plan_cursor(
                    cursor, now=now, lookback_days=args.lookback_days, tickers=tuple(args.ticker),
                    all_companies=args.all_companies)
        finally:
            connection.rollback()
        summary: dict[str, object] = {
            "mode": "EXECUTE" if args.execute else "FETCH" if args.fetch else "PLAN",
            "checked_at": now.isoformat(), "lookback_days": args.lookback_days,
            "before": report.line(0), "companies": list(tickers), "provider_requests_planned": requests,
            "pieces": [[start.isoformat(), end.isoformat()] for start, end in pieces(now.date(), args.lookback_days)],
            "provider_requests": 0, "database_writes": 0,
        }
        if requests > EARNINGS_MAXIMUM_REQUESTS:
            summary["refused"] = f"{requests} requests > cap {EARNINGS_MAXIMUM_REQUESTS}; use --ticker batches"
            return summary
        if not (args.fetch or args.execute) or not tickers:
            return summary
        if fetch is None:
            from realtime.reference_transports import (
                FinnhubReferenceTransport,
                ReferenceTransportLimits,
                RequestsReferenceHttpTransport,
            )

            key = args.key_file.read_text(encoding="utf-8").strip()
            fetch = FinnhubReferenceTransport(
                key, RequestsReferenceHttpTransport(),
                limits=ReferenceTransportLimits(maximum_requests=EARNINGS_MAXIMUM_REQUESTS),
            ).fetch
        rows, answered, failed = fetch_history(fetch, tickers, today=now.date(), lookback_days=args.lookback_days)
        valid_until = coverage_valid_until(now, OptionExchangeCalendar("XNYS"), EARNINGS_CALENDAR_VALIDITY)
        facts = history_facts(rows, answered, now=now, valid_until=valid_until, lookback_days=args.lookback_days)
        last: dict[str, str] = {}
        for fact in facts:
            values = dict(fact.values)
            last[fact.member_key] = max(last.get(fact.member_key, ""), values["event_date"].isoformat())
        summary.update({
            "provider_requests": requests, "answered": len(answered), "pieces_failed": failed,
            "events_found": len(facts), "last_reported": dict(sorted(last.items())),
            "still_without": sorted(set(tickers) - set(last)),
        })
        if not args.execute or not facts:
            return summary
        try:
            with connection.cursor() as cursor:
                _set_role(cursor)
                kept, duplicates = without_stored_duplicates_cursor(cursor, facts, now=now)
                persist_reference_facts_cursor(cursor, kept)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        summary.update({"database_writes": len(kept), "identical_skipped": duplicates})
    return summary


def main(argv=None) -> int:
    summary = run(parse_args(argv))
    print(json.dumps(summary, sort_keys=True, default=str), flush=True)
    return 1 if "refused" in summary else 0


if __name__ == "__main__":
    raise SystemExit(main())
