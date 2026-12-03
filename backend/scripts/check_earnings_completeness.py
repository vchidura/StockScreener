#!/usr/bin/env python3
"""Earnings completeness line for the pre-open audit / boot check (r206 maint, row 9). Read-only.

    python scripts/check_earnings_completeness.py --dsn-file /run/secrets/realtime_v2_app_dsn [--at ISO] [--json]

Prints one line (`earnings_completeness COMPLETE|GAPS ...`, counts and the first flagged names); `--json` adds the
per-member detail. The connection is read-only (default_transaction_read_only); no provider request. Exit 0 COMPLETE,
1 GAPS (a report, not a gate: nothing blocks on it), 2 when it could not run.
"""
from __future__ import annotations

import argparse
import json
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import psycopg2  # noqa: E402
from psycopg2 import sql  # noqa: E402

from realtime.earnings_completeness import (  # noqa: E402
    MINIMUM_LOOKAHEAD_DAYS,
    assess_earnings_completeness_cursor,
)


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn-file", type=Path, required=True, help="file holding the DSN (never printed)")
    parser.add_argument("--at", help="check time, ISO 8601 with an offset (default: now)")
    parser.add_argument("--minimum-lookahead-days", type=int, default=MINIMUM_LOOKAHEAD_DAYS)
    parser.add_argument("--limit", type=int, default=8, help="flagged names shown in the line")
    parser.add_argument("--json", action="store_true", help="also print the per-member detail as JSON")
    parser.add_argument("--set-role", default="auto",
                        help="role to SET after login: 'auto' = the one role the login is a member of (the hardened "
                             "*_login roles are NOINHERIT), 'none' = keep the login role, or a role name")
    return parser.parse_args(argv)


def _check_time(text: str | None) -> datetime:
    if text is None:
        return datetime.now(timezone.utc)
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise SystemExit("--at needs an offset, e.g. 2026-12-03T13:40:00+00:00")
    return value.astimezone(timezone.utc)


def _set_role(cursor, choice: str) -> None:
    if choice == "none":
        return
    if choice == "auto":
        cursor.execute(
            "SELECT r.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid "
            "WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = session_user) ORDER BY 1")
        granted = [row[0] for row in cursor.fetchall()]
        if len(granted) != 1:
            return
        choice = granted[0]
    cursor.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(choice)))


def run(args: argparse.Namespace, connect=psycopg2.connect) -> int:
    now = _check_time(args.at)
    dsn = args.dsn_file.read_text(encoding="utf-8").strip()
    try:
        with closing(connect(dsn, application_name="check_earnings_completeness",
                             options="-c default_transaction_read_only=on")) as connection:
            connection.set_session(readonly=True, autocommit=False)
            try:
                with connection.cursor() as cursor:
                    _set_role(cursor, args.set_role)
                    report = assess_earnings_completeness_cursor(
                        cursor, now=now, minimum_lookahead_days=args.minimum_lookahead_days)
            finally:
                connection.rollback()
    except psycopg2.Error as error:
        first = (str(error).strip().splitlines() or [""])[0][:200]
        print(f"earnings_completeness ERROR {type(error).__name__}: {first}", flush=True)
        return 2
    print(report.line(args.limit), flush=True)
    if args.json:
        print(json.dumps(report.as_dict(), sort_keys=True), flush=True)
    return 0 if report.complete else 1


def main(argv=None) -> int:
    return run(parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
