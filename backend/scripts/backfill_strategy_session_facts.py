#!/usr/bin/env python3
"""Stocks Research (Nov 26): fills `rt.strategy_session_facts` for past sessions of one cohort.

The daily products job records each new session's strategy states as it publishes them. This tool supplies the
sessions before that: it loads the cohort's stored adjusted daily bars once (the daily job's own input read), runs the
six daily scanners on the bars up to each past session, and writes the reduced rows as RECONSTRUCTED. Rows already
recorded are left as they are (append-only, ON CONFLICT DO NOTHING), so it can be run again.

It is CPU work (about 2 s a session at 150 tickers, single core) and one read of the cohort's daily bars: run it
outside market hours. Without --apply nothing is written; the counts and a sample are printed.

    python scripts/backfill_strategy_session_facts.py --cohort-id <uuid> --session-date 2026-11-25 --sessions 230
    python scripts/backfill_strategy_session_facts.py ... --apply
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import UUID

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cohort-id", type=UUID, required=True)
    parser.add_argument("--session-date", type=date.fromisoformat, required=True, help="the newest completed session to fill")
    parser.add_argument("--sessions", type=int, default=230, help="how many sessions back from it (default 230)")
    parser.add_argument("--cutoff", type=datetime.fromisoformat, help="input cutoff (default now)")
    parser.add_argument("--apply", action="store_true", help="write the rows (default: compute and report only)")
    parser.add_argument("--dsn-file", type=Path, help="DSN from a file instead of the service config")
    parser.add_argument("--report-path", type=Path)
    parser.add_argument("--nice", type=int, default=10, help="niceness increment for this process (default 10)")
    args = parser.parse_args(argv)
    if args.sessions < 1:
        parser.error("--sessions must be positive")
    if args.cutoff is not None and (args.cutoff.tzinfo is None or args.cutoff.utcoffset() is None):
        parser.error("--cutoff must be timezone-aware")
    return args


def _provider(args):
    from psycopg2.pool import ThreadedConnectionPool

    from realtime.database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    if args.dsn_file is not None:
        dsn = args.dsn_file.read_text(encoding="utf-8").strip()
    else:
        from realtime.equity_pipeline_config import RealtimeV2PipelineConfig, RealtimeV2Process

        dsn = RealtimeV2PipelineConfig.from_mapping(os.environ, process=RealtimeV2Process.APP_WORKER).app_dsn
    options = "-c timezone=UTC" + ("" if args.apply else " -c default_transaction_read_only=on")
    pool = ThreadedConnectionPool(1, 2, dsn=dsn, options=options)
    provider = V2ConnectionProvider(
        {APP_ROLE: pool},
        V2AccessConfig(security_mode="hardened", role_prefix=EXPECTED_V2_DATABASE_NAME, statement_timeout_ms=300_000),
    )
    provider.verify()
    return provider, pool


def main(argv=None) -> int:
    args = parse_args(argv)
    if args.nice > 0 and hasattr(os, "nice"):
        os.nice(args.nice)
    import exchange_calendars

    from realtime.daily_products import default_cutoff_cursor, next_source_generation_cursor
    from realtime.dashboard_projection import dashboard_frames
    from realtime.database_access import RealtimeDatabaseRole
    from realtime.screening_repository import load_daily_products_input
    from realtime.stage_database_v2 import V2WorkerDatabase
    from realtime.strategy_session_facts import RECONSTRUCTED, RULE_VERSION, reconstruct_facts, record_facts_cursor

    started = time.perf_counter()
    report = dict(service="strategy-session-facts-backfill", cohort_id=str(args.cohort_id), session=str(args.session_date),
                  sessions_requested=args.sessions, apply=args.apply, rule_version=RULE_VERSION)
    provider, pool = _provider(args)
    try:
        compute = V2WorkerDatabase(provider, RealtimeDatabaseRole.COMPUTE)
        with compute.transaction(read_only=True, dict_cursor=True, isolation_level="REPEATABLE READ") as cursor:
            cutoff = args.cutoff or default_cutoff_cursor(cursor, args.cohort_id, datetime.now(timezone.utc).replace(microsecond=0))
            inputs = load_daily_products_input(cursor, cohort_id=args.cohort_id, session=args.session_date, cutoff=cutoff,
                                               source_generation=next_source_generation_cursor(cursor, args.cohort_id))
        frames, _raw = dashboard_frames(inputs)
        frames = {ticker: frame for ticker, frame in frames.items() if len(frame)}
        calendar = exchange_calendars.get_calendar("XNYS")
        first = calendar.session_offset(str(args.session_date), -(args.sessions - 1))
        sessions = [stamp.date().isoformat() for stamp in calendar.sessions_in_range(first, str(args.session_date))]
        report.update(tickers=len(frames), load_seconds=round(time.perf_counter() - started, 2),
                      bars_first=min((str(frame.index[0].date()) for frame in frames.values()), default=None))
        step = time.perf_counter()
        rows = reconstruct_facts(frames, sessions, observed_at=cutoff)
        report.update(rows=len(rows), compute_seconds=round(time.perf_counter() - step, 2),
                      sessions_with_rows=len({row["session_date"] for row in rows}),
                      first_session=min((row["session_date"] for row in rows), default=None),
                      rows_by_strategy=dict(Counter(row["strategy"] for row in rows)),
                      active_by_strategy=dict(Counter(row["strategy"] for row in rows if row["strength"] == 2)))
        if args.apply:
            step = time.perf_counter()
            publication = V2WorkerDatabase(provider, RealtimeDatabaseRole.PUBLICATION)
            with publication.transaction(dict_cursor=True) as cursor:
                report["written"] = record_facts_cursor(
                    cursor, rows, provenance=RECONSTRUCTED,
                    source_reference=f"backfill:{args.cohort_id}:{args.session_date}", recorded_at=datetime.now(timezone.utc))
            report["write_seconds"] = round(time.perf_counter() - step, 2)
        else:
            report["sample"] = rows[-3:]
    finally:
        pool.closeall()
    report["seconds"] = round(time.perf_counter() - started, 2)
    line = json.dumps(report, default=str, sort_keys=True)
    print("STRATEGY_FACTS_BACKFILL " + line, flush=True)
    if args.report_path is not None:
        args.report_path.parent.mkdir(parents=True, exist_ok=True)
        args.report_path.write_text(line + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
