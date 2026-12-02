"""G106 RB8 (W11): build RB's own relative-activity baseline from the recorded chain observations. READ ONLY.

Reads rt.option_breadth_observations / rt.option_breadth_captures (the trailing 15 minutes per contract, as the live
selector computes them) and rt.option_breadth_daily (the name scale) in one read-only transaction, keeps one sample file
per closed session (`samples_<session>.csv.gz`, written once), and writes the baseline JSON the scheduler loads
(`options_relative_baseline.load_own_baseline`, the selector's `Baseline` shape). Deterministic: the same sample files
and daily rows give the same file, byte for byte. No migration, no write to the database.

    python -B scripts/build_options_relative_baseline.py --dsn-file <app dsn file> \
        --samples-dir <dir> --out <dir>/rb_relative_baseline_own_v1.json [--exclude-session 2026-12-01 ...]

The session of the run date (New York) is never sampled (it may still be open); `--through` bounds the sessions.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

BACKEND = Path(__file__).resolve().parents[1]
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from realtime.contracts import canonical_sha256  # noqa: E402
from realtime.options_broad_scan import Observation  # noqa: E402
from realtime.options_broad_selector import load_policy, POLICY_PATH  # noqa: E402
from realtime.options_relative_baseline import (  # noqa: E402
    Capture, build_document, read_samples, session_samples, write_samples,
)

NEW_YORK = ZoneInfo("America/New_York")
OBSERVATION_COLUMNS = (
    "contract_ticker", "underlying", "contract_type", "expiration_date", "strike_price", "day_volume", "day_vwap",
    "day_last_updated", "open_interest", "last_trade_price", "last_trade_at", "bid", "ask", "quote_at",
    "underlying_price", "observed_at", "capture_id", "capture_state", "equity_cutoff", "delta", "implied_volatility",
)
DAILY_SQL = (
    "SELECT underlying,session_date,sum(day_volume) FILTER (WHERE last_trade_at IS NOT NULL AND "
    "(last_trade_at AT TIME ZONE 'America/New_York')::date=session_date) AS traded "
    "FROM rt.option_breadth_daily GROUP BY underlying,session_date ORDER BY underlying,session_date"
)


def _observation(row: dict) -> Observation:
    values = dict(row)
    values["capture_id"] = str(values["capture_id"])
    values["delta"] = None if values["delta"] is None else float(values["delta"])
    values["implied_volatility"] = (None if values["implied_volatility"] is None
                                    else float(values["implied_volatility"]))
    for name in ("strike_price", "day_vwap", "last_trade_price", "bid", "ask", "underlying_price"):
        if values[name] is not None and not isinstance(values[name], Decimal):
            values[name] = Decimal(str(values[name]))
    return Observation(**values)


def sample_session(cursor, session_date: date, policy) -> tuple[list, dict]:
    cursor.execute("SELECT DISTINCT underlying FROM rt.option_breadth_captures WHERE session_date=%s ORDER BY 1",
                   (session_date,))
    underlyings = [row[0] for row in cursor.fetchall()]
    samples, reasons = [], {}
    for underlying in underlyings:
        cursor.execute("SELECT observed_at,state FROM rt.option_breadth_captures WHERE session_date=%s AND "
                       "underlying=%s ORDER BY observed_at", (session_date, underlying))
        captures = [Capture(row[0], row[1]) for row in cursor.fetchall()]
        cursor.execute(f"SELECT {','.join(OBSERVATION_COLUMNS)} FROM rt.option_breadth_observations "
                       "WHERE session_date=%s AND underlying=%s", (session_date, underlying))
        rows = [_observation(dict(zip(OBSERVATION_COLUMNS, row))) for row in cursor.fetchall()]
        found, why = session_samples(rows, captures, session_date=session_date, policy=policy)
        samples.extend(found)
        for key, count in why.items():
            reasons[key] = reasons.get(key, 0) + count
    return samples, reasons


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn-file", required=True)
    parser.add_argument("--role", default=os.environ.get("REALTIME_V2_ROLE_PREFIX", "stocks_realtime_v2") + "_app")
    parser.add_argument("--samples-dir", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--exclude-session", action="append", default=[])
    parser.add_argument("--through", default=None, help="newest session to use (YYYY-MM-DD)")
    parser.add_argument("--today", default=None, help="the run date in New York (default: now); never sampled")
    args = parser.parse_args(argv)

    import psycopg2
    from psycopg2 import sql

    policy = load_policy(POLICY_PATH)
    samples_dir = Path(args.samples_dir)
    samples_dir.mkdir(parents=True, exist_ok=True)
    today = date.fromisoformat(args.today) if args.today else datetime.now(timezone.utc).astimezone(NEW_YORK).date()
    through = date.fromisoformat(args.through) if args.through else None
    excluded = {date.fromisoformat(value) for value in args.exclude_session}
    report = {"started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "sampled": {}, "reasons": {}}
    connection = psycopg2.connect(Path(args.dsn_file).read_text(encoding="utf-8").strip())
    try:
        connection.set_session(readonly=True, autocommit=False)
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(args.role)))
            cursor.execute("SET LOCAL statement_timeout = '600s'")
            cursor.execute("SELECT DISTINCT session_date FROM rt.option_breadth_observations ORDER BY 1")
            stored = [row[0] for row in cursor.fetchall()]
            names_session = max(stored) if stored else None
            names = []
            if names_session is not None:
                cursor.execute("SELECT DISTINCT underlying FROM rt.option_breadth_captures WHERE session_date=%s",
                               (names_session,))
                names = sorted(row[0].upper() for row in cursor.fetchall())
            for session_date in stored:
                if session_date >= today or (through is not None and session_date > through):
                    continue
                path = samples_dir / f"samples_{session_date.isoformat()}.csv.gz"
                if path.exists():
                    continue
                started = time.monotonic()
                samples, reasons = sample_session(cursor, session_date, policy)
                digest = write_samples(path, samples)
                report["sampled"][session_date.isoformat()] = {"samples": len(samples), "sha256": digest,
                                                               "seconds": round(time.monotonic() - started, 1)}
                report["reasons"][session_date.isoformat()] = dict(sorted(reasons.items()))
            cursor.execute(DAILY_SQL)
            daily = cursor.fetchall()
        connection.rollback()
    finally:
        connection.close()

    import hashlib

    files, samples = {}, []
    for path in sorted(samples_dir.glob("samples_*.csv.gz")):
        session_date = date.fromisoformat(path.name[8:18])
        if session_date in excluded or (through is not None and session_date > through):
            continue
        files[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        samples.extend(read_samples(path))
    per_name: dict[str, list] = {}
    daily_sessions = set()
    for underlying, session_date, traded in daily:
        if session_date in excluded or (through is not None and session_date > through) or not traded:
            continue
        daily_sessions.add(session_date.isoformat())
        per_name.setdefault(str(underlying).upper(), []).append(float(traded))
    name_volume = {name: statistics.median(values) for name, values in per_name.items()}
    document = build_document(samples, name_volume=name_volume, etf_names=policy.broad_etf, names=names,
                              sample_files=files, daily_sessions=sorted(daily_sessions),
                              excluded_sessions=[value.isoformat() for value in excluded])
    text = json.dumps(document, sort_keys=True, separators=(",", ":"))
    Path(args.out).write_text(text, encoding="utf-8")
    report.update(out=args.out, canonical_sha256=canonical_sha256(json.loads(text)),
                  content_sha256=document["content_sha256"], sessions=document["source"]["sessions"],
                  provisional=document["provisional"], minimum_expected_session=document["minimum_expected_session"],
                  coverage=document["coverage"], buckets={name: len(document[name]["rows"]) for name in (
                      "buckets_delta", "buckets_moneyness", "pooled_by_profile")},
                  name_scale=document["name_median_daily_traded_volume"])
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
