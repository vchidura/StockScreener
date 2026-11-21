#!/usr/bin/env python3
"""G106 W1-C: offline Option-alert outcome recorder for one session (read-only; method in
realtime/options_alert_outcomes.py).

Inputs (any combination; quotes from every input are pooled per source):
  --dsn-file F       the session's OPTION alerts (rt.alert_current), their legs' journal NBBO marks
                     (rt.option_mark_evidence) and chain rows (rt.option_breadth_current / _daily) from the database,
                     in a read-only session (default_transaction_read_only=on, checked before the first read)
  --alerts-file F    an rt.alert_current export instead (CSV with a projection/proj JSON column, or JSONL)
  --marks-file F     rt.option_mark_evidence export (contract_ticker or contract_id, market_time, bid, ask)
  --chain-dir D      saved chain captures (<HHMM>/<NAME>.csv.gz, rt.option_breadth_current columns; the QR4 copies)
  --chain-file F     a breadth table export (same columns)
  --quotes-file F    FILE quotes: contract_ticker, valid_at, bid, ask[, quote_at] (e.g. journal minute quotes)

Outputs in --out-dir: outcomes.jsonl (one record per alert), summary.md, summary.json and run.json (inputs with
sha256, policy, counts). Nothing is written to any database.

G106 DQ6 (Nov 21): --execution adds executable labels beside the model-mark series (realtime/options_alert_execution.py:
ask-in / bid-out at t0 and every point, fees per contract per fill, slippage as a fraction of the spread, return on
capital at risk, quote age and coverage, one sample per setup). Without it every output is unchanged.

  python scripts/options_alert_outcomes.py --session-date 2026-11-19 --dsn-file /run/secrets/realtime_v2_app_dsn \
      --chain-dir /evidence/rest-enrich-20261119/chains --out-dir /out/2026-11-19
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime import options_alert_outcomes as oao  # noqa: E402

UTC = timezone.utc


def _csv_list(value: str) -> tuple[str, ...]:
    return tuple(v.strip().upper() for v in value.split(",") if v.strip())


def _int_list(value: str) -> tuple[int, ...]:
    return tuple(int(v) for v in value.split(",") if v.strip())


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--dsn-file", type=Path, help="read alerts / marks / breadth from the database (read-only)")
    parser.add_argument("--no-db-marks", action="store_true",
                        help="with --dsn-file: do not read rt.option_mark_evidence")
    parser.add_argument("--no-db-breadth", action="store_true", help="with --dsn-file: do not read the breadth tables")
    parser.add_argument("--role-prefix", default="stocks_realtime_v2",
                        help="with --dsn-file: SET LOCAL ROLE <prefix>_app in the read-only transaction ('' = none)")
    parser.add_argument("--alerts-file", type=Path)
    parser.add_argument("--marks-file", type=Path, action="append", default=[])
    parser.add_argument("--chain-dir", type=Path, action="append", default=[])
    parser.add_argument("--chain-file", type=Path, action="append", default=[])
    parser.add_argument("--quotes-file", type=Path, action="append", default=[])
    parser.add_argument("--detectors", type=_csv_list, default=oao.DEFAULT_DETECTORS,
                        help="comma list (default O1,OS1,OS2,F0DTE)")
    parser.add_argument("--all-detectors", action="store_true")
    parser.add_argument("--sources", type=_csv_list, default=(oao.SOURCE_MARK, oao.SOURCE_CHAIN, oao.SOURCE_FILE),
                        help="priority order (default MARK,CHAIN,FILE)")
    parser.add_argument("--horizons", type=_int_list, default=(15, 30, 60), help="minutes (default 15,30,60)")
    parser.add_argument("--max-lag-s", type=int, default=600, help="CHAIN / FILE: horizon lag (s)")
    parser.add_argument("--mark-max-age-s", type=int, default=300, help="MARK: horizon lag and exit / close age (s)")
    parser.add_argument("--max-quote-age-s", type=int, default=600)
    parser.add_argument("--close-max-age-s", type=int, default=600, help="CHAIN / FILE: exit / close age (s)")
    parser.add_argument("--max-leg-skew-s", type=int, default=5,
                        help="legs of one package value quoted within this many seconds of each other")
    parser.add_argument("--chain-lookup", choices=(oao.LOOKUP_AT_OR_AFTER, oao.LOOKUP_NEAREST),
                        default=oao.LOOKUP_AT_OR_AFTER)
    parser.add_argument("--no-mixed", action="store_true", help="never value a point from more than one source")
    parser.add_argument("--no-late-marks", action="store_true", help="never use a MARK beyond --mark-max-age-s")
    parser.add_argument("--t0-basis", choices=(oao.T0_LATER_OF_TRIGGER_AND_PACKAGE, oao.T0_TRIGGER),
                        default=oao.T0_LATER_OF_TRIGGER_AND_PACKAGE,
                        help="TRIGGER only to reproduce the Nov 18 hand-built EOD (horizons from triggered_at)")
    parser.add_argument("--no-zero-bid", action="store_true", help="treat a zero bid as no quote")
    parser.add_argument("--close", type=oao.parse_ts, help="override the session close (ISO, timezone-aware)")
    parser.add_argument("--no-calendar", action="store_true",
                        help="09:30-16:00 New York instead of the exchange calendar")
    parser.add_argument("--execution", action="store_true",
                        help="G106 DQ6: add the executable entry / exit labels (records, summaries)")
    parser.add_argument("--fee-per-contract", type=float, default=0.65,
                        help="DQ6: USD per option contract per fill (default 0.65)")
    parser.add_argument("--slippage-spread-fraction", type=float, default=0.0,
                        help="DQ6: slippage beyond the touch per fill, x each leg's quoted spread (default 0)")
    parser.add_argument("--signal-ids", action="store_true",
                        help="G106 DQ6b: each record carries its signal / episode id; the execution summary adds one "
                             "sample per signal beside the setup clusters")
    args = parser.parse_args(argv)
    if args.dsn_file is None and args.alerts_file is None:
        parser.error("one of --dsn-file or --alerts-file is required")
    if args.dsn_file is not None and args.alerts_file is not None:
        parser.error("--dsn-file and --alerts-file are exclusive (alerts come from one place)")
    return args


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _files_digest(paths) -> str:
    digest = hashlib.sha256()
    for path in paths:
        digest.update(f"{path.as_posix()}\0{path.stat().st_size}\n".encode())
    return digest.hexdigest()


def _calendar(args):
    if args.no_calendar:
        return None
    try:
        from options.calendar import OptionExchangeCalendar
    except Exception as exc:  # pragma: no cover - the image has exchange_calendars
        print(f"OUTCOMES calendar unavailable ({type(exc).__name__}); 09:30-16:00 New York", file=sys.stderr)
        return None
    return OptionExchangeCalendar()


@contextmanager
def read_only_cursor(dsn_file: Path, role_prefix: str):
    """One READ ONLY transaction on a session with default_transaction_read_only=on, as the hardened runtime role
    (SET LOCAL ROLE <prefix>_app, like V2ConnectionProvider.transaction); checked before the first read, rolled back
    at the end. The DSN is never printed."""
    import psycopg2
    from psycopg2 import sql
    from psycopg2.extras import RealDictCursor

    dsn = dsn_file.read_text(encoding="utf-8").strip()
    conn = psycopg2.connect(dsn, connect_timeout=10, application_name="options_alert_outcomes",
                            options="-c default_transaction_read_only=on -c statement_timeout=60000 -c timezone=UTC")
    try:
        conn.set_session(readonly=True)
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            if role_prefix:
                from realtime.security_v2 import build_role_names_v2

                cursor.execute(sql.SQL("SET LOCAL ROLE {}").format(
                    sql.Identifier(build_role_names_v2(role_prefix).name("app"))))
            cursor.execute("SELECT current_setting('transaction_read_only') AS ro, "
                           "current_setting('default_transaction_read_only') AS default_ro")
            guard = cursor.fetchone()
            if guard["ro"] != "on" or guard["default_ro"] != "on":
                raise RuntimeError("read-only session check failed; nothing was read")
            yield cursor
    finally:
        if not conn.closed:
            conn.rollback()
            conn.close()


def load_inputs(args, clock: oao.SessionClock):
    detectors = None if args.all_detectors else args.detectors
    inputs: dict = {}
    quotes: list[oao.Quote] = []
    if args.dsn_file is not None:
        with read_only_cursor(args.dsn_file, args.role_prefix) as cursor:
            alerts, db_quotes, counts = oao.read_session_from_cursor(
                cursor, args.session_date, clock, detectors=detectors, read_marks=not args.no_db_marks,
                read_breadth=not args.no_db_breadth, **({"signal_ids": True} if args.signal_ids else {}))
        quotes += db_quotes
        inputs["database"] = {"read_only": True, **counts}
    else:
        alerts = oao.alerts_from_rows(oao.read_rows(args.alerts_file), session_date=args.session_date,
                                      detectors=detectors, **({"signal_ids": True} if args.signal_ids else {}))
        inputs["alerts_file"] = {"path": str(args.alerts_file), "sha256": _sha256(args.alerts_file),
                                 "alerts": len(alerts)}
    wanted = oao.alert_tickers(alerts)
    for path in args.marks_file:
        rows = oao.mark_quotes_from_rows(oao.read_rows(path), tickers=wanted)
        quotes += [q for q in rows if clock.open_at.date() <= q.valid_at.date() <= clock.close_at.date()]
        inputs.setdefault("marks_files", []).append({"path": str(path), "sha256": _sha256(path), "quotes": len(rows)})
    roots = {(oao.parse_contract_ticker(t) or {}).get("root") for t in wanted} - {None}
    for directory in args.chain_dir:
        files = [p for p in oao.chain_capture_files(directory)
                 if p.name.split(".", 1)[0].upper() in roots or not p.name.split(".", 1)[0].isupper()]
        count = 0
        for path in files:
            rows = oao.chain_quotes_from_rows(oao.read_csv_rows_matching(path, wanted), origin="capture",
                                              tickers=wanted, session_date=args.session_date)
            quotes += rows
            count += len(rows)
        inputs.setdefault("chain_dirs", []).append({"path": str(directory), "files": len(files),
                                                    "files_digest": _files_digest(files), "quotes": count})
    for path in args.chain_file:
        rows = oao.chain_quotes_from_rows(oao.read_csv_rows_matching(path, wanted), origin=path.name.split(".", 1)[0],
                                          tickers=wanted, session_date=args.session_date)
        quotes += rows
        inputs.setdefault("chain_files", []).append({"path": str(path), "sha256": _sha256(path), "quotes": len(rows)})
    for path in args.quotes_file:
        rows = oao.file_quotes_from_rows(oao.read_rows(path), origin=path.name, tickers=wanted)
        quotes += rows
        inputs.setdefault("quotes_files", []).append({"path": str(path), "sha256": _sha256(path), "quotes": len(rows)})
    return alerts, quotes, inputs


def _write(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8", newline="\n")
    os.replace(tmp, path)


def main(argv=None) -> int:
    args = parse_args(argv)
    started = time.perf_counter()
    policy = oao.OutcomePolicy(
        horizons_min=args.horizons, max_lag_s=args.max_lag_s, max_quote_age_s=args.max_quote_age_s,
        close_max_age_s=args.close_max_age_s, mark_max_age_s=args.mark_max_age_s, max_leg_skew_s=args.max_leg_skew_s,
        source_order=args.sources, chain_lookup=args.chain_lookup, allow_mixed=not args.no_mixed,
        late_marks=not args.no_late_marks, allow_zero_bid=not args.no_zero_bid, t0_basis=args.t0_basis)
    clock = oao.session_clock(args.session_date, _calendar(args), close_override=args.close)
    alerts, quotes, inputs = load_inputs(args, clock)
    book = oao.QuoteBook(quotes)
    records = oao.compute_outcomes(alerts, book, clock, policy)
    execution = None
    if args.execution:  # G106 DQ6: executable labels beside the model-mark series
        from realtime import options_alert_execution as oae

        execution = oae.ExecutionPolicy(fee_per_contract=args.fee_per_contract,
                                        slippage_spread_fraction=args.slippage_spread_fraction)
        records = oae.add_execution(records, alerts, book, clock, policy, execution)
    meta = {
        "schema": oao.SCHEMA, "session_date": args.session_date.isoformat(),
        "generated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "session_open": clock.open_at.isoformat(), "session_close": clock.close_at.isoformat(),
        "policy": policy.identity(), "policy_sha256": policy.sha256,
        "detectors": None if args.all_detectors else list(args.detectors),
        "inputs": inputs, "quote_counts": book.counts(), "alerts": len(records),
    }
    if execution is not None:
        meta["execution_policy"] = execution.identity()
        meta["execution_policy_sha256"] = execution.sha256
    if args.signal_ids:  # G106 DQ6b
        meta["signal_ids"] = {"alerts": len(alerts), "identified": sum(
            1 for alert in alerts if alert.signal and alert.signal.get("id"))}
    args.out_dir.mkdir(parents=True, exist_ok=True)
    _write(args.out_dir / "outcomes.jsonl",
           "".join(json.dumps(r, sort_keys=True, allow_nan=False) + "\n" for r in records))
    markdown = oao.render_markdown(records, policy, meta)
    summary = {**meta, **oao.summary_tables(records, policy)}
    if execution is not None:
        markdown += oae.render_execution_markdown(records, policy, execution)
        summary["execution"] = oae.execution_summary(records, policy)
    _write(args.out_dir / "summary.md", markdown)
    _write(args.out_dir / "summary.json", json.dumps(summary, indent=1, sort_keys=True, allow_nan=False))
    meta["seconds"] = round(time.perf_counter() - started, 2)
    _write(args.out_dir / "run.json", json.dumps(meta, indent=1, sort_keys=True))
    close = [r["close"]["return_mid_pct"] for r in records if r["close"]["return_mid_pct"] is not None]
    print(f"OUTCOMES session={args.session_date} alerts={len(records)} close_n={len(close)} "
          f"close_mean={sum(close) / len(close) if close else float('nan'):+.1f}% quotes={json.dumps(book.counts())} "
          f"out={args.out_dir} s={meta['seconds']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
