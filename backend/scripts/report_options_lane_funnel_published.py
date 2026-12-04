#!/usr/bin/env python3
"""r207 small [3]: the O1 lane funnel's `published` stage for one session, from stored rows (read-only).

Reads, in one READ ONLY transaction (default_transaction_read_only=on, checked before the first read; the hardened
runtime role as V2ConnectionProvider sets it), each Options window's stored O1 rows and published packages
(realtime/advanced_options_lane_funnel_published.py) and writes a JSON report: per window cutoff the stored O1 rows,
detected, selected, observations, published alerts (the funnel's grouping: first-leg contract and package variant) and
the alerts new in the session; session totals; the session alert list's O1 count.

With --funnel-log (the window role's log, any number; Docker timestamp prefixes are fine), every O1 LANE_FUNNEL_RECORD
line of the session is matched to its window by cutoff and its `published` stage filled (applied, with the drop from
`alerts` classified); --filled-lines writes those documents as LANE_FUNNEL_RECORD lines. Nothing is written to any
database; the DSN is never printed.

  python scripts/report_options_lane_funnel_published.py --session-date 2026-12-02 \
      --dsn-file /run/secrets/realtime_v2_app_dsn --funnel-log p8-window.log --out /tmp/o1-published-1202.json
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from datetime import date
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.advanced_options_lane_funnel import LANE_FUNNEL_RECORD_EVENT  # noqa: E402
from realtime.advanced_options_lane_funnel_published import (  # noqa: E402
    fill_o1_published_stage,
    load_o1_published_cursor,
    o1_funnel_documents_from_log,
    window_for,
)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    parser.add_argument("--dsn-file", type=Path, required=True)
    parser.add_argument("--role-prefix", default="stocks_realtime_v2",
                        help="SET LOCAL ROLE <prefix>_app in the read-only transaction ('' = none)")
    parser.add_argument("--funnel-log", type=Path, action="append", default=[])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--filled-lines", type=Path)
    args = parser.parse_args(argv)
    for path in (args.out, args.filled_lines):
        if path is not None and path.exists():
            parser.error(f"{path} must be new")
    if args.filled_lines is not None and not args.funnel_log:
        parser.error("--filled-lines needs --funnel-log")
    return args


def build_report(windows, totals, documents, *, session_date: date) -> tuple[dict, list[dict]]:
    """(the JSON report, the filled O1 documents in log order) from the stored windows and the session's O1 lines."""
    filled = []
    matched = Counter()
    outcomes = Counter()
    funnel_alerts = 0
    for document in documents:
        window = window_for(document, windows)
        matched["matched" if window is not None else "no_stored_window"] += 1
        result = fill_o1_published_stage(document, window)
        filled.append(result)
        stage = next((row for row in result.get("stages") or () if row.get("stage") == "alerts"), None)
        if stage is not None and isinstance(stage.get("count"), int):
            funnel_alerts += stage["count"]
        outcome = result.get("outcome") or {}
        outcomes[f"{outcome.get('result')}@{outcome.get('stage')}"] += 1
    report = {
        "contract": "o1-published-from-stored-rows-v1",
        "session_date": session_date.isoformat(),
        "read_only": True,
        "totals": totals,
        "windows": [
            {"cutoff": cutoff, "dataset_id": window.dataset_id, **window.detail(),
             "published_alerts": window.published_alerts,
             "alert_keys": [list(key) for key in window.alert_keys]}
            for cutoff, window in sorted(windows.items())
        ],
    }
    if documents:
        report["funnel"] = {
            "o1_lines": len(documents),
            **dict(matched),
            "funnel_alerts_sum": funnel_alerts,
            "published_alerts_sum": sum(
                (stage.get("count") or 0)
                for document in filled
                for stage in document.get("stages") or ()
                if stage.get("stage") == "published"
            ),
            "outcomes": dict(sorted(outcomes.items())),
        }
    return report, filled


def main(argv=None):
    args = parse_args(argv)
    from scripts.options_alert_outcomes import read_only_cursor

    with read_only_cursor(args.dsn_file, args.role_prefix) as cursor:
        windows, totals = load_o1_published_cursor(cursor, session_date=args.session_date)
    documents = []
    for path in args.funnel_log:
        with path.open(encoding="utf-8", errors="replace") as handle:
            documents.extend(o1_funnel_documents_from_log(handle, session_date=args.session_date))
    report, filled = build_report(windows, totals, documents, session_date=args.session_date)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=1, sort_keys=True, default=str) + "\n", encoding="utf-8")
    if args.filled_lines is not None:
        with args.filled_lines.open("w", encoding="utf-8") as handle:
            for document in filled:
                handle.write(f"{LANE_FUNNEL_RECORD_EVENT} "
                             f"{json.dumps(document, sort_keys=True, separators=(',', ':'), default=str)}\n")
    print(json.dumps({"session_date": report["session_date"], "totals": report["totals"],
                      "funnel": report.get("funnel")}, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
