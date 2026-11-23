"""G106 SP7 / O1 review F1: the O1 shadow packages of a session as an alerts file for the outcome tool. Offline.

With REALTIME_V3_O1_ACTIVITY_OBSERVATION=ON, O1 publishes no trade alert; the package each detection would have carried is
written to the Options window's log (`O1_ACTIVITY_OBSERVATION_RECORD`, once per session, contract and variant). This
script reads saved window logs and writes those rows as JSONL in the shape of `rt.alert_current` OPTION rows:

    python scripts/o1_shadow_alerts.py --session 2026-11-23 --out o1-shadow-20261123.jsonl window.log [more.log ...]
    python scripts/options_alert_outcomes.py --alerts-file o1-shadow-20261123.jsonl ...

Reads files only (plain or .gz); no database, no network.
"""
from __future__ import annotations

import argparse
import gzip
import io
import json
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from realtime.advanced_options_o1_activity_observation import shadow_rows_from_log_lines  # noqa: E402


def _lines(paths):
    for path in paths:
        path = Path(path)
        if path.name.endswith(".gz"):
            stream = io.TextIOWrapper(gzip.open(path, "rb"), encoding="utf-8", errors="replace")
        else:
            stream = path.open("r", encoding="utf-8", errors="replace")
        with stream:
            yield from stream


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("logs", nargs="+", help="saved Options window logs (plain or .gz)")
    parser.add_argument("--session", type=date.fromisoformat, default=None, help="keep this session date only")
    parser.add_argument("--out", required=True, help="output .jsonl")
    args = parser.parse_args(argv)
    rows, counts = shadow_rows_from_log_lines(_lines(args.logs), session_date=args.session)
    with Path(args.out).open("w", encoding="utf-8", newline="\n") as out:
        for row in rows:
            out.write(json.dumps(row, sort_keys=True) + "\n")
    print(json.dumps({"out": args.out, **counts}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
