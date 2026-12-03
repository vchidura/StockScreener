#!/usr/bin/env python3
"""What the record-only RSI(2) dip rule has shown so far (`realtime/rsi2_dip_record.py`).

Reads saved records and joins them: each new signal recorded on the day with its result six sessions later.

    python backend/scripts/rsi2_dip_record_report.py <file or folder> [...] [--csv trades.csv] [--json report.json]

A folder is read for `*.rsi2-dip-record.json` files (in any sub-folder) and for `*.log` / `*.txt` files holding
`RSI2_DIP_RECORD {json}` lines. Records made by a dry run are left out unless `--include-dry-runs` is given.

Reads files only: no database, no provider, no network.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.rsi2_dip_record import RECORD_FILE_SUFFIX, evidence, read_records  # noqa: E402

LAB_EXCESS_PCT = 0.14        # the Model Lab's reading the record is compared with (Dec 2 2026)
INTERVAL_ENTRY_DAYS = 20     # fewer entry days: no interval is shown
BOOTSTRAP_SETS = 2000
BOOTSTRAP_SEED = 7


def record_files(paths) -> list[Path]:
    found = []
    for path in paths:
        if path.is_dir():
            found.extend(sorted(path.rglob("*" + RECORD_FILE_SUFFIX)))
            found.extend(sorted(item for pattern in ("*.log", "*.txt") for item in path.glob(pattern)))
        else:
            found.append(path)
    return found


def day_interval(trades) -> tuple[float, float] | None:
    """95% interval of the mean excess, resampling whole entry days (the lab's way). None with too few days."""
    import numpy as np

    days = sorted({trade["entry_session"] for trade in trades})
    if len(days) < INTERVAL_ENTRY_DAYS:
        return None
    index = {day: number for number, day in enumerate(days)}
    sums, counts = np.zeros(len(days)), np.zeros(len(days))
    for trade in trades:
        sums[index[trade["entry_session"]]] += trade["excess_pct"]
        counts[index[trade["entry_session"]]] += 1
    picks = np.random.default_rng(BOOTSTRAP_SEED).integers(0, len(days), size=(BOOTSTRAP_SETS, len(days)))
    means = sums[picks].sum(axis=1) / counts[picks].sum(axis=1)
    low, high = np.quantile(means, [0.025, 0.975])
    return float(low), float(high)


def render(report: dict, interval) -> str:
    summary = report["summary"]
    lines = [
        "RSI(2) dip above the 200-session line - record only",
        f"Sessions recorded: {report['sessions']}"
        + (f" ({report['first_session']} to {report['last_session']})" if report["sessions"] else ""),
        f"Signals: {report['signals']}, of them new trades: {report['new_signals']}",
        f"Trades with a result: {summary['trades']} over {summary['entry_days']} entry days",
    ]
    if summary["trades"]:
        def shown(value, form):
            return "n/a (short log lines only)" if value is None else format(value, form)

        lines += [
            f"  mean move                 {shown(summary['move_pct'], '+.2f')}%",
            f"  other stocks, same days   {shown(summary['others_pct'], '+.2f')}%",
            f"  over the other stocks     {summary['excess_pct']:+.2f}%   (Model Lab 2015-2025: {LAB_EXCESS_PCT:+.2f}%)",
            f"  rose                      {shown(summary['rose_share'], '.0%')}",
            f"  beat the other stocks     {summary['beat_others_share']:.0%}",
        ]
        if interval is None:
            lines.append(f"  no interval yet: fewer than {INTERVAL_ENTRY_DAYS} entry days")
        else:
            low, high = interval
            half = (high - low) / 2
            needed = summary["trades"] * (half / LAB_EXCESS_PCT) ** 2
            lines.append(f"  95% interval              [{low:+.2f}%, {high:+.2f}%]")
            if half > LAB_EXCESS_PCT:
                lines.append(f"  This cannot yet tell {LAB_EXCESS_PCT:+.2f}% from zero: at this spread that takes about "
                             f"{needed:,.0f} trades.")
    lines.append(f"Waiting for a result: {len(report['waiting_for_result'])}")
    lines.append(f"Results from before the record began (not counted): {len(report['results_before_the_record'])}")
    lines.append(f"Differences between a signal and its result (not counted): {len(report['differences'])}")
    for item in report["differences"][:20]:
        lines.append(f"  {item['session']} {item['ticker']}: {item['kind']}")
    lines.append(f"Sessions whose second reading listed other signals: {len(report['second_reading_differences'])}")
    for item in report["second_reading_differences"][:20]:
        lines.append(f"  {item['session']} ({item['trigger']}): only on the day {item['only_on_the_day']}, "
                     f"only later {item['only_later']}")
    if report["unusable_documents"]:
        lines.append(f"Records that were not OK (failed or invalid setting): {report['unusable_documents']}")
    return "\n".join(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("paths", nargs="+", type=Path)
    parser.add_argument("--csv", type=Path, help="write the counted trades here")
    parser.add_argument("--json", type=Path, help="write the whole report here")
    parser.add_argument("--include-dry-runs", action="store_true")
    args = parser.parse_args(argv)
    files = record_files(args.paths)
    documents = read_records(path.read_text(encoding="utf-8", errors="replace") for path in files)
    report = evidence(documents, include_dry_runs=args.include_dry_runs)
    interval = day_interval(report["trades"])
    print(f"Files read: {len(files)}, records found: {len(documents)}")
    print(render(report, interval))
    if args.csv is not None and report["trades"]:
        with args.csv.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(report["trades"][0]))
            writer.writeheader()
            writer.writerows(report["trades"])
    if args.json is not None:
        args.json.write_text(json.dumps({**report, "interval_pct": interval}, indent=2, sort_keys=True) + "\n",
                             encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
