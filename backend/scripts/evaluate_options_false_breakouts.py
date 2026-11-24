#!/usr/bin/env python3
"""Evaluate G106 S1-FB opening-range and OS-band false breakouts from exported CSV files.

This is an offline, provider-free research tool. It reads finalized five-minute stock bars (and daily bars when the
export carries them) and, optionally, retained option-flow prints. It labels the first breakout per name, day, level
and direction, follows it to the close, scores the S1 signed option flow known at the breakout, evaluates the candidate
alert-guard rules, and writes name-day records, breakout records, a summary and a versioned run record. It never writes
to a database and never publishes an alert.

Bars: the S1 nightly export (`bars5m_<YYYYMMDD>.csv`: ticker, bar_end, open/high/low/close_price, observed_at) or the
SP1 history export (ticker, interval, session_date, bar_end_utc, ..., volume, availability_mode, observed_utc). Rows
with interval `1d` feed the OS band (ATR14); a missing daily bar is rebuilt from that day's complete 5m session.
Volume (history export only) enables the VWAP guards. Sessions run 09:30-16:00 America/New_York (13:00 on half days).
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime import options_alert_outcomes as oao  # noqa: E402
from research.options_false_breakouts import (  # noqa: E402
    DailyBar,
    FalseBreakoutPolicy,
    daily_bar_from_session,
    label_name_day,
    summarize_false_breakouts,
)
from research.options_opening_flow import OpeningFlowPrint, StockBar  # noqa: E402
from scripts.evaluate_options_opening_flow import _prints, _sha256, _truthy, _write  # noqa: E402

UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
RUN_CONTRACT = "g106-false-breakout-run-v1"


def _paths(values) -> list[Path]:
    return [Path(value) for group in values or () for value in group]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bars", nargs="+", action="append", required=True, metavar="CSV")
    parser.add_argument("--prints", nargs="+", action="append", metavar="CSV")
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--sessions", nargs="*", type=date.fromisoformat)
    parser.add_argument("--since", type=date.fromisoformat)
    parser.add_argument("--until", type=date.fromisoformat)
    parser.add_argument("--names", nargs="*")
    parser.add_argument(
        "--flow-sessions-only",
        action="store_true",
        help="label only the sessions that have option prints in --prints",
    )
    return parser.parse_args(argv)


def _moment(raw, utc_column: str, column: str) -> datetime | None:
    naive = str(raw.get(utc_column) or "").strip()
    if naive:
        return oao.parse_ts(naive + "+00:00")
    return oao.parse_ts(raw.get(column))


def _new_york_day(moment: datetime) -> date:
    return (moment - timedelta(seconds=1)).astimezone(NEW_YORK).date()


def _session_clock(session: date, hour: int, minute: int = 0) -> datetime:
    return datetime.combine(session, time(hour, minute), NEW_YORK).astimezone(UTC)


def load_bars(paths: list[Path]) -> tuple[list[StockBar], list[DailyBar]]:
    """Latest final regular-hours raw bar per (name, bar end): live-observed first, then the latest observation."""
    intraday: dict[tuple[str, datetime], tuple[tuple, StockBar]] = {}
    daily: dict[tuple[str, date], tuple[tuple, DailyBar]] = {}
    for path in paths:
        with path.open(newline="", encoding="utf-8-sig") as stream:
            for raw in csv.DictReader(stream):
                if "is_final" in raw and not _truthy(raw.get("is_final")):
                    continue
                if (raw.get("session_scope") or "RTH") != "RTH":
                    continue
                if (raw.get("adjustment_basis") or "RAW_UNADJUSTED") != "RAW_UNADJUSTED":
                    continue
                bar_end = _moment(raw, "bar_end_utc", "bar_end")
                if bar_end is None:
                    continue
                observed = _moment(raw, "observed_utc", "observed_at") or bar_end
                rank = (raw.get("availability_mode") == "LIVE_OBSERVED", observed)
                name = str(raw.get("ticker") or raw.get("underlyer") or "").upper()
                prices = [raw.get(key) for key in ("open_price", "high_price", "low_price", "close_price")]
                if not name or any(value in (None, "") for value in prices[3:]):
                    continue
                opening, high, low, close = (None if value in (None, "") else float(value) for value in prices)
                if (raw.get("interval") or "5m") == "1d":
                    if opening is None or high is None or low is None:
                        continue
                    session = (
                        date.fromisoformat(str(raw["session_date"])[:10])
                        if raw.get("session_date")
                        else _new_york_day(bar_end)
                    )
                    key = (name, session)
                    if key not in daily or rank >= daily[key][0]:
                        daily[key] = (rank, DailyBar(name, session, opening, high, low, close))
                    continue
                if (raw.get("interval") or "5m") != "5m":
                    continue
                volume = raw.get("volume")
                bar = StockBar(
                    name,
                    bar_end,
                    close,
                    open=opening,
                    high=high,
                    low=low,
                    volume=None if volume in (None, "") else float(volume),
                )
                key = (name, bar_end)
                if key not in intraday or rank >= intraday[key][0]:
                    intraday[key] = (rank, bar)
    return [value[1] for value in intraday.values()], [value[1] for value in daily.values()]


def session_close_for(session: date, bars: list[StockBar]) -> datetime:
    """16:00 New York, or 13:00 on a half day (no bar of any name ends after 13:00)."""
    half = _session_clock(session, 13)
    latest = max((bar.bar_end for bar in bars), default=None)
    return half if latest is not None and latest <= half else _session_clock(session, 16)


def main(argv=None) -> int:
    args = parse_args(argv)
    policy = FalseBreakoutPolicy()
    bar_paths, print_paths = _paths(args.bars), _paths(args.prints)
    bars, provider_daily = load_bars(bar_paths)
    prints: list[OpeningFlowPrint] = _prints(print_paths) if print_paths else []
    print_sessions = {item.session_date for item in prints}
    available_from: dict[date, datetime] = {}
    for item in prints:
        if item.retained and (item.session_date not in available_from or item.event_time < available_from[item.session_date]):
            available_from[item.session_date] = item.event_time

    by_session: dict[date, list[StockBar]] = defaultdict(list)
    for bar in bars:
        by_session[_new_york_day(bar.bar_end)].append(bar)
    names = {name.upper() for name in args.names} if args.names else None

    daily: dict[str, dict[date, DailyBar]] = defaultdict(dict)
    for item in provider_daily:
        daily[item.underlyer][item.session_date] = item
    clocks: dict[date, tuple[datetime, datetime]] = {}
    by_name_day: dict[tuple[date, str], list[StockBar]] = defaultdict(list)
    for session, rows in by_session.items():
        clocks[session] = (_session_clock(session, 9, 30), session_close_for(session, rows))
        for bar in rows:
            by_name_day[(session, bar.underlyer)].append(bar)
    for (session, name), rows in by_name_day.items():
        if session in daily[name]:
            continue
        start, end = clocks[session]
        inside = [bar for bar in rows if start < bar.bar_end <= end]
        if len(inside) == int((end - start) / timedelta(minutes=policy.bar_minutes)):
            rebuilt = daily_bar_from_session(inside, session)
            if rebuilt is not None:
                daily[name][session] = rebuilt

    wanted = set(args.sessions or ())
    labels = []
    for (session, name), rows in sorted(by_name_day.items()):
        if wanted and session not in wanted:
            continue
        if args.since and session < args.since or args.until and session > args.until:
            continue
        if names is not None and name not in names:
            continue
        if args.flow_sessions_only and session not in print_sessions:
            continue
        start, end = clocks[session]
        labels.append(
            label_name_day(
                rows,
                session_date=session,
                underlyer=name,
                session_open=start,
                session_close=end,
                daily=daily[name].values(),
                prints=(
                    [item for item in prints if item.session_date == session and item.underlyer.upper() == name]
                    if session in print_sessions
                    else None
                ),
                available_from=available_from.get(session),
                policy=policy,
            )
        )

    args.out_dir.mkdir(parents=True, exist_ok=True)
    summary = summarize_false_breakouts(labels, policy)
    run = {
        "contract": RUN_CONTRACT,
        "generated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "policy": policy.identity(),
        "policy_sha256": policy.sha256,
        "inputs": {
            "bars": [{"path": str(path), "sha256": _sha256(path)} for path in bar_paths],
            "prints": [{"path": str(path), "sha256": _sha256(path)} for path in print_paths],
        },
        "sessions": sorted({item.session_date.isoformat() for item in labels}),
        "sessions_with_prints": sorted(day.isoformat() for day in print_sessions if day in {i.session_date for i in labels}),
        "name_days": len(labels),
        "breakouts": summary["breakouts"],
        "execution_permission": False,
    }
    _write(
        args.out_dir / "name_days.jsonl",
        "".join(json.dumps(item.record(), sort_keys=True) + "\n" for item in labels),
    )
    _write(
        args.out_dir / "breakouts.jsonl",
        "".join(json.dumps(row.record(), sort_keys=True) + "\n" for item in labels for row in item.breakouts),
    )
    _write(args.out_dir / "summary.json", json.dumps(summary, indent=1, sort_keys=True))
    _write(args.out_dir / "run.json", json.dumps(run, indent=1, sort_keys=True))
    print(
        f"S1-FB sessions={summary['sessions']} name_days={summary['name_days']} "
        f"labeled={summary['name_days_labeled']} with_prints={summary['name_days_with_prints']} "
        f"breakouts={summary['breakouts']} out={args.out_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
