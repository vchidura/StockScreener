#!/usr/bin/env python3
"""Evaluate G106 S1 opening signed option flow from exported CSV files.

This is an offline, provider-free research tool. It reads retained option-flow
prints and finalized five-minute stock bars, then writes observations, stock
outcomes, a compact summary, and a versioned run record. It never writes to a
database and never publishes an alert.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime import options_alert_outcomes as oao  # noqa: E402
from research.options_opening_flow import (  # noqa: E402
    OpeningFlowPolicy,
    OpeningFlowPrint,
    StockBar,
    score_opening_flow,
    stock_outcome,
    summarize_opening_flow,
)

UTC = timezone.utc


def _paths(values) -> list[Path]:
    return [Path(value) for group in values for value in group]


def _hhmm(value: str) -> timedelta:
    try:
        hour, minute = (int(item) for item in value.split(":"))
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError("time must be HH:MM") from None
    if not 0 <= hour <= 23 or not 0 <= minute <= 59:
        raise argparse.ArgumentTypeError("time must be HH:MM")
    return timedelta(hours=hour, minutes=minute)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prints", nargs="+", action="append", required=True, metavar="CSV")
    parser.add_argument("--bars", nargs="+", action="append", required=True, metavar="CSV")
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--sessions", nargs="*", type=date.fromisoformat)
    parser.add_argument("--open-utc", type=_hhmm, default=_hhmm("14:30"))
    parser.add_argument("--close-utc", type=_hhmm, default=_hhmm("21:00"))
    parser.add_argument("--window-minutes", type=int, default=30)
    parser.add_argument("--minimum-classified-premium", type=float, default=100_000)
    parser.add_argument("--minimum-absolute-score", type=float, default=0.30)
    parser.add_argument("--minimum-classified-share", type=float, default=0.25)
    parser.add_argument("--exclude-zero-dte", action="store_true")
    return parser.parse_args(argv)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _truthy(value) -> bool:
    return str(value or "").strip().lower() in ("1", "t", "true", "y", "yes")


def _prints(paths: list[Path]) -> list[OpeningFlowPrint]:
    rows = []
    for path in paths:
        with path.open(newline="", encoding="utf-8-sig") as stream:
            for raw in csv.DictReader(stream):
                parsed = oao.parse_contract_ticker(str(raw.get("contract_ticker") or "").upper())
                if parsed is None:
                    continue
                event_time = oao.parse_ts(raw.get("event_time"))
                if event_time is None:
                    continue
                rows.append(
                    OpeningFlowPrint(
                        event_id=str(raw.get("event_id") or (
                            raw.get("event_time"),
                            raw.get("contract_ticker"),
                            raw.get("price"),
                            raw.get("size"),
                        )),
                        session_date=date.fromisoformat(str(raw["session_date"])[:10]),
                        event_time=event_time,
                        underlyer=str(raw.get("underlyer") or parsed["root"]).upper(),
                        contract_ticker=str(raw["contract_ticker"]).upper(),
                        contract_type=parsed["contract_type"],
                        expiration_date=parsed["expiration_date"],
                        premium=float(raw.get("premium") or 0),
                        size=int(float(raw.get("size") or 0)),
                        trade_treatment=str(raw.get("trade_treatment") or ""),
                        revision=int(raw.get("revision") or 0),
                        is_multi_leg=_truthy(raw.get("is_multi_leg")),
                        side_class=str(raw.get("side_class") or ""),
                        side_confidence=str(raw.get("side_confidence") or ""),
                    )
                )
    return rows


def _bars(paths: list[Path]) -> list[StockBar]:
    latest: dict[tuple[str, datetime], tuple[datetime, StockBar]] = {}
    for path in paths:
        with path.open(newline="", encoding="utf-8-sig") as stream:
            for raw in csv.DictReader(stream):
                bar_end = oao.parse_ts(raw.get("bar_end"))
                if bar_end is None:
                    continue
                observed = oao.parse_ts(raw.get("observed_at")) or bar_end
                opening = raw.get("open_price")
                bar = StockBar(
                    underlyer=str(raw.get("ticker") or raw.get("underlyer") or "").upper(),
                    bar_end=bar_end,
                    close=float(raw["close_price"]),
                    open=None if opening in (None, "") else float(opening),
                )
                key = (bar.underlyer, bar.bar_end)
                if key not in latest or observed >= latest[key][0]:
                    latest[key] = (observed, bar)
    return [value[1] for value in latest.values()]


def _write(path: Path, text: str) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(text, encoding="utf-8", newline="\n")
    os.replace(temporary, path)


def main(argv=None) -> int:
    args = parse_args(argv)
    print_paths, bar_paths = _paths(args.prints), _paths(args.bars)
    prints, bars = _prints(print_paths), _bars(bar_paths)
    sessions = set(args.sessions or (item.session_date for item in prints))
    policy = OpeningFlowPolicy(
        window_minutes=args.window_minutes,
        minimum_classified_premium=args.minimum_classified_premium,
        minimum_absolute_score=args.minimum_absolute_score,
        minimum_classified_share=args.minimum_classified_share,
        include_zero_dte=not args.exclude_zero_dte,
    )
    first_by_session: dict[date, datetime] = {}
    for item in prints:
        if not item.retained:
            continue
        first = first_by_session.get(item.session_date)
        if first is None or item.event_time < first:
            first_by_session[item.session_date] = item.event_time
    by_day: dict[tuple[date, str], list[OpeningFlowPrint]] = defaultdict(list)
    for item in prints:
        if item.session_date in sessions:
            by_day[(item.session_date, item.underlyer.upper())].append(item)
    bars_by_day: dict[tuple[date, str], list[StockBar]] = defaultdict(list)
    for bar in bars:
        bars_by_day[(bar.bar_end.date(), bar.underlyer.upper())].append(bar)

    observations = []
    outcomes = []
    for (session, underlyer), items in sorted(by_day.items()):
        session_open = datetime.combine(session, datetime.min.time(), UTC) + args.open_utc
        session_close = datetime.combine(session, datetime.min.time(), UTC) + args.close_utc
        observation = score_opening_flow(
            items,
            session_date=session,
            underlyer=underlyer,
            session_open=session_open,
            available_from=first_by_session.get(session),
            policy=policy,
        )
        observations.append(observation)
        outcomes.append(
            stock_outcome(
                observation,
                bars_by_day.get((session, underlyer), ()),
                session_close=session_close,
            )
        )

    args.out_dir.mkdir(parents=True, exist_ok=True)
    summary = summarize_opening_flow(observations, outcomes)
    run = {
        "contract": "g106-opening-flow-run-v1",
        "generated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "policy": policy.identity(),
        "policy_sha256": policy.sha256,
        "inputs": {
            "prints": [{"path": str(path), "sha256": _sha256(path)} for path in print_paths],
            "bars": [{"path": str(path), "sha256": _sha256(path)} for path in bar_paths],
        },
        "sessions": sorted(day.isoformat() for day in sessions),
        "observations": len(observations),
        "execution_permission": False,
    }
    _write(
        args.out_dir / "observations.jsonl",
        "".join(json.dumps(item.record(), sort_keys=True) + "\n" for item in observations),
    )
    _write(
        args.out_dir / "stock_outcomes.jsonl",
        "".join(json.dumps(item, sort_keys=True) + "\n" for item in outcomes),
    )
    _write(args.out_dir / "summary.json", json.dumps(summary, indent=1, sort_keys=True))
    _write(args.out_dir / "run.json", json.dumps(run, indent=1, sort_keys=True))
    print(
        f"S1 sessions={summary['sessions']} name_days={summary['name_days']} "
        f"candidates={summary['research_candidates']} out={args.out_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
