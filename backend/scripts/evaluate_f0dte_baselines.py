#!/usr/bin/env python3
"""Evaluate G106 SP6 matched baselines for stored F0DTE alerts.

Inputs are exported alerts, saved option-chain captures, and finalized five-
minute stock bars. Outputs are offline JSONL comparisons and a summary. The
tool performs no database or provider access and never changes F0DTE behavior.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from collections import defaultdict
from datetime import date, datetime, timezone
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime import options_alert_execution as oae  # noqa: E402
from realtime import options_alert_outcomes as oao  # noqa: E402
from research.f0dte_baselines import (  # noqa: E402
    ChainSnapshot,
    F0DTEBaselinePolicy,
    compare_f0dte_alert,
    select_matched_contract,
    summarize_sp6,
)
from research.options_opening_flow import StockBar  # noqa: E402

UTC = timezone.utc


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    parser.add_argument("--alerts-file", type=Path, required=True)
    parser.add_argument("--chain-dir", type=Path, action="append", default=[])
    parser.add_argument("--chain-file", type=Path, action="append", default=[])
    parser.add_argument("--marks-file", type=Path, action="append", default=[])
    parser.add_argument("--bars-file", type=Path, action="append", required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--no-calendar", action="store_true")
    parser.add_argument("--close", type=oao.parse_ts)
    parser.add_argument("--horizons", default="15,30,45")
    parser.add_argument("--fee-per-contract", type=float, default=0.65)
    parser.add_argument("--slippage-spread-fraction", type=float, default=0.0)
    parser.add_argument("--preferred-delta-distance", type=float, default=0.05)
    parser.add_argument("--maximum-delta-distance", type=float, default=0.10)
    parser.add_argument("--minimum-open-interest", type=int, default=100)
    parser.add_argument("--minimum-day-volume", type=int, default=100)
    args = parser.parse_args(argv)
    if not args.chain_dir and not args.chain_file:
        parser.error("at least one --chain-dir or --chain-file is required")
    try:
        args.horizons = tuple(int(value) for value in args.horizons.split(",") if value.strip())
    except ValueError:
        parser.error("--horizons must be comma-separated positive integers")
    return args


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _calendar(disabled: bool):
    if disabled:
        return None
    from options.calendar import OptionExchangeCalendar

    return OptionExchangeCalendar()


def _chain_paths(args, roots: set[str]) -> list[Path]:
    paths = list(args.chain_file)
    for directory in args.chain_dir:
        for path in oao.chain_capture_files(directory):
            stem = path.name.split(".", 1)[0].upper()
            if not stem.isupper() or stem in roots:
                paths.append(path)
    return sorted(set(paths))


def _alerts(path: Path, session_date: date) -> list[oao.OptionAlert]:
    rows = oao.read_rows(path)
    records = [
        row["doc"]
        for row in rows
        if row.get("tag") == "F0DTE_ALERT_RECORD" and isinstance(row.get("doc"), dict)
    ]
    if not records:
        return oao.alerts_from_rows(
            rows,
            session_date=session_date,
            detectors=("F0DTE",),
            signal_ids=True,
        )
    alerts = []
    for document in records:
        triggered = oao.parse_ts(document.get("cutoff"))
        deadline = oao.parse_ts(document.get("exit_deadline"))
        parsed = oao.parse_contract_ticker(str(document.get("contract_ticker") or "").upper())
        if triggered is None or deadline is None or parsed is None:
            continue
        entry = float(document["entry_limit"])
        ticker = str(document["contract_ticker"]).upper()
        window_start = str(document.get("window_start") or "")
        alerts.append(
            oao.OptionAlert(
                alert_id=str(document.get("event_id") or document.get("candidate_id") or ticker),
                event_id=str(document.get("event_id") or "") or None,
                session_date=session_date,
                detector="F0DTE",
                underlyer=str(document.get("underlyer") or parsed["root"]).upper(),
                direction=int(document["direction"]),
                triggered_at=triggered,
                market_data_time=triggered,
                exit_deadline=deadline,
                legs=(
                    oao.Leg(
                        0,
                        "BUY",
                        1,
                        100,
                        ticker,
                        None,
                        parsed["contract_type"],
                        parsed["strike"],
                        parsed["expiration_date"],
                        entry,
                    ),
                ),
                structure_type=str(document.get("structure_type") or f"LONG_{parsed['contract_type']}"),
                capital_at_risk=entry * 100,
                candidate_id=str(document.get("candidate_id") or "") or None,
                signal={
                    "kind": "F0DTE_WINDOW",
                    "id": f"{ticker}@{window_start or triggered.isoformat()}",
                    "at": window_start or triggered.isoformat(),
                    "delta": document.get("delta"),
                    "entry_bid": document.get("bid"),
                    "entry_ask": document.get("ask"),
                },
            )
        )
    return alerts


def _bars(paths: list[Path]) -> list[StockBar]:
    latest: dict[tuple[str, datetime], tuple[datetime, StockBar]] = {}
    for path in paths:
        with path.open(newline="", encoding="utf-8-sig") as stream:
            for raw in csv.DictReader(stream):
                end = oao.parse_ts(raw.get("bar_end"))
                if end is None:
                    continue
                observed = oao.parse_ts(raw.get("observed_at")) or end
                bar = StockBar(
                    underlyer=str(raw.get("ticker") or raw.get("underlyer") or "").upper(),
                    bar_end=end,
                    close=float(raw["close_price"]),
                    open=None if raw.get("open_price") in (None, "") else float(raw["open_price"]),
                )
                key = (bar.underlyer, bar.bar_end)
                if key not in latest or observed >= latest[key][0]:
                    latest[key] = (observed, bar)
    rows = [row[1] for row in latest.values()]
    # Retained EOD exports commonly contain 1m bars. SP6's stock baseline is
    # explicitly five-minute, so aggregate those inputs before comparison.
    minute_rows = [row for row in rows if row.bar_end.second == 0]
    by_bucket: dict[tuple[str, datetime], list[StockBar]] = defaultdict(list)
    for row in minute_rows:
        seconds = int(row.bar_end.timestamp())
        bucket = datetime.fromtimestamp(((seconds - 1) // 300 + 1) * 300, UTC)
        by_bucket[(row.underlyer, bucket)].append(row)
    aggregated = []
    for (underlyer, bucket), members in sorted(by_bucket.items()):
        ordered = sorted(members, key=lambda row: row.bar_end)
        # An already-final 5m row is alone at its boundary and must not be
        # altered. A true 1m export contributes several rows to the bucket.
        if len(ordered) == 1:
            aggregated.append(ordered[0])
            continue
        opening = next((row.open for row in ordered if row.open is not None), None)
        aggregated.append(StockBar(underlyer, bucket, ordered[-1].close, opening))
    return aggregated


def _write(path: Path, text: str) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(text, encoding="utf-8", newline="\n")
    os.replace(temporary, path)


def main(argv=None) -> int:
    args = parse_args(argv)
    alerts = _alerts(args.alerts_file, args.session_date)
    roots = {alert.underlyer.upper() for alert in alerts}
    chain_paths = _chain_paths(args, roots)
    chain_rows = []
    snapshots = []
    for path in chain_paths:
        rows = oao.read_rows(path)
        for row in rows:
            name = str(row.get("underlying", row.get("underlyer")) or "").upper()
            if name not in roots:
                continue
            chain_rows.append(row)
            snapshot = ChainSnapshot.from_mapping(row)
            if snapshot is not None:
                snapshots.append(snapshot)

    baseline_policy = F0DTEBaselinePolicy(
        preferred_delta_distance=args.preferred_delta_distance,
        maximum_delta_distance=args.maximum_delta_distance,
        minimum_open_interest=args.minimum_open_interest,
        minimum_day_volume=args.minimum_day_volume,
    )
    wanted = oao.alert_tickers(alerts)
    for alert in alerts:
        selection = select_matched_contract(alert, snapshots, policy=baseline_policy)
        if selection.matched is not None:
            wanted.add(selection.matched.contract_ticker)
    quotes = oao.chain_quotes_from_rows(
        (row for row in chain_rows if str(row.get("contract_ticker") or "").upper() in wanted),
        origin="sp6-chain",
        tickers=wanted,
        session_date=args.session_date,
    )
    for alert in alerts:
        signal = alert.signal or {}
        bid, ask = signal.get("entry_bid"), signal.get("entry_ask")
        if bid not in (None, "") and ask not in (None, ""):
            quotes.append(
                oao.Quote(
                    alert.legs[0].contract_ticker,
                    alert.t0,
                    alert.t0,
                    float(bid),
                    float(ask),
                    oao.SOURCE_MARK,
                    ref="F0DTE_ALERT_RECORD",
                )
            )
    for path in args.marks_file:
        quotes += oao.mark_quotes_from_rows(oao.read_rows(path), tickers=wanted)
    bars = _bars(args.bars_file)
    clock = oao.session_clock(
        args.session_date,
        _calendar(args.no_calendar),
        close_override=args.close,
    )
    outcome_policy = oao.OutcomePolicy(
        horizons_min=args.horizons,
        source_order=(oao.SOURCE_MARK, oao.SOURCE_CHAIN),
    )
    execution_policy = oae.ExecutionPolicy(
        fee_per_contract=args.fee_per_contract,
        slippage_spread_fraction=args.slippage_spread_fraction,
    )
    book = oao.QuoteBook(quotes)
    comparisons = [
        compare_f0dte_alert(
            alert,
            snapshots,
            book,
            bars,
            clock=clock,
            baseline_policy=baseline_policy,
            outcome_policy=outcome_policy,
            execution_policy=execution_policy,
        )
        for alert in alerts
    ]
    summary = summarize_sp6(comparisons)
    run = {
        "contract": "g106-f0dte-sp6-run-v1",
        "generated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "session_date": args.session_date.isoformat(),
        "alerts_file": {"path": str(args.alerts_file), "sha256": _sha256(args.alerts_file)},
        "chain_files": [
            {"path": str(path), "sha256": _sha256(path)}
            for path in chain_paths
        ],
        "bars_files": [
            {"path": str(path), "sha256": _sha256(path)}
            for path in args.bars_file
        ],
        "marks_files": [
            {"path": str(path), "sha256": _sha256(path)}
            for path in args.marks_file
        ],
        "baseline_policy": baseline_policy.identity(),
        "baseline_policy_sha256": baseline_policy.sha256,
        "outcome_policy": outcome_policy.identity(),
        "outcome_policy_sha256": outcome_policy.sha256,
        "execution_policy": execution_policy.identity(),
        "execution_policy_sha256": execution_policy.sha256,
        "alerts": len(comparisons),
        "execution_permission": False,
    }
    args.out_dir.mkdir(parents=True, exist_ok=True)
    _write(
        args.out_dir / "comparisons.jsonl",
        "".join(json.dumps(row, sort_keys=True, allow_nan=False) + "\n" for row in comparisons),
    )
    _write(args.out_dir / "summary.json", json.dumps(summary, indent=1, sort_keys=True, allow_nan=False))
    _write(args.out_dir / "run.json", json.dumps(run, indent=1, sort_keys=True))
    print(
        f"SP6 session={args.session_date} alerts={summary['alerts']} matched={summary['matched']} "
        f"out={args.out_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
