"""G106 RB12 (W10): replay the REST trade side on a recorded session. READ ONLY (stored rows; no provider, no write).

For every committed trade-pass batch of the session, in order: the eligible executions it saw first, sided exactly as
the RECORD step does in the scheduler (`options_rest_trade_side.read_batch_cursor` + `side_trades`: stored stream
prints, stream quotes, chain snapshots, X5 cutoff quotes; the journal is not in the copies and no `/v3/quotes` request
is made, so the large prints it would ask for are only counted). Then, where a stored stream print is the same
execution (contract, sequence number, SIP millisecond), the agreement of the REST side with the streamed aggressor:
- `journal_proxy`: the REST rule on the print's own streamed NBBO (the quote the journal holds at the trade): what the
  design's journal source would give on bound contracts;
- `independent`: the REST rule on the quotes a copy can give without that print (chain snapshot, X5 cutoff quote).
By name and size bucket. Also the share of the eligible trades on contracts with streamed quotes in that batch (the
journal source's reach) and the large prints `/v3/quotes` would be asked for per window.

    python -B scripts/replay_options_rest_trade_side.py --dsn-file <app dsn> --session 2026-12-01 [--max-batches N]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date
from decimal import Decimal
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from realtime.options_rest_trade_side import (  # noqa: E402
    SOURCE_CHAIN, SOURCE_CUTOFF, SOURCE_JOURNAL, SOURCE_STREAM_PRINT, SideResult, SourceQuote, best_quote,
    classify_trade, condition_verdicts, large_print_requests, read_batch_cursor, side_trades, size_bucket, summarize,
)

SIDED = ("AT_OR_ABOVE_ASK", "AT_OR_BELOW_BID", "INSIDE_SPREAD")
BOUGHT_SOLD = {"AT_OR_ABOVE_ASK": "BOUGHT", "AT_OR_BELOW_BID": "SOLD"}


def _agreement() -> dict:
    return {"matched": 0, "stream_sided": 0, "rest_sided": 0, "both_sided": 0, "same_class": 0,
            "stream_tide": 0, "rest_tide": 0, "tide_both": 0, "tide_same": 0, "tide_opposite": 0}


def _compare(table: dict, stream_class: str, rest: SideResult) -> None:
    table["matched"] += 1
    stream_sided, rest_sided = stream_class in SIDED, rest.side_class in SIDED
    table["stream_sided"] += stream_sided
    table["rest_sided"] += rest_sided
    if stream_sided and rest_sided:
        table["both_sided"] += 1
        table["same_class"] += stream_class == rest.side_class
    stream_tide, rest_tide = BOUGHT_SOLD.get(stream_class), BOUGHT_SOLD.get(rest.side_class)
    table["stream_tide"] += stream_tide is not None
    table["rest_tide"] += rest_tide is not None
    if stream_tide and rest_tide:
        table["tide_both"] += 1
        table["tide_same"] += stream_tide == rest_tide
        table["tide_opposite"] += stream_tide != rest_tide


def _rates(table: dict) -> dict:
    out = dict(table)
    out["class_agreement"] = None if not table["both_sided"] else round(table["same_class"] / table["both_sided"], 4)
    out["tide_agreement"] = None if not table["tide_both"] else round(table["tide_same"] / table["tide_both"], 4)
    out["rest_coverage_of_stream_sided"] = (None if not table["stream_sided"]
                                            else round(table["rest_sided"] / table["matched"], 4))
    return out


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn-file", required=True)
    parser.add_argument("--role", default=os.environ.get("REALTIME_V2_ROLE_PREFIX", "stocks_realtime_v2") + "_app")
    parser.add_argument("--session", required=True)
    parser.add_argument("--max-batches", type=int, default=None)
    args = parser.parse_args(argv)

    import psycopg2
    from psycopg2 import sql

    started = time.monotonic()
    session_date = date.fromisoformat(args.session)
    verdicts = condition_verdicts()
    all_results: list = []
    agreement = {"journal_proxy": _agreement(), "independent": _agreement()}
    by_name: dict[str, dict] = {}
    by_size: dict[str, dict] = {}
    journal_reach = {"trades": 0, "premium": Decimal(0), "eligible": 0, "eligible_premium": Decimal(0)}
    large = {"windows": 0, "requests": 0, "max_per_window": 0, "premium": Decimal(0)}
    batches_read, truncated, read_ms, not_eligible = 0, 0, 0.0, {}
    examples = []
    connection = psycopg2.connect(Path(args.dsn_file).read_text(encoding="utf-8").strip())
    try:
        connection.set_session(readonly=True, autocommit=False)
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(args.role)))
            cursor.execute("SET LOCAL statement_timeout = '600s'")
            cursor.execute("SELECT batch_sequence FROM rt.option_rest_trade_batches WHERE session_date=%s "
                           "ORDER BY batch_sequence", (session_date,))
            sequences = [int(row[0]) for row in cursor.fetchall()][: args.max_batches]
            for sequence in sequences:
                read = read_batch_cursor(cursor, session_date=session_date, batch_sequence=sequence)
                batches_read += 1
                truncated += read.truncated
                read_ms += read.read_ms
                for key, value in read.not_eligible.items():
                    if key != "_sources":
                        not_eligible[key] = not_eligible.get(key, 0) + value
                    else:
                        not_eligible.setdefault("_sources", {}).update(value)
                results = side_trades(read.trades, read.book, verdicts=verdicts, stream=read.stream)
                all_results.extend(results)
                wanted = large_print_requests(results)
                large["windows"] += 1
                large["requests"] += len(wanted)
                large["max_per_window"] = max(large["max_per_window"], len(wanted))
                large["premium"] += sum((trade.premium for trade in wanted), Decimal(0))
                cursor.execute("SELECT contract_ticker FROM rt.option_contract_activity WHERE session_date=%s AND "
                               "batch_sequence=%s AND 'STREAM_QUOTES'=ANY(capabilities)", (session_date, sequence))
                quoted = {row[0] for row in cursor.fetchall()}
                for trade in read.trades:
                    journal_reach["eligible"] += 1
                    journal_reach["eligible_premium"] += trade.premium
                    if trade.contract_ticker in quoted:
                        journal_reach["trades"] += 1
                        journal_reach["premium"] += trade.premium
                for result in results:
                    if result.source != SOURCE_STREAM_PRINT:
                        continue
                    trade = result.trade
                    _ms, stream = read.stream[(trade.contract_ticker, trade.sequence_number)]
                    verdict = verdicts(trade.conditions)
                    proxy = classify_trade(trade, None if stream.quote_time_ns is None or stream.bid is None
                                           or stream.ask is None else SourceQuote(
                                               SOURCE_JOURNAL, stream.quote_time_ns, stream.bid, stream.ask),
                                           verdict=verdict)
                    other = classify_trade(trade, best_quote(read.book, trade, (SOURCE_CHAIN, SOURCE_CUTOFF)),
                                           verdict=verdict)
                    _compare(agreement["journal_proxy"], stream.side_class, proxy)
                    _compare(agreement["independent"], stream.side_class, other)
                    for table, key in ((by_name, trade.underlying), (by_size, size_bucket(trade.size))):
                        entry = table.setdefault(key, {"journal_proxy": _agreement(), "independent": _agreement()})
                        _compare(entry["journal_proxy"], stream.side_class, proxy)
                        _compare(entry["independent"], stream.side_class, other)
                    if proxy.side_class != stream.side_class and len(examples) < 15:
                        examples.append({"contract": trade.contract_ticker, "sequence": trade.sequence_number,
                                         "price": str(trade.price), "bid": str(stream.bid), "ask": str(stream.ask),
                                         "stream": [stream.side_class, stream.confidence],
                                         "rest_proxy": [proxy.side_class, proxy.confidence, proxy.quote_age_ms]})
        connection.rollback()
    finally:
        connection.close()
    summary = summarize(all_results)
    report = {
        "session": args.session, "batches": batches_read, "truncated_batches": truncated,
        "read_seconds": round(read_ms / 1000, 1), "not_eligible": not_eligible,
        "summary": summary,
        "journal_reach": {**{key: (str(value.quantize(Decimal("0.01"))) if isinstance(value, Decimal) else value)
                             for key, value in journal_reach.items()},
                          "trade_share": None if not journal_reach["eligible"] else round(
                              journal_reach["trades"] / journal_reach["eligible"], 4),
                          "premium_share": None if not journal_reach["eligible_premium"] else round(
                              float(journal_reach["premium"] / journal_reach["eligible_premium"]), 4)},
        "large_prints_rest_quotes": {**large, "premium": str(large["premium"].quantize(Decimal("0.01")))},
        "agreement": {name: _rates(table) for name, table in agreement.items()},
        "agreement_by_name": {name: {kind: _rates(table) for kind, table in values.items()}
                              for name, values in sorted(by_name.items())},
        "agreement_by_size": {name: {kind: _rates(table) for kind, table in values.items()}
                              for name, values in sorted(by_size.items())},
        "proxy_disagreements": examples,
        "seconds": round(time.monotonic() - started, 1),
    }
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
