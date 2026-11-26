"""G106 A2 offline scorer (Nov 25 2026): how did the OS verticals recorded by horizon actually do?

Reads `OS_HORIZON_EXPRESSION_RECORD` lines from saved Options window logs (plain or .gz; docker timestamps allowed) and
prices each recorded vertical from LATER chain observations (`rt.option_breadth_observations`, kept 14 days) at two
checkpoints: 1 day after the entry cutoff (`1D`) and the recorded horizon (`H`, capped at one minute before the expiry
close). Per leg: the newest observation of the contract at or before the checkpoint (its quote age is reported).

Realized P/L per spread in dollars:
- CONSERVATIVE: exit at long bid - short ask, entry at the recorded conservative debit, 4 x $0.65 fees;
- MID: exit at mid - mid, entry at the recorded mid, no fees.
A checkpoint still in the future is PENDING; a leg without an observation is UNPRICED. The summary groups by tag (NEAR /
W1 / W2 / W3 / MATCHED) and by DTE bucket, beside the model's recorded P/L at the stock level actually reached
(TARGET / FLAT / STOP by nearest).

Read-only: one SELECT per leg and checkpoint in a read-only transaction; nothing is written. Run it against a copy or
with the API role after the session (never in market hours on the live host).

    python -B scripts/score_os_horizon_expressions.py --logs <window logs...> --dsn-file <file> --out <dir> [--now ISO]
"""
from __future__ import annotations

import argparse
import gzip
import json
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the backend folder (run as a script)

EVENT = "OS_HORIZON_EXPRESSION_RECORD"
FEES = 4 * 0.65
MULTIPLIER = 100
_LEG_SQL = (
    "SELECT observed_at,bid,ask,quote_at,underlying_price FROM rt.option_breadth_observations "
    "WHERE session_date BETWEEN %s AND %s AND contract_ticker=%s AND observed_at<=%s "
    "ORDER BY observed_at DESC LIMIT 1"
)


def _open(path: Path):
    return gzip.open(path, "rt", errors="replace") if path.suffix == ".gz" else open(path, errors="replace")


def parse_records(lines) -> list[dict]:
    """The RECORD documents in the lines (pure). A line may carry a docker timestamp before the event."""
    out = []
    for line in lines:
        at = line.find(EVENT + " {")
        if at < 0:
            continue
        try:
            out.append(json.loads(line[at + len(EVENT) + 1:]))
        except ValueError:
            continue
    return out


def expressions(documents) -> list[dict]:
    """One row per recorded vertical (pure): the signal, the entry and the model grid."""
    rows = []
    for document in documents:  # every part of a record carries its own slice of `signals` (and the cutoff)
        cutoff = document.get("cutoff")
        signals = list(document.get("signals") or ())
        for lane_name, lane in (document.get("lanes") or {}).items():  # an older nested form, if any
            signals.extend({**signal, "lane": lane_name} for signal in lane.get("signals") or ())
        for signal in signals:
            for item in signal.get("expressions") or ():
                rows.append({"cutoff": cutoff, "lane": signal.get("lane"), "signal_id": signal.get("signal_id"),
                             "underlyer": signal.get("underlyer"), "direction": signal.get("direction"),
                             "spot": signal.get("spot"), "target": signal.get("target"),
                             "stop": signal.get("stop"), **item})
    return rows


def _time(value: str) -> datetime:
    moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def checkpoints(row: dict) -> dict[str, datetime]:
    from realtime.advanced_options_spread_legs import expiry_close

    close = expiry_close(datetime.fromisoformat(row["expiry"]).date()) - timedelta(minutes=1)
    cutoff = _time(row["cutoff"])
    return {"1D": min(cutoff + timedelta(days=1), close), "H": min(_time(row["horizon_at"]), close)}


def realized(long_quote, short_quote, *, debit: float, mid: float) -> dict:
    """Realized P/L per spread from the two legs' quotes at a checkpoint (pure)."""
    lb, la, sb, sa = (float(long_quote["bid"]), float(long_quote["ask"]), float(short_quote["bid"]),
                      float(short_quote["ask"]))
    conservative = ((lb - sa) - debit) * MULTIPLIER - FEES
    middle = (((lb + la) / 2.0 - (sb + sa) / 2.0) - mid) * MULTIPLIER
    return {"conservative": round(conservative, 1), "mid": round(middle, 1)}


def nearest_scenario(row: dict, level: float | None) -> str | None:
    if level is None:
        return None
    named = {"TARGET": float(row["target"]), "FLAT": float(row["spot"]), "STOP": float(row["stop"])}
    return min(named, key=lambda name: abs(named[name] - level))


def score(rows: list[dict], quote_for, *, now: datetime) -> list[dict]:
    """`quote_for(contract, start, at)` -> dict | None (the newest observation at or before `at`)."""
    scored = []
    for row in rows:
        result = {key: row.get(key) for key in ("cutoff", "lane", "signal_id", "underlyer", "direction", "tags",
                                                 "expiry", "dte", "long", "short", "debit", "mid", "width",
                                                 "rr_expiry", "rr_horizon")}
        start = _time(row["cutoff"]).date()
        for name, at in checkpoints(row).items():
            if at > now:
                result[name] = {"status": "PENDING", "at": at.isoformat()}
                continue
            long_quote, short_quote = quote_for(row["long"], start, at), quote_for(row["short"], start, at)
            if long_quote is None or short_quote is None or None in (
                    long_quote.get("bid"), long_quote.get("ask"), short_quote.get("bid"), short_quote.get("ask")):
                result[name] = {"status": "UNPRICED", "at": at.isoformat()}
                continue
            level = long_quote.get("underlying_price")
            level = None if level is None else float(level)
            scenario = nearest_scenario(row, level)
            model = None
            if scenario is not None:
                model = (row.get("pl") or {}).get(name, [None] * 3)[("TARGET", "FLAT", "STOP").index(scenario)]
            ages = [round((at - _time(quote["observed_at"])).total_seconds() / 60.0, 1)
                    for quote in (long_quote, short_quote)]
            result[name] = {"status": "PRICED", "at": at.isoformat(), "stock": level,
                            "stock_move_pct": None if level is None else round(
                                (level - float(row["spot"])) / float(row["spot"]) * 100.0, 3),
                            "nearest_scenario": scenario, "model_pl": model, "quote_age_min": ages,
                            **realized(long_quote, short_quote, debit=float(row["debit"]), mid=float(row["mid"]))}
        scored.append(result)
    return scored


def summary(scored: list[dict]) -> dict:
    """Per tag and per DTE bucket: priced count, mean / median conservative and mid P/L, win rate (pure)."""
    def bucket(dte):
        return "0-3" if dte <= 3 else "4-8" if dte <= 8 else "9-23" if dte <= 23 else "24+"

    groups: dict[tuple, list[dict]] = defaultdict(list)
    for row in scored:
        for name in ("1D", "H"):
            check = row.get(name) or {}
            if check.get("status") != "PRICED":
                continue
            for tag in row.get("tags") or ():
                groups[("tag", tag, name)].append(check)
            groups[("dte", bucket(int(row.get("dte") or 0)), name)].append(check)
    out = {}
    for (kind, key, name), checks in sorted(groups.items()):
        conservative = [check["conservative"] for check in checks]
        middle = [check["mid"] for check in checks]
        models = [check["model_pl"] for check in checks if check.get("model_pl") is not None]
        out.setdefault(kind, {}).setdefault(key, {})[name] = {
            "n": len(checks), "conservative_mean": round(statistics.fmean(conservative), 1),
            "conservative_median": round(statistics.median(conservative), 1),
            "mid_mean": round(statistics.fmean(middle), 1),
            "win_rate": round(sum(1 for value in conservative if value > 0) / len(conservative), 3),
            "model_mean": None if not models else round(statistics.fmean(models), 1)}
    return out


def _postgres_quote_for(connection):
    cache: dict = {}

    def quote_for(contract: str, start, at: datetime):
        key = (contract, at)
        if key not in cache:
            with connection.cursor() as cursor:
                cursor.execute(_LEG_SQL, (start, at.date(), contract, at))
                row = cursor.fetchone()
            cache[key] = None if row is None else {"observed_at": row[0].isoformat(), "bid": row[1], "ask": row[2],
                                                   "quote_at": None if row[3] is None else row[3].isoformat(),
                                                   "underlying_price": row[4]}
        return cache[key]

    return quote_for


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--logs", nargs="+", required=True, type=Path)
    parser.add_argument("--dsn-file", required=True, type=Path, help="a libpq DSN in a file (never printed)")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--now", help="ISO time treated as now (default: the current UTC time)")
    args = parser.parse_args(argv)
    documents = []
    for path in args.logs:
        with _open(path) as handle:
            documents.extend(parse_records(handle))
    rows = expressions(documents)
    now = _time(args.now) if args.now else datetime.now(timezone.utc)
    import psycopg2

    connection = psycopg2.connect(args.dsn_file.read_text(encoding="utf-8").strip())
    try:
        connection.set_session(readonly=True, autocommit=False)
        scored = score(rows, _postgres_quote_for(connection), now=now)
    finally:
        connection.rollback()
        connection.close()
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "scored.jsonl").write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in scored),
                                           encoding="utf-8")
    result = {"documents": len(documents), "expressions": len(rows), "now": now.isoformat(),
              "summary": summary(scored)}
    (args.out / "summary.json").write_text(json.dumps(result, indent=1, sort_keys=True), encoding="utf-8")
    print(json.dumps({"documents": len(documents), "expressions": len(rows), "out": str(args.out)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
