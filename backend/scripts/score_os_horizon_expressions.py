"""G106 A2 offline scorer (Nov 25 2026; v2 Nov 26): how did the OS verticals recorded by horizon do, by later quotes?

Reads `OS_HORIZON_EXPRESSION_RECORD` lines from saved Options window logs (plain or .gz; docker timestamps allowed) and
prices each recorded vertical from LATER chain observations (`rt.option_breadth_observations`, kept 14 days) at the
checkpoints the record carries (S1 / S5 / H: exchange sessions after entry, requested and effective times, clipped to
the expiry close). A checkpoint marked `duplicate_of` an earlier one is not scored again (not an independent outcome).

Per leg: the newest observation whose quote time (`quote_at`, market time) and observation time are both at or before
the checkpoint. A package is PRICED only when both legs have a two-sided quote (bid > 0, ask >= bid), each quote is at
most `--max-quote-age` seconds old at the checkpoint (by `quote_at`), and the two quote times are at most
`--max-leg-skew` seconds apart. Otherwise UNPRICED with its reasons (LEG_MISSING, NOT_TWO_SIDED, QUOTE_TIME_MISSING,
QUOTE_STALE, LEG_SKEW); unpriced checkpoints are counted beside, never in, the priced statistics. A checkpoint still in
the future is PENDING. The same expression recorded twice (a window service restart re-records the session's signals)
is scored once, from its earliest entry (`expression_id`).

Quote-based P/L per spread in dollars (estimates from quotes, not fills; kept separate):
- CONSERVATIVE: exit at long bid - short ask, entry at the recorded conservative debit, 4 x $0.65 fees;
- MID: exit at mid - mid, entry at the recorded mid, no fees.
The summary groups by tag (NEAR / W1 / W2 / W3 / MATCHED) and by DTE bucket, beside the model's recorded indicative
P/L at the stock level actually reached (TARGET / FLAT / STOP by nearest).

Read-only: one SELECT per leg and checkpoint in a read-only transaction; nothing is written. Run it against a copy or
with the API role after the session (never in market hours on the live host).

    python -B scripts/score_os_horizon_expressions.py --logs <window logs...> --dsn-file <file> --out <dir> [--now ISO]
        [--max-quote-age 600] [--max-leg-skew 120]
"""
from __future__ import annotations

import argparse
import gzip
import json
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the backend folder (run as a script)

EVENT = "OS_HORIZON_EXPRESSION_RECORD"
FEES = 4 * 0.65
MULTIPLIER = 100
MAX_QUOTE_AGE_S = 600
MAX_LEG_SKEW_S = 120
CHECKPOINT_ORDER = ("S1", "S5", "H")
_LEG_SQL = (
    "SELECT observed_at,bid,ask,quote_at,underlying_price FROM rt.option_breadth_observations "
    "WHERE session_date BETWEEN %s AND %s AND contract_ticker=%s AND observed_at<=%s AND quote_at<=%s "
    "ORDER BY quote_at DESC, observed_at DESC LIMIT 1"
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
    """One row per recorded vertical (pure), each expression once: the earliest cutoff wins when a restart (or a part
    read twice) recorded the same `expression_id` again."""
    rows: dict[str, dict] = {}
    unnamed = []
    for document in documents:  # every part of a record carries its own slice of `signals` (and the cutoff)
        cutoff = document.get("cutoff")
        signals = list(document.get("signals") or ())
        for lane_name, lane in (document.get("lanes") or {}).items():  # an older nested form, if any
            signals.extend({**signal, "lane": lane_name} for signal in lane.get("signals") or ())
        for signal in signals:
            for item in signal.get("expressions") or ():
                row = {"cutoff": cutoff, "lane": signal.get("lane"), "signal_id": signal.get("signal_id"),
                       "underlyer": signal.get("underlyer"), "direction": signal.get("direction"),
                       "spot": signal.get("spot"), "target": signal.get("target"),
                       "stop": signal.get("stop"), **item}
                key = item.get("expression_id")
                if key is None:
                    unnamed.append(row)
                elif key not in rows or _time(cutoff) < _time(rows[key]["cutoff"]):
                    rows[key] = row
    return [*rows.values(), *unnamed]


def _time(value: str) -> datetime:
    moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def checkpoints(row: dict) -> dict[str, dict]:
    """The record's checkpoints to score: {label: {"at": effective, "requested", "clipped"}} without duplicates (a
    v1 record without `checkpoints` is not scored: its offsets were calendar days)."""
    out = {}
    for label in CHECKPOINT_ORDER:
        point = (row.get("checkpoints") or {}).get(label)
        if not point or point.get("duplicate_of"):
            continue
        out[label] = {"at": _time(point["effective"]), "requested": point.get("requested"),
                      "clipped_to_expiry": bool(point.get("clipped_to_expiry"))}
    return out


def leg_problems(long_quote, short_quote, *, at: datetime, max_quote_age_s: float, max_leg_skew_s: float) -> list[str]:
    """Why a package cannot be priced at `at` from these two quotes (pure); [] = priceable."""
    problems = []
    times = []
    for name, quote in (("LONG", long_quote), ("SHORT", short_quote)):
        if quote is None:
            problems.append(f"LEG_MISSING:{name}")
            continue
        bid, ask = quote.get("bid"), quote.get("ask")
        if bid is None or ask is None or not float(bid) > 0 or float(ask) < float(bid):
            problems.append(f"NOT_TWO_SIDED:{name}")
        if quote.get("quote_at") is None:
            problems.append(f"QUOTE_TIME_MISSING:{name}")
            continue
        quoted = _time(quote["quote_at"])
        if quoted > at or (quote.get("observed_at") is not None and _time(quote["observed_at"]) > at):
            problems.append(f"QUOTE_AFTER_CHECKPOINT:{name}")
        elif (at - quoted).total_seconds() > max_quote_age_s:
            problems.append(f"QUOTE_STALE:{name}")
        times.append(quoted)
    if len(times) == 2 and abs((times[0] - times[1]).total_seconds()) > max_leg_skew_s:
        problems.append("LEG_SKEW")
    return problems


def realized(long_quote, short_quote, *, debit: float, mid: float) -> dict:
    """Quote-based P/L per spread at a checkpoint (pure): conservative and mid, kept apart."""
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


def score(rows: list[dict], quote_for, *, now: datetime, max_quote_age_s: float = MAX_QUOTE_AGE_S,
          max_leg_skew_s: float = MAX_LEG_SKEW_S) -> list[dict]:
    """`quote_for(contract, start, at)` -> dict | None: the newest observation with quote_at and observed_at <= `at`."""
    scored = []
    for row in rows:
        result = {key: row.get(key) for key in ("expression_id", "cutoff", "lane", "signal_id", "underlyer",
                                                 "direction", "tags", "expiry", "dte", "long", "short", "debit",
                                                 "mid", "width", "rr_expiry", "rr_horizon")}
        result["basis"] = "QUOTE_BASED_ESTIMATE_NOT_FILLS"
        start = _time(row["cutoff"]).date()
        points = checkpoints(row)
        if not points:
            result["status"] = "NOT_SCORABLE_V1_RECORD"
        for name, point in points.items():
            at = point["at"]
            base = {"at": at.isoformat(), "requested": point["requested"],
                    "clipped_to_expiry": point["clipped_to_expiry"]}
            if at > now:
                result[name] = {**base, "status": "PENDING"}
                continue
            long_quote, short_quote = quote_for(row["long"], start, at), quote_for(row["short"], start, at)
            problems = leg_problems(long_quote, short_quote, at=at, max_quote_age_s=max_quote_age_s,
                                    max_leg_skew_s=max_leg_skew_s)
            if problems:
                result[name] = {**base, "status": "UNPRICED", "reasons": problems}
                continue
            level = long_quote.get("underlying_price")
            level = None if level is None else float(level)
            scenario = nearest_scenario(row, level)
            model = None
            if scenario is not None:
                model = (row.get("pl") or {}).get(name, [None] * 3)[("TARGET", "FLAT", "STOP").index(scenario)]
            ages = [round((at - _time(quote["quote_at"])).total_seconds(), 1) for quote in (long_quote, short_quote)]
            result[name] = {**base, "status": "PRICED", "stock": level,
                            "stock_move_pct": None if level is None else round(
                                (level - float(row["spot"])) / float(row["spot"]) * 100.0, 3),
                            "nearest_scenario": scenario, "model_pl": model, "quote_age_s": ages,
                            "leg_skew_s": round(abs((_time(long_quote["quote_at"])
                                                     - _time(short_quote["quote_at"])).total_seconds()), 1),
                            **realized(long_quote, short_quote, debit=float(row["debit"]), mid=float(row["mid"]))}
        scored.append(result)
    return scored


def summary(scored: list[dict]) -> dict:
    """Per tag and per DTE bucket and checkpoint: priced count and statistics (conservative and mid apart; win rate
    over PRICED only), and the unpriced count with its reasons beside it (pure)."""
    def bucket(dte):
        return "0-3" if dte <= 3 else "4-8" if dte <= 8 else "9-23" if dte <= 23 else "24+"

    groups: dict[tuple, list[dict]] = defaultdict(list)
    for row in scored:
        for name in CHECKPOINT_ORDER:
            check = row.get(name)
            if not check or check.get("status") == "PENDING":
                continue
            for tag in row.get("tags") or ():
                groups[("tag", tag, name)].append(check)
            groups[("dte", bucket(int(row.get("dte") or 0)), name)].append(check)
    out = {}
    for (kind, key, name), checks in sorted(groups.items()):
        priced = [check for check in checks if check["status"] == "PRICED"]
        reasons = Counter(reason for check in checks if check["status"] == "UNPRICED" for reason in check["reasons"])
        entry = {"priced": len(priced), "unpriced": len(checks) - len(priced), "unpriced_reasons": dict(reasons)}
        if priced:
            conservative = [check["conservative"] for check in priced]
            middle = [check["mid"] for check in priced]
            models = [check["model_pl"] for check in priced if check.get("model_pl") is not None]
            entry.update({
                "conservative_mean": round(statistics.fmean(conservative), 1),
                "conservative_median": round(statistics.median(conservative), 1),
                "conservative_win_rate": round(sum(1 for value in conservative if value > 0) / len(priced), 3),
                "mid_mean": round(statistics.fmean(middle), 1),
                "mid_median": round(statistics.median(middle), 1),
                "mid_win_rate": round(sum(1 for value in middle if value > 0) / len(priced), 3),
                "model_mean": None if not models else round(statistics.fmean(models), 1)})
        out.setdefault(kind, {}).setdefault(key, {})[name] = entry
    return out


def _postgres_quote_for(connection):
    cache: dict = {}

    def quote_for(contract: str, start, at: datetime):
        key = (contract, at)
        if key not in cache:
            with connection.cursor() as cursor:
                cursor.execute(_LEG_SQL, (start, at.date(), contract, at, at))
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
    parser.add_argument("--max-quote-age", type=float, default=MAX_QUOTE_AGE_S, help="seconds, by quote_at")
    parser.add_argument("--max-leg-skew", type=float, default=MAX_LEG_SKEW_S, help="seconds between the legs' quote_at")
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
        scored = score(rows, _postgres_quote_for(connection), now=now, max_quote_age_s=args.max_quote_age,
                       max_leg_skew_s=args.max_leg_skew)
    finally:
        connection.rollback()
        connection.close()
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "scored.jsonl").write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in scored),
                                           encoding="utf-8")
    result = {"documents": len(documents), "expressions": len(rows), "now": now.isoformat(),
              "max_quote_age_s": args.max_quote_age, "max_leg_skew_s": args.max_leg_skew,
              "basis": "QUOTE_BASED_ESTIMATE_NOT_FILLS", "summary": summary(scored)}
    (args.out / "summary.json").write_text(json.dumps(result, indent=1, sort_keys=True), encoding="utf-8")
    print(json.dumps({"documents": len(documents), "expressions": len(rows), "out": str(args.out)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
