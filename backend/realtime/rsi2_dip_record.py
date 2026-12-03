"""RSI(2) dip above the 200-session line, record only (Dec 3 2026): the live record of the one Model Lab rule that
still stands.

Why: user, Dec 3: prepare the dip rule as a record-only rule. In the Model Lab (Dec 2; the top 350 stocks by dollar
volume as that list stood at each quarter start, 2015-2025) it is the only rule of 52 main attempts that beat the
rising bar: +0.14% [+0.05%, +0.23%] over the same days' other stocks across 26,164 trades, about the size of costs,
and it passed the seven checks of the robustness battery. Its past data is used up (2026 was seen in aggregate), so the
sessions from here on are its only untouched test. Nothing alerts on it. This module writes what the rule said at each
close and, six sessions later, what the stock then did against the other stocks.

The rule (`rsi2_dip_above_h5_v1`; the lab's RSI2_DIP_ABOVE_H5, unchanged), on each stock's own adjusted daily bars:
- RSI(2), Wilder: the first averages are the means of the first two changes, then average = (average + change) / 2;
- the line is the mean of the last 200 closes;
- the signal is a close with RSI(2) below 10 and above the line;
- the trade is the next session's open to the open five sessions after it. A stock is never in two trades at once: a
  signal less than five sessions after a counted one is a repeat, not a new trade;
- the grade is the stock moving the alert's way: that move less the mean move of the cohort's other stocks over the
  same two opens.
Stocks only (security type CS): the cohort's funds are left out, as in the lab.

`REALTIME_V2_RSI2_DIP` on the Equity scheduler (the daily products job inherits its environment):
| OFF (default, unset, blank) | nothing: no computing, no line, no file |
| RECORD | one `RSI2_DIP_RECORD {json}` line per computed session and, when the job has a report path, the same
           document as a file beside the job's report (`<report name>.rsi2-dip-record.json`) |
ON is not offered: this is evidence, never an alert. Any other value writes one line saying so and does nothing.

Where it runs: `run_daily_products`, after a run that computed the products of a completed session: after the close on
the session's own cohort (the reading made on the day), and before the next open on the new cohort (a second reading
of the same session). A publish-only or ALREADY_STORED run records nothing. It reads nothing of its own: the adjusted
daily bars are the ones the job loaded (283 sessions, so the last 84 closes have a line). It never raises, and it
changes no product, release or input identity.

The line: the session, the counts (stocks, evaluated, why not), the share of evaluated stocks with RSI(2) under 10,
each signal (close, RSI, line, new or repeat) and each trade that ended at this session's open (the two opens, the
move, the other stocks' mean move). "New or repeat" is counted from the first close with a line in the loaded bars; a
run of signals that began before that could be counted one trade differently than in the lab. A line over 15,000
bytes (a broad sell-off flags most of the cohort) is shortened to tickers and results; the file keeps everything.

`evidence` joins the lines of many sessions. A trade counts when its signal was recorded on the day and its result on
the sixth session after. A result without a recorded signal, or a signal without its result, is listed as a
difference and not counted.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import date
from pathlib import Path
from typing import Iterable, Mapping, Sequence

from .contracts import canonical_sha256

RSI2_DIP_SETTING = "REALTIME_V2_RSI2_DIP"
RSI2_DIP_RECORD_EVENT = "RSI2_DIP_RECORD"
RECORD_CONTRACT = "rsi2-dip-record-v1"
POLICY_VERSION = "rsi2_dip_above_h5_v1"
RSI_PERIOD = 2
RSI_BELOW = 10.0
LINE_SESSIONS = 200
HORIZON = 5
STOCK_TYPE = "CS"
MARKET_TICKER = "SPY"
ON_THE_DAY = "AFTER_CLOSE"   # the job run whose reading is the rule's decision for the session
RECORD_FILE_SUFFIX = ".rsi2-dip-record.json"
LINE_BYTE_LIMIT = 15_000     # as the other record lines: a longer line is shortened, the file keeps everything

POLICY_DOCUMENT = {
    "version": POLICY_VERSION, "applied": False, "lab_rule": "RSI2_DIP_ABOVE_H5", "bars": "1d ADJUSTED",
    "rsi": {"kind": "WILDER", "period": RSI_PERIOD, "below": RSI_BELOW},
    "line_sessions": LINE_SESSIONS, "side": "CLOSE_ABOVE_LINE", "members": "SECURITY_TYPE_CS",
    "entry": "NEXT_SESSION_OPEN", "exit": f"OPEN_{HORIZON}_SESSIONS_AFTER_ENTRY", "one_trade_per_stock": True,
    "grade": "MOVE_LESS_THE_MEAN_MOVE_OF_THE_OTHER_STOCKS_OVER_THE_SAME_OPENS",
    "evidence": "Model Lab Dec 2 2026, point-in-time top 350, 2015-2025: +0.14% [+0.05%, +0.23%] over the same days' "
                "other stocks, 26,164 trades; passed the robustness battery; about the size of costs",
}
POLICY_SHA256 = canonical_sha256(POLICY_DOCUMENT)


def mode(environ: Mapping[str, str] | None = None) -> str:
    """OFF or RECORD; anything else raises ValueError."""
    value = ((os.environ if environ is None else environ).get(RSI2_DIP_SETTING) or "").strip().upper() or "OFF"
    if value not in ("OFF", "RECORD"):
        raise ValueError(f"{RSI2_DIP_SETTING} must be OFF or RECORD, not {value!r}")
    return value


# ---- the rule (pure) --------------------------------------------------------------------------------------------------

def wilder_rsi(closes: Sequence[float], period: int = RSI_PERIOD) -> list[float | None]:
    """Wilder RSI on one stock's own closes, oldest first. None until `period` changes exist."""
    result: list[float | None] = [None] * len(closes)
    if len(closes) <= period:
        return result
    changes = [later - earlier for earlier, later in zip(closes, closes[1:])]
    gain = sum(max(change, 0.0) for change in changes[:period]) / period
    loss = sum(max(-change, 0.0) for change in changes[:period]) / period
    for index in range(period, len(closes)):
        if index > period:
            change = changes[index - 1]
            gain += (max(change, 0.0) - gain) / period
            loss += (max(-change, 0.0) - loss) / period
        if gain == 0 and loss == 0:
            result[index] = 50.0
        elif gain == 0:
            result[index] = 0.0
        elif loss == 0:
            result[index] = 100.0
        else:
            result[index] = 100.0 - 100.0 / (1.0 + gain / loss)
    return result


def mean_line(closes: Sequence[float], sessions: int = LINE_SESSIONS) -> list[float | None]:
    """The mean of the last `sessions` closes at each bar; None before that many exist."""
    result: list[float | None] = [None] * len(closes)
    for index in range(sessions - 1, len(closes)):
        result[index] = sum(closes[index - sessions + 1:index + 1]) / sessions
    return result


def dip_signals(closes: Sequence[float]) -> tuple[list[float | None], list[float | None], list[bool]]:
    """(RSI(2), line, signal) per bar of one stock's own closes. Each value reads that bar and the ones before it."""
    rsi, line = wilder_rsi(closes), mean_line(closes)
    signals = [score is not None and average is not None and score < RSI_BELOW and close > average
               for close, score, average in zip(closes, rsi, line)]
    return rsi, line, signals


def new_trades(signals: Sequence[bool], horizon: int = HORIZON) -> list[int | None]:
    """Per session: None without a signal, else the position of the counted signal it belongs to (its own position for
    a new trade, the earlier one for a repeat). Never two trades at once per stock."""
    belongs: list[int | None] = [None] * len(signals)
    counted, next_allowed = None, 0
    for position, signal in enumerate(signals):
        if not signal:
            continue
        if position >= next_allowed:
            counted, next_allowed = position, position + horizon
        belongs[position] = counted
    return belongs


def _finite(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and number not in (float("inf"), float("-inf")) and number > 0 else None


def _percent(value: float) -> float:
    return round(value * 100.0, 4)


def evaluate(bars: Mapping[str, Sequence[tuple]], session: date, market: Sequence[tuple] = ()) -> dict:
    """The rule over the cohort's stocks at `session`'s close.

    `bars` = {ticker: [(session_date, open, close)]}, adjusted daily; `market` the same rows of the market fund.
    Bars after `session` are not read. Returns the rule part of the record document."""
    own = {}
    for ticker, rows in bars.items():
        kept = sorted((row for row in rows if row[0] <= session and _finite(row[2]) is not None), key=lambda row: row[0])
        own[ticker] = kept
    calendar = sorted({row[0] for rows in own.values() for row in rows})
    document: dict = {"session": session.isoformat(), "stocks": len(own), "sessions_loaded": len(calendar)}
    if not calendar or calendar[-1] != session:
        document.update(status="NO_BARS_FOR_SESSION", last_session=calendar[-1].isoformat() if calendar else None)
        return document
    position = {day: index for index, day in enumerate(calendar)}
    last = len(calendar) - 1
    not_evaluated: dict[str, list[str]] = {}
    opens, closes, belongs, evaluated, signals = {}, {}, {}, 0, []
    under = 0
    for ticker in sorted(own):
        rows = own[ticker]
        days = [row[0] for row in rows]
        if not rows:
            not_evaluated.setdefault("NO_DAILY_BARS", []).append(ticker)
            continue
        if len(set(days)) != len(days):
            not_evaluated.setdefault("MORE_THAN_ONE_BAR_A_SESSION", []).append(ticker)
            continue
        opens[ticker] = {position[row[0]]: _finite(row[1]) for row in rows}
        closes[ticker] = {position[row[0]]: float(row[2]) for row in rows}
        values = [float(row[2]) for row in rows]
        rsi, line, flags = dip_signals(values)
        on_calendar = [False] * len(calendar)
        for day, flag in zip(days, flags):
            on_calendar[position[day]] = flag
        belongs[ticker] = new_trades(on_calendar)
        if days[-1] != session:
            not_evaluated.setdefault("NO_BAR_FOR_SESSION", []).append(ticker)
            continue
        if line[-1] is None:
            not_evaluated.setdefault(f"FEWER_THAN_{LINE_SESSIONS}_BARS", []).append(ticker)
            continue
        evaluated += 1
        under += rsi[-1] < RSI_BELOW
        if flags[-1]:
            counted = belongs[ticker][last]
            signals.append({
                "ticker": ticker, "close": round(values[-1], 4), "rsi2": round(rsi[-1], 4), "line": round(line[-1], 4),
                "above_line_pct": _percent(values[-1] / line[-1] - 1.0), "new": counted == last,
                "counted_session": calendar[counted].isoformat(),
            })
    document.update(
        status="OK", evaluated=evaluated, not_evaluated=not_evaluated,
        rsi_under_10_share=round(under / evaluated, 4) if evaluated else None,
        market_above_line=_market_above_line(market, session),
        signals=signals, new_signals=sum(item["new"] for item in signals),
        ended=_ended(calendar, opens, closes, belongs),
    )
    return document


def _market_above_line(market: Sequence[tuple], session: date) -> bool | None:
    rows = sorted((row for row in market if row[0] <= session and _finite(row[2]) is not None), key=lambda row: row[0])
    if len(rows) < LINE_SESSIONS or rows[-1][0] != session:
        return None
    values = [float(row[2]) for row in rows]
    return values[-1] > mean_line(values)[-1]


def _ended(calendar, opens, closes, belongs) -> dict | None:
    """The trades whose exit is this session's open: counted signals of six sessions ago, entered five sessions ago.
    The others are every stock with both opens (the lab's same-day control); a trade's own move is left out of its
    others. A stock with no open at the exit leaves at its last close inside the trade (the lab's rule)."""
    leave = len(calendar) - 1
    entry, signal_at = leave - HORIZON, leave - HORIZON - 1
    if signal_at < 0:
        return None
    moves = {}
    for ticker, by_position in opens.items():
        first, final = by_position.get(entry), by_position.get(leave)
        if first is not None and final is not None:
            moves[ticker] = final / first - 1.0
    total, count = sum(moves.values()), len(moves)
    trades = []
    for ticker in sorted(belongs):
        if belongs[ticker][signal_at] != signal_at:
            continue
        trade = {"ticker": ticker}
        first = opens[ticker].get(entry)
        if first is None:
            trades.append({**trade, "status": "NO_ENTRY_OPEN"})
            continue
        final, at_last_bar = opens[ticker].get(leave), False
        if final is None:
            inside = [closes[ticker][index] for index in range(entry, leave) if index in closes[ticker]]
            if not inside:
                trades.append({**trade, "status": "NO_PRICE_IN_THE_TRADE"})
                continue
            final, at_last_bar = inside[-1], True
        move = final / first - 1.0
        others_total, others = (total - move, count - 1) if ticker in moves else (total, count)
        trade.update(status="OK", entry_open=round(first, 4), exit_price=round(final, 4),
                     exit_at_last_bar=at_last_bar, move_pct=_percent(move), others=others)
        if others > 0:
            trade.update(others_pct=_percent(others_total / others), excess_pct=_percent(move - others_total / others))
        trades.append(trade)
    return {"signal_session": calendar[signal_at].isoformat(), "entry_session": calendar[entry].isoformat(),
            "exit_session": calendar[leave].isoformat(), "stocks_with_both_opens": count,
            "all_stocks_pct": _percent(total / count) if count else None, "trades": trades}


# ---- the job hook -----------------------------------------------------------------------------------------------------

def cohort_bars(inputs) -> tuple[dict, list]:
    """({stock ticker: [(session_date, open, close)]}, the market fund's rows) from the job's loaded input: the
    adjusted daily bars of the cohort's CS members. A stock without bars is kept with an empty list."""
    stocks = {str(row["ticker"]): [] for row in inputs.members if row.get("security_type") == STOCK_TYPE}
    market = []
    for row in inputs.bars:
        if row["interval"] != "1d" or row["adjustment_basis"] != "ADJUSTED":
            continue
        ticker = str(row["ticker"])
        if ticker in stocks:
            stocks[ticker].append((row["session_date"], row["open"], row["close"]))
        elif ticker == MARKET_TICKER:
            market.append((row["session_date"], row["open"], row["close"]))
    return stocks, market


def record_rsi2_dip(inputs, *, trigger: str | None = None, dry_run: bool = False, path: Path | None = None,
                    environ: Mapping[str, str] | None = None) -> dict | None:
    """The daily products hook. OFF: returns None at once. RECORD: one line (and the file); returns its document.
    Never raises."""
    try:
        if mode(environ) == "OFF":
            return None
    except ValueError as error:
        return _emit({"contract": RECORD_CONTRACT, "status": "INVALID_SETTING", "reason": str(error)[:200]})
    started = time.perf_counter()
    document: dict = {"contract": RECORD_CONTRACT, "mode": "RECORD", "applied": False, "policy": POLICY_VERSION,
                      "policy_sha256": POLICY_SHA256, "trigger": trigger, "dry_run": bool(dry_run), "status": "OK"}
    try:
        document.update(cohort_id=str(inputs.cohort_id), cutoff=inputs.cutoff.isoformat(),
                        members=len(inputs.members))
        stocks, market = cohort_bars(inputs)
        document.update(evaluate(stocks, inputs.session, market))
    except Exception as error:  # noqa: BLE001 - evidence only: the job goes on
        document["status"] = "FAILED"
        document["reason"] = f"{type(error).__name__}: {error}"[:200]
    document["seconds"] = round(time.perf_counter() - started, 3)
    if path is not None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(document, sort_keys=True, default=str) + "\n", encoding="utf-8")
            document["file"] = path.name
        except Exception as error:  # noqa: BLE001 - the line is still written
            document["file"] = f"NOT_WRITTEN:{type(error).__name__}"
    return _emit(document)


def record_path(report_path: Path | None) -> Path | None:
    """The record's file beside the job's report, or None without a report path."""
    return None if report_path is None else report_path.with_name(report_path.stem + RECORD_FILE_SUFFIX)


def record_counts(document: Mapping) -> dict:
    """The few numbers of a record that the job's own report carries."""
    ended = document.get("ended") or {}
    return {key: value for key, value in {
        "status": document.get("status"), "evaluated": document.get("evaluated"),
        "signals": len(document["signals"]) if "signals" in document else None,
        "new_signals": document.get("new_signals"),
        "ended_trades": len(ended["trades"]) if "trades" in ended else None,
    }.items() if value is not None}


def render_line(document: Mapping, limit: int = LINE_BYTE_LIMIT) -> str:
    """`RSI2_DIP_RECORD {json}` under `limit` bytes. A broad sell-off flags most of the cohort; the line then keeps
    each signal's ticker and new-or-repeat and each ended trade's ticker and result (`line` = COMPACT), and past that
    only the new signals' tickers and the counts (`line` = COUNTS). The file always keeps the whole document."""
    def line_of(value):
        return f"{RSI2_DIP_RECORD_EVENT} {json.dumps(value, sort_keys=True, default=str)}"

    line = line_of(document)
    if len(line.encode()) < limit:
        return line
    signals, ended = list(document.get("signals") or ()), document.get("ended")
    compact = dict(document, line="COMPACT", signals=[{"ticker": item["ticker"], "new": item["new"]} for item in signals],
                   not_evaluated={reason: len(tickers) for reason, tickers in (document.get("not_evaluated") or {}).items()})
    if ended:
        compact["ended"] = dict(ended, trades=[{key: trade[key] for key in ("ticker", "status", "excess_pct")
                                                 if key in trade} for trade in ended["trades"]])
    line = line_of(compact)
    if len(line.encode()) < limit:
        return line
    counts = dict(compact, line="COUNTS", signals=len(signals), new_tickers=[item["ticker"] for item in signals if item["new"]])
    if ended:
        counts["ended"] = dict(ended, trades=len(ended["trades"]))
    line = line_of(counts)
    if len(line.encode()) < limit:
        return line
    return line_of(dict(counts, new_tickers=len(counts["new_tickers"])))


def _emit(document: dict) -> dict:
    try:
        print(render_line(document), file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001
        pass
    return document


# ---- reading the record -----------------------------------------------------------------------------------------------

def read_records(texts: Iterable[str]) -> list[dict]:
    """The record documents in saved text: record files, or logs holding `RSI2_DIP_RECORD {json}` lines."""
    documents = []
    for text in texts:
        for line in text.splitlines():
            at = line.find(RSI2_DIP_RECORD_EVENT + " {")
            body = line[at + len(RSI2_DIP_RECORD_EVENT) + 1:] if at >= 0 else line.strip()
            if not body.startswith("{"):
                continue
            try:
                document = json.loads(body)
            except ValueError:
                continue
            if isinstance(document, dict) and document.get("contract") == RECORD_CONTRACT:
                documents.append(document)
    return documents


def _reading_order(document: Mapping) -> tuple:
    """The reading made on the day first, then the earliest; of one run's line and file, the whole document."""
    return (document.get("trigger") != ON_THE_DAY, str(document.get("cutoff") or ""), document.get("line") is not None)


def _mean(values) -> float | None:
    known = [value for value in values if value is not None]
    return round(sum(known) / len(known), 4) if known else None


def evidence(documents: Iterable[Mapping], *, include_dry_runs: bool = False) -> dict:
    """The recorded sessions joined: each new signal recorded on the day with its result six sessions later.

    One reading per session decides: the after-close one, else the earliest. A trade is counted when the session's
    reading holds the new signal and a later reading holds its result. Differences are listed, never counted."""
    documents = list(documents)
    usable = [document for document in documents if document.get("status") == "OK" and document.get("line") != "COUNTS"
              and (include_dry_runs or not document.get("dry_run"))]
    by_session: dict[str, list[Mapping]] = {}
    for document in usable:
        by_session.setdefault(str(document["session"]), []).append(document)
    chosen = {session: sorted(rows, key=_reading_order)[0] for session, rows in by_session.items()}
    results: dict[str, dict] = {}
    for session in sorted(chosen):
        ended = chosen[session].get("ended")
        if ended:
            results[str(ended["signal_session"])] = ended
    trades, differences, waiting, before_record = [], [], [], []
    for session in sorted(chosen):
        new = {item["ticker"]: item for item in chosen[session].get("signals", ()) if item.get("new")}
        ended = results.get(session)
        if ended is None:
            waiting.extend({"session": session, "ticker": ticker} for ticker in sorted(new))
            continue
        graded = {item["ticker"]: item for item in ended["trades"]}
        for ticker in sorted(set(new) | set(graded)):
            if ticker not in graded:
                differences.append({"session": session, "ticker": ticker, "kind": "SIGNAL_WITHOUT_RESULT"})
            elif ticker not in new:
                differences.append({"session": session, "ticker": ticker, "kind": "RESULT_WITHOUT_SIGNAL"})
            elif graded[ticker].get("status") != "OK" or "excess_pct" not in graded[ticker]:
                differences.append({"session": session, "ticker": ticker,
                                    "kind": str(graded[ticker].get("status") or "NO_OTHER_STOCKS")})
            else:
                trades.append({"signal_session": session, "entry_session": ended["entry_session"],
                               "exit_session": ended["exit_session"], "ticker": ticker,
                               "rsi2": new[ticker].get("rsi2"), "above_line_pct": new[ticker].get("above_line_pct"),
                               "move_pct": graded[ticker].get("move_pct"), "others_pct": graded[ticker].get("others_pct"),
                               "excess_pct": graded[ticker]["excess_pct"],
                               "exit_at_last_bar": graded[ticker].get("exit_at_last_bar")})
    for session, ended in sorted(results.items()):
        if session not in chosen:
            before_record.extend({"session": session, "ticker": item["ticker"]} for item in ended["trades"])
    rereads = []
    for session, rows in sorted(by_session.items()):
        first = {item["ticker"] for item in chosen[session].get("signals", ())}
        for other in rows:
            if other is chosen[session]:
                continue
            second = {item["ticker"] for item in other.get("signals", ())}
            if first != second:
                rereads.append({"session": session, "trigger": other.get("trigger"),
                                "only_on_the_day": sorted(first - second), "only_later": sorted(second - first)})
    count = len(trades)
    summary = {"trades": count, "entry_days": len({trade["entry_session"] for trade in trades})}
    if count:
        summary.update(
            move_pct=_mean(trade["move_pct"] for trade in trades),
            others_pct=_mean(trade["others_pct"] for trade in trades),
            excess_pct=_mean(trade["excess_pct"] for trade in trades),
            rose_share=_mean(None if trade["move_pct"] is None else float(trade["move_pct"] > 0) for trade in trades),
            beat_others_share=_mean(float(trade["excess_pct"] > 0) for trade in trades))
    return {
        "sessions": len(chosen), "first_session": min(chosen) if chosen else None,
        "last_session": max(chosen) if chosen else None,
        "signals": sum(len(document.get("signals", ())) for document in chosen.values()),
        "new_signals": sum(document.get("new_signals", 0) for document in chosen.values()),
        "summary": summary, "trades": trades, "waiting_for_result": waiting, "differences": differences,
        "results_before_the_record": before_record, "second_reading_differences": rereads,
        "unusable_documents": sum(document.get("status") != "OK" or document.get("line") == "COUNTS"
                                  for document in documents),
    }


__all__ = [
    "HORIZON", "LINE_SESSIONS", "POLICY_SHA256", "POLICY_VERSION", "RECORD_CONTRACT", "RSI2_DIP_RECORD_EVENT",
    "RSI2_DIP_SETTING", "RSI_BELOW", "cohort_bars", "dip_signals", "evaluate", "evidence", "mean_line", "mode",
    "new_trades", "read_records", "record_counts", "record_path", "record_rsi2_dip", "render_line", "wilder_rsi",
]
