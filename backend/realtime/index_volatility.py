"""30-day implied volatility of SPY, QQQ and IWM with its IV rank and IV percentile (user, Dec 5 2026).

The history has two parts, each point labelled with its source:
  RECONSTRUCTED  the Nov 27 2026 backfill (`iv-history-backfill-v1`): at-the-money IV solved from each option's daily
                 close (its last trade), 30 days by total-variance interpolation between two monthly expiries. Read
                 from a fixed file (`data/iv_history_index_20261127.csv`) until it is published to a table (G102 IV1).
                 Sessions where no two expiries bracket 30 days are UNBRACKETED and carry no value (G102 IV2).
  CHAIN          from Nov 9 2026, the stored close chain (`rt.option_breadth_daily`): the provider's at-the-money IV at
                 30 days, the same interpolation (`options_iv_summary_read`). It replaces the file where both exist,
                 so the current value and the history it is ranked against are read the same way.
  LIVE           the session's latest chain capture while it runs (the same summary, newest capture).

IV rank = (current - lowest) / (highest - lowest) over the last 252 sessions with a value, current included; IV
percentile = the share of those sessions whose IV was below the current one. Both say where today's priced volatility
sits in its own year; neither is a forecast or a signal.
"""
from __future__ import annotations

import csv
import threading
from datetime import date, datetime
from functools import lru_cache
from pathlib import Path
from typing import Callable, Mapping

CONTRACT = "index-volatility-v1"
NAMES = ("SPY", "QQQ", "IWM")
TENOR_DAYS = 30
LOOKBACK_SESSIONS = 252
HISTORY_FILE = Path(__file__).resolve().parent / "data" / "iv_history_index_20261127.csv"
HISTORY_LABEL = "RECONSTRUCTED_FROM_OPTION_DAILY_AGGS"
NOTE = ("30-day at-the-money implied volatility. Before Nov 9 2026 it is reconstructed from each option's daily close; "
        "from Nov 9 it is the provider's IV in the stored close chain. Rank and percentile place today within its last "
        "252 sessions; they describe the price of options, not a direction.")

SESSIONS_SQL = (
    "SELECT DISTINCT session_date FROM rt.option_breadth_daily "
    "WHERE underlying=%s AND final_capture AND snapshot_at<=%s ORDER BY session_date"
)

_CHAIN_CACHE: dict[tuple[str, date], dict] = {}
_CHAIN_LOCK = threading.Lock()


@lru_cache(maxsize=1)
def reconstructed_history() -> dict[str, list[dict]]:
    """The fixed file's 30-day rows per name, oldest first: {name: [{session, iv, flags}]} (iv None when UNBRACKETED)."""
    found: dict[str, list[dict]] = {name: [] for name in NAMES}
    with HISTORY_FILE.open(encoding="utf-8") as handle:
        for row in csv.DictReader(line for line in handle if not line.startswith("#")):
            if row["underlying"] in found and int(row["tenor_days"]) == TENOR_DAYS:
                found[row["underlying"]].append({
                    "session": row["session"], "iv": float(row["iv"]) if row["iv"] else None, "flags": row["flags"] or None,
                })
    for rows in found.values():
        rows.sort(key=lambda item: item["session"])
    return found


def tenor_iv(summary: Mapping | None) -> float | None:
    """The 30-day at-the-money IV of an `options_iv_summary_read` answer: the provider's, else ours."""
    if not summary or not summary.get("available"):
        return None
    tenor = next((item for item in summary.get("tenors") or () if item.get("days") == TENOR_DAYS), None)
    if tenor is None:
        return None
    value = tenor.get("provider_atm_iv")
    if value is None:
        value = tenor.get("atm_iv")
    return None if value is None else float(value)


def chain_history_cursor(cursor, *, underlyer: str, available_by: datetime,
                         summarize: Callable | None = None) -> list[dict]:
    """30-day IV of every stored close chain of `underlyer` copied by `available_by`. A session's close chain does not
    change once copied, so each one is computed once per process."""
    if summarize is None:
        from .options_iv_summary_read import iv_summary_from_daily_cursor as summarize
    cursor.execute(SESSIONS_SQL, (underlyer, available_by))
    sessions = [row["session_date"] if isinstance(row, Mapping) else row[0] for row in cursor.fetchall()]
    points = []
    for session in sessions:
        key = (underlyer, session)
        with _CHAIN_LOCK:
            point = _CHAIN_CACHE.get(key)
        if point is None:
            iv = tenor_iv(summarize(cursor, underlyer=underlyer, session_date=session))
            point = {"session": session.isoformat(), "iv": iv}
            with _CHAIN_LOCK:
                _CHAIN_CACHE[key] = point
        points.append(point)
    return points


def merge(reconstructed: list[dict], chain: list[dict], live: tuple[str, float] | None = None) -> list[dict]:
    """One series, oldest first: the file before the chain's first session, the chain from it on (the file only where
    the chain has no value), and today's live value after the last close."""
    series: dict[str, dict] = {}
    first_chain = min((point["session"] for point in chain), default=None)
    for row in reconstructed:
        if first_chain is None or row["session"] < first_chain:
            series[row["session"]] = {"session": row["session"], "iv": row["iv"], "source": "RECONSTRUCTED",
                                      "flags": row["flags"]}
    by_session = {row["session"]: row for row in reconstructed}
    for point in chain:
        if point["iv"] is not None:
            series[point["session"]] = {"session": point["session"], "iv": point["iv"], "source": "CHAIN", "flags": None}
        elif point["session"] in by_session:
            row = by_session[point["session"]]
            series[point["session"]] = {"session": row["session"], "iv": row["iv"], "source": "RECONSTRUCTED",
                                        "flags": row["flags"]}
    if live is not None and (not series or live[0] > max(series)):
        series[live[0]] = {"session": live[0], "iv": live[1], "source": "LIVE", "flags": None}
    return [series[key] for key in sorted(series)]


def rank(series: list[dict]) -> dict:
    """IV rank and percentile of the newest value over the last LOOKBACK_SESSIONS sessions (gaps counted, not used)."""
    window = series[-LOOKBACK_SESSIONS:]
    values = [point["iv"] for point in window if point["iv"] is not None]
    current = next((point for point in reversed(window) if point["iv"] is not None), None)
    result = {"sessions": len(window), "with_value": len(values),
              "missing": len(window) - len(values), "start": window[0]["session"] if window else None,
              "end": window[-1]["session"] if window else None, "low": None, "high": None,
              "iv_rank": None, "iv_percentile": None}
    if current is None:
        return result
    low, high = min(values), max(values)
    result.update(low=round(low, 6), high=round(high, 6),
                  iv_rank=None if high == low else round((current["iv"] - low) / (high - low), 6),
                  iv_percentile=round(sum(value < current["iv"] for value in values) / len(values), 6))
    return result


def answer(underlyer: str, chain: list[dict] | None, live: Mapping | None = None, *, reason: str | None = None) -> dict:
    """The read: current 30-day IV, its rank and percentile, and the series (for a chart)."""
    live_point = None
    if live is not None:
        value = tenor_iv(live)
        if value is not None and live.get("session_date"):
            live_point = (str(live["session_date"]), value)
    series = merge(reconstructed_history().get(underlyer, []), chain or [], live_point)
    current = next((point for point in reversed(series) if point["iv"] is not None), None)
    sources = {point["source"] for point in series}
    return {
        "contract": CONTRACT, "underlyer": underlyer, "tenor_days": TENOR_DAYS, "available": current is not None,
        "reason": reason or (None if current is not None else "NO_IV_HISTORY"), "note": NOTE, "history_label": HISTORY_LABEL,
        "current": None if current is None else {"session": current["session"], "iv": round(current["iv"], 6),
                                                 "source": current["source"]},
        "lookback": rank(series),
        "sources": sorted(sources),
        "series": [{"session": point["session"], "iv": None if point["iv"] is None else round(point["iv"], 6),
                    "source": point["source"]} for point in series],
    }
