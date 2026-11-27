"""Stocks Research (Nov 26, user): one compact row per session, ticker and strategy.

The daily strategies release holds the six scanners' full output for one session (several MB), and a release of five
sessions was 32 MB and most of the daily job, so the portal kept only the latest session. Research needs many
sessions, but only a few facts of each: which side the strategy pointed to, whether that was a setup or only context,
a short description, and a handful of native numbers. This module reduces a session's scanner output to those rows
(`rt.strategy_session_facts`, migration 059), writes them, and reads them back.

A row's `strength`:
  2  an active setup, the only state the page counts (and measures outcomes for);
  1  context: the scanner returned something worth showing that is not a setup (price above its averages, a gap that
     has already filled, a failed swing);
  0  evaluated, nothing to show.
A ticker the scanner could not evaluate that session (too little history, a corporate action under review) has no row.

v2 (Nov 27): the scanners behind the rows changed (a fair value gap is filled only by a close through it, a close
below a gap-up zone is not support, Fibonacci "near" scales with the swing), so rows recorded as v1 are a different
definition and are not read.

`RULE_VERSION` names the reduction below. Changing a rule means a new version, written beside the old rows (the table
is append-only), so a history never mixes two definitions.
"""
from __future__ import annotations

import json
from datetime import date, datetime

RULE_VERSION = "strategy-facts-v2"
INTERVAL = "1d"
STORED, RECONSTRUCTED = "STORED", "RECONSTRUCTED"
# key, label, daily scanner contract
STRATEGIES = (
    ("gaps", "Gap", "SCAN_GAPS_1D"),
    ("fvg", "Fair value gap", "SCAN_FVG_1D_50"),
    ("ma", "MA crossover 9/21", "SCAN_MA_1D_9_21"),
    ("momentum", "Momentum pullback", "SCAN_MOMENTUM_1D"),
    ("bearish", "Bearish bounce", "SCAN_BEARISH_1D"),
    ("fibonacci", "Fibonacci", "SCAN_FIBONACCI_1D_5"),
)
STRATEGY_KEYS = tuple(key for key, _label, _contract in STRATEGIES)
EVALUATED = frozenset({"COMPLETE", "COMPLETE_EMPTY"})
ZONE_LIMIT = 6
STATE_LIMIT = 120

_FIELDS = {
    "gaps": ("gap_type", "gap_low", "gap_high", "gap_pct", "gap_date", "gap_direction", "gap_lifecycle",
             "gap_classification", "fill_pct", "gap_age_sessions", "gap_atr_ratio", "formation_relative_volume"),
    "fvg": ("fvg_type", "status", "fvg_low", "fvg_high", "fvg_pct", "atr_ratio", "proximity", "trend_aligned", "gap_date"),
    "ma": ("signal", "short_ma", "long_ma", "ma_spread_pct", "days_since_cross", "crossover_date",
           "price_change_since_cross_pct", "weekly_signal"),
    "momentum": ("grade", "score", "stack_count", "weekly_stack", "stoch_k", "adx", "rsi", "dist_to_ema21_pct",
                 "rel_volume", "ema21"),
    "bearish": ("grade", "score", "stack_count", "weekly_stack", "stoch_k", "adx", "rsi", "dist_to_ema21_pct",
                "rel_volume", "ema21"),
    "fibonacci": ("signal", "trend_direction", "swing_high", "swing_low", "swing_high_date", "swing_low_date",
                  "swing_size_pct", "retracement_pct", "nearest_level", "nearest_level_price", "distance_pct",
                  "fib_236", "fib_382", "fib_500", "fib_618", "fib_786"),
}


def _plain(value):
    """A JSON value of a scanner field (numbers rounded; dates and numpy scalars made plain)."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return round(value, 4) if value == value and abs(value) != float("inf") else None
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10]
    if hasattr(value, "item"):
        return _plain(value.item())
    return str(value)


def _pick(key, row):
    return {field: _plain(row.get(field)) for field in _FIELDS[key] if row.get(field) is not None}


def _gap(row):
    kind = str(row.get("gap_type") or "")
    long_side = "Support" in kind or "Upside" in kind or kind == "New Gap Up" or kind == "Same-Session Fade (Gap Down)"
    open_gap = row.get("gap_lifecycle") not in ("FILLED", "FAILED") or kind.startswith("New Gap")
    return (1 if long_side else -1), (2 if open_gap else 1), kind


def reduce_strategy(key, rows):
    """(direction, strength, state, detail) of one strategy for one ticker and session from its scanner rows (`rows`:
    the scanner's result rows of that ticker; empty when it returned none)."""
    rows = [row for row in rows if isinstance(row, dict)]
    if key == "gaps":
        if not rows:
            return 0, 0, "No gap in play", None
        read = [(_gap(row), row) for row in rows]
        (direction, strength, state), primary = max(read, key=lambda item: item[0][1])
        zones = [_pick(key, row) for (_d, level, _s), row in read if level == 2][:ZONE_LIMIT]
        return direction, strength, state, {"primary": _pick(key, primary), "zones": zones}
    if key == "fvg":
        live = [row for row in rows if row.get("status") != "Mitigated"]
        close = next((row.get("last_close") for row in rows if isinstance(row.get("last_close"), (int, float))), None)
        centre = lambda row: abs((row["fvg_low"] + row["fvg_high"]) / 2 - close) if close else 0.0  # noqa: E731
        zones = [_pick(key, row) for row in sorted(live, key=centre)[:ZONE_LIMIT]]
        near = [row for row in live if row.get("proximity") != "Away"]
        if not near:
            return 0, 0, "No open zone near price", {"primary": None, "zones": zones} if zones else None
        sides = {1 if str(row.get("fvg_type", "")).startswith("Bull") else -1 for row in near}
        primary = min(near, key=centre)
        if len(sides) > 1:
            return 0, 1, "Open zones on both sides", {"primary": _pick(key, primary), "zones": zones}
        state = f"{primary.get('proximity')} {str(primary.get('status', '')).lower()} {str(primary.get('fvg_type', '')).split()[0].lower()} zone"
        return sides.pop(), 2, state, {"primary": _pick(key, primary), "zones": zones}
    row = rows[0] if rows else None
    if key == "ma":
        if row is None:
            return 0, 0, "No reading", None
        signal = str(row.get("signal") or "")
        direction = 1 if ("Bullish" in signal or signal == "Above MA") else -1
        return direction, 2 if ("Crossover" in signal or "Recent" in signal) else 1, signal, {"primary": _pick(key, row)}
    if key in ("momentum", "bearish"):
        if row is None:
            return 0, 0, "Not qualified", None
        score = row.get("score")
        state = f"Grade {row.get('grade')}" + (f" · score {score:.0f}" if isinstance(score, (int, float)) else "")
        return (1 if key == "momentum" else -1), 2, state, {"primary": _pick(key, row)}
    if key == "fibonacci":
        if row is None:
            return 0, 0, "No confirmed swing", None
        signal = str(row.get("signal") or "")
        up = row.get("trend_direction") == "uptrend_retracement"
        detail = {"primary": _pick(key, row)}
        if signal.startswith("Near"):
            return (1 if up else -1), 2, f"{signal} ({'support' if up else 'resistance'})", detail
        if signal.startswith(("Below", "Above")):
            return (-1 if up else 1), 1, f"{signal}: {'up' if up else 'down'} leg failing", detail
        return 0, 0, "Between levels", detail
    raise ValueError(f"unknown strategy {key}")


def facts_from_scanners(session, scanners, analysis) -> list[dict]:
    """The rows of one session from the daily scanners' output (`scanners`: contract -> {"results": [...]};
    `analysis`: contract -> {"members": [{"ticker", "status"}]}, as the daily strategies release holds them)."""
    rows = []
    for key, _label, contract in STRATEGIES:
        if contract not in scanners or contract not in analysis:
            continue
        by_ticker = {}
        for row in scanners[contract].get("results", ()):
            by_ticker.setdefault(row.get("ticker"), []).append(row)
        for member in analysis[contract].get("members", ()):
            if member.get("status") not in EVALUATED:
                continue
            direction, strength, state, detail = reduce_strategy(key, by_ticker.get(member["ticker"], []))
            rows.append(dict(session_date=str(session), ticker=member["ticker"], strategy=key, direction=direction,
                             strength=strength, state=state[:STATE_LIMIT], detail=detail))
    return rows


def facts_from_payload(payload) -> list[dict]:
    """The rows of a daily strategies release (`DAILY_STRATEGIES_V1` or the latest session of the history release)."""
    if payload.get("interval", INTERVAL) != INTERVAL:
        return []
    return facts_from_scanners(payload["session"], payload["scanners"], payload["analysis"])


_INSERT_SQL = (
    "INSERT INTO rt.strategy_session_facts (session_date, bar_interval, rule_version, ticker, strategy, direction, "
    "strength, state, detail, provenance, source_reference, recorded_at) "
    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s) "
    "ON CONFLICT (bar_interval, rule_version, session_date, ticker, strategy) DO NOTHING"
)


def record_facts_cursor(cursor, rows, *, provenance: str, source_reference: str, recorded_at: datetime) -> int:
    """Appends the rows; a (session, ticker, strategy) already recorded under this rule version is left as it is.
    Returns how many were new."""
    if provenance not in (STORED, RECONSTRUCTED):
        raise ValueError("unknown strategy facts provenance")
    written = 0
    for row in rows:
        cursor.execute(_INSERT_SQL, (
            row["session_date"], INTERVAL, RULE_VERSION, row["ticker"], row["strategy"], row["direction"], row["strength"],
            row["state"], None if row["detail"] is None else json.dumps(row["detail"], separators=(",", ":")),
            provenance, source_reference[:160], recorded_at,
        ))
        written += max(0, cursor.rowcount or 0)
    return written


LATEST_SQL = (
    "SELECT session_date FROM rt.strategy_session_facts WHERE bar_interval=%s AND rule_version=%s AND session_date<=%s "
    "ORDER BY session_date DESC LIMIT 1"
)
# One row per ticker and strategy with its sessions as arrays (a few hundred rows instead of one per session).
LANES_SQL = (
    "SELECT ticker, strategy, array_agg(session_date ORDER BY session_date) AS sessions, "
    "array_agg(direction ORDER BY session_date) AS directions, array_agg(strength ORDER BY session_date) AS strengths, "
    "array_agg(state ORDER BY session_date) AS states, bool_or(provenance='RECONSTRUCTED') AS reconstructed "
    "FROM rt.strategy_session_facts WHERE bar_interval=%s AND rule_version=%s AND session_date BETWEEN %s AND %s "
    "GROUP BY ticker, strategy"
)
DETAILS_SQL = (
    "SELECT DISTINCT ON (ticker, strategy) ticker, strategy, session_date, detail FROM rt.strategy_session_facts "
    "WHERE bar_interval=%s AND rule_version=%s AND session_date BETWEEN %s AND %s "
    "ORDER BY ticker, strategy, session_date DESC"
)


def _field(row, index, name):
    return row[name] if hasattr(row, "keys") else row[index]


def load_facts_cursor(cursor, *, first: date, last: date) -> dict:
    """Every ticker's strategy history between two sessions, and each one's newest detail. Three bounded reads.
    Returns {"latest": date | None, "lanes": {ticker: {strategy: {session: (direction, strength, state)}}},
    "details": {ticker: {strategy: (session, detail)}}, "reconstructed": bool}."""
    cursor.execute(LATEST_SQL, (INTERVAL, RULE_VERSION, last))
    row = cursor.fetchone()
    if row is None:
        return {"latest": None, "lanes": {}, "details": {}, "reconstructed": False}
    latest = _field(row, 0, "session_date")
    cursor.execute(LANES_SQL, (INTERVAL, RULE_VERSION, first, latest))
    lanes, reconstructed = {}, False
    for row in cursor.fetchall():
        sessions = _field(row, 2, "sessions")
        lanes.setdefault(_field(row, 0, "ticker"), {})[_field(row, 1, "strategy")] = {
            str(session): (int(direction), int(strength), state)
            for session, direction, strength, state in zip(
                sessions, _field(row, 3, "directions"), _field(row, 4, "strengths"), _field(row, 5, "states"))
        }
        reconstructed = reconstructed or bool(_field(row, 6, "reconstructed"))
    cursor.execute(DETAILS_SQL, (INTERVAL, RULE_VERSION, latest, latest))
    details = {}
    for row in cursor.fetchall():
        detail = _field(row, 3, "detail")
        details.setdefault(_field(row, 0, "ticker"), {})[_field(row, 1, "strategy")] = (
            json.loads(detail) if isinstance(detail, str) else detail)
    return {"latest": latest, "lanes": lanes, "details": details, "reconstructed": reconstructed}


def reconstruct_facts(frames, sessions, *, observed_at) -> list[dict]:
    """Re-evaluates past sessions from stored daily bars (the backfill): for each session, the six daily scanners run
    on every ticker's bars up to and including it, exactly as the daily job runs them on the latest session, and the
    result is reduced to rows. `frames`: ticker -> DataFrame (open, high, low, close, volume) indexed by session date,
    as `dashboard_frames` builds them. `sessions`: ISO dates, any order. A ticker with no bar on a session is left out
    of that session. Hindsight research: corporate-action review holds of the time are not replayed."""
    import pandas as pd

    from equity.portal_scanners import compute_default_scanner_snapshots, default_scanner_analysis

    rows = []
    for session in sorted(str(value) for value in sessions):
        stamp = pd.Timestamp(session)
        cut = {}
        for ticker, frame in frames.items():
            part = frame.loc[:stamp]
            if len(part) and part.index[-1] == stamp:
                cut[ticker] = part
        if not cut:
            continue
        tickers = sorted(cut)
        scanners = compute_default_scanner_snapshots(
            tickers, {ticker: frame.copy() for ticker, frame in cut.items()},
            {ticker: cut[ticker].copy() for ticker in ("SPY", "QQQ") if ticker in cut}, observed_at=observed_at)
        analysis = default_scanner_analysis(tickers, cut, scanners)
        rows.extend(facts_from_scanners(session, scanners, analysis))
    return rows
