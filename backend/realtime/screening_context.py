"""Dec 6 2026 (user, Stocks Screener rebuild): the context fields joined to a stored screening publication at read time.

The stored publication fixes its own field contract (`research.screening.FIELDS`); these fields come from data the API
already serves, for the session the publication describes:

  stock_research_board  RSI 14, ADX 14, ATR % 14, 5/20/60-day change, position in and distance from the 52-week range,
                        direction bias and active strategy setups (`/api/stocks/research/board`, computed from the
                        stored daily bars). Used only when the board's session equals the publication's.
  security_reference    sector and market cap, the newest `ref.security_revisions` row observed by the read's cutoff.
  earnings_calendar     the next scheduled earnings date from the published ticker calendars
                        (`/api/stocks/earnings-calendar`), in calendar days from the publication's session.

A missing value is never zero: each row says why (`missing[field]`). Nothing here reads a database; the repository
reads the reference rows and the API reads the board and calendars (bounded, cached).
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from threading import Lock
import time

from research.screening import CONTEXT_FIELDS, CONTEXT_VERSION, SECTORS

RESEARCH_FIELDS = ("return_5", "return_20", "return_60", "rsi_14", "adx_14", "atr_pct_14", "range_position_52w",
                   "from_high_52w", "bias", "active_setup")
REFERENCE_FIELDS = ("sector", "market_cap")
EARNINGS_FIELDS = ("earnings_in_days", "earnings_window")
EARNINGS_DAYS_FORWARD = 60
EARNINGS_WINDOW_DAYS = 30
BIAS = {"Long bias": "LONG_BIAS", "Leaning long": "LEANING_LONG", "Mixed": "MIXED", "Leaning short": "LEANING_SHORT",
        "Short bias": "SHORT_BIAS"}
CACHE_SECONDS = 900
CACHE_SIZE = 4


def _finite(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and number not in (float("inf"), float("-inf")) else None


def research_values(row: Mapping | None) -> tuple[dict, dict]:
    """One Stocks Research board row as context values (fractions stay fractions; RSI and ADX are 0-100)."""
    if not row:
        return {}, {name: "NOT_IN_RESEARCH_UNIVERSE" for name in RESEARCH_FIELDS}
    returns = row.get("returns") or {}
    longs, shorts = row.get("active_long"), row.get("active_short")
    values = {
        "return_5": _finite(returns.get("5")), "return_20": _finite(returns.get("20")),
        "return_60": _finite(returns.get("60")), "rsi_14": _finite(row.get("rsi")), "adx_14": _finite(row.get("adx")),
        "atr_pct_14": _finite(row.get("atr_pct")), "range_position_52w": _finite(row.get("range_position")),
        "from_high_52w": _finite(row.get("from_high")), "bias": BIAS.get(row.get("direction")),
        "active_setup": None if not isinstance(longs, int) or not isinstance(shorts, int)
        else "BOTH" if longs and shorts else "LONG" if longs else "SHORT" if shorts else "NONE",
    }
    missing = {name: "RESEARCH_VALUE_UNAVAILABLE" for name, value in values.items() if value is None}
    return {name: value for name, value in values.items() if value is not None}, missing


def earnings_values(state: Mapping | None, events: Sequence[Mapping], *, session: date, instrument_type) -> tuple[dict, dict]:
    """The next scheduled earnings after `session` within EARNINGS_DAYS_FORWARD days. A fund has none to report; a stock
    without calendar coverage is unknown, never "no earnings"."""
    if instrument_type in ("ETF", "ETV"):
        return {}, {name: "NOT_APPLICABLE_FUND" for name in EARNINGS_FIELDS}
    if not state:
        return {}, {name: "EARNINGS_NOT_PUBLISHED" for name in EARNINGS_FIELDS}
    status = state.get("state")
    if status in ("NO_COVERAGE", "NOT_PUBLISHED"):
        reason = "EARNINGS_COVERAGE_UNAVAILABLE" if status == "NO_COVERAGE" else "EARNINGS_NOT_PUBLISHED"
        return {}, {name: reason for name in EARNINGS_FIELDS}
    upcoming = []
    for event in events:
        try:
            day = date.fromisoformat(str(event.get("date")))
        except ValueError:
            continue
        if event.get("status", "SCHEDULED") == "SCHEDULED" and day > session:
            upcoming.append((day - session).days)
    days = min(upcoming, default=None)
    if days is not None and days <= EARNINGS_DAYS_FORWARD:
        window = "NEXT_7_DAYS" if days <= 7 else "DAYS_8_30" if days <= EARNINGS_WINDOW_DAYS else "NOT_IN_30_DAYS"
        return {"earnings_in_days": days, "earnings_window": window}, {}
    # "Not in 30 days" only where the published coverage reaches that far; otherwise unknown, never "none".
    try:
        covered = (date.fromisoformat(str(state.get("coverage_end"))) - session).days >= EARNINGS_WINDOW_DAYS
    except ValueError:
        covered = False
    if not covered:
        return {}, {name: "EARNINGS_COVERAGE_SHORT" for name in EARNINGS_FIELDS}
    return {"earnings_window": "NOT_IN_30_DAYS"}, {"earnings_in_days": "NONE_IN_COVERED_WINDOW"}


def reference_values(row: Mapping | None, *, instrument_type) -> tuple[dict, dict]:
    if not row:
        return {}, {name: "SECURITY_REFERENCE_UNAVAILABLE" for name in REFERENCE_FIELDS}
    values, missing = {}, {}
    sector = row.get("sector")
    if sector in SECTORS:
        values["sector"] = sector
    else:
        missing["sector"] = "NOT_APPLICABLE_FUND" if instrument_type in ("ETF", "ETV") else \
            "SECTOR_UNAVAILABLE" if not sector else "SECTOR_NOT_IN_CATALOG"
    cap = _finite(row.get("market_cap"))
    if cap is not None and cap > 0:
        values["market_cap"] = cap
    else:
        missing["market_cap"] = "NOT_APPLICABLE_FUND" if instrument_type in ("ETF", "ETV") else "MARKET_CAP_UNAVAILABLE"
    return values, missing


def join_context(rows: Sequence[Mapping], *, session: date, sources: Mapping | None, reference: Mapping[str, Mapping] | None,
                 calendar_session: date | None = None):
    """The publication's rows with the context fields added to `values` / `missing`, and the coverage of each field.

    `sources`: {"research": board or None, "research_reason": str|None, "earnings": calendar read or None,
    "earnings_reason": str|None}. `reference`: security_id -> {"sector", "market_cap"} (None: not read).
    `calendar_session` (Dec 6): the day earnings are counted from - today while a session runs (default `session`)."""
    sources = sources or {}
    board = sources.get("research")
    research_reason = sources.get("research_reason") or "RESEARCH_UNAVAILABLE"
    if board is not None and str(board.get("session")) != session.isoformat():
        board, research_reason = None, "RESEARCH_SESSION_MISMATCH"
    by_ticker = {item["ticker"]: item for item in (board or {}).get("rows", ()) if isinstance(item, Mapping)}
    earnings = sources.get("earnings")
    members = (earnings or {}).get("members") or {}
    events: dict[str, list] = {}
    for event in (earnings or {}).get("events") or ():
        events.setdefault(event.get("ticker"), []).append(event)
    joined, coverage = [], {name: 0 for name in CONTEXT_FIELDS}
    for row in rows:
        kind = (row.get("values") or {}).get("instrument_type")
        values, missing = {}, {}
        if board is None:
            missing.update({name: research_reason for name in RESEARCH_FIELDS})
        else:
            found, reasons = research_values(by_ticker.get(row["ticker"]))
            values.update(found); missing.update(reasons)
        if reference is None:
            missing.update({name: "SECURITY_REFERENCE_UNAVAILABLE" for name in REFERENCE_FIELDS})
        else:
            found, reasons = reference_values(reference.get(str(row["security_id"])), instrument_type=kind)
            values.update(found); missing.update(reasons)
        if earnings is None:
            reason = sources.get("earnings_reason") or "EARNINGS_UNAVAILABLE"
            missing.update({name: ("NOT_APPLICABLE_FUND" if kind in ("ETF", "ETV") else reason) for name in EARNINGS_FIELDS})
        else:
            found, reasons = earnings_values(members.get(row["ticker"]), events.get(row["ticker"], ()), session=calendar_session or session,
                                             instrument_type=kind)
            values.update(found); missing.update(reasons)
        for name in values:
            coverage[name] += 1
        joined.append({**row, "values": {**row.get("values", {}), **values}, "missing": {**row.get("missing", {}), **missing}})
    return joined, {"version": CONTEXT_VERSION, "coverage": coverage, "research_session": (board or {}).get("session"),
                    "research_status": "READY" if board is not None else research_reason,
                    "earnings_status": "READY" if earnings is not None else sources.get("earnings_reason") or "EARNINGS_UNAVAILABLE",
                    "earnings_as_of": (earnings or {}).get("as_of")}


class ContextSourceCache:
    """Bounded, time-limited cache of the context sources per key (cohort, session day); one load at a time."""

    def __init__(self, ttl: float = CACHE_SECONDS, size: int = CACHE_SIZE, monotonic=time.monotonic):
        self._ttl, self._size, self._now = ttl, size, monotonic
        self._items: dict = {}
        self._lock = Lock()

    def read(self, key, load):
        with self._lock:
            found = self._items.get(key)
            if found is not None and self._now() - found[0] < self._ttl:
                return found[1]
            value = load()
            self._items[key] = (self._now(), value)
            while len(self._items) > self._size:
                self._items.pop(next(iter(self._items)))
            return value
