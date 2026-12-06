"""Dec 5 2026 (user, Sector Intelligence): the earnings dates of a set of stocks (one sector's tracked members) in one
bounded, cached API read.

Source: each stock's published Ticker Workspace calendar (`read(ticker, "calendar")`, the same answer the ticker page and
`/api/options/calendar/{ticker}` give). The API's database role does not read `ref.market_event_*` directly (they are not
API relations in `relation_registry`), so this read stays inside what the API already serves and needs no grant.

A stock is `SCHEDULED` (an earnings date in the window), `NONE_IN_WINDOW` (published earnings coverage, no date),
`NO_COVERAGE` (no earnings coverage published: the provider did not answer - unknown, never "no earnings", G92) or
`NOT_PUBLISHED` (no workspace for it). Reports of the last LOOKBACK_DAYS are kept and flagged `past`.

Bounds: at most MAXIMUM_TICKERS tickers and MAXIMUM_DAYS_FORWARD days ahead; answers are cached in the API for
CACHE_SECONDS per (tickers, window, cohort, day). Read-only.
"""
from __future__ import annotations

import re
from collections import OrderedDict
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import date, datetime, timedelta
from threading import Lock

CONTRACT = "sector-earnings-v1"
MAXIMUM_TICKERS = 150
MAXIMUM_DAYS_FORWARD = 60
LOOKBACK_DAYS = 7
CACHE_SECONDS = 600
CACHE_SIZE = 32
_TICKER = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


def normalize_tickers(raw: str | Iterable[str]) -> tuple[str, ...]:
    """Upper-case, de-duplicated, sorted tickers; ValueError for a malformed one, none at all, or too many."""
    values = raw.split(",") if isinstance(raw, str) else list(raw)
    tickers = sorted({value.strip().upper() for value in values if value and value.strip()})
    if not tickers:
        raise ValueError("at least one ticker is required")
    if len(tickers) > MAXIMUM_TICKERS:
        raise ValueError(f"at most {MAXIMUM_TICKERS} tickers per read ({len(tickers)} given)")
    bad = [ticker for ticker in tickers if not _TICKER.match(ticker)]
    if bad:
        raise ValueError(f"malformed ticker: {bad[0]}")
    return tuple(tickers)


def _day(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10]
    return str(value)[:10]


def summarize_calendars(calendars: Mapping[str, Mapping | None], tickers: Sequence[str], *, cutoff: datetime,
                        days_forward: int) -> dict:
    """The contract's answer from each ticker's published calendar (`data` of the calendar read; None when the ticker
    has no published workspace)."""
    if not 1 <= days_forward <= MAXIMUM_DAYS_FORWARD:
        raise ValueError(f"days_forward must be 1 to {MAXIMUM_DAYS_FORWARD}")
    today = cutoff.date()
    start, end = (today - timedelta(days=LOOKBACK_DAYS)).isoformat(), (today + timedelta(days=days_forward)).isoformat()
    today_text = today.isoformat()
    events, members, sources = [], {}, set()
    for ticker in tickers:
        data = calendars.get(ticker)
        if data is None:
            members[ticker] = {"state": "NOT_PUBLISHED", "coverage_end": None}
            continue
        own = {}
        for event in data.get("events") or ():
            if event.get("event_type") != "EARNINGS" or event.get("status") == "CANCELED":
                continue
            if (event.get("affected_underlying") or ticker) != ticker:
                continue
            day = _day(event.get("scheduled_time"))
            if day is None or not start <= day <= end:
                continue
            own[day] = {"ticker": ticker, "date": day, "time_precision": event.get("time_precision") or "UNKNOWN",
                        "status": event.get("status") or "SCHEDULED", "past": day < today_text}
            if event.get("source"):
                sources.add(str(event["source"]).strip())
        events.extend(own.values())
        rows = [row for row in data.get("coverage") or ()
                if row.get("event_type") == "EARNINGS" and (row.get("affected_underlying") or ticker) == ticker]
        sources.update(str(row["source"]).strip() for row in rows if row.get("source"))
        coverage = [_day(row.get("window_end")) for row in rows]
        coverage_end = max((value for value in coverage if value), default=None)
        if any(not item["past"] for item in own.values()):
            state = "SCHEDULED"
        elif coverage_end is not None:
            state = "NONE_IN_WINDOW"
        else:
            state = "NO_COVERAGE"
        members[ticker] = {"state": state, "coverage_end": coverage_end}
    events.sort(key=lambda item: (item["date"], item["ticker"]))
    return {
        "contract": CONTRACT,
        "source": ", ".join(sorted(source for source in sources if source)) or "stored calendar",
        "as_of": cutoff.isoformat(),
        "window": {"start": start, "today": today_text, "end": end},
        "events": events,
        "members": members,
        "truncated": False,
    }


class SectorEarningsCache:
    """Answers kept CACHE_SECONDS per key; at most CACHE_SIZE entries."""

    def __init__(self, ttl: float = CACHE_SECONDS, size: int = CACHE_SIZE, monotonic: Callable[[], float] | None = None):
        import time

        self._ttl, self._size = ttl, size
        self._now = monotonic or time.monotonic
        self._items: OrderedDict = OrderedDict()
        self._guard = Lock()

    def read(self, key, load: Callable[[], dict]) -> dict:
        now = self._now()
        with self._guard:
            hit = self._items.get(key)
            if hit is not None and now - hit[0] < self._ttl:
                return hit[1]
        value = load()
        with self._guard:
            self._items[key] = (now, value)
            self._items.move_to_end(key)
            while len(self._items) > self._size:
                self._items.popitem(last=False)
        return value
