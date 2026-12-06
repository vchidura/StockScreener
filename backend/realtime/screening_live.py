"""Dec 6 2026 (user, Stocks Screener): filter on live prices during the session.

The daily screening publication holds the last completed session's values; while a session runs it is republished
every 5 minutes with those same values, so a filter on price, change or volume answered yesterday's question. The
portal already reads every member's day-so-far bar from the final 1-minute bars (`ticker_repository.LIVE_1M_SQL`, the
live quote of the Close column, permanent since r205). This module overlays that bar on the publication's rows before
the predicate runs:

- price  = the newest final 1-minute close of the running session;
- change = price / the publication's close (the last completed session) - 1;
- volume = the running session's volume so far (sum of its final 1-minute bars).

Every other field stays the last completed session's (moving averages, momentum, indicators, setups, sector,
earnings): they are daily results. A member without a 1-minute bar yet has the three fields unavailable
(`LIVE_BAR_NOT_YET`), never zero and never yesterday's value. With no 1-minute bar for any member (feed not flowing)
nothing is overlaid and the status says so. Outside a running session, or when the publication already holds the
running session, nothing changes.
"""
from __future__ import annotations

from datetime import datetime
from typing import Mapping, Sequence

LIVE_VERSION = "screening_live_1m_v1"
LIVE_FIELDS = ("price", "change", "volume")
NOT_YET = "LIVE_BAR_NOT_YET"


def overlay_live(rows: Sequence[Mapping], *, publication_session: str, running: str | None,
                 bars: Mapping[str, Mapping] | None) -> tuple[list[dict], dict]:
    """The rows with the live fields replaced, and the live status for the answer.

    `bars`: security_id -> {"close_price", "volume", "bar_end", "minute_bars"} (a LIVE_1M_SQL row per member that has
    one); None when the read failed."""
    rows = [dict(row) for row in rows]
    if running is None:
        return rows, {"version": LIVE_VERSION, "status": "SESSION_CLOSED", "fields": list(LIVE_FIELDS)}
    base = {"version": LIVE_VERSION, "session": running, "base_session": publication_session, "fields": list(LIVE_FIELDS)}
    if str(publication_session) >= running:
        return rows, {**base, "status": "PUBLICATION_CURRENT"}
    if bars is None:
        return rows, {**base, "status": "LIVE_READ_FAILED"}
    if not bars:
        return rows, {**base, "status": "NO_LIVE_BARS"}
    joined, covered, as_of = [], 0, None
    for row in rows:
        values = dict(row.get("values") or {})
        missing = dict(row.get("missing") or {})
        bar = bars.get(str(row["security_id"]))
        close = values.get("price")
        if bar is None or not close or float(close) <= 0:
            for name in LIVE_FIELDS:
                values[name] = None
                missing[name] = NOT_YET if bar is None else "LIVE_BASE_UNAVAILABLE"
            joined.append({**row, "values": values, "missing": missing, "live": None})
            continue
        price = float(bar["close_price"])
        values.update(price=price, change=price / float(close) - 1, volume=float(bar["volume"]))
        for name in LIVE_FIELDS:
            missing.pop(name, None)
        end = bar["bar_end"]
        end = end if isinstance(end, datetime) else datetime.fromisoformat(str(end))
        as_of = end if as_of is None or end > as_of else as_of
        covered += 1
        joined.append({**row, "values": values, "missing": missing,
                       "live": {"as_of": end.isoformat(), "previous_close": float(close), "minute_bars": int(bar["minute_bars"])}})
    return joined, {**base, "status": "LIVE", "as_of": as_of.isoformat() if as_of else None, "covered": covered, "total": len(rows)}
