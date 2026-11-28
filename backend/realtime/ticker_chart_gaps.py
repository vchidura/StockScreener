"""Nov 28 2026 (fix session, item P1-2 backend): a chart whose session bar is missing is served with the gap labelled.

Nov 27 15:30-15:54 UTC: the 15:30 5m bar was missing for every member until the missed-window sweep re-derived it, and
every Ticker Workspace published meanwhile carried no 5m chart (`missing_producers.raw_history` =
NATIVE_5M_HISTORY_INCOMPLETE): `/api/stock/{T}/chart?interval=5m` answered 503 RETAINED_INTERVAL_UNAVAILABLE 61 times
(the Market Conditions XLB chart) and the Dashboard's session bars named the members unavailable. The publication's
manifest still holds the 5m lineage-head group the projection read (count, first / last bar, revision chain): the bars
it had, without the missing one.

REALTIME_V2_API_CHART_GAP_FALLBACK (API role; read at every such read):
- unset / blank / OFF: as before, byte for byte - such a chart is refused (503 with the missing-producer reason).
- RECORD: still refused; one log line per workspace snapshot and interval (`TICKER_CHART_GAP_FALLBACK_RECORD`) says
  what ON would serve: the bars of the lineage group, the bars the session calendar expects in its range, the
  difference and the group's last bar end. No database read.
- ON: the chart is composed from that lineage-head group exactly as a published chart is (the same head read and
  verification, and the same drawing from the current bars when a bar in the range was revised or re-derived since),
  and every point that follows a hole carries one more key, `gap_before`: how many bars of its session are missing
  right before it (a session's first bar counts from the session open). Points of a complete chart never carry it.
  Freshness is checked against the group's last bar end in place of the chart market time the workspace lacks.
Only 5m, and only when the workspace names NATIVE_5M_HISTORY_INCOMPLETE as its raw-history reason and no reason for
the chart itself: a split inside the raw window (RAW_SPLIT_WINDOW_REVIEW), no retained 5m history, and the 15m / 30m /
1h charts (the projection does not verify those against 5m sources while 5m is incomplete) keep the refusal.
Anything but OFF / RECORD / ON raises.
"""
from __future__ import annotations

import logging
import os
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from threading import Lock

import exchange_calendars

from .ticker_references import chart_group_key

CHART_GAP_FALLBACK_SWITCH = "REALTIME_V2_API_CHART_GAP_FALLBACK"
GAP_FALLBACK_REASONS = frozenset({"NATIVE_5M_HISTORY_INCOMPLETE"})
GAP_INTERVAL_MINUTES = {"5m": 5}
_RECORDED: OrderedDict = OrderedDict()
_RECORDED_LIMIT = 4096
_RECORDED_GUARD = Lock()


def chart_gap_fallback_mode(environ=None) -> str:
    raw = (os.environ if environ is None else environ).get(CHART_GAP_FALLBACK_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "RECORD", "ON"):
        raise ValueError(f"{CHART_GAP_FALLBACK_SWITCH} must be OFF, RECORD or ON, not {raw!r}")
    return value


def gap_fallback_group(payload, interval):
    """The lineage-head group key a workspace without this interval's chart can draw it from, or None."""
    if interval not in GAP_INTERVAL_MINUTES:
        return None
    refs = payload.get("chart_refs")
    if refs is None or interval in refs:
        return None
    missing = payload.get("missing_producers") or {}
    if missing.get("raw_history") not in GAP_FALLBACK_REASONS or f"chart:{interval}" in missing:
        return None
    group = chart_group_key(interval)
    head = (((payload.get("_chart_source") or {}).get("bar_lineage") or {}).get("groups") or {}).get(group)
    return group if head and head.get("count") else None


def label_chart_gaps(points, interval):
    """`points` (ordered by time) with `gap_before` on each point that follows missing bars of its own session."""
    step = GAP_INTERVAL_MINUTES[interval] * 60
    calendar = exchange_calendars.get_calendar("XNYS")
    labelled, session, expected = [], None, None
    for point in points:
        start = int(point["time"])
        day = datetime.fromtimestamp(start, timezone.utc).date().isoformat()
        if day != session:
            session = day
            expected = int(calendar.session_open(day).timestamp()) if calendar.is_session(day) else start
        missing = (start - expected) // step if start > expected else 0
        labelled.append(dict(point, gap_before=int(missing)) if missing > 0 else point)
        expected = start + step
    return labelled


def expected_bar_count(first_bar_start, last_bar_end, interval) -> int:
    """The bars of `interval` the XNYS sessions hold from `first_bar_start` to `last_bar_end`."""
    first, last = (datetime.fromisoformat(value) for value in (first_bar_start, last_bar_end))
    step = timedelta(minutes=GAP_INTERVAL_MINUTES[interval])
    calendar = exchange_calendars.get_calendar("XNYS")
    count = 0
    for session in calendar.sessions_in_range(first.date().isoformat(), last.date().isoformat()):
        begin = max(calendar.session_open(session).to_pydatetime(), first)
        end = min(calendar.session_close(session).to_pydatetime(), last)
        if end > begin:
            count += int((end - begin) // step)
    return count


def record_gap_fallback(payload, interval, group) -> None:
    """RECORD: one line per snapshot and interval naming what ON would serve. Never raises."""
    try:
        source = payload["_chart_source"]
        key = (str(source["snapshot_id"]), interval)
        with _RECORDED_GUARD:
            if key in _RECORDED:
                return
            _RECORDED[key] = True
            while len(_RECORDED) > _RECORDED_LIMIT:
                _RECORDED.popitem(last=False)
        head = source["bar_lineage"]["groups"][group]
        expected = expected_bar_count(head["first_bar_start"], head["last_bar_end"], interval)
        logging.getLogger(__name__).warning(
            "TICKER_CHART_GAP_FALLBACK_RECORD ticker=%s interval=%s snapshot=%s bars=%s expected=%s missing=%s "
            "last_bar_end=%s", source.get("ticker"), interval, key[0], head["count"], expected,
            expected - int(head["count"]), head["last_bar_end"],
        )
    except Exception:  # noqa: BLE001 - a record line never fails the read
        logging.getLogger(__name__).warning("TICKER_CHART_GAP_FALLBACK_RECORD unavailable", exc_info=True)
