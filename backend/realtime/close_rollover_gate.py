"""Nov 27 (fix session Nov 28, item P0-2): the close window of the week's last session ran before the week's rollover.

The Friday early close's E:18:00-retry2 (R77, 18:17:44) published 17 of 147 ticker workspaces: on the week's last
session the close projection adds the 1wk decision window (`ticker_projection.completed_ticker_decision_windows`), so
its weekly plan holds this week's period, but the 1WK rollover wrote that period's adjusted bar only from 18:07 to
18:19:49. The 130 members whose row was not there yet failed: 129 with an exchange_calendars error (their listing date,
CAT 1929, COP 1972, C 1986 ..., went to `session_on_or_after` through `equity_history.listing_gap_period`, and the XNYS
calendar starts 20 years back) and COIN (listed 2021, inside the calendar) with "Ticker native adjusted weekly history
drift" - the same missing row. The Market Board's close view then showed 23 instruments and no SPY / QQQ / IWM. A
regular close completes after the rollover (about 22:30), which is why it had not shown before. Month ends (1mo) take
the same path.

REALTIME_V2_CLOSE_ROLLOVER_GATE (Equity scheduler window child; the ticker projection):
  OFF (unset): as before.
  RECORD: the close window's materialize stage logs how many members still lack the period's row where ON would wait;
          nothing changes.
  ON: (b) on the week's / month's last session the close window waits (CLOSING_DAILY_INPUTS_PENDING, the reason R77
      already retries every 10 minutes after the drain deadline) until every member's ADJUSTED 1wk / 1mo bar of the
      period ending today is visible, as it already waits for the daily bars; (a) a listing date before the calendar's
      first session is "listed before the depth" in `listing_gap_period` - no calendar call, never raises.
"""
from __future__ import annotations

import os
from collections.abc import Mapping
from datetime import date

import exchange_calendars

CLOSE_ROLLOVER_GATE_SWITCH = "REALTIME_V2_CLOSE_ROLLOVER_GATE"
CLOSING_PERIOD_INPUTS_PENDING = "CLOSING_PERIOD_INPUTS_PENDING"


def close_rollover_gate_mode(environ: Mapping[str, str] | None = None) -> str:
    raw = (os.environ if environ is None else environ).get(CLOSE_ROLLOVER_GATE_SWITCH, "")
    value = raw.strip().upper() or "OFF"
    if value not in ("OFF", "RECORD", "ON"):
        raise ValueError(f"{CLOSE_ROLLOVER_GATE_SWITCH} must be one of OFF, RECORD, ON, not {str(raw)[:40]!r}")
    return value


def closing_period_intervals(session: date) -> tuple[str, ...]:
    """The adjusted periods that end with this session's close: 1wk on the week's last session, 1mo on the month's
    (the same test as `ticker_projection.completed_ticker_decision_windows`)."""
    calendar = exchange_calendars.get_calendar("XNYS")
    following = calendar.next_session(str(session)).date()
    intervals = []
    if following.isocalendar()[:2] != session.isocalendar()[:2]:
        intervals.append("1wk")
    if (following.year, following.month) != (session.year, session.month):
        intervals.append("1mo")
    return tuple(intervals)
