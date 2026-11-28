"""Universe sizing 3.3 (Nov 15): a member minute with no trade inside a session.

The stream has no AM bar for a minute without a trade, and the REST repair's full-session answer has none either. Until
this rule, the gap repair raised "provider did not return every missing minute", waived the gap, and the Equity input
gate failed the whole five-minute window for every member (Nov 13 E:18:05 on a GS minute). With the switch on:

- the gap repair records such minutes as provider-confirmed empty on the gap row
  (`rt.stream_gaps.provider_confirmed_empty_starts`, migration 054) when the provider's answer is healthy (it holds
  bars after the hole, so the provider is not merely behind) and closes the gap as REPAIRED;
- the input gate accepts a member minute only when such a REPAIRED gap of the window's ingress plan records it.

Nothing is filled or synthesized (INV-5). The 5m finalizer already derives a sparse window on gap-free coverage (r88);
the ticker 1m chart labels the hole (`NATIVE_1M_HISTORY_INCOMPLETE`).

Switch off (default): no new column is read or written, so the code is safe before migration 054.
"""
from __future__ import annotations

import os
from collections.abc import Mapping

CONFIRMED_EMPTY_MINUTES_SWITCH = "REALTIME_V2_CONFIRMED_EMPTY_MINUTES"
# A no-trade stretch inside one repair hole; a longer hole stays a waived gap (an outage or a halt).
MAX_CONFIRMED_EMPTY_MINUTES_PER_HOLE = 5


def confirmed_empty_minutes_enabled(environ: Mapping[str, str] | None = None) -> bool:
    value = (os.environ if environ is None else environ).get(CONFIRMED_EMPTY_MINUTES_SWITCH, "")
    return value.strip().upper() in {"ON", "1", "TRUE"}


# Nov 24 (105 members): three Equity windows were lost on one member minute without a trade (AMT 16:53, 17:37; TMO
# 18:09), and the Options window of the same cutoff with each. The rule above was built but never switched on, and
# switched on it still lost the window: the repair only looked at minutes older than 180 s, the input gate blocked
# 15 s after the cutoff with no retry in the session, and the repair's own closure check counted a recorded empty
# minute as still missing, so it planned the same hole again until its retries were used.
#
# REALTIME_V2_MEMBER_HOLE_GRACE_SECONDS (the Equity controller; unset = off): a minute that at most
# MAX_MEMBER_HOLE_MEMBERS members lack while every other member has it stored is repaired once it is this many
# seconds old, not 180. 65 is the smallest useful value: the provider's answer must hold the NEXT minute's bar
# (the healthy-answer rule), which exists 60 s after the missing minute's end.
# REALTIME_V2_INPUT_GATE_EMPTY_MINUTE_WAIT_SECONDS (the Equity scheduler / window; unset = off): when the gate's
# only defect is such a member minute it reads again every INPUT_GATE_POLL_SECONDS for at most this long (never past
# the window's deadline) before it blocks. A hole in the window's last minute needs about 65 s after the cutoff.
# Both only act with REALTIME_V2_CONFIRMED_EMPTY_MINUTES on. Any value that is not a whole number of seconds in
# range raises at the first use.
MEMBER_HOLE_GRACE_SWITCH = "REALTIME_V2_MEMBER_HOLE_GRACE_SECONDS"
INPUT_GATE_WAIT_SWITCH = "REALTIME_V2_INPUT_GATE_EMPTY_MINUTE_WAIT_SECONDS"
MAX_MEMBER_HOLE_MEMBERS = 3
INPUT_GATE_POLL_SECONDS = 2.0


def _seconds(name: str, low: int, high: int, environ) -> int | None:
    raw = (os.environ if environ is None else environ).get(name)
    if raw is None or not raw.strip():
        return None
    try:
        value = int(raw.strip())
    except ValueError:
        value = -1
    if not low <= value <= high:
        raise ValueError(f"{name} must be a whole number of seconds from {low} to {high}, not {str(raw)[:40]!r}")
    return value


def member_hole_grace_seconds(environ: Mapping[str, str] | None = None) -> int | None:
    """None = off. Below 180 (the ordinary storage grace), at least 5."""
    if not confirmed_empty_minutes_enabled(environ):
        return None
    return _seconds(MEMBER_HOLE_GRACE_SWITCH, 5, 179, environ)


def input_gate_empty_minute_wait_seconds(environ: Mapping[str, str] | None = None) -> int | None:
    """None = off. At most 120 s."""
    if not confirmed_empty_minutes_enabled(environ):
        return None
    return _seconds(INPUT_GATE_WAIT_SWITCH, 1, 120, environ)


# Nov 27 (fix session Nov 28, item P0-1): AMT had no trade 15:11-15:12 and 17:00-17:01; three Equity windows (E:15:15,
# 15:35, 17:05) and the Options windows after them were lost. The member-hole repair at 15:13:05 asked for 15:11 while
# the provider could hold no bar after it yet (AMT's next trade was 15:13), so the healthy-answer rule above refused
# and the gap row was waived. The hole then grew to 15:11-15:13; its first attempt row got the SAME gap id as the
# waived one (the id holds the hole start and attempt number, not the end, and the attempt was counted per start AND
# end), so every later plan failed "gap repair plan conflicts with durable gap state" every 300 s, and the planner,
# which always takes the oldest hole first, never repaired a newer one.
#
# REALTIME_V2_CONFIRMED_EMPTY_RECHECK (gap repair child + Equity controller; needs REALTIME_V2_CONFIRMED_EMPTY_MINUTES):
#   OFF (unset): as before.
#   RECORD: the controller logs "RECORD: ... would wait for a later provider bar" where ON would act; nothing changes.
#   ON: (1) a member whose missing minutes the provider's answer lacks only because no bar after the hole exists yet
#       is PENDING_LATER_BAR: its row is waived WITHOUT an operator alert (ledger failure STREAM_GAP_REPAIR_PENDING_
#       LATER_BAR) and the controller plans the hole again after the next minute closes (at most
#       MAX_CONFIRMED_EMPTY_RECHECKS times per hole start) instead of spending its second attempt at once;
#       (2) repair attempts are counted per hole START, so a hole that grew gets a new gap row (no id collision).
# REALTIME_V2_REPAIR_TERMINAL_HOLE_SKIP (Equity controller):
#   OFF (unset): as before (the oldest hole is planned again every 300 s, newer holes wait).
#   RECORD: logs "RECORD: ... would skip terminal hole" where ON would skip; nothing changes.
#   ON: a hole whose repair ended blocked (anything but AUTHORIZATION_EXHAUSTED) is skipped by the planner and the
#       member-hole path for 300 s (REPAIR_BLOCKED_RETRY_SECONDS), so newer holes are repaired meanwhile; it is tried
#       again after each back-off, at most REPAIR_MAXIMUM_RETRIES times.
CONFIRMED_EMPTY_RECHECK_SWITCH = "REALTIME_V2_CONFIRMED_EMPTY_RECHECK"
REPAIR_TERMINAL_HOLE_SKIP_SWITCH = "REALTIME_V2_REPAIR_TERMINAL_HOLE_SKIP"
MAX_CONFIRMED_EMPTY_RECHECKS = 5
SWITCH_MODES = ("OFF", "RECORD", "ON")


def _mode(name: str, environ) -> str:
    raw = (os.environ if environ is None else environ).get(name, "")
    value = raw.strip().upper() or "OFF"
    if value not in SWITCH_MODES:
        raise ValueError(f"{name} must be one of OFF, RECORD, ON, not {str(raw)[:40]!r}")
    return value


def confirmed_empty_recheck_mode(environ: Mapping[str, str] | None = None) -> str:
    """OFF unless REALTIME_V2_CONFIRMED_EMPTY_MINUTES is on as well."""
    if not confirmed_empty_minutes_enabled(environ):
        return "OFF"
    return _mode(CONFIRMED_EMPTY_RECHECK_SWITCH, environ)


def repair_terminal_hole_skip_mode(environ: Mapping[str, str] | None = None) -> str:
    return _mode(REPAIR_TERMINAL_HOLE_SKIP_SWITCH, environ)


def load_confirmed_empty_minutes_cursor(cursor, *, plan_id, instrument_ids, start, end) -> set:
    """(instrument_id, minute start) of the member minutes recorded provider-confirmed empty on a REPAIRED gap of
    this ingress plan, inside [start, end). Empty with the switch off (the column is then never read)."""
    if not confirmed_empty_minutes_enabled():
        return set()
    cursor.execute(
        "SELECT gap.instrument_id,empty_start "
        "FROM rt.stream_gaps AS gap "
        "CROSS JOIN LATERAL unnest(gap.provider_confirmed_empty_starts) AS empty_start "
        "WHERE gap.plan_id=%s AND gap.instrument_id=ANY(%s::bigint[]) AND gap.recovery_status='REPAIRED' "
        "AND empty_start>=%s AND empty_start<%s",
        (str(plan_id), list(instrument_ids), start, end),
    )
    return {(int(row[0]), row[1]) for row in cursor.fetchall()}
