"""R67 (Nov 13): late start for the Options resident consumers (market-state, its detector router, flow).

A consumer with no checkpoint starts at journal offset 0, the stream's first frame. That is right when it is bound at
the open, but on Nov 13 the first binding came at 15:13 (R63), 38 minutes into the stream, and replaying from 0 at V4
volume never caught up (R65). None of these consumers needs the session's history to serve the current window:
market-state keeps one current quote and trade (and up to 8 recent quotes) per contract; the detector router and flow
start WARMING (flow's session volume baselines reconcile from the chain snapshot, SNAPSHOT_RECONCILED).

With REALTIME_V3_OPTIONS_LATE_START=ON, a consumer that has NO checkpoint starts at the journal point two minutes before
now instead of 0, and the resident barrier skips windows cut before that point (they were never consumed; they stay
missed instead of being marked complete with later state). A consumer that has a checkpoint resumes from it as before.
Off (the default) changes nothing.

G102 R67 follow-up (Nov 21, the OP5 companion; `evidence/consumer-start-20261120/RESULT.md`): with the fast preparation
the stream starts minutes before the first window binding, so a fixed read-back of 120 s would skip the opening prints.
`REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME` on market-state and flow refines the late start only:
| OFF (default, unset, blank) | today, byte for byte (the journal's age is not read) |
| ON | a consumer with NO stored checkpoint in a journal younger than five minutes (the earlier of its registration and
       its first frame) starts at offset 0, the stream's first frame, instead of the late-start point; the resident
       barrier then skips no window. An older journal still starts late, a stored checkpoint still resumes (a flow
       checkpoint set aside as stale still starts late), and with the late start off nothing changes |
Anything else and the role refuses to start (never silently OFF).
"""
from __future__ import annotations

import json
import os
import sys
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone

from .journal import RawJournalReader

OPTIONS_LATE_START_SWITCH = "REALTIME_V3_OPTIONS_LATE_START"
OPTIONS_LATE_START_LOOKBACK = timedelta(seconds=120)
WARMING_LATE_START = "WARMING_LATE_START"


def options_late_start_enabled(environment: Mapping[str, str] | None = None) -> bool:
    values = environment if isinstance(environment, Mapping) else os.environ
    value = values.get(OPTIONS_LATE_START_SWITCH)
    if value is None and values is not os.environ:
        value = os.environ.get(OPTIONS_LATE_START_SWITCH)
    return str(value or "").strip().upper() == "ON"


OPTIONS_STALE_CHECKPOINT_AGE = timedelta(minutes=10)


def options_checkpoint_stale(path, committed_raw_offset: int, *, now: datetime | None = None) -> bool:
    """True when a stored checkpoint is more than OPTIONS_STALE_CHECKPOINT_AGE behind the journal (its raw offset is
    before the frame of a window cut that long ago): resuming it would replay that backlog, so a late start begins at
    the late point instead (Nov 13: flow's checkpoint was ~1 h behind at 16:21)."""
    at = (now or datetime.now(timezone.utc)) - OPTIONS_STALE_CHECKPOINT_AGE
    raw, _ = RawJournalReader(path).offsets_at(at)
    return int(raw) > 0 and int(committed_raw_offset) < int(raw)


def options_late_start_point(path, *, now: datetime | None = None) -> tuple[datetime, int, int]:
    """(cutoff, raw_offset, event_offset): where a window cut two minutes ago ends in this journal; offsets are 0 for an
    empty journal (then the late start is the normal start)."""
    at = (now or datetime.now(timezone.utc)) - OPTIONS_LATE_START_LOOKBACK
    raw, event = RawJournalReader(path).offsets_at(at)
    return at, int(raw), int(event)


CONSUMER_START_FROM_FIRST_FRAME_SETTING = "REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME"
CONSUMER_START_FROM_FIRST_FRAME_SETTING_EVENT = "CONSUMER_START_FROM_FIRST_FRAME_SETTING"
# A five-minute backlog reaches the first barrier in about two minutes (catch-up 0.35-0.45 s per second of stream,
# Nov 19-20); ten minutes would take about 4-4.5 min, too close to a window's five-minute deadline.
CONSUMER_START_FIRST_FRAME_MAX_JOURNAL_AGE = timedelta(minutes=5)
_FIRST_FRAME_MODES = ("OFF", "ON")


def consumer_start_from_first_frame_mode(environment: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME`: OFF (unset or blank) or ON; anything else raises. Read like the
    late start: the role's environment, then the process environment when the role's has no such key."""
    values = environment if isinstance(environment, Mapping) else os.environ
    raw = values.get(CONSUMER_START_FROM_FIRST_FRAME_SETTING)
    if raw is None and values is not os.environ:
        raw = os.environ.get(CONSUMER_START_FROM_FIRST_FRAME_SETTING)
    value = str(raw or "").strip().upper() or "OFF"
    if value not in _FIRST_FRAME_MODES:
        raise ValueError(f"{CONSUMER_START_FROM_FIRST_FRAME_SETTING} must be OFF or ON, not {raw!r}")
    return value


def options_first_frame_start(path, mode: str, *, now: datetime | None = None) -> tuple[bool, datetime | None]:
    """(start at offset 0, the journal's start). OFF: (False, None) and the journal is not read. ON: True when the
    journal began less than CONSUMER_START_FIRST_FRAME_MAX_JOURNAL_AGE ago; False (the late start applies as before)
    for an older journal or one with no start recorded. Called only where the late start would apply."""
    if mode not in _FIRST_FRAME_MODES:
        raise ValueError(f"{CONSUMER_START_FROM_FIRST_FRAME_SETTING} must be OFF or ON, not {mode!r}")
    if mode != "ON":
        return False, None
    started = RawJournalReader(path).started_at()
    if started is None:
        return False, None
    at = now or datetime.now(timezone.utc)
    return at - started < CONSUMER_START_FIRST_FRAME_MAX_JOURNAL_AGE, started


def log_consumer_start_from_first_frame_setting(mode: str, role: str) -> None:
    """One start line on the market-state and flow services (the operator's check right after the deploy)."""
    try:
        document = {
            "max_journal_age_seconds": int(CONSUMER_START_FIRST_FRAME_MAX_JOURNAL_AGE.total_seconds()),
            "mode": mode,
            "role": role,
            "setting": CONSUMER_START_FROM_FIRST_FRAME_SETTING,
        }
        print(
            f"{CONSUMER_START_FROM_FIRST_FRAME_SETTING_EVENT} "
            f"{json.dumps(document, sort_keys=True, separators=(',', ':'))}",
            file=sys.stderr,
            flush=True,
        )
    except Exception:  # noqa: BLE001 - a log line never stops the service
        pass
