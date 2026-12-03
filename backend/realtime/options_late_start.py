"""R67 (Nov 13): late start for the Options resident consumers (market-state, its detector router, flow).

A consumer with no checkpoint starts at journal offset 0, the stream's first frame. That is right when it is bound at
the open, but on Nov 13 the first binding came at 15:13 (R63), 38 minutes into the stream, and replaying from 0 at V4
volume never caught up (R65). None of these consumers needs the session's history to serve the current window:
market-state keeps one current quote and trade (and up to 8 recent quotes) per contract; the detector router and flow
start WARMING (flow's session volume baselines reconcile from the chain snapshot, SNAPSHOT_RECONCILED).

A consumer that has NO checkpoint starts at the journal point two minutes before now instead of 0, and the resident
barrier skips windows cut before that point (they were never consumed; they stay missed instead of being marked complete
with later state). A consumer that has a checkpoint resumes from it as before. Permanent since r189 (Nov 26 2026; was
REALTIME_V3_OPTIONS_LATE_START=ON on market-state and flow, the only roles that run it, live since Nov 13).

G102 R67 follow-up (Nov 21, the OP5 companion): `REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME` (ON on market-state and
flow from Nov 21) would have started a consumer without a checkpoint at offset 0 when the journal was younger than five
minutes. It never applied live (`from_first_frame=False` every day: the first binding came 7-12 minutes after the
journal start), so switch batch 2 (Nov 27 2026) removed it and kept the path that ran: the late start above, always.
The key is no longer read (a value still set is ignored); the journal's age is not read either.

r202 "optact" (Dec 1 2026): the market-state and flow roles bind at the session's first attached downstream binding
(the moment the ingress role binds, ~3 minutes after the first Equity cutoff) instead of waiting for that window's
release (the Options cutoff, E+300 s at most), see `advanced_options_p8_roles._v3_role_binding`. Both keep the late
start above. Permanent since r205 (Dec 3; was REALTIME_V3_P8_STATE_AT_ACTIVATION=BIND on market-state and flow, live
from Dec 1): the OFF mode (wait for the first release) is gone.

`REALTIME_V3_P8_STATE_AT_ACTIVATION` stays for its ON mode only (unset, blank or BIND = the permanent binding above;
ON = BIND plus): the flow consumer with no checkpoint starts at the journal's first frame (`options_journal_start_point`)
when the journal began at most OPTIONS_JOURNAL_START_MAX_AGE ago, so the session's stored prints (Tide, the since-open
Flow read) cover the stream from its start instead of from two minutes before the bind; an older journal (a late bind
or a restart without a checkpoint later in the day) late-starts as above. Market-state keeps the late start: it serves
only the current state, and its detector router is the CPU-bound reader (cpus 2.0 cap). ON has never run live (the
r206 "Options output within the first minute" design owns it). A value OFF left in an environment is read as BIND
(one warning at the role's start); any other value fails at the role's start.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone

from .journal import RawJournalReader

OPTIONS_LATE_START_LOOKBACK = timedelta(seconds=120)
WARMING_LATE_START = "WARMING_LATE_START"

P8_STATE_AT_ACTIVATION_ENVIRONMENT = "REALTIME_V3_P8_STATE_AT_ACTIVATION"
# The longest journal the flow consumer replays from its first frame (ON only). Bound at the first attach (~14:38 UTC)
# the journal is ~6-8 minutes old (Nov 30: stream 14:32:23); a longer replay could hold the first window's barrier.
OPTIONS_JOURNAL_START_MAX_AGE = timedelta(minutes=10)
JOURNAL_START = "JOURNAL_START"

_LOGGER = logging.getLogger(__name__)


def p8_state_at_activation_mode(environment=None) -> str:
    """REALTIME_V3_P8_STATE_AT_ACTIVATION: BIND (unset, blank or BIND: the permanent binding at activation) or ON (BIND
    plus the flow's journal-start replay). OFF is no longer a mode: it reads as BIND with a warning. Any other value
    raises (the role refuses to start)."""
    raw = (os.environ if environment is None else environment).get(P8_STATE_AT_ACTIVATION_ENVIRONMENT)
    value = "" if raw is None else str(raw).strip().upper()
    if value in ("", "BIND"):
        return "BIND"
    if value == "ON":
        return "ON"
    if value == "OFF":
        _LOGGER.warning(
            "P8_STATE_AT_ACTIVATION value=OFF ignored: the binding at activation is permanent since r205 (mode=BIND)"
        )
        return "BIND"
    raise ValueError(f"{P8_STATE_AT_ACTIVATION_ENVIRONMENT} must be unset, BIND or ON, not {str(raw)[:40]!r}")


def options_journal_start_point(path, *, environment=None, now: datetime | None = None):
    """ON only: (journal start, 0, 0) when the journal began at most OPTIONS_JOURNAL_START_MAX_AGE before `now`, i.e.
    the consumer with no checkpoint starts at the journal's first frame (offsets 0: the normal start, no late cutoff).
    None otherwise - BIND (the journal is not read), an older journal, a journal with no start, or any read failure -
    and the caller late-starts exactly as before."""
    if p8_state_at_activation_mode(environment) != "ON":
        return None
    checked = now or datetime.now(timezone.utc)
    try:
        started = RawJournalReader(path).started_at()
    except Exception as error:  # noqa: BLE001 - the late start is the fallback
        _LOGGER.warning(
            "P8_STATE_AT_ACTIVATION start=LATE_POINT reason=JOURNAL_START_UNREADABLE error=%s",
            f"{type(error).__name__}: {str(error)[:160]}",
        )
        return None
    if started is None:
        return None
    age = checked - started
    if age > OPTIONS_JOURNAL_START_MAX_AGE:
        _LOGGER.warning(
            "P8_STATE_AT_ACTIVATION start=LATE_POINT reason=JOURNAL_OLDER_THAN_MAX journal_started_at=%s "
            "age_seconds=%.1f max_seconds=%d",
            started.isoformat(), age.total_seconds(), int(OPTIONS_JOURNAL_START_MAX_AGE.total_seconds()),
        )
        return None
    _LOGGER.warning(
        "P8_STATE_AT_ACTIVATION start=%s journal_started_at=%s age_seconds=%.1f",
        JOURNAL_START, started.isoformat(), age.total_seconds(),
    )
    return started, 0, 0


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
