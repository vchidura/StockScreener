"""G102 R102 follow-up (Nov 19 night): a record of the resident hold in the market-state and flow roles.

Nov 19 E:18:00 (window d6bc781e, cutoff 18:05:00): the journal barrier offsets_at(18:05:00) was 19,724,996 at every
commit time after 18:05:00.030 (read-only replay), and E:18:00 was the hold's first open window from 18:01:14 to its
18:10:00 deadline. Yet market-state processed events past the barrier at about 18:05:02.7-18:05:34 while flow stayed
on it. The hold each role applies is computed in that role's process and was never logged, and the heads written then
were rewritten later, so nothing showed which limit market-state applied. This record makes the next occurrence name it.

Switch `REALTIME_V3_RESIDENT_HOLD_RECORD` on the market-state and flow roles: OFF (default, unset, blank) = nothing (the
roles as before); RECORD = one `RESIDENT_HOLD_RECORD {json}` line per transition of the applied hold:
- TARGET: the hold moved to another window (or its cutoff changed);
- NONE / RESUMED: no open window (no limit) / a limit again;
- MOVED_AFTER_CUTOFF: the same window's offsets changed after its cutoff (before the cutoff the barrier follows the newest
  event every refresh, so those moves are not logged; after it they are rare and are what Nov 19 needs);
and one `FAULT` (kind CONSUMER_PAST_HOLD, DEGRADED, WOULD_ACT nothing) plus a `RESIDENT_HOLD_RECORD` line, once per target
window, when the role's consumer is past the limit it applies AFTER the window's cutoff. Anything else: the role refuses
to start. Never raises while recording. No read, no write, no change to what the roles do.

Fix session Nov 28 (P2-2; no switch: it removes a false positive of this record, no role behaviour changes): before the
cutoff the barrier follows the newest event, so a consumer ahead of the limit seen then is not past the hold. With the
market-state shard processes (Nov 27: parent + 3 children) the parent compares the children's committed offsets with the
hold it applied at the start of its pass while the children read newer events, so every window logged one
CONSUMER_PAST_HOLD FAULT with `after_cutoff: false` (33 on Nov 27, none after a cutoff). Such a check is now skipped and
does not use up the window's one report; a consumer past the limit after the cutoff is reported exactly as before.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from typing import Mapping

from .fault_journal import emit_fault

RESIDENT_HOLD_RECORD_SETTING = "REALTIME_V3_RESIDENT_HOLD_RECORD"
RESIDENT_HOLD_RECORD_EVENT = "RESIDENT_HOLD_RECORD"
CONSUMER_PAST_HOLD = "CONSUMER_PAST_HOLD"
_MODES = ("OFF", "RECORD")


def resident_hold_record_mode(environ: Mapping[str, str] | None = None) -> str:
    """OFF or RECORD; unset or blank is OFF. Anything else raises (the role refuses to start)."""
    raw = (os.environ if environ is None else environ).get(RESIDENT_HOLD_RECORD_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in _MODES:
        raise ValueError(f"{RESIDENT_HOLD_RECORD_SETTING} must be OFF or RECORD, not {raw!r}")
    return value


def _hold_key(hold):
    if hold is None:
        return None
    return (str(hold.target_window_id), hold.cutoff.isoformat(), int(hold.raw_offset), int(hold.normalized_offset))


def _hold_document(hold) -> dict | None:
    if hold is None:
        return None
    return {"target_window_id": str(hold.target_window_id), "cutoff": hold.cutoff.isoformat(),
            "deadline": hold.deadline.isoformat(), "raw_offset": int(hold.raw_offset),
            "normalized_offset": int(hold.normalized_offset)}


class ResidentHoldRecorder:
    """One per role process. `observe` after each `hold_controller.apply`; `check_consumer` after the role's pass."""

    def __init__(self, role: str, *, mode: str | None = None, clock=None):
        self.role = str(role)
        self.mode = resident_hold_record_mode() if mode is None else mode
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._previous = ("UNSET",)
        self._past_reported: set[str] = set()
        self.lines = 0

    @property
    def active(self) -> bool:
        return self.mode == "RECORD"

    def _emit(self, document: dict) -> None:
        self.lines += 1
        print(f"{RESIDENT_HOLD_RECORD_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)

    def observe(self, hold) -> str | None:
        """Log a transition of the applied hold; returns the transition logged (or None). Never raises."""
        if not self.active:
            return None
        try:
            key = _hold_key(hold)
            previous = self._previous
            if key == previous:
                return None
            now = self._clock()
            if key is None:
                event = "NONE"
            elif previous == ("UNSET",):
                event = "TARGET"
            elif previous is None:
                event = "RESUMED"
            elif previous[:2] != key[:2]:
                event = "TARGET"
            elif now >= hold.cutoff:
                event = "MOVED_AFTER_CUTOFF"
            else:  # the same window before its cutoff: the barrier follows the newest event (not logged)
                self._previous = key
                return None
            self._emit({
                "contract": "resident-hold-record-v1", "role": self.role, "event": event, "checked_at": now.isoformat(),
                "hold": _hold_document(hold),
                "previous": (None if previous in (None, ("UNSET",))
                             else {"target_window_id": previous[0], "cutoff": previous[1],
                                   "raw_offset": previous[2], "normalized_offset": previous[3]}),
            })
            self._previous = key
            return event
        except Exception:  # noqa: BLE001 - a record never fails the role
            return None

    def check_consumer(self, hold, *, normalized_offset: int | None = None, raw_offset: int | None = None) -> bool:
        """True (and one FAULT + one record line per target window) when the consumer is past the limit it applies,
        checked from the window's cutoff on: before it the limit follows the newest event, so nothing is past it (False,
        and the window's one report is not used up). Market-state passes its newest committed event offset, flow its
        fed raw offset. Never raises."""
        if not self.active or hold is None:
            return False
        try:
            now = self._clock()
            if now < hold.cutoff:  # P2-2 (Nov 28): ahead of a limit that still follows the newest event
                return False
            past = []
            if normalized_offset is not None and int(normalized_offset) > int(hold.normalized_offset):
                past.append(("normalized", int(normalized_offset), int(hold.normalized_offset)))
            if raw_offset is not None and int(raw_offset) > int(hold.raw_offset):
                past.append(("raw", int(raw_offset), int(hold.raw_offset)))
            if not past:
                return False
            target = str(hold.target_window_id)
            if target in self._past_reported:
                return True
            self._past_reported.add(target)
            context = {"role": self.role, "hold": _hold_document(hold), "checked_at": now.isoformat(),
                       "after_cutoff": now >= hold.cutoff,
                       "past": [{"offset": name, "consumer": value, "limit": limit} for name, value, limit in past]}
            self._emit({"contract": "resident-hold-record-v1", "event": CONSUMER_PAST_HOLD, **context})
            emit_fault(kind=CONSUMER_PAST_HOLD, severity="DEGRADED", recoverable=True, action="RECORDED",
                       service=f"options-{self.role.lower().replace('_', '-')}", key=f"consumer-past-hold:{target}",
                       message=(f"{self.role} consumer past the resident hold of window {target} "
                                f"({', '.join(f'{name} {value} > {limit}' for name, value, limit in past)})"),
                       context=context)
            return True
        except Exception:  # noqa: BLE001
            return False


__all__ = ["CONSUMER_PAST_HOLD", "RESIDENT_HOLD_RECORD_EVENT", "RESIDENT_HOLD_RECORD_SETTING", "ResidentHoldRecorder",
           "resident_hold_record_mode"]
