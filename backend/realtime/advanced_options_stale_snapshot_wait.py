"""G102 R107 (Nov 21): wait before asking again for an Options chain snapshot that came back stale.

Why: the Options scheduler asks the provider for the frozen contracts' chain snapshot up to 3 times per Equity window
(`advanced_options_continuous_scheduler.ATTEMPTS_PER_INTERVAL`, request ids fixed per attempt). A request error raises
and the next cycle (about 2 s later) runs the next attempt. A stale answer (the quiet-contract rule leaves the snapshot
already past its validity) goes to the next attempt at once. On Nov 20 E:14:40 the 3 attempts ran 14:40:49-14:40:53,
all stale (the provider's AMZN option quotes stopped ~14:35-14:46), and the scheduler skipped the window
(`SNAPSHOT_STALE_SKIPPED`, `OPTIONS_SNAPSHOT_RETRY_BUDGET_EXHAUSTED`). A stale quote does not turn fresh within 2 s, so
those back-to-back retries only ever helped request errors (`evidence/first-window-20261120/RESULT.md` D4).

`REALTIME_V3_STALE_SNAPSHOT_RETRY_WAIT` on the Options scheduler (`realtime-v3-options-scheduler`):
| OFF (default, unset, blank) | today, byte for byte (unset logs nothing; an explicit OFF logs its start line) |
| an integer 5..60 (seconds)  | after an attempt whose answer is stale, and only then, the next attempt starts no
                                earlier than that many seconds after the stale attempt's request. The wait ends at least
                                DEADLINE_MARGIN (30 s) before the Equity window's snapshot deadline, so it is shorter
                                or zero when the deadline is nearer. One `OPTIONS_SNAPSHOT_STALE_RETRY_WAIT` line per
                                stale attempt that has another attempt after it; one
                                `OPTIONS_SNAPSHOT_STALE_RETRY_RECOVERED` line when a later attempt is fresh |
Anything else and the scheduler refuses to start (never silently OFF). Recommended: 25.

What does not change: the 3 attempts and their request ids (a replayed attempt, after a request error or a restart,
waits only for what is left of its wait, counted from the original request), a request error (raises, and the next
cycle runs the next attempt at once, as today), no wait after the last attempt, the deadline checks and every skip
reason, what an attached window binds. The wait runs inside the scheduler cycle (its advisory-lock transaction stays
open, READ COMMITTED, idle) and ends early when the scheduler is asked to stop.
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Callable, Mapping

from .advanced_options_quiet_contracts import QUIET_CONTRACT_MARGIN

STALE_SNAPSHOT_RETRY_WAIT_SETTING = "REALTIME_V3_STALE_SNAPSHOT_RETRY_WAIT"
STALE_SNAPSHOT_RETRY_WAIT_SETTING_EVENT = "OPTIONS_SNAPSHOT_STALE_RETRY_WAIT_SETTING"
STALE_SNAPSHOT_RETRY_WAIT_EVENT = "OPTIONS_SNAPSHOT_STALE_RETRY_WAIT"
STALE_SNAPSHOT_RETRY_RECOVERED_EVENT = "OPTIONS_SNAPSHOT_STALE_RETRY_RECOVERED"
MINIMUM_WAIT_SECONDS = 5
MAXIMUM_WAIT_SECONDS = 60
DEADLINE_MARGIN = timedelta(seconds=30)
_INTEGER = re.compile(r"[0-9]{1,3}")


def stale_snapshot_retry_wait_seconds(environ: Mapping[str, str] | None = None) -> int | None:
    """`REALTIME_V3_STALE_SNAPSHOT_RETRY_WAIT`: None for OFF (unset, blank or OFF), else the wait in whole seconds
    (5..60). Anything else raises."""
    raw = (os.environ if environ is None else environ).get(STALE_SNAPSHOT_RETRY_WAIT_SETTING)
    value = (raw or "").strip().upper()
    if value in ("", "OFF"):
        return None
    if not _INTEGER.fullmatch(value) or not MINIMUM_WAIT_SECONDS <= int(value) <= MAXIMUM_WAIT_SECONDS:
        raise ValueError(
            f"{STALE_SNAPSHOT_RETRY_WAIT_SETTING} must be OFF or a whole number of seconds from "
            f"{MINIMUM_WAIT_SECONDS} to {MAXIMUM_WAIT_SECONDS}, not {raw!r}"
        )
    return int(value)


def setting_line(seconds: int | None) -> str:
    return STALE_SNAPSHOT_RETRY_WAIT_SETTING_EVENT + " " + json.dumps({
        "setting": STALE_SNAPSHOT_RETRY_WAIT_SETTING,
        "mode": "OFF" if seconds is None else "ON",
        "wait_seconds": seconds,
        "deadline_margin_seconds": int(DEADLINE_MARGIN.total_seconds()),
    }, sort_keys=True)


def announce_stale_snapshot_retry_wait(environ: Mapping[str, str] | None = None) -> int | None:
    """The scheduler's start: validate (an invalid value raises here) and log one setting line only when the key is set,
    so unset stays silent as before."""
    environment = os.environ if environ is None else environ
    seconds = stale_snapshot_retry_wait_seconds(environment)
    if (environment.get(STALE_SNAPSHOT_RETRY_WAIT_SETTING) or "").strip():
        print(setting_line(seconds), file=sys.stderr, flush=True)
    return seconds


def _emit(event: str, document: Mapping[str, object]) -> None:
    try:
        print(f"{event} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001 - a log line never changes the capture
        pass


def _stale_detail(captures, *, at) -> dict[str, object]:
    """Which underlying/side pairs had no fresh contract at `at` and how many contracts were quiet (the quiet-contract
    rule's terms). Diagnostic only: any surprise returns an empty detail."""
    try:
        horizon = at + QUIET_CONTRACT_MARGIN
        fresh_pairs: dict[tuple[str, str], bool] = {}
        quiet = total = 0
        for capture in captures:
            maximum_age = timedelta(seconds=capture.selection.policy.maximum_snapshot_age_seconds)
            for row in capture.selection.selected:
                fresh = row.market_data_time + maximum_age > horizon
                key = (str(row.underlyer), str(row.option_type))
                fresh_pairs[key] = fresh_pairs.get(key, False) or fresh
                quiet += not fresh
                total += 1
        return {
            "pairs_without_fresh_contract": sorted(f"{u}/{s}" for (u, s), fresh in fresh_pairs.items() if not fresh),
            "quiet_contracts": quiet,
            "contracts": total,
        }
    except Exception:  # noqa: BLE001 - diagnostic only
        return {}


@dataclass(frozen=True)
class StaleSnapshotRetryWait:
    """Built by the scheduler only when the switch is ON; `sleep` is the scheduler's stop-aware wait."""

    seconds: int
    sleep: Callable[[float], object] = time.sleep
    margin: timedelta = DEADLINE_MARGIN

    def __post_init__(self) -> None:
        if (
            isinstance(self.seconds, bool) or not isinstance(self.seconds, int)
            or not MINIMUM_WAIT_SECONDS <= self.seconds <= MAXIMUM_WAIT_SECONDS
        ):
            raise ValueError("stale snapshot retry wait is outside 5..60 s")

    def bounded_wait(self, *, stale_requested_at, now, deadline) -> tuple[float, bool]:
        """Seconds to wait (>= 0) and whether the deadline shortened it."""
        wanted = stale_requested_at + timedelta(seconds=self.seconds) - now
        allowed = deadline - self.margin - now
        wait = max(timedelta(0), min(wanted, allowed))
        return wait.total_seconds(), allowed < wanted

    def after_stale(self, *, receipt, attempt, attempts, captures, replayed, clock, deadline) -> float:
        """Called after attempt `attempt` (0-based, not the last) came back stale. Logs, waits, returns the seconds
        waited. Any surprise here logs a FAILED line and waits nothing (the attempt then runs at once, as with OFF)."""
        try:
            stale_requested_at = max(item.selection.reviewed_at for item in captures)
            now = clock()
            wait_seconds, bounded = self.bounded_wait(
                stale_requested_at=stale_requested_at, now=now, deadline=deadline,
            )
            document = {
                "equity_receipt_id": receipt[0], "equity_cutoff": receipt[1].isoformat(),
                "attempt": attempt + 1, "attempts": attempts, "next_attempt": attempt + 2,
                "replayed": replayed, "stale_requested_at": stale_requested_at.isoformat(),
                "valid_until": min(item.selection.valid_until for item in captures).isoformat(),
                "configured_seconds": self.seconds, "wait_seconds": round(wait_seconds, 3),
                "bounded_by_deadline": bounded, "deadline": deadline.isoformat(),
                "deadline_margin_seconds": int(self.margin.total_seconds()),
                **_stale_detail(captures, at=stale_requested_at),
            }
        except Exception as error:  # noqa: BLE001 - never worse than OFF
            _emit(STALE_SNAPSHOT_RETRY_WAIT_EVENT, {
                "status": "FAILED", "attempt": attempt + 1, "wait_seconds": 0,
                "reason": f"{type(error).__name__}: {str(error)[:160]}",
            })
            return 0.0
        _emit(STALE_SNAPSHOT_RETRY_WAIT_EVENT, document)
        if wait_seconds > 0:
            self.sleep(wait_seconds)
        return wait_seconds

    def recovered(self, *, receipt, attempt, waits, capture) -> None:
        """A fresh answer on a later attempt after at least one stale one (the case the wait is for)."""
        try:
            document = {
                "equity_receipt_id": receipt[0], "equity_cutoff": receipt[1].isoformat(),
                "attempt": attempt + 1, "stale_attempts": len(waits),
                "waited_seconds": round(sum(waits), 3),
                "requested_at": capture.selection.reviewed_at.isoformat(),
                "valid_until": capture.selection.valid_until.isoformat(),
            }
        except Exception:  # noqa: BLE001 - a log line never changes the capture
            return
        _emit(STALE_SNAPSHOT_RETRY_RECOVERED_EVENT, document)


__all__ = [
    "DEADLINE_MARGIN", "MAXIMUM_WAIT_SECONDS", "MINIMUM_WAIT_SECONDS", "STALE_SNAPSHOT_RETRY_RECOVERED_EVENT",
    "STALE_SNAPSHOT_RETRY_WAIT_EVENT", "STALE_SNAPSHOT_RETRY_WAIT_SETTING", "STALE_SNAPSHOT_RETRY_WAIT_SETTING_EVENT",
    "StaleSnapshotRetryWait", "announce_stale_snapshot_retry_wait", "setting_line",
    "stale_snapshot_retry_wait_seconds",
]
