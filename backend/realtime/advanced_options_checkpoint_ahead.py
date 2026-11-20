"""G102 R102 (Nov 19): end at once a window whose resident consumer is already past its barrier.

Why: on Nov 19 the window E:18:00 (cutoff 18:05:00) was planned from its resident completions at offset 19,724,996
(INGRESS, FLOW and MARKET_STATE all COMPLETE 18:05:01.6-18:05:02.7, equal to the journal's barrier for that cutoff).
The rolling check about 30 s later found the market-state consumer's checkpoint and canonical option heads past that
offset (CONSUMER_CHECKPOINT_OFFSET_MISMATCH, CANONICAL_CURRENT_HEAD_AHEAD_OF_CHECKPOINT). A completion is immutable and
a consumer never moves back, so no retry could pass: the window deferred every few seconds until its 18:10:00 deadline,
and while it stayed open the consumer hold kept both consumers on its barrier, so E:18:05 ran 257 s after its release.

`REALTIME_V3_CHECKPOINT_AHEAD` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today, byte for byte |
| RECORD | the rolling check also names CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW when a consumer's committed offset is past the
           window's planned offset (a checkpoint behind it is not named: it can still catch up); the window defers as
           today |
| ON     | as RECORD, and the window loop ends that window at once as FAILED (`fail_v3_window_attempt`, the path a retry
           that cannot match its durable rows already takes), so the hold moves to the next window |
Anything else and the window service refuses to start (never silently OFF).

What does not change: what the rolling check reads, every other reason and its handling, a checkpoint that is behind
(still DEFERRED), the mark and native preflights, and every window that passes the rolling check.
"""
from __future__ import annotations

import os
from typing import Mapping

CHECKPOINT_AHEAD_SETTING = "REALTIME_V3_CHECKPOINT_AHEAD"
CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW = "CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW"
_MODES = ("OFF", "RECORD", "ON")


def checkpoint_ahead_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_CHECKPOINT_AHEAD`: OFF (unset or blank), RECORD or ON. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(CHECKPOINT_AHEAD_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in _MODES:
        raise ValueError(f"{CHECKPOINT_AHEAD_SETTING} must be OFF, RECORD or ON, not {raw!r}")
    return value


def checkpoint_ahead_ends_window(error, environ: Mapping[str, str] | None = None) -> bool:
    """True when ON and a blocked rolling preflight names a consumer past the window's offset."""
    from .advanced_options_rolling_producer import AdvancedOptionsRollingPreflightBlocked

    return (
        isinstance(error, AdvancedOptionsRollingPreflightBlocked)
        and CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW in error.result.reason_codes
        and checkpoint_ahead_mode(environ) == "ON"
    )


__all__ = [
    "CHECKPOINT_AHEAD_SETTING", "CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW", "checkpoint_ahead_ends_window",
    "checkpoint_ahead_mode",
]
