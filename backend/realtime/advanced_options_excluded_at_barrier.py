"""G102 R104 / R105 (Nov 21): a window the excluded-contract limit blocks at its barrier, named and (ON) ended at once.

Why (ops `evidence/first-window-20261120/RESULT.md`): Nov 20 E:14:35 (window e869fefb, cutoff 14:39:08) was blocked by
the rolling check's OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT: the provider's AMZN option quotes stopped ~14:35-14:46, so all
24 AMZN contracts had no quote of the session (CANONICAL_CURRENT_HEADS_INCOMPLETE / CANONICAL_CURRENT_HEAD_OTHER_SESSION).
The window deferred about every 35 s to 14:44:10 while its hold kept both consumers at its barrier, and the attempt line
(one per change of outcome) neither repeated nor said which stock was at fault.

R104 (logging only, no switch): `excluded_above_limit_names` gives the names above the limit with their counts
({"AMZN": "24/24"}) for the window's attempt line (`advanced_options_p8_roles._log_window_attempt`).

R105, `REALTIME_V3_EXCLUDED_AT_BARRIER` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today, byte for byte: nothing is evaluated |
| RECORD | when the condition below holds, one `advanced_options_window_excluded_at_barrier` line per window ("would end
           now", action WOULD_END); the window still defers to its deadline |
| ON     | the same condition ends the window at once as FAILED with OPTION_HEADS_EXCLUDED_AT_BARRIER
           (`fail_v3_window_attempt`, as R102 CHECKPOINT_AHEAD does) and the hold moves to the next window |
Anything else and the window service refuses to start (never silently OFF).

The condition (all of it, else nothing happens):
- the ROLLING check blocked (`AdvancedOptionsRollingPreflightBlocked`) and names OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT;
- every resident role reported this window's barrier (INGRESS, MARKET_STATE and FLOW completions COMPLETE, the market
  state's `normalized_end_offset` a positive offset): the plan's offsets are those completions';
- the market-state consumer's committed checkpoint is exactly that offset on every shard (the check's
  MARKET_STATE_CHECKPOINT row is READY): the consumer is held at the barrier.

Why such a result can never pass (checked in code, Nov 21):
- The market-state role records its completion only once `min(committed offsets over its shards) >=` the barrier
  (`_snapshot_v3_resident_windows`, `ready = normalized_offset >= target_event`), and a shard's committed offset moves only
  after the transaction that wrote its slice commits (`persist_advanced_options_market_state_slice_cursor` writes the
  `rt.quote_current` heads and the shard checkpoint together; `consumer.commit_slice` runs after the commit). So every
  normalized event at or below the barrier is already in `rt.quote_current`, and a journal offset at or below the barrier
  never gains a new event (append-only offsets; the barrier is fixed by an event past the cutoff before any completion).
- `rt.quote_current` keeps the head with the highest offset per contract (the upsert's WHERE), so a head can only be
  replaced by one past the barrier. The check judges such a head CANONICAL_CURRENT_HEAD_AHEAD_OF_CHECKPOINT (a
  window-level block), and the consumer checkpoint past the barrier is CONSUMER_CHECKPOINT_OFFSET_MISMATCH: neither ever
  clears (a consumer never moves back; completions are immutable, so every retry plans the same offsets).
- What makes a contract left out (no head, a head of another session or generation, a head stamped past the cutoff, an
  invalid quote) is a property of those final rows, the plan's fixed source flow and the fixed cutoff. So a retry sees the
  same left-out set (consumer still held) or a window-level block (consumer moved on); it never passes.
What does not change: every other reason and its handling, R102 (checked first: a consumer past the barrier keeps its
own reason), the mark and native checks, and every window the rolling check passes.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Mapping

from .advanced_options_rolling_state import OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT, RollingAvailability

EXCLUDED_AT_BARRIER_SETTING = "REALTIME_V3_EXCLUDED_AT_BARRIER"
OPTION_HEADS_EXCLUDED_AT_BARRIER = "OPTION_HEADS_EXCLUDED_AT_BARRIER"
EXCLUDED_AT_BARRIER_EVENT = "advanced_options_window_excluded_at_barrier"
_MODES = ("OFF", "RECORD", "ON")
_RESIDENT_MEMBERS = ("INGRESS", "MARKET_STATE", "FLOW")


def excluded_at_barrier_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_EXCLUDED_AT_BARRIER`: OFF (unset or blank), RECORD or ON, any case. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(EXCLUDED_AT_BARRIER_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in _MODES:
        raise ValueError(f"{EXCLUDED_AT_BARRIER_SETTING} must be OFF, RECORD or ON, not {raw!r}")
    return value


def excluded_above_limit_names(error) -> dict[str, str]:
    """G102 R104: {"AMZN": "24/24"} for a blocked rolling or mark check that names OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT
    (the underlyings above the limit, contracts left out / contracts); {} otherwise or when the check did not say.
    Never raises."""
    try:
        result = getattr(error, "result", None)
        if OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT not in tuple(getattr(result, "reason_codes", ()) or ()):
            return {}
        names = getattr(result, "excluded_by_underlying", None)
        return {} if names is None else dict(sorted(names.over_limit_counts().items()))
    except Exception:  # noqa: BLE001 - a log line's detail never fails the window
        return {}


def _barrier(dependencies) -> dict[str, object] | None:
    """The resident completions' offsets when all three roles reported the window's barrier; else None."""
    if not isinstance(dependencies, Mapping):
        return None
    members = {}
    for member in _RESIDENT_MEMBERS:
        evidence = dependencies.get(member)
        if not isinstance(evidence, Mapping) or evidence.get("status") != "COMPLETE":
            return None
        members[member] = evidence
    offset = members["MARKET_STATE"].get("normalized_end_offset")
    if type(offset) is not int or offset <= 0:
        return None
    return {
        "market_state_normalized_end_offset": offset,
        "flow_checkpoint_end_offset": members["FLOW"].get("checkpoint_end_offset"),
        "ingress_raw_end_offset": members["INGRESS"].get("raw_end_offset"),
    }


def excluded_at_barrier_facts(error, dependencies) -> dict[str, object] | None:
    """The facts of the condition (module doc) when it holds; None otherwise. Pure; never raises."""
    try:
        from .advanced_options_rolling_producer import AdvancedOptionsRollingPreflightBlocked

        if not isinstance(error, AdvancedOptionsRollingPreflightBlocked):
            return None
        result = error.result
        reason_codes = tuple(result.reason_codes)
        if OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT not in reason_codes:
            return None
        barrier = _barrier(dependencies)
        if barrier is None:
            return None
        held = [row for row in result.evidence if row.member_kind == "MARKET_STATE_CHECKPOINT"]
        if len(held) != 1 or held[0].availability is not RollingAvailability.READY:
            return None
        return {
            "barrier": barrier,
            "reason_codes": list(reason_codes),
            "excluded_above_limit": excluded_above_limit_names(error),
        }
    except Exception:  # noqa: BLE001 - the condition is not proven: the window defers as today
        return None


def excluded_at_barrier_line(window_key: str, mode: str, facts: Mapping[str, object]) -> dict[str, object]:
    return {
        "event": EXCLUDED_AT_BARRIER_EVENT,
        "contract": "excluded-at-barrier-v1",
        "window_id": window_key,
        "mode": mode,
        "action": "ENDED" if mode == "ON" else "WOULD_END",
        "reason_code": OPTION_HEADS_EXCLUDED_AT_BARRIER,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        **dict(facts),
    }


def excluded_at_barrier_ends_window(error, dependencies, *, window_key: str, recorded: set,
                                    environ: Mapping[str, str] | None = None) -> bool:
    """The window loop's hook for a blocked check (after R102). OFF: False, nothing evaluated. RECORD: False; the first
    time the condition holds for a window (`recorded` keeps the windows already named), one WOULD_END line. ON: True when
    the condition holds (the loop ends the window, then prints the ENDED line). An invalid value raises (the service
    refuses to start with one); anything else never raises."""
    mode = excluded_at_barrier_mode(environ)
    if mode == "OFF":
        return False
    facts = excluded_at_barrier_facts(error, dependencies)
    if facts is None:
        return False
    if mode == "ON":
        return True
    if window_key not in recorded:
        recorded.add(window_key)
        try:
            print(json.dumps(excluded_at_barrier_line(window_key, mode, facts), sort_keys=True, default=str), flush=True)
        except Exception:  # noqa: BLE001 - a record line never fails the window
            pass
    return False


__all__ = [
    "EXCLUDED_AT_BARRIER_EVENT", "EXCLUDED_AT_BARRIER_SETTING", "OPTION_HEADS_EXCLUDED_AT_BARRIER",
    "excluded_above_limit_names", "excluded_at_barrier_ends_window", "excluded_at_barrier_facts",
    "excluded_at_barrier_line", "excluded_at_barrier_mode",
]
