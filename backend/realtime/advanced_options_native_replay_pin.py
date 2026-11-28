"""P0-4 (fix session Nov 28 2026; G102 B2 / the Nov 24 "r178 proposal"): the Options window's native input replay reads
the Equity context its PLAN read.

The fault. An Options window reads its native inputs once to freeze the PLAN (the unfrozen preflight) and again for
every replay of the frozen PLAN (`preflight_input_ready`, the input gate, the cycle `load()`); a replay whose input
identity differs raises "native input replay diverged from frozen PLAN". The live Equity context (O3 3 x 5m, OS1 2 x 5m,
OS2 3 x 5m bars ending at the Equity cutoff) is read as known by the Equity INPUT_READY receipt's `known_by`, bounded
by `observed_at` only. The missed-window sweep (B20, `stage_runners_equity.sweep_missed_five_minute_windows`) requeues
a lost window's 5m bars stamped with the sweeping window's checked_at, and the finalizer writes them one by one over
minutes, so a bar that is absent at the PLAN read and committed before a replay is visible to the replay: the identity
changes and the window role crashed (P8_ROLE_FAILED, container restart, the retry then FAILED on "persisted rolling
checkpoint conflicts"). Nov 27 E:15:25 (window 9f75211b): the 25 option names' 15:10-15:15 bars all carry observed_at
15:25:15.454 (receipt known_by 15:25:19.229) and were created 15:25:18-15:28:44; the PLAN read ran ~15:26:58-15:27:00
and the replay ~15:27:00-15:27:03; BAC's bar was created 15:27:00.812, between them. Nov 24: E:17:05 / 17:50 / 19:25.

Why a pin, not "stamp the requeued bars with their write time" (the r178 proposal). A write-time stamp is taken before
the row commits, so a bar stamped before `known_by` and committed after the PLAN read still races (narrower, never
closed: Nov 27 the scheduler was at 7.8 GiB with swap in use); it would also change what every Equity reader sees of a
swept bar. The pin is exact: the PLAN read keeps the primary key (bar_revision_id, observed_at) of every live Equity
context row it used, per (lane, requirement, ticker); a replay of that frozen PLAN reads exactly those rows by key.
The revision table is append-only (trg_rt_bar_revisions_immutable rejects UPDATE / DELETE / TRUNCATE; retention
drops whole old partitions only), so every replay sees the PLAN's rows and the context identity cannot change. A name
whose bar was not there at the PLAN read stays `<lane>_<ticker>_E_CONTEXT_INCOMPLETE` for this window (its lane is BLOCKED
for this window, as when both reads miss the bar); the window completes with its other lanes. The next window reads
the bar normally.

`REALTIME_V3_NATIVE_REPLAY_PIN` (read per call; unset / blank = OFF; anything but OFF, RECORD or ON raises, and the
window service refuses to start with it):
- OFF: today, byte for byte. Nothing is kept, every replay reads as known by the receipt.
- RECORD: the PLAN read keeps the keys in memory (no extra SQL, no identity, no write). Every replay of the frozen PLAN
  reads as today; when its live Equity context rows differ from the PLAN's, one NATIVE_REPLAY_PIN_RECORD line names the
  lane / ticker keys and both row sets (what ON would have kept). Never raises; the replay outcome is unchanged.
- ON: as RECORD at the PLAN read; every replay of the frozen PLAN reads the PLAN's rows by key instead of the known-by
  read (one primary-key read per key, fewer statements than today's two). A PLAN frozen without keys (built under OFF)
  replays as today. The history (1d, H) context is not pinned: prior sessions' bars of the history cohort, no writer in
  the session.

Part 2 (no switch: a crash becomes a clean window ending; it cannot change a correct result). A replay divergence that
reaches the window role before the claim (`preflight_input_ready`) ended the role (P8_ROLE_FAILED, container restart)
and the restarted role's retry FAILED the window anyway (a retry writes a new reference generation, so the persisted
rolling checkpoint of the held offset conflicts: Nov 27 15:27:10 WINDOW_RETRY_DIVERGED; Nov 24 x3 FAILED). The role now
ends that window at once through the same failed-attempt path (FAILED, reason NATIVE_INPUT_REPLAY_DIVERGED, one DEGRADED
WINDOW_ENDED fault; the hold moves to the next window) and keeps running. Any other ValueError still ends the role as
before. After the claim a divergence is a stage failure already (the orchestrator records it), unchanged.
"""
from __future__ import annotations

import json
import os
from collections.abc import Mapping
from enum import Enum

NATIVE_REPLAY_PIN_SETTING = "REALTIME_V3_NATIVE_REPLAY_PIN"
NATIVE_REPLAY_PIN_RECORD_EVENT = "NATIVE_REPLAY_PIN_RECORD"
NATIVE_REPLAY_PIN_RECORD_FAILED_EVENT = "NATIVE_REPLAY_PIN_RECORD_FAILED"
RECORD_CONTRACT = "native-replay-pin-record-v1"
# The loader's divergence text (unchanged), and the reason code of a window the role ends on it.
NATIVE_REPLAY_DIVERGED_MESSAGE = "native input replay diverged from frozen PLAN"
NATIVE_INPUT_REPLAY_DIVERGED = "NATIVE_INPUT_REPLAY_DIVERGED"
_LISTED = 30


class NativeReplayPinMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def native_replay_pin_mode(environ: Mapping[str, str] | None = None) -> NativeReplayPinMode:
    """`REALTIME_V3_NATIVE_REPLAY_PIN`; unset or blank is OFF. Anything but OFF, RECORD or ON (any case) raises."""
    raw = (os.environ if environ is None else environ).get(NATIVE_REPLAY_PIN_SETTING)
    value = (raw or "").strip().upper() or NativeReplayPinMode.OFF.value
    try:
        return NativeReplayPinMode(value)
    except ValueError:
        raise ValueError(f"{NATIVE_REPLAY_PIN_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def is_native_replay_divergence(error: BaseException) -> bool:
    """The loader's frozen-PLAN divergence (a plain ValueError with exactly that text), nothing else."""
    return type(error) is ValueError and str(error) == NATIVE_REPLAY_DIVERGED_MESSAGE


def pin_key(lane, requirement, ticker: str) -> tuple[str, str, str]:
    return (lane.value, requirement.requirement_sha256, str(ticker))


def pin_members(rows) -> tuple[tuple[str, object, object], ...]:
    """The primary key of each row (bar_revision_id, observed_at) and its bar_end (for the RECORD line), in order."""
    return tuple((str(row["bar_revision_id"]), row["observed_at"], row["bar_end"]) for row in rows)


def frozen_pin(captured: Mapping | None):
    """The captured keys as an immutable, ordered tuple; None when nothing was captured (OFF)."""
    if captured is None:
        return None
    return tuple(sorted(captured.items()))


def load_pinned_rows_cursor(cursor, members) -> tuple[dict, ...]:
    """The PLAN's rows of one key, read by primary key through the bar repository (dict rows, every column, ordered by
    bar_end as the known-by read returns them)."""
    from .equity_bar_repository import load_bar_revisions_by_key_cursor

    return load_bar_revisions_by_key_cursor(cursor, tuple(members))


def _bar_ends(members) -> list[str]:
    return [member[2].isoformat() if hasattr(member[2], "isoformat") else str(member[2]) for member in members]


def record_pin_difference(plan, replay_captured: Mapping | None) -> int:
    """RECORD: one NATIVE_REPLAY_PIN_RECORD line when a replay's live Equity context rows differ from the PLAN's.
    Returns the number of differing keys (0: no line). Never raises."""
    try:
        pinned = dict(plan.equity_context_pin or ())
        replayed = dict(replay_captured or {})
        if not pinned and not replayed:
            return 0
        differing = sorted(
            key for key in set(pinned) | set(replayed)
            if tuple(pinned.get(key, ())) != tuple(replayed.get(key, ()))
        )
        if not differing:
            return 0
        listed = []
        for lane, requirement_sha256, ticker in differing[:_LISTED]:
            key = (lane, requirement_sha256, ticker)
            plan_rows = tuple(pinned.get(key, ()))
            replay_rows = tuple(replayed.get(key, ()))
            added = [member for member in replay_rows if member[:2] not in {row[:2] for row in plan_rows}]
            listed.append({
                "lane": lane, "ticker": ticker, "requirement_sha256": requirement_sha256,
                "plan_bar_ends": _bar_ends(plan_rows), "replay_bar_ends": _bar_ends(replay_rows),
                "replay_added": [
                    {"bar_revision_id": member[0], "observed_at": str(member[1]), "bar_end": str(member[2])}
                    for member in added
                ],
            })
        print(NATIVE_REPLAY_PIN_RECORD_EVENT + " " + json.dumps({
            "contract": RECORD_CONTRACT, "mode": NativeReplayPinMode.RECORD.value, "applied": False,
            "plan_id": str(plan.plan_id), "cutoff": plan.cutoff.isoformat(),
            "equity_cutoff": plan.equity_input_receipt.cutoff.isoformat(),
            "equity_receipt_id": str(plan.equity_input_receipt_id),
            "keys": len(pinned), "differing_keys": len(differing),
            "tickers": sorted({key[2] for key in differing}), "lanes": sorted({key[0] for key in differing}),
            "differences": listed, "on_would": "REPLAY_READS_THE_PLAN_ROWS",
        }, sort_keys=True, default=str), flush=True)
        return len(differing)
    except Exception as error:  # noqa: BLE001 - a record line never changes the replay
        try:
            print(NATIVE_REPLAY_PIN_RECORD_FAILED_EVENT + " " + json.dumps(
                {"error": f"{type(error).__name__}: {error}"[:300]}), flush=True)
        except Exception:  # noqa: BLE001
            pass
        return 0
