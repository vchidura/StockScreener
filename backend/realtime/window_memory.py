"""P0-5 (fix session Nov 28): Equity scheduler memory - the warm projection pair, the frozen heap, superseded retries.

Nov 27 (147 members) the Equity scheduler process held 7.0-7.8 GiB from 15:20 (Nov 25: 5.4). Each step up followed a
failed window (E:15:15, E:15:35, E:17:05, all EQUITY_INPUT_GATE ADVANCED_INPUT_NOT_READY, the projection never ran):

1. `_WarmProjection.settle` dropped the warm pair (loader + projection state) of every warm window that did not
   complete, even one that never touched it, so the next window (E:15:20, E:15:40, E:17:10) projected cold (110-116 s
   against ~40 s warm) and built a second full ticker state.
2. A dropped pair is freed by reference counting (measured Nov 28 on the wk1127 copy, 30 of the 147 members: 1.69 M of
   1.89 M frozen objects freed at once, `gc.unfreeze(); gc.collect()` then finds 0 unreachable, so `gc.freeze` holds
   nothing), but the memory stays in the allocator: RSS 1,200 -> 1,096 MiB only, while glibc `malloc_trim(0)` returns
   another 380 MiB (-> 717 MiB). The window's lanes run in new threads each round (`StageOrchestrator`), and glibc
   serves a thread from its own arena while another holds the old one, so the cold rebuild need not reuse the freed
   memory: live 5.0 -> 3.3 GiB at the drop (15:19), 6.9 GiB after the cold rebuild (15:25).
3. After the close the scheduler retried the failed intraday windows as cold projections next to the warm pair, inside
   budgets cut at the next live slot / the drain deadline (E:15:15-retry1 14 s, retry2 68 s: STAGE_TIMEOUT, MISSED);
   E:17:05-retry1 completed cold in 194 s (18:00:43-18:03:57) - the scheduler's peak, 8.76 GiB at 18:02.

The switches (each read per call; unset / any other value = OFF = today's behaviour, byte for byte):

- ``REALTIME_V2_WARM_PAIR_KEEP`` (equity window, in the scheduler process). RECORD: a warm window that fails without
  touching its pair (no load, no projection cycle) is recorded (``WARM_PAIR_KEPT`` WOULD_ACT) and the pair is dropped
  as today. ON: such a pair is kept (``WARM_PAIR_KEPT`` ACTED): the next, later window projects warm. The pair is
  exactly what the last completed window left, and the projection state and the delta loader give the same result
  warm or cold (G85, `TickerProjectionState`), so the published output is unchanged; only time and memory differ.
- ``REALTIME_V2_HEAP_RECLAIM`` (equity window). After a window that released a pair (warm pair dropped, a fresh retry
  pair discarded, or the held pair replaced): RECORD records the process RSS and frozen-object count
  (``HEAP_RECLAIM`` WOULD_ACT) and changes nothing; ON runs ``gc.collect()`` (the young generations only: the frozen
  heap stays frozen, so it costs what the next window's own collect would) and glibc ``malloc_trim(0)``, which hands the
  freed pages of every arena back to the system (``HEAP_RECLAIM`` ACTED with RSS before / after, seconds). No object
  that is still reachable is touched; the projection output cannot change.
- ``REALTIME_V2_SUPERSEDED_RETRY`` (equity scheduler). After the close, a retry of an intraday window (never the
  session's close window) whose cutoff a later COMPLETE window of the same session has superseded: RECORD records it
  once per window (``WINDOW_RETRY_SUPERSEDED`` WOULD_ACT) and runs the retry as today; ON does not run it (ACTED). Its
  5m bars are derived by the B20 sweep of the later windows (Nov 27: 5m bars 147 x 42 complete with E:15:15 / E:15:35
  never retried to COMPLETE); a late completed retry only stores a release behind the current pointer. Trade-off: the
  window stays FAILED, so the close check's "cutoffs complete" count no longer gains it (Nov 27 with ON: 39 of 42
  instead of 40 of 42, E:17:05 not recovered) - the count is no longer a data-completeness measure for intraday
  cutoffs; the close window is never skipped (R77 recovers it).
"""
from __future__ import annotations

import ctypes
import gc
import os
import time
from collections.abc import Mapping

from .fault_journal import emit_fault

WARM_PAIR_KEEP_SWITCH = "REALTIME_V2_WARM_PAIR_KEEP"
HEAP_RECLAIM_SWITCH = "REALTIME_V2_HEAP_RECLAIM"
SUPERSEDED_RETRY_SWITCH = "REALTIME_V2_SUPERSEDED_RETRY"
OFF, RECORD, ON = "OFF", "RECORD", "ON"
SERVICE = "realtime-v2-advanced-scheduler"


def switch_mode(name: str, environ: Mapping[str, str] | None = None) -> str:
    value = str((os.environ if environ is None else environ).get(name, "")).strip().upper()
    return value if value in {RECORD, ON} else OFF


def process_memory_mb() -> dict:
    """This process's own resident memory (VmRSS) and peak (VmHWM, per address space: reset at exec), in MiB."""
    values = {}
    try:
        with open("/proc/self/status", encoding="utf-8") as handle:
            for line in handle:
                key, _, value = line.partition(":")
                if key in {"VmRSS", "VmHWM", "VmPeak"}:
                    values[key] = round(int(value.split()[0]) / 1024, 1)
    except (OSError, ValueError, IndexError):
        pass
    return values


class PairToken:
    """What a window's warm pair looked like when the window took it. `untouched` holds when the window neither loaded
    bars (`last_report` is replaced on every load; a failed load drops a retained slot) nor started a projection
    cycle (`TickerProjectionState.cycle` replaces `stats`). Holds only those two small objects and a count."""

    __slots__ = ("stats", "report", "retained")

    def __init__(self, state, loader):
        self.stats = getattr(state, "stats", None)
        self.report = getattr(loader, "last_report", None)
        self.retained = _retained(loader)

    def untouched(self, state, loader) -> bool:
        return (
            self.stats is not None
            and self.retained is not None
            and getattr(state, "stats", None) is self.stats
            and getattr(loader, "last_report", None) is self.report
            and _retained(loader) == self.retained
        )


def _retained(loader):
    try:
        return loader.retained_bars
    except Exception:  # noqa: BLE001 - a loader without the count is never "untouched"
        return None


def record_warm_pair_kept(mode: str, *, cohort_id, cutoff, kept_cutoff) -> None:
    emit_fault(
        kind="WARM_PAIR_KEPT", severity="ACTED" if mode == ON else "WOULD_ACT",
        message=(f"window {cutoff} failed before touching the warm pair of {kept_cutoff}: "
                 + ("kept, the next window projects warm" if mode == ON else "would keep it (RECORD: dropped)")),
        recoverable=True, action="KEEP_WARM_PAIR" if mode == ON else "WOULD_KEEP_WARM_PAIR", service=SERVICE,
        key=f"{WARM_PAIR_KEEP_SWITCH}:{mode}",
        context=dict(cohort_id=str(cohort_id), cutoff=str(cutoff), kept_cutoff=str(kept_cutoff)),
    )


def malloc_trim() -> int | None:
    """glibc: return freed heap memory to the system. None where there is no glibc (tests on other platforms)."""
    try:
        return int(ctypes.CDLL("libc.so.6").malloc_trim(0))
    except (OSError, AttributeError):
        return None


def reclaim_released_pair(*, cohort_id, cutoff, reason: str, environ: Mapping[str, str] | None = None) -> dict | None:
    """After a window released a projection pair (see the module docstring). Never raises: the windows come first."""
    mode = switch_mode(HEAP_RECLAIM_SWITCH, environ)
    if mode == OFF:
        return None
    try:
        before = process_memory_mb()
        result = dict(cohort_id=str(cohort_id), cutoff=str(cutoff), reason=reason,
                      rss_before_mb=before.get("VmRSS"), hwm_mb=before.get("VmHWM"),
                      frozen_before=gc.get_freeze_count())
        if mode == ON:
            started = time.perf_counter()
            result["objects_freed"] = gc.collect()  # the frozen heap stays frozen
            result["malloc_trim"] = malloc_trim()
            result["seconds"] = round(time.perf_counter() - started, 2)
            result["rss_after_mb"] = process_memory_mb().get("VmRSS")
        emit_fault(
            kind="HEAP_RECLAIM", severity="ACTED" if mode == ON else "WOULD_ACT",
            message=(f"{reason}: rss {result['rss_before_mb']} MiB"
                     + (f" -> {result.get('rss_after_mb')} MiB in {result.get('seconds')} s" if mode == ON
                        else ", freed memory left with the allocator (RECORD)")),
            recoverable=True, action="RECLAIM_HEAP" if mode == ON else "WOULD_RECLAIM_HEAP", service=SERVICE,
            key=f"{HEAP_RECLAIM_SWITCH}:{mode}:{reason}", context=result,
        )
        return result
    except Exception:  # noqa: BLE001
        return None


def superseding_complete_cutoff_cursor(cursor, *, cohort_id, cutoff, final_cutoff):
    """The newest COMPLETE regular or retry window of the cohort after `cutoff` up to the session's close window, or
    None. The cohort is the session's (one per session)."""
    cursor.execute(
        "SELECT max(cutoff) FROM rt.window_runs WHERE cohort_id=%s AND provider_tier='MASSIVE_ADVANCED' "
        "AND window_key LIKE 'advanced-%%' AND state='COMPLETE' AND cutoff>%s AND cutoff<=%s",
        (str(cohort_id), cutoff, final_cutoff),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    value = row[0] if not isinstance(row, Mapping) else next(iter(row.values()), None)
    return value


def record_superseded_retry(mode: str, *, cohort_id, cutoff, superseded_by, attempt) -> None:
    emit_fault(
        kind="WINDOW_RETRY_SUPERSEDED", severity="ACTED" if mode == ON else "WOULD_ACT",
        message=(f"retry {attempt} of window {cutoff} superseded by COMPLETE {superseded_by}: "
                 + ("not run (no cold projection)" if mode == ON else "would not run (RECORD: runs)")),
        recoverable=True, action="SKIP_SUPERSEDED_RETRY" if mode == ON else "WOULD_SKIP_SUPERSEDED_RETRY",
        service=SERVICE, key=f"{SUPERSEDED_RETRY_SWITCH}:{mode}",
        context=dict(cohort_id=str(cohort_id), cutoff=str(cutoff), superseded_by=str(superseded_by),
                     attempt=attempt),
    )
