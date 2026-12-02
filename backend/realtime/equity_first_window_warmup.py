"""r202 (Dec 1, user item 6): the Equity first window of a session projects warm.

Problem
-------
The warm projection pair (`TickerProjectionState` + delta `ScreeningInputLoader`) lives in the Equity scheduler process,
in `_WARM` of `scripts/run_realtime_v2_advanced_equity_window.py`: the scheduler runs every window through that script's
`main()` in its own process, and a window gets the pair only for a newer cutoff of the SAME cohort. Every session has a
new cohort (created at activation, open - 15 min, effective at the open), so the first window always projected cold:
Nov 30 E:14:35 released 14:35:15 and published 14:37:52 (~157 s) against ~55-75 s for warm windows. With
`REALTIME_V2_TICKER_PROJECTION_SHARDS` >= 2 the per-ticker state lives in the shard workers (one pair each); live runs
serial (the switch is unset), so the scheduler process is the one that computes the first window.

What the warm-up computes (`REALTIME_V2_EQUITY_FIRST_WINDOW_WARMUP=ON`)
---------------------------------------------------------------------
Started by the scheduler once today's scope (cohort) exists, not before open - 25 min (the previous session's close
recovery stops then), in a background thread of the scheduler process, at most once per cohort, read-only:

1. Projection memo. The projection at cutoff = open for TODAY's session cannot succeed: every member fails
   "Ticker native 5m sessions drift" (the 5m sessions of a partial session must include today, which has no RTH bar
   before the first 5m bar ends), so a 14:30 cycle would keep only the bar facts (fixture: 2.92 s cold -> 2.31 s).
   The warm-up therefore projects the PREVIOUS session's view of today's cohort: `load_realtime_screening_input(
   session=<previous session>, cutoff=<today's open>)` and `project_realtime_ticker_workspace` on it (every member,
   `member_filter` = all of them, so a cycle whose members all fail still keeps what it computed). A partial session's
   history plan IS the previous session's plan (`history_session`), so this view computes the bar facts, the derived-bar
   lineage of every session but today's, the adjusted 1d/1wk/1mo checks and most interval materializations, light
   patterns and channels exactly as the first window will need them (fixture: 2.92 s cold -> 0.66 s warm; 18 of 20
   materializations, 714 of 720 lineage sessions and every old fact reused). Its workspaces, summary charts and
   screening are thrown away; only the state's memo is kept.
2. Loader. After the open (+5 s), the delta loader reads today's scope at cutoff = known_by = the open
   (`ScreeningInputLoader.load(session=today, cutoff=open)`): the first window then reads only the rows that became
   visible since (today's first bars and late corrections) instead of the whole retained history.
With shards the per-ticker memo would sit in the coordinator, where the first window's screening-only pass drops it, so
phase 1 is skipped and only the coordinator's loader is warmed (the workers still start cold, as today).

Why the first window's output is byte-identical
-----------------------------------------------
- `TickerProjectionState` is a content-addressed memo: every entry is keyed by a digest of exactly what its build reads
  (facts: tier + bar revision id + payload hash of an immutable revision; materializations: cohort, tier, security
  revision + payload hash, instrument, interval, basis, policy, every source and confirmation revision and
  observed_at; lineage / derived windows: security revision, interval, session and the source and stored revision
  chains; light patterns / channels: the window's revision chain and the code versions). The key is recomputed by the
  first window from its own inputs, so a reused value is the value it would build itself, whichever earlier cycle
  (another cutoff, another session view) built it. That is the property every warm window already relies on (G85,
  `test_a_long_lived_state_never_changes_the_result`); the warm-up adds no new memo kind and no new key.
- What the warm state may carry across the open: entries whose inputs end before today's open (prior sessions' facts,
  lineage, adjusted and older intraday materializations). What it cannot carry: anything about today's bars (a 14:30
  state has none; their keys do not exist yet, so the first window builds them), the cutoff-stamped payload fields
  (computed_at, as_of, available_at: built per cycle, never memoized), the screening generation, fundamentals and the
  calendar (built per cycle). The 1d setup (its 1h confirmations lose the oldest raw session) and some intraday frames
  are rebuilt: their keys differ.
- The loader's result is exactly the full load's for the same (cutoff, known_by) (`screening_delta_loader`, the full
  load is its oracle): equal identity (session, history window, members, manifest, generation, ...) and clocks that
  only advance (open, open) -> (cutoff, known_by); any identity change, a new series or a visible-count mismatch (a row
  committed late with old clocks) is a full reload.
- Pattern Watch mode is bound as the computing stage binds it (`pattern_watch_mode(pattern_watch_light())`), and the
  intraday depth is the window's (`intraday_history_depth()`), read in the same process.
Proven by tests/realtime/test_equity_first_window_warmup_dec1.py (snapshot ids, manifest and payload hashes, summary
charts, screening generation equal warm and cold; full and bounded intraday history; FULL and LIGHT Pattern Watch).

The first window never waits
----------------------------
The scheduler hands the pair over right before the cohort's first window runs (`before_window`, main thread). A warm-up
that is not READY then is ABANDONED (it stops at its next checkpoint and drops its pair) and the window takes a fresh
pair, as today. The warm-up also stops itself 20 s before the first release (`ABANDON_MARGIN`), bounds each statement
by the time left, and is not started with less than 3 min left. A FAILED warm-up is logged and ignored.

Cost
----
One pair, i.e. what the cold first window builds anyway (Nov 27, 147 names: ~2-4 GiB RSS for the pair; the
transient peak while projecting is the cold first window's), built ~20 min earlier; a stale pair of another cohort
held by a scheduler that ran through the night is dropped when the warm-up starts, so the process never holds two.
CPU: one core (the projection is GIL-bound) for about the cold projection's time (~1.5-2.5 min at 147 names), at nice
+10 so the Options roles activating at the same time keep priority. Database: two read-only REPEATABLE READ loads
(previous-session view and today's scope), no write, no provider request.

One json line per outcome on stderr: `equity_first_window_warmup {...}` with status STARTED, PROJECTED (phase 1 over),
READY (computed, held), then exactly one of ADOPTED / ABANDONED / FAILED / DISCARDED / SKIPPED.

Unset / OFF: nothing is started or held, no line is written; the scheduler and the windows are today's, byte for byte.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Callable
from uuid import UUID

import exchange_calendars

WARMUP_SWITCH = "REALTIME_V2_EQUITY_FIRST_WINDOW_WARMUP"
LOG_EVENT = "equity_first_window_warmup"
# Not before the previous session's close recovery stops (scheduler COMPLETED_SESSION_RECOVERY_LEAD): no other window
# of this process runs while the warm-up does, and a pair of the previous cohort can no longer be used.
EARLIEST_LEAD = timedelta(minutes=25)
ABANDON_MARGIN = timedelta(seconds=20)  # the warm-up gives up this long before the first window's release
MINIMUM_RUN = timedelta(minutes=3)  # never started with less time than this before it would give up
OPEN_SETTLE = timedelta(seconds=5)  # today's scope is read after the open + this (rows recorded by the open committed)
NICE_INCREMENT = 10
STATEMENT_TIMEOUT_CAP_MS = 300_000  # the window's own statement timeout
TERMINAL = frozenset({"ADOPTED", "ABANDONED", "FAILED", "DISCARDED", "SKIPPED"})
DEPTH_FROM_SWITCH = object()


def warmup_mode(environ=None) -> str:
    """OFF (unset) or ON; anything else is refused like the other OFF|ON knobs (the scheduler treats it as OFF)."""
    raw = (os.environ if environ is None else environ).get(WARMUP_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{WARMUP_SWITCH} must be OFF or ON, not {raw!r}")
    return value


class WarmupAbandoned(RuntimeError):
    """The first window is close (or the scheduler stops): the warm-up gives up and drops what it built."""


@dataclass(frozen=True)
class WarmupPlan:
    cohort_id: UUID
    session: date
    previous_session: date
    session_open: datetime
    first_cutoff: datetime
    abandon_at: datetime
    projection: bool  # False with shards: only the coordinator's loader is warmed


@dataclass
class WarmPair:
    state: object
    loader: object
    report: dict


def _calendar():
    return exchange_calendars.get_calendar("XNYS")


def plan_warmup(*, cohort_id, session: date, first_window, first_due_cutoff, now: datetime, shards: int = 0):
    """(plan, None): start now. (None, None): too early, ask again. (None, reason): never for this cohort.

    Only for the session's first window (no window of the cohort completed: the lifecycle's first due cutoff is still
    the session's first one) and only with enough time left before that window's release."""
    calendar = _calendar()
    opened = calendar.session_open(str(session)).to_pydatetime()
    if first_due_cutoff is None or first_due_cutoff != first_window.cutoff:
        return None, "FIRST_WINDOW_PASSED"
    if first_window.cutoff <= opened:
        return None, "FIRST_CUTOFF_NOT_AFTER_OPEN"
    abandon_at = first_window.available_after - ABANDON_MARGIN
    if now >= abandon_at - MINIMUM_RUN:
        return None, "TOO_LATE"
    if now < opened - EARLIEST_LEAD:
        return None, None
    return WarmupPlan(
        cohort_id=cohort_id, session=session,
        previous_session=calendar.previous_session(str(session)).date(),
        session_open=opened, first_cutoff=first_window.cutoff, abandon_at=abandon_at,
        projection=not shards,
    ), None


def _utc_now():
    return datetime.now(timezone.utc)


def _rss():
    try:
        from .window_memory import process_memory_mb

        memory = process_memory_mb()
        return dict(rss_mb=memory.get("VmRSS"), hwm_mb=memory.get("VmHWM"))
    except Exception:  # noqa: BLE001 - informational only
        return {}


def emit_line(status: str, **fields) -> dict:
    """One `equity_first_window_warmup {json}` line on stderr (the scheduler's log). Never raises."""
    record = dict(event=LOG_EVENT, status=status, at=_utc_now().isoformat(), **fields)
    try:
        sys.stderr.write(f"{LOG_EVENT} {json.dumps(record, sort_keys=True, default=str, separators=(',', ':'))}\n")
        sys.stderr.flush()
    except Exception:  # noqa: BLE001
        pass
    return record


class WarmupDatabase:
    """The warm-up's own read-only access: one connection (the scheduler's pool stays free), the window's hardened app
    role, REPEATABLE READ READ ONLY, statements bounded by the time left."""

    def __init__(self, dsn: str):
        from psycopg2.pool import ThreadedConnectionPool

        from .database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
        from .migrations import EXPECTED_V2_DATABASE_NAME

        if not dsn:
            raise RuntimeError("the first-window warm-up requires the app DSN")
        self._pool = ThreadedConnectionPool(1, 1, dsn=dsn, options="-c timezone=UTC")
        self._provider = V2ConnectionProvider(
            {APP_ROLE: self._pool},
            V2AccessConfig(security_mode="hardened", role_prefix=EXPECTED_V2_DATABASE_NAME,
                           statement_timeout_ms=STATEMENT_TIMEOUT_CAP_MS),
        )
        self._provider.verify()

    @contextmanager
    def transaction(self, timeout_ms: int):
        from .database_access_v2 import APP_ROLE

        with self._provider.transaction(APP_ROLE, read_only=True, dict_cursor=True,
                                        isolation_level="REPEATABLE READ") as unit:
            unit.cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{int(timeout_ms)}ms",))
            yield unit

    def close(self):
        self._pool.closeall()


class _CursorDatabase:
    """`stage_runners_equity.reference_generation` reads through `database.transaction(read_only=True)`: the warm-up's
    open transaction with a plain (tuple) cursor, so the generation is the window's own statement."""

    def __init__(self, unit):
        self._unit = unit

    @contextmanager
    def transaction(self, read_only=True):  # noqa: ARG002 - the warm-up's transaction is read-only already
        cursor = self._unit.connection.cursor()
        try:
            yield cursor
        finally:
            cursor.close()


def _default_generation(unit, cutoff) -> int:
    from .stage_runners_equity import reference_generation

    return reference_generation(_CursorDatabase(unit), cutoff)


def _default_references(cursor, members, cutoff):
    from .ticker_repository import _load_ticker_calendar_inputs, _load_ticker_fundamental_inputs

    events, event_coverage = _load_ticker_calendar_inputs(cursor, members, cutoff)
    reports, coverage = _load_ticker_fundamental_inputs(cursor, members, cutoff)
    return dict(market_events=events, market_event_coverage=event_coverage,
                fundamental_reports=reports, fundamental_coverage=coverage)


def _default_load_inputs(cursor, **scope):
    from .screening_repository import load_realtime_screening_input

    return load_realtime_screening_input(cursor, **scope)


def project_warm_view(inputs, state, *, references=None, should_stop=None, intraday_depth=None) -> dict:
    """Phase 1 without the database: project `inputs` (the previous session's view of today's cohort) into `state` for
    every member, in the Pattern Watch mode the computing stage binds. Returns counts; the projection is dropped."""
    from .ticker_projection import pattern_watch_light, pattern_watch_mode, project_realtime_ticker_workspace

    depth = {} if intraday_depth is None else {"intraday_depth": intraday_depth}
    with pattern_watch_mode(pattern_watch_light()):
        projection = project_realtime_ticker_workspace(
            inputs, state=state, should_stop=should_stop,
            member_filter=frozenset(member["ticker"] for member in inputs.members),
            **(references or {}), **depth,
        )
    return dict(members=len(inputs.members), workspaces=len(projection.snapshots),
                unavailable=len(projection.unavailable_members),
                unavailable_reasons=sorted({str(item.get("reason"))[:80]
                                            for item in projection.unavailable_members})[:5])


def compute_warm_pair(database, plan: WarmupPlan, *, should_stop: Callable[[], bool], wait: Callable[[float], bool],
                      clock: Callable[[], datetime] = _utc_now, state_factory=None, loader_factory=None,
                      load_inputs=_default_load_inputs, load_references=_default_references,
                      generation=_default_generation, intraday_depth=DEPTH_FROM_SWITCH, progress=None) -> WarmPair:
    """Both phases (module docstring). Read-only; raises WarmupAbandoned when told to stop or past `abandon_at`.
    `intraday_depth`: the window's (`REALTIME_V2_EQUITY_INTRADAY_HISTORY_SESSIONS`, read here as the cycle reads it).
    `progress(report)`: called once phase 1 is over (the scheduler logs it: PROJECTED)."""
    from .screening_delta_loader import ScreeningInputLoader
    from .ticker_projection import TickerProjectionCancelled, TickerProjectionState

    if intraday_depth is DEPTH_FROM_SWITCH:
        from .equity_intraday_history import intraday_history_depth

        intraday_depth = intraday_history_depth()

    state = (state_factory or TickerProjectionState)()
    loader = (loader_factory or ScreeningInputLoader)()
    report = dict(projection=plan.projection)

    def checkpoint():
        if should_stop():
            raise WarmupAbandoned("the first window is due")

    def timeout_ms():
        left = (plan.abandon_at - clock()).total_seconds()
        if left <= 0:
            raise WarmupAbandoned("past the abandon point")
        return max(1_000, min(STATEMENT_TIMEOUT_CAP_MS, int(left * 1000)))

    depth = {} if intraday_depth is None else {"intraday_depth": intraday_depth}
    try:
        if plan.projection:
            checkpoint()
            started = time.perf_counter()
            inputs = references = None
            try:
                with database.transaction(timeout_ms()) as unit:
                    cursor = unit.cursor
                    inputs = load_inputs(
                        cursor, cohort_id=plan.cohort_id, session=plan.previous_session, cutoff=plan.session_open,
                        source_generation=generation(unit, plan.session_open), include_portal_history=True, **depth,
                    )
                    checkpoint()
                    references = load_references(cursor, inputs.members, inputs.cutoff)
                loaded = time.perf_counter()
                checkpoint()
                report.update(project_warm_view(inputs, state, references=references, should_stop=should_stop,
                                                intraday_depth=intraday_depth))
                report.update(view_load_s=round(loaded - started, 3),
                              project_s=round(time.perf_counter() - loaded, 3))
            except (WarmupAbandoned, TickerProjectionCancelled):
                raise
            except Exception as error:  # noqa: BLE001 - phase 2 is still worth doing
                # A failed projection cycle keeps nothing (`TickerProjectionState.cycle`): the state stays as it was.
                report["projection_error"] = f"{type(error).__name__}: {str(error)[:200]}"
            finally:
                inputs = references = None  # the view's rows are not held through the wait and the second load
            report["memo_entries"] = len(state)
            if progress is not None:
                progress(dict(report))
        settle_at = plan.session_open + OPEN_SETTLE
        pause = (settle_at - clock()).total_seconds()
        report["open_wait_s"] = round(max(0.0, pause), 3)
        if pause > 0 and wait(pause):
            raise WarmupAbandoned("stopped while waiting for the open")
        checkpoint()
        started = time.perf_counter()
        with database.transaction(timeout_ms()) as unit:
            today = loader.load(
                unit.cursor, cohort_id=plan.cohort_id, session=plan.session, cutoff=plan.session_open,
                source_generation=generation(unit, plan.first_cutoff), include_portal_history=True, **depth,
            )
        report.update(
            loader_s=round(time.perf_counter() - started, 3), members=len(today.members),
            retained_bars=getattr(loader, "retained_bars", None),
            load_mode=getattr(getattr(loader, "last_report", None), "mode", None),
        )
        del today
        checkpoint()
    except TickerProjectionCancelled as error:
        raise WarmupAbandoned(str(error)) from error
    return WarmPair(state, loader, report)


@dataclass
class _Job:
    plan: WarmupPlan
    stop: threading.Event = field(default_factory=threading.Event)
    status: str = "RUNNING"
    pair: WarmPair | None = None
    closed: bool = False  # a terminal line was written (or is being written by its owner)
    started: float = field(default_factory=time.perf_counter)


class FirstWindowWarmup:
    """Owned by the Equity scheduler (main thread calls `consider`, `before_window`, `close`; one worker thread per
    cohort computes). Every method returns quickly and never raises into the scheduler."""

    def __init__(self, *, database_factory, clock=None, environ=None, shards=None, compute=compute_warm_pair,
                 thread_factory=threading.Thread, emit=emit_line):
        self._database_factory = database_factory
        self._clock = clock or _utc_now
        self._environ = environ
        self._shards = shards
        self._compute = compute
        self._thread_factory = thread_factory
        self._emit = emit
        self._lock = threading.Lock()
        self._job: _Job | None = None
        self._decided: set = set()  # cohorts with a started or skipped warm-up

    def _fields(self, job: _Job, **extra):
        plan = job.plan
        return dict(cohort_id=str(plan.cohort_id), session=str(plan.session), warm_cutoff=plan.session_open.isoformat(),
                    first_cutoff=plan.first_cutoff.isoformat(), seconds=round(time.perf_counter() - job.started, 3),
                    **extra)

    def consider(self, *, cohort_id, session, first_window, first_due_cutoff, now, on_start=None) -> None:
        """Called on every scheduler tick before the due windows: starts the warm-up for this cohort when it is due."""
        try:
            if cohort_id in self._decided:
                return
            try:
                mode = warmup_mode(self._environ)
            except ValueError as error:
                self._decided.add(cohort_id)
                self._emit("SKIPPED", cohort_id=str(cohort_id), session=str(session), reason="INVALID_SWITCH",
                           error=str(error)[:200])
                return
            if mode != "ON":
                return
            from .ticker_projection_shards import ticker_projection_shards

            shards = ticker_projection_shards(self._environ) if self._shards is None else self._shards
            plan, reason = plan_warmup(cohort_id=cohort_id, session=session, first_window=first_window,
                                       first_due_cutoff=first_due_cutoff, now=now, shards=shards)
            if plan is None:
                if reason is not None:
                    self._decided.add(cohort_id)
                    self._emit("SKIPPED", cohort_id=str(cohort_id), session=str(session), reason=reason,
                               first_cutoff=str(getattr(first_window, "cutoff", None)))
                return
            self._decided.add(cohort_id)
            self._close_current("DISCARDED", reason="COHORT_CHANGED")
            if on_start is not None:
                on_start(cohort_id)
            job = _Job(plan)
            with self._lock:
                self._job = job
            self._emit("STARTED", **self._fields(job, projection=plan.projection, shards=shards,
                                                 abandon_at=plan.abandon_at.isoformat()))
            thread = self._thread_factory(target=self._run, args=(job,), name="equity-first-window-warmup",
                                          daemon=True)
            thread.start()
        except Exception as error:  # noqa: BLE001 - the windows come first
            self._decided.add(cohort_id)
            self._emit("FAILED", cohort_id=str(cohort_id), reason="START_FAILED",
                       error=f"{type(error).__name__}: {str(error)[:300]}")

    def _run(self, job: _Job) -> None:
        _lower_thread_priority()
        database = None

        def should_stop():
            return job.stop.is_set() or self._clock() >= job.plan.abandon_at

        try:
            database = self._database_factory()
            pair = self._compute(database, job.plan, should_stop=should_stop, wait=job.stop.wait, clock=self._clock,
                                 progress=lambda report: self._progress(job, report))
        except WarmupAbandoned as error:
            self._finish(job, "ABANDONED", reason=str(error)[:200])
            return
        except BaseException as error:  # noqa: BLE001 - reported, never raised into the scheduler
            # A statement cut by the time-left bound (or any error once told to stop) is an abandon, not a fault.
            self._finish(job, "ABANDONED" if should_stop() else "FAILED",
                         error=f"{type(error).__name__}: {str(error)[:300]}")
            return
        finally:
            if database is not None:
                try:
                    database.close()
                except Exception:  # noqa: BLE001
                    pass
        with self._lock:
            if job.closed:  # the first window came first: its line is written, the pair is dropped here
                return
            job.pair, job.status = pair, "READY"
        self._emit("READY", **self._fields(job, **pair.report, **_rss()))

    def _progress(self, job: _Job, report: dict) -> None:
        if not job.closed:
            self._emit("PROJECTED", **self._fields(job, **report, **_rss()))

    def _finish(self, job: _Job, status: str, **extra) -> None:
        with self._lock:
            if job.closed:
                return
            job.closed, job.status, job.pair = True, status, None
        self._emit(status, **self._fields(job, **extra))

    def _close_current(self, status: str, **extra) -> None:
        with self._lock:
            job = self._job
            if job is None or job.closed:
                return
            job.closed = True
            job.stop.set()
            running = job.status == "RUNNING"
            job.pair = None
        self._emit("ABANDONED" if running else status, **self._fields(job, **extra))

    def before_window(self, cohort_id, cutoff, *, adopt) -> bool:
        """Right before a window of `cohort_id` runs (scheduler main thread): ends the warm-up of that cohort. A READY
        pair is handed to `adopt(cohort_id, warm_cutoff, state, loader)` (the window then takes it as its warm pair);
        a running warm-up is abandoned without waiting. True when a pair was adopted."""
        try:
            with self._lock:
                job = self._job
                if job is None or job.closed or job.plan.cohort_id != cohort_id:
                    return False
                job.closed = True
                job.stop.set()
                status, pair, job.pair = job.status, job.pair, None
            if status == "RUNNING":
                self._emit("ABANDONED", **self._fields(job, reason="FIRST_WINDOW_DUE_BEFORE_READY",
                                                       window_cutoff=cutoff.isoformat()))
                return False
            if status != "READY" or pair is None:
                return False
            if cutoff <= job.plan.session_open:
                self._emit("DISCARDED", **self._fields(job, reason="WINDOW_NOT_AFTER_OPEN",
                                                       window_cutoff=cutoff.isoformat()))
                return False
            adopted = bool(adopt(cohort_id, job.plan.session_open, pair.state, pair.loader))
            self._emit("ADOPTED" if adopted else "DISCARDED",
                       **self._fields(job, window_cutoff=cutoff.isoformat(),
                                      **({} if adopted else {"reason": "ADOPT_REFUSED"})))
            return adopted
        except Exception as error:  # noqa: BLE001 - the window runs cold
            self._emit("FAILED", cohort_id=str(cohort_id), reason="HANDOVER_FAILED",
                       error=f"{type(error).__name__}: {str(error)[:300]}")
            return False

    def close(self) -> None:
        """Scheduler exit: a running warm-up stops at its next checkpoint, a held pair is dropped."""
        try:
            self._close_current("DISCARDED", reason="SCHEDULER_STOPPING")
        except Exception:  # noqa: BLE001
            pass


def _lower_thread_priority() -> None:
    """Linux: nice +10 for this thread only (Options roles activate at the same time). Elsewhere: nothing."""
    try:
        tid = threading.get_native_id()
        os.setpriority(os.PRIO_PROCESS, tid, min(19, os.getpriority(os.PRIO_PROCESS, tid) + NICE_INCREMENT))
    except (AttributeError, OSError, ValueError):
        pass
