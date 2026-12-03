"""R78 (Nov 14): the Equity scheduler's side of the daily products job - when it is due, and running it as a separate,
limited process without blocking the windows.

Due work, read from durable state on each check (every `check_seconds`, and right after every window):

- ``PRE_OPEN`` (before the target session T's open): T's cohort exists (activation, ~15 minutes before the open) and has
  no release yet. The job computes and stores the products for session S without a release (``--prepare``), so the
  first window is not followed by any computing.
- ``SESSION_COHORT`` (any phase): T's cohort for session S, once it has a current release (its first window published).
  A release needs a cycle receipt (rt.portal_releases.receipt_id references rt.cycle_receipts), which only exists after
  a window. With the products prepared this is a publish-only run (a narrow load to prove the input identity, then one
  release); without them (late activation, failed preparation) it computes, as a fallback.
- ``AFTER_CLOSE`` (lifecycle IDLE or BEFORE_OPEN): the last completed session S, its cohort, once S's closing window is
  COMPLETE (the daily bars and the close screening are stored, and the close release exists to attach to).

The job itself is idempotent (ALREADY_STORED by input identity) and never replaces a newer publication, so a
scheduler restart that re-runs a key costs one narrow load. Attempts per key are bounded (`max_attempts`, spaced by
`retry_spacing`). A failed or abandoned key raises a fault record and the windows are never touched. What readers
see then: the cohort's previous products stay served, but a new cohort has none of its own (its first release
carries no Dashboard in JOB mode), so until a run publishes, its Dashboard reads are refused.

Deadline (review P2-4, Nov 15): a watchdog timer thread kills a run at its deadline, whatever the scheduler's main
loop is doing (it calls the window synchronously, so a check between windows can come minutes late). The tick also
checks, as a fallback.

Process tree (review P2-5): the job starts in its own session (process group), and a kill (deadline, failure,
scheduler shutdown) signals the whole group, so the setup workers of `--workers` > 1 stop with it before any retry.
The address-space and CPU limits are per process: with N workers the job may use up to (N + 1) times the memory
limit, so the workers stay at 1 (the default) unless that total fits.

The child applies its own limits (address space, CPU seconds, nice) at start, so the launch is a plain spawn: the
scheduler holds the bars of its warm windows, and a fork with a `preexec_fn` would copy that address space
(`start_new_session` needs no `preexec_fn`).

Hourly strategies (Dec 3, REALTIME_V2_HOURLY_STRATEGIES=RECORD|ON): the same launcher and the same single job slot also
run the mid-session hourly evaluation (``HOURLY_SLOT``, `realtime/hourly_strategies.py`): one job per configured slot
(default the bar ending 12:30 ET), due 15 minutes after the bar. `discover_due_work` lists the daily work first, so an
hourly slot starts only when no daily key is waiting; a late start evaluates the newest due slot only. The two
switches are independent: either one ON keeps the launcher ticking.
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable

from .daily_products import MODE_OFF, daily_products_mode
from .hourly_strategies import HOURLY_SLOTS_SETTING, hourly_strategies_mode
from .hourly_strategy_input import due_slot_end, parse_slots
from .fault_journal import emit_fault

AFTER_CLOSE = "AFTER_CLOSE"
SESSION_COHORT = "SESSION_COHORT"
PRE_OPEN = "PRE_OPEN"
HOURLY_SLOT = "HOURLY_SLOT"
SERVICE = "realtime-v2-advanced-scheduler"
JOB_SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "run_realtime_v2_daily_products.py"
HOURLY_JOB_SCRIPT = JOB_SCRIPT.with_name("run_realtime_v2_hourly_strategies.py")
EXIT_NO_RELEASE = 3


@dataclass(frozen=True)
class DueProducts:
    cohort_id: str
    session: object  # date
    trigger: str
    slot_end: datetime | None = None  # HOURLY_SLOT only: the hourly bar end to evaluate

    @property
    def key(self) -> tuple[str, str, str]:
        if self.trigger == HOURLY_SLOT:
            return (self.cohort_id, str(self.session), f"HOURLY:{self.slot_end.isoformat()}")
        # Preparing and publishing are separate keys: a prepared key done must not mark the publication done.
        return (self.cohort_id, str(self.session), "PREPARE" if self.trigger == PRE_OPEN else "PUBLISH")


def _int_env(environ, name, default):
    try:
        return int(environ.get(name, "") or default)
    except ValueError:
        return default


@dataclass
class DailyProductsLauncher:
    report_directory: Path
    environ: dict = field(default_factory=lambda: os.environ)
    popen: Callable = subprocess.Popen
    python: str = sys.executable
    check_seconds: int = 60
    max_attempts: int = 3
    retry_spacing: timedelta = timedelta(minutes=5)
    deadline: timedelta | None = None  # REALTIME_V2_DAILY_PRODUCTS_DEADLINE_SECONDS, default 600
    running: object = None
    running_due: DueProducts | None = None
    running_deadline: datetime | None = None
    done: set = field(default_factory=set)
    attempts: dict = field(default_factory=dict)
    next_attempt_at: dict = field(default_factory=dict)
    next_check_at: datetime | None = None
    last_outcomes: list = field(default_factory=list)
    timer_factory: Callable = threading.Timer
    _lock: object = field(default_factory=threading.Lock, repr=False)
    _timer: object = field(default=None, repr=False)
    _expired: bool = False

    def __post_init__(self):
        if self.deadline is None:
            self.deadline = timedelta(seconds=max(60, _int_env(self.environ, "REALTIME_V2_DAILY_PRODUCTS_DEADLINE_SECONDS", 600)))

    def mode(self) -> str:
        return daily_products_mode(self.environ)

    def hourly_mode(self) -> str:
        """The hourly switch; an invalid value counts as OFF here (the scheduler must keep running) and is
        reported once per check by `discover_due_work`."""
        try:
            return hourly_strategies_mode(self.environ)
        except ValueError:
            return MODE_OFF

    def check_soon(self) -> None:
        """Called by the scheduler after every window: the next tick checks for due work at once (the publish-only run
        follows the new cohort's first window without waiting for the periodic check)."""
        self.next_check_at = None

    def tick(self, now: datetime, discover: Callable[[datetime], list]) -> DueProducts | None:
        """Polls a running job; when none runs and a check is due, starts the first due key. `discover(now)` returns
        the due work in priority order. Returns the work started, if any. Never raises: the windows come first."""
        try:
            self._poll(now)
            if self.running is not None or (self.mode() == MODE_OFF and self.hourly_mode() == MODE_OFF):
                return None
            if self.next_check_at is not None and now < self.next_check_at:
                return None
            self.next_check_at = now + timedelta(seconds=self.check_seconds)
            for due in discover(now):
                if (due.key in self.done or self.attempts.get(due.key, 0) >= self.max_attempts
                        or now < self.next_attempt_at.get(due.key, now)):
                    continue
                self._start(due, now)
                return due
        except Exception as error:  # noqa: BLE001 - a launcher fault must never stop the windows
            emit_fault(kind="DAILY_PRODUCTS_LAUNCHER_FAILED", severity="ERROR",
                       message=f"{type(error).__name__}: {error}", recoverable=True,
                       action="WINDOWS_CONTINUE", service=SERVICE, key=type(error).__name__)
        return None

    def _start(self, due: DueProducts, now: datetime) -> None:
        hourly = due.trigger == HOURLY_SLOT
        mode = self.hourly_mode() if hourly else self.mode()
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
        report = self.report_directory / "daily-products" / f"{due.session}-{due.cohort_id[:8]}-{due.trigger}-{stamp}.json"
        command = [
            self.python, "-B", str(JOB_SCRIPT), "--cohort-id", due.cohort_id, "--session-date", str(due.session),
            "--mode", mode, "--trigger", due.trigger, "--report-path", str(report),
            "--memory-limit-mb", str(_int_env(self.environ, "REALTIME_V2_DAILY_PRODUCTS_MEMORY_MB", 3072)),
            "--cpu-seconds", str(int(self.deadline.total_seconds()) * 2),
            "--nice", str(_int_env(self.environ, "REALTIME_V2_DAILY_PRODUCTS_NICE", 10)),
            "--workers", str(max(1, _int_env(self.environ, "REALTIME_V2_DAILY_PRODUCTS_WORKERS", 1))),
        ]
        if due.trigger == PRE_OPEN:
            command.append("--prepare")
        if hourly:
            report = report.parent.parent / "hourly-strategies" / report.name
            command = [
                self.python, "-B", str(HOURLY_JOB_SCRIPT), "--cohort-id", due.cohort_id, "--session-date", str(due.session),
                "--slot-end", due.slot_end.isoformat(), "--mode", mode, "--trigger", due.trigger, "--report-path", str(report),
                "--memory-limit-mb", str(_int_env(self.environ, "REALTIME_V2_DAILY_PRODUCTS_MEMORY_MB", 3072)),
                "--cpu-seconds", str(int(self.deadline.total_seconds()) * 2),
                "--nice", str(_int_env(self.environ, "REALTIME_V2_DAILY_PRODUCTS_NICE", 10)),
            ]
        environment = dict(self.environ)
        for name in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
            environment.setdefault(name, "1")
        self.attempts[due.key] = self.attempts.get(due.key, 0) + 1
        process = self.popen(command, env=environment, close_fds=True, start_new_session=True)
        with self._lock:
            self.running, self.running_due, self.running_deadline = process, due, now + self.deadline
            self._expired = False
            self._timer = self.timer_factory(self.deadline.total_seconds(), self._expire, args=(process,))
            self._timer.daemon = True
            self._timer.start()
        print(f"{'Hourly strategies' if hourly else 'Daily products'} started: {due.trigger} cohort {due.cohort_id} "
              f"session {due.session}{f' slot {due.slot_end.isoformat()}' if hourly else ''} "
              f"mode {mode} attempt {self.attempts[due.key]}", file=sys.stderr, flush=True)

    def _expire(self, process) -> None:
        """The watchdog (timer thread): kills the run at its deadline, independently of the window loop."""
        with self._lock:
            if self.running is not process or process.poll() is not None:
                return
            self._expired = True
            _kill_tree(process)

    def stop(self) -> None:
        """Scheduler shutdown: kills a running job and its workers."""
        with self._lock:
            if self.running is not None and self.running.poll() is None:
                _kill_tree(self.running)
                _wait(self.running)
            self._clear()

    def _clear(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
        self.running = self.running_due = self.running_deadline = self._timer = None

    def _poll(self, now: datetime) -> None:
        with self._lock:
            if self.running is None:
                return
            due, process = self.running_due, self.running
            code = process.poll()
            if code is None:
                if now < self.running_deadline:
                    return
                _kill_tree(process)  # the watchdog did not fire (a stalled timer thread): the fallback
                _wait(process)
                code = "DEADLINE"
            elif self._expired:
                code = "DEADLINE"
            if code != 0:
                _kill_tree(process)  # a failed or killed job: no worker outlives it into the retry
            self._clear()
        self.last_outcomes.append((due.key, due.trigger, code))
        del self.last_outcomes[:-20]
        if code == 0:
            self.done.add(due.key)
            return
        if code == EXIT_NO_RELEASE:
            # Not a failure: the cohort has no release to attach to yet. Try again at the next check.
            self.attempts[due.key] -= 1
            return
        self.next_attempt_at[due.key] = now + self.retry_spacing
        exhausted = self.attempts.get(due.key, 0) >= self.max_attempts
        hourly = due.trigger == HOURLY_SLOT
        prefix, name = ("HOURLY_STRATEGIES", "hourly strategies") if hourly else ("DAILY_PRODUCTS", "daily products")
        emit_fault(
            kind=f"{prefix}_GAVE_UP" if exhausted else f"{prefix}_ATTEMPT_FAILED",
            # the hourly view is an extra: without it the pages keep the daily evaluation
            severity="ERROR" if exhausted and not hourly else "DEGRADED",
            message=f"{name} {due.trigger} exited {code} (attempt {self.attempts.get(due.key)})",
            recoverable=not exhausted,
            action=("HOURLY_VIEW_STAYS_AS_IT_WAS" if hourly else "PREVIOUS_PUBLICATIONS_STAY_SERVED") if exhausted else f"RETRY_AFTER_{int(self.retry_spacing.total_seconds())}S",
            service=SERVICE, key=f"{due.trigger}:{code}",
            context=dict(cohort_id=due.cohort_id, session=str(due.session), attempts=self.attempts.get(due.key)),
        )


def _kill_tree(process) -> None:
    """SIGKILL to the job's process group (its own session, see `_start`); a process without one (a test double, a
    platform without process groups) is killed alone."""
    killpg, pid = getattr(os, "killpg", None), getattr(process, "pid", None)
    if killpg is not None and isinstance(pid, int) and pid > 0:
        try:
            killpg(pid, signal.SIGKILL)
            return
        except (ProcessLookupError, PermissionError):
            pass  # the group is gone (every member exited) or is not ours
    try:
        process.kill()
    except (ProcessLookupError, OSError):
        pass


def _wait(process) -> None:
    try:
        process.wait(timeout=10)
    except Exception:  # noqa: BLE001
        pass


def discover_due_daily_products(provider, *, lifecycle, calendar, now, load_scope, recovery_complete, app_role):
    """The due work for the scheduler's lifecycle (see the module docstring), most urgent first: the target session's
    cohort (it is what the portal reads during the session: publish, else prepare before the open), then the closed
    session's."""
    from .advanced_equity_lifecycle import AdvancedEquityLifecyclePhase

    target = lifecycle.target_session_date
    session = calendar.previous_session_date(target)
    due = []
    with provider.transaction(app_role, read_only=True) as unit:
        cursor = unit.cursor
        scope = load_scope(cursor, session_date=target)
        if scope is not None:
            cursor.execute("SELECT 1 FROM rt.portal_release_current WHERE cohort_id=%s LIMIT 1",
                           (str(scope["cohort_id"]),))
            if cursor.fetchone() is not None:
                due.append(DueProducts(str(scope["cohort_id"]), session, SESSION_COHORT))
            elif now < calendar.session_open(target):
                due.append(DueProducts(str(scope["cohort_id"]), session, PRE_OPEN))
        if lifecycle.phase in {AdvancedEquityLifecyclePhase.IDLE, AdvancedEquityLifecyclePhase.BEFORE_OPEN}:
            closed = load_scope(cursor, session_date=session)
            if closed is not None and recovery_complete(
                    cursor, cohort_id=closed["cohort_id"], cutoff=calendar.session_close(session), checked_at=now):
                due.append(DueProducts(str(closed["cohort_id"]), session, AFTER_CLOSE))
    return due


def discover_due_hourly_strategies(provider, *, lifecycle, calendar, now, load_scope, app_role, environ=None):
    """Hourly strategies (Dec 3): the target session's newest configured slot whose bar is provider-final (bar end + 15
    minutes), while that session is open and its cohort has a current release of that session to attach to. One key
    per slot; an earlier slot that was missed is not run once a later one is due."""
    target = lifecycle.target_session_date
    # `calendar` is the scheduler's (`OptionExchangeCalendar`: dates in, datetimes out)
    if calendar.session_on_or_after(target) != target:
        return []
    if not calendar.session_open(target) <= now < calendar.session_close(target):
        return []  # the daily products job owns the close and everything after it
    slot_end = due_slot_end(target, parse_slots((os.environ if environ is None else environ).get(HOURLY_SLOTS_SETTING)), now)
    if slot_end is None:
        return []
    with provider.transaction(app_role, read_only=True) as unit:
        cursor = unit.cursor
        scope = load_scope(cursor, session_date=target)
        if scope is None:
            return []
        cursor.execute("SELECT 1 FROM rt.portal_release_current WHERE cohort_id=%s AND session_date=%s LIMIT 1",
                       (str(scope["cohort_id"]), target))
        if cursor.fetchone() is None:
            return []
    return [DueProducts(str(scope["cohort_id"]), target, HOURLY_SLOT, slot_end)]


def discover_due_work(provider, *, lifecycle, calendar, now, load_scope, recovery_complete, app_role, environ=None):
    """What the launcher's tick asks for: the daily products work (when its switch is on), then the hourly slot (when
    its switch is on). Daily first: an hourly slot never starts while a daily key is waiting."""
    environ = os.environ if environ is None else environ
    due = []
    if daily_products_mode(environ) != MODE_OFF:
        due += discover_due_daily_products(provider, lifecycle=lifecycle, calendar=calendar, now=now,
                                           load_scope=load_scope, recovery_complete=recovery_complete, app_role=app_role)
    if hourly_strategies_mode(environ) != MODE_OFF:  # an invalid value raises: the tick records it as a launcher fault
        due += discover_due_hourly_strategies(provider, lifecycle=lifecycle, calendar=calendar, now=now,
                                              load_scope=load_scope, app_role=app_role, environ=environ)
    return due
