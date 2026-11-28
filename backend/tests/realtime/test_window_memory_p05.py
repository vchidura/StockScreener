"""P0-5 (Nov 28): the Equity scheduler memory switches (realtime/window_memory.py) and the R78 own-VmHWM report."""
import gc
import importlib
import json
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from realtime import window_memory
from realtime.screening_delta_loader import ScreeningInputLoader
from realtime.ticker_projection import TickerProjectionState

window = importlib.import_module("scripts.run_realtime_v2_advanced_equity_window")
scheduler = importlib.import_module("scripts.run_realtime_v2_advanced_equity_scheduler")
COHORT = UUID("11111111-1111-1111-1111-111111111111")
WINDOW_BASE = [
    "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
    "--cohort-id", str(COHORT), "--session-date", "2026-10-16", "--cutoff", "2026-10-16T16:30:00+00:00",
    "--finality-delay-seconds", "5", "--authorization-reference", "advanced-equity-v2-20261016",
    "--report-path", "advanced-report.json", "--execute",
]
REAL_UNFREEZE = gc.unfreeze  # the tests patch gc.unfreeze to prove the reclaim never calls it
SWITCHES = (window_memory.WARM_PAIR_KEEP_SWITCH, window_memory.HEAP_RECLAIM_SWITCH,
            window_memory.SUPERSEDED_RETRY_SWITCH)


@pytest.fixture(autouse=True)
def _switches_unset(monkeypatch):
    for name in SWITCHES:
        monkeypatch.delenv(name, raising=False)


def _at(minute):
    return datetime(2026, 10, 16, 16, minute, tzinfo=timezone.utc)


def _faults(capsys):
    return [json.loads(line[len("FAULT "):]) for line in capsys.readouterr().err.splitlines()
            if line.startswith("FAULT {")]


@pytest.mark.parametrize("raw,mode", [
    (None, "OFF"), ("", "OFF"), ("off", "OFF"), ("record", "RECORD"), (" ON ", "ON"), ("1", "OFF"), ("yes", "OFF"),
])
def test_switch_values(raw, mode):
    environ = {} if raw is None else {window_memory.HEAP_RECLAIM_SWITCH: raw}
    assert window_memory.switch_mode(window_memory.HEAP_RECLAIM_SWITCH, environ) == mode


def test_pair_token_sees_a_projection_cycle_and_a_bar_load():
    state, loader = TickerProjectionState(), ScreeningInputLoader()
    token = window_memory.PairToken(state, loader)
    assert token.untouched(state, loader)
    with state.cycle():
        pass
    assert not token.untouched(state, loader)  # the cycle replaced `stats`
    token = window_memory.PairToken(state, loader)
    loader.last_report = object()  # every bar load replaces the last report
    assert not token.untouched(state, loader)


def _primed(warm):
    state, loader, _ = warm.take(COHORT, _at(30))
    warm.settle(COHORT, _at(30), state, loader, warm=False, complete=True)
    state, loader, used = warm.take(COHORT, _at(35))
    assert used is True
    return state, loader


@pytest.mark.parametrize("mode,kept,severity", [
    (None, False, None), ("RECORD", False, "WOULD_ACT"), ("ON", True, "ACTED"),
])
def test_failed_untouched_warm_window_keeps_the_pair_only_when_on(monkeypatch, capsys, mode, kept, severity):
    if mode:
        monkeypatch.setenv(window_memory.WARM_PAIR_KEEP_SWITCH, mode)
    warm = window._WarmProjection()
    state, loader = _primed(warm)
    warm.settle(COHORT, _at(35), state, loader, warm=True, complete=False, untouched=True)
    assert (warm.state is state) is kept
    if kept:
        assert warm.cutoff == _at(30) and warm.take(COHORT, _at(40)) == (state, loader, True)
    faults = _faults(capsys)
    assert [fault["severity"] for fault in faults] == ([severity] if severity else [])
    if faults:
        assert faults[0]["kind"] == "WARM_PAIR_KEPT"


def test_a_touched_failed_window_always_drops_the_pair(monkeypatch, capsys):
    monkeypatch.setenv(window_memory.WARM_PAIR_KEEP_SWITCH, "ON")
    warm = window._WarmProjection()
    state, loader = _primed(warm)
    warm.settle(COHORT, _at(35), state, loader, warm=True, complete=False, untouched=False)
    assert warm.state is None and _faults(capsys) == []


@pytest.fixture
def reclaims(monkeypatch):
    calls = []
    monkeypatch.setattr(window.window_memory, "reclaim_released_pair", lambda **kwargs: calls.append(kwargs))
    return calls


def _later(minute):
    return [*WINDOW_BASE[:9], f"2026-10-16T16:{minute:02d}:00+00:00", *WINDOW_BASE[10:]]


@pytest.mark.parametrize("mode", [None, "RECORD", "ON"])
def test_main_keeps_the_pair_of_a_window_that_failed_before_the_projection(monkeypatch, reclaims, mode):
    if mode:
        monkeypatch.setenv(window_memory.WARM_PAIR_KEEP_SWITCH, mode)
    warm = window._WarmProjection()
    monkeypatch.setattr(window, "_WARM", warm)
    seen = []

    def fake_main(args, *, ticker_state, screening_loader, dashboard_due):
        seen.append((ticker_state, screening_loader))
        if len(seen) == 1:
            with ticker_state.cycle():  # the first window projects
                pass
            screening_loader.last_report = object()
            return 0
        return 2  # later windows fail at the input gate: nothing touched

    monkeypatch.setattr(window, "_main", fake_main)
    assert window.main(list(WINDOW_BASE)) == 0
    assert window.main(_later(35)) == 2
    if mode == "ON":
        assert warm.state is seen[0][0] and warm.cutoff == _at(30)
        assert window.main(_later(40)) == 2
        assert seen[2][0] is seen[0][0]  # 16:40 got the 16:30 pair warm
        assert reclaims == []
    else:
        assert warm.state is None
        assert [call["reason"] for call in reclaims] == ["WARM_PAIR_DROPPED"]


def test_main_reclaims_after_a_used_retry_pair_is_discarded_but_not_after_an_unused_one(monkeypatch, reclaims):
    warm = window._WarmProjection()
    monkeypatch.setattr(window, "_WARM", warm)
    seen = []

    def fake_main(args, *, ticker_state, screening_loader, dashboard_due):
        seen.append(ticker_state)
        if len(seen) in (1, 2):
            with ticker_state.cycle():
                pass
        return 0 if len(seen) in (1, 2) else 2

    monkeypatch.setattr(window, "_main", fake_main)
    assert window.main(_later(35)) == 0          # the warm pair at 16:35
    assert window.main(list(WINDOW_BASE)) == 0   # a retry of 16:30: fresh pair, projected, not kept
    assert window.main(list(WINDOW_BASE)) == 2   # another 16:30 attempt, failed before its projection
    assert warm.state is seen[0] and warm.cutoff == _at(35)
    assert [call["reason"] for call in reclaims] == ["FRESH_PAIR_DISCARDED"]


def test_main_does_not_reclaim_while_an_exception_propagates(monkeypatch, reclaims):
    warm = window._WarmProjection()
    monkeypatch.setattr(window, "_WARM", warm)

    def fake_main(args, *, ticker_state, screening_loader, dashboard_due):
        with ticker_state.cycle():
            pass
        raise RuntimeError("stage blew up")

    monkeypatch.setattr(window, "_main", fake_main)
    with pytest.raises(RuntimeError):
        window.main(list(WINDOW_BASE))
    assert reclaims == []


def _guarded(monkeypatch, label):
    trims = []
    monkeypatch.setattr(window_memory.gc, "unfreeze", lambda: pytest.fail(f"gc.unfreeze called ({label})"))
    monkeypatch.setattr(window_memory, "malloc_trim", lambda: trims.append(1) or 1)
    return trims


def test_reclaim_is_off_by_default_and_never_touches_the_allocator(monkeypatch):
    trims = _guarded(monkeypatch, "switch off")
    monkeypatch.setattr(window_memory.gc, "collect", lambda *_a: pytest.fail("gc.collect called with the switch off"))
    assert window_memory.reclaim_released_pair(cohort_id=COHORT, cutoff=_at(30), reason="WARM_PAIR_DROPPED") is None
    assert trims == []


def test_reclaim_record_reports_without_collecting(monkeypatch, capsys):
    monkeypatch.setenv(window_memory.HEAP_RECLAIM_SWITCH, "RECORD")
    trims = _guarded(monkeypatch, "RECORD")
    monkeypatch.setattr(window_memory.gc, "collect", lambda *_a: pytest.fail("gc.collect called in RECORD"))
    result = window_memory.reclaim_released_pair(cohort_id=COHORT, cutoff=_at(30), reason="WARM_PAIR_DROPPED")
    assert "objects_freed" not in result and trims == []
    (fault,) = _faults(capsys)
    assert (fault["kind"], fault["severity"]) == ("HEAP_RECLAIM", "WOULD_ACT")


def test_reclaim_on_collects_and_trims_but_leaves_the_frozen_heap_frozen(monkeypatch, capsys):
    monkeypatch.setenv(window_memory.HEAP_RECLAIM_SWITCH, "ON")
    trims = _guarded(monkeypatch, "ON")
    try:
        gc.collect()
        gc.freeze()  # as every completed window does
        frozen = gc.get_freeze_count()
        result = window_memory.reclaim_released_pair(cohort_id=COHORT, cutoff=_at(30), reason="WARM_PAIR_DROPPED")
        assert trims == [1] and result["malloc_trim"] == 1 and "rss_after_mb" in result
        assert gc.get_freeze_count() >= frozen - 10  # not unfrozen
        (fault,) = _faults(capsys)
        assert (fault["kind"], fault["severity"]) == ("HEAP_RECLAIM", "ACTED")
    finally:
        REAL_UNFREEZE()


def test_malloc_trim_is_safe_without_glibc(monkeypatch):
    monkeypatch.setattr(window_memory.ctypes, "CDLL", lambda _name: (_ for _ in ()).throw(OSError("no libc")))
    assert window_memory.malloc_trim() is None


class _Cursor:
    def __init__(self, value):
        self.value, self.executed = value, []

    def execute(self, sql, params):
        self.executed.append((sql, params))

    def fetchone(self):
        return (self.value,)


def test_superseding_query_is_bounded_to_the_session_and_complete_windows():
    cursor = _Cursor(_at(40))
    assert window_memory.superseding_complete_cutoff_cursor(
        cursor, cohort_id=COHORT, cutoff=_at(30), final_cutoff=_at(55)) == _at(40)
    sql, params = cursor.executed[0]
    assert "state='COMPLETE'" in sql and "cutoff>%s AND cutoff<=%s" in sql
    assert params == (str(COHORT), _at(30), _at(55))


# ---- the scheduler: a post-close retry of a superseded intraday window ----------------------------------------------

SCHEDULER_BASE = [
    "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
    "--runtime-mode", "legacy-diagnostic", "--authorization-id", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
    "--cohort-id", str(COHORT), "--session-date", "2026-10-16", "--first-cutoff", "2026-10-16T13:35:00+00:00",
    "--finality-delay-seconds", "5", "--authorization-reference", "advanced-equity-v2-20261016",
    "--publication-mode", "projection-only", "--report-directory", "advanced-reports", "--continuous", "--execute",
]


@pytest.mark.parametrize("mode,runs,severity", [(None, 1, None), ("RECORD", 1, "WOULD_ACT"), ("ON", 0, "ACTED")])
def test_post_close_retry_of_a_superseded_window(tmp_path, monkeypatch, capsys, mode, runs, severity):
    if mode:
        monkeypatch.setenv(window_memory.SUPERSEDED_RETRY_SWITCH, mode)
    monkeypatch.chdir(tmp_path)
    started = datetime(2026, 10, 16, 13, 30, 30, tzinfo=timezone.utc)
    ended = started + timedelta(minutes=10)
    retried = datetime(2026, 10, 16, 13, 35, tzinfo=timezone.utc)
    later = datetime(2026, 10, 16, 13, 40, tzinfo=timezone.utc)
    now = [ended - timedelta(seconds=25)]  # after the provider deadline (the close), before the drain deadline
    plan_id = UUID(int=2)

    class Stop:
        waits = 0
        flag = False

        def is_set(self):
            return self.flag or self.waits >= 3

        def set(self):
            self.flag = True

        def wait(self, _seconds):
            self.waits += 1
            now[0] += timedelta(seconds=1)
            return self.is_set()

    stop = Stop()
    monkeypatch.setattr(scheduler.threading, "Event", lambda: stop)
    monkeypatch.setattr(scheduler.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(scheduler, "RealtimeV2PipelineConfig", SimpleNamespace(
        from_mapping=lambda *_args, **_kwargs: SimpleNamespace(
            advanced_ingress_policy_path=tmp_path, advanced_ingress_policy_version="test")))
    settings = SimpleNamespace(
        drain_deadline_seconds=30, shutdown_deadline_seconds=30, scheduler_window_retry_initial_backoff_seconds=30,
        scheduler_window_retry_max_backoff_seconds=300, scheduler_window_retry_max_attempts=3)
    monkeypatch.setattr(scheduler, "load_advanced_ingress_runtime_catalog", lambda *_args, **_kwargs:
                        SimpleNamespace(profile_for_sha=lambda _sha: SimpleNamespace(settings=settings)))
    provider = SimpleNamespace(transaction=lambda *_args, **_kwargs: nullcontext(SimpleNamespace(cursor=object())))
    pool = MagicMock()
    monkeypatch.setattr(scheduler, "_provider", lambda _config: (provider, pool))
    monkeypatch.setattr(scheduler, "load_advanced_scheduler_scope_cursor", lambda *_args, **_kwargs: {
        "cohort_id": COHORT, "plan_id": plan_id, "runtime_profile_sha256": "a" * 64,
        "authorized_start_at": started, "authorized_end_at": ended})
    monkeypatch.setattr(scheduler, "load_advanced_scheduler_progress_cursor", lambda *_args, **_kwargs:
                        SimpleNamespace(last_completed_cutoff=None))
    monkeypatch.setattr(scheduler, "ensure_advanced_scheduler_session_cursor", lambda *_args, **_kwargs:
                        SimpleNamespace(scheduler_session_id=plan_id))
    monkeypatch.setattr(scheduler, "prioritize_live_over_blocked_backfill_cursor", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(scheduler, "audit_completed_session_coverage_cursor", lambda *_args, **_kwargs:
                        {"status": "COMPLETE"})
    monkeypatch.setattr(scheduler, "persist_advanced_scheduler_lifecycle_cursor", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(scheduler, "discover_advanced_window_recovery_cursor", lambda _cursor, **kwargs:
                        SimpleNamespace(complete=kwargs["cutoff"] != retried, retry_not_before=started,
                                        next_attempt=1, input_receipt=None, portal_receipt=None))
    queries = []
    monkeypatch.setattr(scheduler.window_memory, "superseding_complete_cutoff_cursor",
                        lambda _cursor, **kwargs: queries.append(kwargs) or later)
    monkeypatch.setattr(scheduler, "ensure_advanced_window_retry_cursor", lambda *_args, **_kwargs: SimpleNamespace(
        retry_id=plan_id, report_relative_path="retry.json", attempt=1,
        reused_input_receipt=False, reused_portal_receipt=False))
    monkeypatch.setattr(scheduler, "set_advanced_window_retry_status_cursor", lambda *_args, **_kwargs: None)
    calls = []

    def run_window(args):
        calls.append(args)
        stop.set()
        return 0

    monkeypatch.setattr(scheduler, "run_window", run_window)
    assert scheduler.main(SCHEDULER_BASE, clock=lambda: now[0]) == 0
    assert len(calls) == runs
    if runs:
        assert calls[0][calls[0].index("--cutoff") + 1] == retried.isoformat()
    assert len(queries) == (0 if mode is None else 1 if mode == "RECORD" else 3)
    faults = [fault for fault in _faults(capsys) if fault["kind"] == "WINDOW_RETRY_SUPERSEDED"]
    assert [fault["severity"] for fault in faults] == ([severity] if severity else [])  # once per window
    pool.closeall.assert_called_once()


# ---- R78: the job reports its own peak (VmHWM), not the scheduler's ------------------------------------------------

def test_daily_products_report_names_the_jobs_own_peak(tmp_path, monkeypatch):
    job = importlib.import_module("scripts.run_realtime_v2_daily_products")
    values = {"VmPeak": 1290.5, "VmHWM": 962.0}
    monkeypatch.setattr(job, "_status_mb", lambda field: values.get(field))
    monkeypatch.setattr(job, "_provider", lambda _args: (_ for _ in ()).throw(RuntimeError("no database")))
    monkeypatch.setattr(job, "emit_fault", lambda **_kwargs: None)
    report = tmp_path / "report.json"
    code = job.main(["--cohort-id", str(COHORT), "--session-date", "2026-11-27", "--mode", "JOB",
                     "--report-path", str(report)])
    line = json.loads(report.read_text(encoding="utf-8"))
    assert code == 1 and line["status"] == "FAILED"
    assert (line["vm_hwm_mb"], line["vm_peak_mb"]) == (962.0, 1290.5)
    assert "maxrss_mb" in line  # kept for existing readers
