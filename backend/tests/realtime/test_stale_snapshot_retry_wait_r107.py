"""G102 R107 (Nov 21): REALTIME_V3_STALE_SNAPSHOT_RETRY_WAIT on the Options scheduler.

Nov 20 E:14:40: the 3 chain snapshot attempts ran 14:40:49-14:40:53, all stale (AMZN option quotes stopped ~14:35-14:46),
so the back-to-back retries could only ever help a request error. ON waits between stale attempts, bounded by the
window's snapshot deadline; OFF is today.
"""
from __future__ import annotations

import importlib
import json
import threading
from contextlib import contextmanager
from datetime import timedelta
from types import SimpleNamespace

import pytest

from realtime import advanced_options_continuous_scheduler as scheduler
from realtime import advanced_options_stale_snapshot_wait as wait_module
from realtime.advanced_options_stale_snapshot_wait import (
    DEADLINE_MARGIN,
    STALE_SNAPSHOT_RETRY_RECOVERED_EVENT,
    STALE_SNAPSHOT_RETRY_WAIT_EVENT,
    STALE_SNAPSHOT_RETRY_WAIT_SETTING,
    STALE_SNAPSHOT_RETRY_WAIT_SETTING_EVENT,
    StaleSnapshotRetryWait,
    announce_stale_snapshot_retry_wait,
    stale_snapshot_retry_wait_seconds,
)
from tests.realtime.test_advanced_options_continuous_scheduler import (
    NOW,
    Harness,
    _CycleProvider,
    _snapshots,
)


# ---- the switch ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", [None, "", "  ", "OFF", "off", " Off "])
def test_off_unset_or_blank_is_none(value):
    environ = {} if value is None else {STALE_SNAPSHOT_RETRY_WAIT_SETTING: value}
    assert stale_snapshot_retry_wait_seconds(environ) is None


@pytest.mark.parametrize("value,seconds", [("5", 5), ("25", 25), (" 25 ", 25), ("60", 60), ("060", 60)])
def test_whole_seconds_5_to_60_are_on(value, seconds):
    assert stale_snapshot_retry_wait_seconds({STALE_SNAPSHOT_RETRY_WAIT_SETTING: value}) == seconds


@pytest.mark.parametrize("value", ["ON", "RECORD", "4", "0", "61", "600", "2.5", "25s", "-5", "+25", "²⁵", "1e1"])
def test_anything_else_refuses(value):
    with pytest.raises(ValueError, match=STALE_SNAPSHOT_RETRY_WAIT_SETTING):
        stale_snapshot_retry_wait_seconds({STALE_SNAPSHOT_RETRY_WAIT_SETTING: value})


def test_unset_logs_nothing_set_logs_one_setting_line(capsys):
    assert announce_stale_snapshot_retry_wait({}) is None
    assert capsys.readouterr().err == ""
    assert announce_stale_snapshot_retry_wait({STALE_SNAPSHOT_RETRY_WAIT_SETTING: "OFF"}) is None
    off = capsys.readouterr().err.strip()
    assert off.startswith(STALE_SNAPSHOT_RETRY_WAIT_SETTING_EVENT + " ")
    assert json.loads(off.split(" ", 1)[1])["mode"] == "OFF"
    assert announce_stale_snapshot_retry_wait({STALE_SNAPSHOT_RETRY_WAIT_SETTING: "25"}) == 25
    line = json.loads(capsys.readouterr().err.strip().split(" ", 1)[1])
    assert line == {"setting": STALE_SNAPSHOT_RETRY_WAIT_SETTING, "mode": "ON", "wait_seconds": 25,
                    "deadline_margin_seconds": 30}


def test_the_wait_object_refuses_out_of_range_values():
    for bad in (4, 61, True, 25.0, "25"):
        with pytest.raises(ValueError):
            StaleSnapshotRetryWait(bad)


# ---- the capture loop ------------------------------------------------------------------------------------------------

def _rows(*, fresh_at, stale_at):
    """Two underlyings: TAA quoted at `fresh_at`, TAB at `stale_at` (Nov 20: AMZN quiet, the other names fresh)."""
    rows = _snapshots(2, fresh_at)
    stale = _snapshots(2, stale_at)
    rows.update({ticker: row for ticker, row in stale.items() if ticker.startswith("O:TAB")})
    return rows


class _Sleeps:
    """A stop-aware wait stand-in: logs the seconds and moves the harness clock on (optionally runs `during`)."""

    def __init__(self, harness, during=None):
        self.harness = harness
        self.during = during
        self.seconds = []

    def __call__(self, seconds):
        self.seconds.append(seconds)
        self.harness.clock.value += timedelta(seconds=seconds)
        if self.during is not None:
            self.during()
        return False


def _stale_harness(monkeypatch):
    harness = Harness(monkeypatch, underlyings=2)
    harness.rows = _rows(fresh_at=NOW, stale_at=NOW - timedelta(seconds=360))
    return harness


def _capture(harness, stale_retry=None):
    kwargs = {} if stale_retry is None else {"stale_retry": stale_retry}
    return scheduler._capture(
        harness.ledger, state=harness.state, receipt=harness.receipt, budget=harness.budget,
        api_key="provider-free", clock=harness.clock, transport_factory=harness.transport,
        deadline=harness.deadline, **kwargs,
    )


def _events(err, event):
    return [json.loads(line.split(" ", 1)[1]) for line in err.splitlines() if line.startswith(event + " ")]


def test_off_three_stale_attempts_run_back_to_back_as_today(monkeypatch, capsys):
    harness = _stale_harness(monkeypatch)
    with pytest.raises(scheduler.OptionsSnapshotStale, match="retry budget exhausted"):
        _capture(harness)
    assert len(harness.calls) == len(harness.ledger.requests) == 3
    started = [entry.reservation.reserved_at for entry in harness.ledger.requests.values()]
    # Only the fake clock's 5 ms ticks between the attempts: no wait.
    assert started[-1] - started[0] < timedelta(seconds=1)
    assert STALE_SNAPSHOT_RETRY_WAIT_EVENT not in capsys.readouterr().err


def test_on_a_stale_attempt_waits_before_the_next_and_logs_it(monkeypatch, capsys):
    harness = _stale_harness(monkeypatch)
    sleeps = _Sleeps(harness)
    with pytest.raises(scheduler.OptionsSnapshotStale, match="retry budget exhausted"):
        _capture(harness, StaleSnapshotRetryWait(25, sleep=sleeps))
    # Same 3 attempts and request ids as OFF; 2 waits (none after the last attempt).
    assert len(harness.calls) == len(harness.ledger.requests) == 3
    assert len(sleeps.seconds) == 2
    assert all(24.9 < seconds <= 25 for seconds in sleeps.seconds)
    started = [entry.reservation.reserved_at for entry in harness.ledger.requests.values()]
    assert [round((b - a).total_seconds()) for a, b in zip(started, started[1:])] == [25, 25]
    lines = _events(capsys.readouterr().err, STALE_SNAPSHOT_RETRY_WAIT_EVENT)
    assert [line["attempt"] for line in lines] == [1, 2]
    assert lines[0]["next_attempt"] == 2 and lines[0]["attempts"] == 3
    assert lines[0]["configured_seconds"] == 25 and lines[0]["bounded_by_deadline"] is False
    assert lines[0]["replayed"] is False
    assert lines[0]["pairs_without_fresh_contract"] == ["TAB/C", "TAB/P"]
    assert lines[0]["quiet_contracts"] == 8 and lines[0]["contracts"] == 16
    assert lines[0]["equity_receipt_id"] == harness.receipt[0]


def test_on_a_name_that_recovers_during_the_wait_gives_the_window(monkeypatch, capsys):
    harness = _stale_harness(monkeypatch)

    def provider_recovers():
        harness.rows = _rows(fresh_at=harness.clock.value, stale_at=harness.clock.value)

    sleeps = _Sleeps(harness, during=provider_recovers)
    capture = _capture(harness, StaleSnapshotRetryWait(25, sleep=sleeps))
    assert len(harness.calls) == 2 and len(sleeps.seconds) == 1
    assert capture.selection.valid_until > capture.selection.reviewed_at
    assert len(capture.selection.contracts) == 16
    err = capsys.readouterr().err
    assert len(_events(err, STALE_SNAPSHOT_RETRY_WAIT_EVENT)) == 1
    recovered = _events(err, STALE_SNAPSHOT_RETRY_RECOVERED_EVENT)
    assert len(recovered) == 1 and recovered[0]["attempt"] == 2 and recovered[0]["stale_attempts"] == 1


def test_on_a_fresh_first_attempt_logs_nothing(monkeypatch, capsys):
    off = _capture(Harness(monkeypatch, underlyings=2))
    harness = Harness(monkeypatch, underlyings=2)
    sleeps = _Sleeps(harness)
    on = _capture(harness, StaleSnapshotRetryWait(25, sleep=sleeps))
    assert sleeps.seconds == [] and len(harness.calls) == 1
    assert on.selection.contracts == off.selection.contracts
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("status", [429, 500])
def test_on_a_request_error_still_retries_at_once(monkeypatch, status):
    harness = Harness(monkeypatch, underlyings=2, status=status)
    sleeps = _Sleeps(harness)
    retry = StaleSnapshotRetryWait(25, sleep=sleeps)
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        _capture(harness, retry)
    # The next cycle (2 s later): attempt 0 replays FAILED and attempt 1 asks again at once.
    harness.status = 200
    harness.clock.value += timedelta(seconds=2)
    capture = _capture(harness, retry)
    assert sleeps.seconds == []
    assert len(harness.calls) == 2 and capture.selection.valid_until > harness.clock.value


def test_on_stale_then_request_error_then_replay_waits_only_for_what_is_left(monkeypatch, capsys):
    harness = _stale_harness(monkeypatch)
    sleeps = _Sleeps(harness)
    retry = StaleSnapshotRetryWait(25, sleep=sleeps)

    def error_on_second_request():
        harness.status = 500

    sleeps.during = error_on_second_request
    with pytest.raises(RuntimeError, match="HTTP 500"):
        _capture(harness, retry)
    assert len(sleeps.seconds) == 1 and len(harness.calls) == 2
    # The next cycle: attempt 0 replays its stale answer (its 25 s are already over: no wait), attempt 1 replays FAILED
    # (a request error: no wait), attempt 2 asks again at once.
    sleeps.during = None
    harness.status = 200
    harness.clock.value += timedelta(seconds=2)
    with pytest.raises(scheduler.OptionsSnapshotStale):
        _capture(harness, retry)
    assert sleeps.seconds == [pytest.approx(25, abs=0.1)]
    assert len(harness.calls) == 3
    lines = _events(capsys.readouterr().err, STALE_SNAPSHOT_RETRY_WAIT_EVENT)
    assert [(line["attempt"], line["replayed"], line["wait_seconds"]) for line in lines] == [
        (1, False, pytest.approx(25, abs=0.1)), (1, True, 0),
    ]


def test_on_a_restart_during_the_wait_waits_only_for_the_rest(monkeypatch):
    harness = _stale_harness(monkeypatch)
    interrupted = []

    def killed(seconds):
        interrupted.append(seconds)
        raise KeyboardInterrupt  # the process dies in the wait; its recorded attempt 0 stays

    with pytest.raises(KeyboardInterrupt):
        _capture(harness, StaleSnapshotRetryWait(25, sleep=killed))
    harness.clock.value += timedelta(seconds=10)
    sleeps = _Sleeps(harness)
    with pytest.raises(scheduler.OptionsSnapshotStale):
        _capture(harness, StaleSnapshotRetryWait(25, sleep=sleeps))
    assert sleeps.seconds[0] == pytest.approx(15, abs=0.1)
    assert len(harness.calls) == 3


def test_on_the_wait_ends_30_s_before_the_snapshot_deadline(monkeypatch, capsys):
    harness = _stale_harness(monkeypatch)
    harness.deadline = NOW + timedelta(seconds=45)
    sleeps = _Sleeps(harness)
    with pytest.raises(scheduler.OptionsSnapshotStale, match="retry budget exhausted"):
        _capture(harness, StaleSnapshotRetryWait(25, sleep=sleeps))
    # 45 s left: the first wait ends at deadline - 30 s (~15 s), the second has nothing left (0 s, the attempt runs at
    # once as with OFF); every request still starts before the deadline.
    assert len(sleeps.seconds) == 1 and sleeps.seconds[0] == pytest.approx(15, abs=0.1)
    assert len(harness.calls) == 3
    assert all(entry.reservation.reserved_at < harness.deadline - DEADLINE_MARGIN + timedelta(seconds=1)
               for entry in harness.ledger.requests.values())
    lines = _events(capsys.readouterr().err, STALE_SNAPSHOT_RETRY_WAIT_EVENT)
    assert [line["bounded_by_deadline"] for line in lines] == [True, True]
    assert lines[1]["wait_seconds"] == 0


def test_on_inside_the_margin_never_waits_and_the_deadline_rules_stay(monkeypatch):
    harness = _stale_harness(monkeypatch)
    harness.deadline = NOW + timedelta(seconds=20)
    sleeps = _Sleeps(harness)
    with pytest.raises(scheduler.OptionsSnapshotStale):
        _capture(harness, StaleSnapshotRetryWait(60, sleep=sleeps))
    assert sleeps.seconds == [] and len(harness.calls) == 3


def test_bounded_wait_arithmetic():
    retry = StaleSnapshotRetryWait(25)
    deadline = NOW + timedelta(seconds=300)
    assert retry.bounded_wait(stale_requested_at=NOW, now=NOW + timedelta(seconds=1), deadline=deadline) == (24.0, False)
    assert retry.bounded_wait(stale_requested_at=NOW, now=NOW + timedelta(seconds=30), deadline=deadline) == (0.0, False)
    assert retry.bounded_wait(stale_requested_at=NOW, now=NOW, deadline=NOW + timedelta(seconds=40)) == (10.0, True)
    assert retry.bounded_wait(stale_requested_at=NOW, now=NOW, deadline=NOW + timedelta(seconds=10)) == (0.0, True)


def test_a_failure_inside_the_wait_helper_waits_nothing(monkeypatch, capsys):
    harness = _stale_harness(monkeypatch)
    sleeps = _Sleeps(harness)
    retry = StaleSnapshotRetryWait(25, sleep=sleeps)
    monkeypatch.setattr(StaleSnapshotRetryWait, "bounded_wait", lambda *a, **k: 1 / 0)
    with pytest.raises(scheduler.OptionsSnapshotStale):
        _capture(harness, retry)
    assert sleeps.seconds == [] and len(harness.calls) == 3
    lines = _events(capsys.readouterr().err, STALE_SNAPSHOT_RETRY_WAIT_EVENT)
    assert [line["status"] for line in lines] == ["FAILED", "FAILED"]


# ---- the cycle and the service pass it only when ON ------------------------------------------------------------------

def _cycle_capture_kwargs(monkeypatch, **cycle_kwargs):
    receipt = ("receipt-1", NOW - timedelta(seconds=20), NOW - timedelta(seconds=15), "a" * 64)
    acquisition = SimpleNamespace(
        authority=SimpleNamespace(acquisition_stop=NOW + timedelta(hours=6), authorization_id="auth"),
        contract_tickers=("O:SPY261106C00700000",),
    )
    state = SimpleNamespace(
        load_package=lambda: {"authorization_reference": "ref"},
        load_bundle_document=lambda: {}, load_preopen_session_binding=lambda bundle: "session",
        load_downstream_bindings=lambda session: (), load_acquisition_binding=lambda: acquisition,
    )
    monkeypatch.setattr(scheduler, "PostgresContinuousSessionStateRepository", lambda *a, **k: state)
    monkeypatch.setattr(scheduler, "_scheduler_budget", lambda *a, **k: "budget")
    seen = []

    def fake_capture(*_args, **kwargs):
        seen.append(kwargs)
        raise scheduler.OptionsSnapshotStale("Options snapshot interval retry budget exhausted")

    monkeypatch.setattr(scheduler, "_capture", fake_capture)
    result = scheduler._run_schedule_cycle(
        _CycleProvider(receipt), session_date=NOW.date(), api_key="k", clock=lambda: NOW,
        transport_factory=None, skipped_receipts=frozenset(), **cycle_kwargs,
    )
    assert result["reason"] == "OPTIONS_SNAPSHOT_RETRY_BUDGET_EXHAUSTED"
    return seen[0]


def test_the_cycle_passes_the_wait_to_the_capture_only_when_on(monkeypatch):
    assert "stale_retry" not in _cycle_capture_kwargs(monkeypatch)
    assert "stale_retry" not in _cycle_capture_kwargs(monkeypatch, stale_retry=None)
    retry = StaleSnapshotRetryWait(25)
    assert _cycle_capture_kwargs(monkeypatch, stale_retry=retry)["stale_retry"] is retry


def test_the_public_cycle_passes_it_through_only_when_on(monkeypatch):
    seen = []

    def fake_cycle(provider, **kwargs):
        seen.append(kwargs)
        return {"status": "WAITING_FOR_SESSION"}

    class _LockCursor:
        def execute(self, *_args):
            pass

        def fetchone(self):
            return (True,)

    class _LockProvider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=_LockCursor())

    monkeypatch.setattr(scheduler, "_run_schedule_cycle", fake_cycle)
    scheduler.run_continuous_options_schedule_cycle(_LockProvider(), session_date=NOW.date(), api_key="k")
    retry = StaleSnapshotRetryWait(25)
    scheduler.run_continuous_options_schedule_cycle(
        _LockProvider(), session_date=NOW.date(), api_key="k", stale_retry=retry,
    )
    assert "stale_retry" not in seen[0]
    assert seen[1]["stale_retry"] is retry


def _service(monkeypatch, value):
    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    stop = threading.Event()
    if value is None:
        monkeypatch.delenv(STALE_SNAPSHOT_RETRY_WAIT_SETTING, raising=False)
    else:
        monkeypatch.setenv(STALE_SNAPSHOT_RETRY_WAIT_SETTING, value)
    monkeypatch.setenv("POLYGON_API_KEY", "test-key")
    monkeypatch.setattr(script, "validate_target_database_v2", lambda *a, **k: None)
    monkeypatch.setattr(script, "_provider", lambda: (object(), SimpleNamespace(closeall=lambda: None)))
    monkeypatch.setattr(script.signal, "signal", lambda *a: None)
    monkeypatch.setattr(script.threading, "Event", lambda: stop)
    monkeypatch.setattr(script, "AdvancedEquityLifecyclePlanner", lambda: SimpleNamespace(
        plan=lambda **_: SimpleNamespace(processing_session_date=NOW.date())))
    calls = []

    def cycle(*_args, **kwargs):
        calls.append(kwargs)
        stop.set()
        return {"status": "WAITING_FOR_SESSION"}

    monkeypatch.setattr(script, "run_continuous_options_schedule_cycle", cycle)
    argv = ["--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
            "--poll-seconds", "0.001", "--continuous", "--execute"]
    assert script.main(argv) == 0
    return calls, stop, script, argv


@pytest.mark.parametrize("value", [None, "", "OFF"])
def test_the_service_off_passes_nothing(monkeypatch, capsys, value):
    calls, _stop, _script, _argv = _service(monkeypatch, value)
    assert "stale_retry" not in calls[0]
    err = capsys.readouterr().err
    assert (STALE_SNAPSHOT_RETRY_WAIT_SETTING_EVENT in err) is (value == "OFF")


def test_the_service_on_passes_the_stop_aware_wait(monkeypatch, capsys):
    calls, stop, _script, _argv = _service(monkeypatch, "25")
    retry = calls[0]["stale_retry"]
    assert isinstance(retry, StaleSnapshotRetryWait) and retry.seconds == 25
    assert retry.sleep == stop.wait
    assert capsys.readouterr().err.count(STALE_SNAPSHOT_RETRY_WAIT_SETTING_EVENT + " ") == 1


def test_a_stop_ends_the_wait_at_once():
    stop = threading.Event()
    stop.set()
    retry = StaleSnapshotRetryWait(60, sleep=stop.wait)
    assert retry.sleep(60) is True  # returns at once when the scheduler is stopping


@pytest.mark.parametrize("value", ["ON", "4", "61", "25s"])
def test_the_service_refuses_an_invalid_value_at_start(monkeypatch, value):
    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    monkeypatch.setenv(STALE_SNAPSHOT_RETRY_WAIT_SETTING, value)
    monkeypatch.setattr(script, "validate_target_database_v2", lambda *a, **k: None)
    with pytest.raises(ValueError, match=STALE_SNAPSHOT_RETRY_WAIT_SETTING):
        script.parse_args(["--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
                           "--continuous", "--execute"])


def test_module_exports():
    assert set(wait_module.__all__) <= set(dir(wait_module))
