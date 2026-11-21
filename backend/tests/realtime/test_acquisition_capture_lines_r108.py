"""G102 R108 (Nov 21): the Options acquisition says on stdout that it is capturing.

Nov 20: the last stdout line of a capturing acquisition was its 14:38 `READY_WAITING_FOR_SESSION` (run_acquisition
blocks and printed nothing while capturing); at 14:43:36 an operator read it and restarted a capturing process (10.3 s
stream gap). Now: a CAPTURING line when a stream session starts, a heartbeat about every 60 s, a CAPTURE_STOPPED line at
the end. Logging only: the status file is unchanged.
"""
from __future__ import annotations

import importlib
import json
import threading
import time
from datetime import date
from types import SimpleNamespace

import pytest

from realtime import advanced_options_acquisition_runtime as runtime
from realtime.advanced_options_acquisition_runtime import run_acquisition
from tests.realtime.test_advanced_options_acquisition_runtime import (
    NOW,
    _binding,
    _install_runtime_fakes,
    _Provider,
    _QuietFixtureConnection,
)

script = importlib.import_module("scripts.run_advanced_options_v3_acquisition")
CaptureAnnouncer = script.CaptureAnnouncer


class _Snapshots:
    def __init__(self, value):
        self.value = dict(value)
        self.reads = 0

    def __call__(self):
        self.reads += 1
        return dict(self.value)


def _announcer(snapshot, **kwargs):
    lines = []
    binding = SimpleNamespace(authority=SimpleNamespace(session_date=date(2026, 11, 23)))
    announcer = CaptureAnnouncer(binding, emit=lines.append, **kwargs)
    announcer._snapshot = snapshot  # as attach() does, without its thread
    return announcer, lines


CONNECTING = {
    "state": "CONNECTING", "socket_state": "CONNECTING", "stream_session_id": "s-1", "connection_attempts": 1,
    "binding_sha256": "b" * 64, "journal_generation": "g-1", "decoded_messages": 0,
    "last_market_event_at_utc": None, "runtime_heartbeat_at_utc": "2026-11-23T14:37:34+00:00",
}


# ---- the lines -------------------------------------------------------------------------------------------------------

def test_capturing_is_announced_once_per_stream_session():
    snapshot = _Snapshots(CONNECTING)
    announcer, lines = _announcer(snapshot)
    announcer.poll()
    assert lines == []  # connecting is not capturing yet
    snapshot.value.update(state="CAPTURING", socket_state="LIVE", decoded_messages=12)
    announcer.poll()
    announcer.poll()
    assert lines == [{
        "status": "CAPTURING", "session_date": "2026-11-23", "stream_session_id": "s-1", "connection_attempt": 1,
        "binding_sha256": "b" * 64, "journal_generation": "g-1", "socket_state": "LIVE", "decoded_messages": 12,
    }]
    # A reconnect is a new stream session (attempt 2): announced again.
    snapshot.value.update(state="RECONNECTING", socket_state="DISCONNECTED")
    announcer.poll()
    snapshot.value.update(state="CAPTURING", socket_state="LIVE", stream_session_id="s-2", connection_attempts=2)
    announcer.poll()
    assert [(line["stream_session_id"], line["connection_attempt"]) for line in lines] == [("s-1", 1), ("s-2", 2)]


def test_heartbeat_carries_the_status_values():
    snapshot = _Snapshots({**CONNECTING, "state": "CAPTURING", "socket_state": "LIVE", "decoded_messages": 9000,
                           "last_market_event_at_utc": "2026-11-23T14:50:00+00:00"})
    announcer, lines = _announcer(snapshot)
    announcer.poll(beat=True)
    assert [line["status"] for line in lines] == ["CAPTURING", "CAPTURE_HEARTBEAT"]
    assert lines[1] == {
        "status": "CAPTURE_HEARTBEAT", "state": "CAPTURING", "socket_state": "LIVE", "decoded_messages": 9000,
        "last_market_event_at_utc": "2026-11-23T14:50:00+00:00", "stream_session_id": "s-1",
        "connection_attempts": 1, "runtime_heartbeat_at_utc": "2026-11-23T14:37:34+00:00",
    }


def test_stop_line_names_the_reason():
    snapshot = _Snapshots({**CONNECTING, "state": "CAPTURING"})
    announcer, lines = _announcer(snapshot)
    announcer.poll()
    announcer.close(report={**CONNECTING, "state": "PAUSED", "transport_gaps": [
        {"attempt": 1, "status": "OPEN", "error_type": "STOP_REQUESTED"},
    ]})
    assert lines[-1]["status"] == "CAPTURE_STOPPED"
    assert lines[-1]["reason"] == "STOP_REQUESTED" and lines[-1]["state"] == "PAUSED"

    for report, reason in (
        ({**CONNECTING, "state": "COMPLETE"}, "COMPLETE"),
        ({**CONNECTING, "state": "PAUSED", "transport_gaps": [{"error_type": "HEADROOM_LOW"}]}, "HEADROOM_LOW"),
    ):
        announcer, lines = _announcer(_Snapshots({**CONNECTING, "state": "CAPTURING"}))
        announcer.poll()
        announcer.close(report=report)
        assert lines[-1]["reason"] == reason

    announcer, lines = _announcer(_Snapshots({**CONNECTING, "state": "FAILED_PERMANENT",
                                              "failure_code": "AUTH_FAILED"}))
    announcer.poll(beat=True)
    announcer.close(error=RuntimeError("Options acquisition captured no T/Q evidence"))
    assert lines[-1]["reason"] == "RuntimeError: Options acquisition captured no T/Q evidence"
    assert lines[-1]["state"] == "FAILED_PERMANENT"


def test_a_run_that_printed_nothing_stays_quiet():
    # A finished session returns at once (no CAPTURING, no heartbeat): no stop line either, as before.
    announcer, lines = _announcer(_Snapshots(CONNECTING))
    announcer.poll()
    announcer.close(report={**CONNECTING, "state": "COMPLETE"})
    assert lines == []


def test_the_thread_polls_beats_and_stops():
    snapshot = _Snapshots({**CONNECTING, "state": "CAPTURING"})
    lines = []
    announcer = CaptureAnnouncer(None, poll_seconds=0.01, heartbeat_seconds=0.05, emit=lines.append)
    announcer.attach(snapshot)
    deadline = time.monotonic() + 5
    while sum(line["status"] == "CAPTURE_HEARTBEAT" for line in lines) < 2 and time.monotonic() < deadline:
        time.sleep(0.01)
    announcer.close(report={**CONNECTING, "state": "COMPLETE"})
    assert not announcer._thread.is_alive()
    statuses = [line["status"] for line in lines]
    assert statuses[0] == "CAPTURING" and statuses[-1] == "CAPTURE_STOPPED"
    assert statuses.count("CAPTURE_HEARTBEAT") >= 2
    assert "session_date" not in lines[0]  # no binding: the line still prints
    reads = snapshot.reads
    time.sleep(0.05)
    assert snapshot.reads == reads  # nothing reads after close


def test_a_failing_snapshot_only_ends_the_lines():
    def broken():
        raise RuntimeError("status lock broken")

    lines = []
    announcer = CaptureAnnouncer(None, poll_seconds=0.01, heartbeat_seconds=0.01, emit=lines.append)
    announcer.attach(broken)
    announcer._thread.join(2)
    assert not announcer._thread.is_alive()
    announcer.close(report=None)
    assert lines == []


# ---- with the real runtime and a provider-free capture ---------------------------------------------------------------

def _run(binding, root, *, status_observer=None, seconds=0.6):
    stop = threading.Event()
    timer = threading.Timer(seconds, stop.set)
    timer.start()
    try:
        return run_acquisition(
            binding,
            provider=_Provider(),
            api_key="provider-free",
            journal_root=root / "journal",
            status_path=root / "status.json",
            lock_path=root / "socket.lock",
            stop_event=stop,
            connection_factory=lambda _: _QuietFixtureConnection(binding, now=NOW),
            clock=lambda: NOW,
            monotonic_ns=lambda: 100,
            **({} if status_observer is None else {"status_observer": status_observer}),
        )
    finally:
        timer.cancel()


def test_a_fake_capture_prints_the_lines_and_the_status_file_is_unchanged(tmp_path, monkeypatch):
    monkeypatch.setenv("REALTIME_V3_OPTIONS_JOURNAL_GUARD", "OFF")
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)
    (tmp_path / "off").mkdir()
    (tmp_path / "on").mkdir()

    off = _run(binding, tmp_path / "off")
    lines = []
    announcer = CaptureAnnouncer(binding, poll_seconds=0.02, heartbeat_seconds=0.15, emit=lines.append)
    on = _run(binding, tmp_path / "on", status_observer=announcer.attach)
    announcer.close(report=on)

    # The status file and the report are the same with and without the lines.
    assert (tmp_path / "on" / "status.json").read_bytes() == (tmp_path / "off" / "status.json").read_bytes()
    assert on == off
    statuses = [line["status"] for line in lines]
    assert statuses[0] == "CAPTURING" and statuses[-1] == "CAPTURE_STOPPED"
    assert statuses.count("CAPTURING") == 1 and statuses.count("CAPTURE_HEARTBEAT") >= 1
    assert lines[0]["stream_session_id"] == on["stream_session_id"]
    assert lines[0]["connection_attempt"] == 1
    assert lines[0]["binding_sha256"] == binding.binding_sha256
    assert lines[0]["session_date"] == str(binding.authority.session_date)
    beat = next(line for line in lines if line["status"] == "CAPTURE_HEARTBEAT")
    assert beat["state"] == "CAPTURING" and beat["last_market_event_at_utc"] == NOW.isoformat()
    assert lines[-1]["reason"] == "STOP_REQUESTED" and lines[-1]["state"] == "PAUSED"


def test_an_observer_that_raises_never_stops_the_capture(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("REALTIME_V3_OPTIONS_JOURNAL_GUARD", "OFF")
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)

    def broken(_snapshot):
        raise RuntimeError("cannot start a thread")

    report = _run(binding, tmp_path, status_observer=broken)
    assert report["state"] == "PAUSED" and report["last_raw_offset"] > 0
    assert "ACQUISITION_STATUS_OBSERVER_FAILED" in capsys.readouterr().err


# ---- the service loop ------------------------------------------------------------------------------------------------

def test_the_service_loop_prints_capturing_after_waiting(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("REALTIME_V2_ADVANCED_JOURNAL_DIR", str(tmp_path))
    monkeypatch.setenv("POLYGON_API_KEY", "test-key")
    monkeypatch.delenv(runtime.LOCAL_BACKOFF_SETTING, raising=False)
    monkeypatch.setattr(script, "CAPTURE_POLL_SECONDS", 0.01)
    monkeypatch.setattr(script, "CAPTURE_HEARTBEAT_SECONDS", 0.05)
    monkeypatch.setattr(script, "validate_target_database_v2", lambda *a, **k: None)
    pool = SimpleNamespace(closeall=lambda: None)
    monkeypatch.setattr(script, "_provider", lambda: (object(), pool, False))
    handlers = []
    monkeypatch.setattr(script.signal, "signal", lambda _signal, handler: handlers.append(handler))
    binding = SimpleNamespace(authority=SimpleNamespace(session_date=date(2026, 11, 23)))
    loads = []

    def load_acquisition_binding():
        loads.append(1)
        if len(loads) == 1:
            raise RuntimeError("current PostgreSQL Options session state is unavailable")
        return binding

    state = SimpleNamespace(load_acquisition_binding=load_acquisition_binding, load_c6_selection_plan=lambda: None)
    monkeypatch.setattr(script, "select_options_session_state", lambda **_: state)

    class _Fence:
        def __init__(self, *_args, **_kwargs):
            pass

        def start(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(script, "PostgresLeaseHeartbeat", _Fence)
    status = {**CONNECTING}

    def fake_run_acquisition(_binding, *, status_observer, **_kwargs):
        status_observer(lambda: dict(status))
        status.update(state="CAPTURING", socket_state="LIVE")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and capsys_lines_count() < 3:
            time.sleep(0.01)
        handlers[0]()  # SIGTERM: the loop ends after this run
        return {**status, "state": "PAUSED", "transport_gaps": [{"error_type": "STOP_REQUESTED"}]}

    printed = []

    def capsys_lines_count():
        captured = capsys.readouterr().out
        printed.append(captured)
        return "".join(printed).count('"CAPTURE_HEARTBEAT"') + "".join(printed).count('"CAPTURING"')

    monkeypatch.setattr(script, "run_acquisition", fake_run_acquisition)
    argv = ["run", "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
            "--continuous", "--execute"]
    assert script.main(argv) == 0
    out = "".join(printed) + capsys.readouterr().out
    single = [json.loads(line) for line in out.splitlines() if line.startswith("{") and line.endswith("}")]
    statuses = [line.get("status") for line in single]
    assert statuses[0] == "READY_WAITING_FOR_SESSION"
    assert statuses[1] == "CAPTURING"
    assert "CAPTURE_HEARTBEAT" in statuses
    stopped = [line for line in single if line.get("status") == "CAPTURE_STOPPED"]
    assert len(stopped) == 1 and stopped[0]["reason"] == "STOP_REQUESTED"
    # The run's report still follows, pretty-printed as before.
    assert out.rstrip().endswith("}") and '"state": "PAUSED"' in out


@pytest.mark.parametrize("name", ["CAPTURE_POLL_SECONDS", "CAPTURE_HEARTBEAT_SECONDS"])
def test_defaults(name):
    assert {"CAPTURE_POLL_SECONDS": 1.0, "CAPTURE_HEARTBEAT_SECONDS": 60.0}[name] == getattr(script, name)
