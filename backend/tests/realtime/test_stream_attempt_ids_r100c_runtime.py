"""G102 R100c unique attempt ids in the acquisition runtime: the Nov 18 collision, restart and resume.

Nov 18 2026 14:55-15:00 UTC: the session's 12 connection attempts were spent, the recovery set `connection_attempts`
back in the status file (12 -> 9), attempts 10 and 12 were used a second time and the journal refused their message 0
("raw message identity conflicts with committed payload"). Here: the real runtime, journal pump and journal, a
provider-free socket.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from datetime import timedelta
from uuid import UUID, uuid5

import pytest

from realtime import advanced_options_acquisition_runtime as runtime
from realtime.advanced_equity_ingress import AdvancedJournalDecodeError
from realtime.advanced_options_acquisition_runtime import (
    UNIQUE_ATTEMPT_IDS_SETTING,
    build_acquisition_binding,
    run_acquisition,
    select_attempt_stream_session_id,
)
from realtime.advanced_options_ingress import (
    MAXIMUM_ATTEMPT_ID_REUSE,
    _journal_session_ids,
    attempt_stream_session_id,
)
from tests.realtime.test_advanced_options_acquisition_runtime import (
    CONTRACTS,
    NOW,
    _authority,
    _install_runtime_fakes,
    _Provider,
    _QuietFixtureConnection,
)


CONFLICT = "raw message identity conflicts with committed payload"
_PUBLISHERS = []


class _TrackedPublisher(runtime._AcquisitionStatusPublisher):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        _PUBLISHERS.append(self)


def _stop_leftover_publishers():
    # A run that ends on a pump error leaves its 1 s status heartbeat thread alive (in production the process exits);
    # between two in-process "restarts" it would rewrite the status file.
    while _PUBLISHERS:
        publisher = _PUBLISHERS.pop()
        if publisher._thread.is_alive():
            publisher._stop.set()
            publisher._thread.join(5)


@pytest.fixture(autouse=True)
def _environment(monkeypatch):
    monkeypatch.setenv("REALTIME_V3_OPTIONS_JOURNAL_GUARD", "OFF")
    monkeypatch.delenv(UNIQUE_ATTEMPT_IDS_SETTING, raising=False)
    monkeypatch.setattr(runtime, "_AcquisitionStatusPublisher", _TrackedPublisher)
    yield
    _stop_leftover_publishers()


def _binding(ceiling=12):
    return build_acquisition_binding(
        source_sha256="1" * 64,
        backend_image_id=f"sha256:{'2' * 64}",
        authority=_authority(),
        contract_tickers=CONTRACTS,
        connection_attempt_ceiling=ceiling,
        decoded_message_ceiling=1_000_000,
        decoded_byte_ceiling=1_073_741_824,
    )


def _old(binding, number):
    """The derivation as it was before this change, written out."""
    return uuid5(binding.stream_session_id, f"connection-attempt:{number}")


_SOCKETS = [0]


def _start(binding, tmp_path, *, seconds=0.4):
    """One container start: connect, capture the fixture frames, an operator stop after `seconds`. Each socket's
    frames differ from every earlier socket's (as live data does), so a re-used (session id, message 0) conflicts."""
    stop = threading.Event()
    timer = threading.Timer(seconds, stop.set)

    def connection(_configuration):
        _SOCKETS[0] += 1
        return _QuietFixtureConnection(binding, now=NOW - timedelta(milliseconds=_SOCKETS[0]))

    timer.start()
    try:
        return run_acquisition(
            binding,
            provider=_Provider(),
            api_key="provider-free",
            journal_root=tmp_path / "journal",
            status_path=tmp_path / "status.json",
            lock_path=tmp_path / "socket.lock",
            stop_event=stop,
            connection_factory=connection,
            clock=lambda: NOW,
            monotonic_ns=lambda: 100,
        )
    finally:
        timer.cancel()
        _stop_leftover_publishers()


def _status(tmp_path):
    return json.loads((tmp_path / "status.json").read_text(encoding="utf-8"))


def _set_counter_back(tmp_path, attempts):
    """What the Nov 18 recovery did by hand while acquisition was stopped."""
    value = _status(tmp_path)
    value["connection_attempts"] = attempts
    (tmp_path / "status.json").write_text(json.dumps(value), encoding="utf-8")


def _journal_path(binding, tmp_path):
    return (
        tmp_path / "journal" / "options-acquisition"
        / str(binding.authority.journal_generation) / "options.sqlite"
    )


def _journal_sessions(binding, tmp_path):
    """stream session id -> (messages, first message number), in first-offset order."""
    connection = sqlite3.connect(_journal_path(binding, tmp_path))
    try:
        rows = connection.execute(
            "SELECT stream_session_id, COUNT(*), MIN(message_number) FROM raw_messages "
            "GROUP BY stream_session_id ORDER BY MIN(raw_offset)"
        ).fetchall()
    finally:
        connection.close()
    return {UUID(row[0]): (row[1], row[2]) for row in rows}


def _reuse_lines(capsys):
    return [
        json.loads(row.split(" ", 1)[1])
        for row in capsys.readouterr().err.splitlines()
        if row.startswith("ACQUISITION_ATTEMPT_ID_REUSE ")
    ]


def _nov18_setup(binding, tmp_path, monkeypatch):
    """Attempts 1 and 2 captured (message 0 committed under each id), then the counter set back to 0."""
    _install_runtime_fakes(monkeypatch, binding)
    first = _start(binding, tmp_path)
    second = _start(binding, tmp_path)
    assert (first["connection_attempts"], second["connection_attempts"]) == (1, 2)
    assert first["stream_session_id"] == str(_old(binding, 1))
    assert second["stream_session_id"] == str(_old(binding, 2))
    before = _journal_sessions(binding, tmp_path)
    assert list(before) == [_old(binding, 1), _old(binding, 2)]
    assert all(first_number == 0 for _count, first_number in before.values())
    _set_counter_back(tmp_path, 0)
    return before


# ------------------------------------------------------------------------------------------------- the collision


def test_nov18_off_a_reused_attempt_number_collides_in_the_journal(tmp_path, monkeypatch, capsys):
    binding = _binding()
    before = _nov18_setup(binding, tmp_path, monkeypatch)

    with pytest.raises(AdvancedJournalDecodeError, match="ADVANCED_JOURNAL_PUMP_FAILED") as caught:
        _start(binding, tmp_path)

    assert isinstance(caught.value.__cause__, ValueError)
    assert CONFLICT in str(caught.value.__cause__)
    stored = _status(tmp_path)
    assert stored["connection_attempts"] == 1  # attempt number 1 a second time
    assert stored["stream_session_id"] == str(_old(binding, 1))
    assert _journal_sessions(binding, tmp_path) == before  # nothing of the new socket reached the journal
    assert _reuse_lines(capsys) == []


def test_nov18_on_the_reused_attempt_number_streams_under_a_fresh_id(tmp_path, monkeypatch, capsys):
    binding = _binding()
    before = _nov18_setup(binding, tmp_path, monkeypatch)
    capsys.readouterr()
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")

    third = _start(binding, tmp_path)
    lines = _reuse_lines(capsys)
    fourth = _start(binding, tmp_path)

    fresh_1 = uuid5(binding.stream_session_id, "connection-attempt:1:reuse:1")
    fresh_2 = uuid5(binding.stream_session_id, "connection-attempt:2:reuse:1")
    assert third["state"] == fourth["state"] == "PAUSED"
    assert (third["connection_attempts"], fourth["connection_attempts"]) == (1, 2)
    assert third["stream_session_id"] == str(fresh_1)
    assert fourth["stream_session_id"] == str(fresh_2)
    assert third["last_raw_offset"] > sum(count for count, _first in before.values())
    assert fourth["last_event_offset"] > third["last_event_offset"]
    after = _journal_sessions(binding, tmp_path)
    assert list(after) == [_old(binding, 1), _old(binding, 2), fresh_1, fresh_2]
    assert {key: after[key] for key in before} == before  # the committed attempts are untouched
    assert after[fresh_1][1] == after[fresh_2][1] == 0  # each socket starts at message 0 under its own id
    assert set(after) <= _journal_session_ids((binding.stream_session_id,))  # every reader accepts them
    assert lines == [{
        "journal_generation": str(binding.authority.journal_generation),
        "connection_attempt": 1,
        "reuse": 1,
        "stream_session_id": str(fresh_1),
        "first_id_of_attempt": str(_old(binding, 1)),
    }]
    assert set(_status(tmp_path)) == set(third)  # no new status field


def test_nov18_on_only_the_attempt_numbers_that_hold_messages_change_id(tmp_path, monkeypatch, capsys):
    """Nov 18: attempts 10 and 12 held messages, 11 was rejected before any (max_connections). Scaled to 1-3."""
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)
    _start(binding, tmp_path)  # attempt 1 captures
    _set_counter_back(tmp_path, 2)  # attempt 2 never reached the journal
    _start(binding, tmp_path)  # attempt 3 captures
    assert list(_journal_sessions(binding, tmp_path)) == [_old(binding, 1), _old(binding, 3)]
    _set_counter_back(tmp_path, 0)
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")
    capsys.readouterr()

    reports = [_start(binding, tmp_path) for _ in range(3)]

    assert [report["connection_attempts"] for report in reports] == [1, 2, 3]
    assert [report["stream_session_id"] for report in reports] == [
        str(attempt_stream_session_id(binding.stream_session_id, 1, 1)),
        str(_old(binding, 2)),  # unused: today's id
        str(attempt_stream_session_id(binding.stream_session_id, 3, 1)),
    ]
    assert [(line["connection_attempt"], line["reuse"]) for line in _reuse_lines(capsys)] == [(1, 1), (3, 1)]


# ------------------------------------------------------------------------------------------------- parity


def test_off_and_on_give_the_same_ids_and_status_while_no_attempt_number_is_reused(tmp_path, monkeypatch, capsys):
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)
    results = {}
    for mode in ("OFF", "ON"):
        root = tmp_path / mode
        root.mkdir()
        if mode == "ON":
            monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")
        reports = [_start(binding, root) for _ in range(3)]
        results[mode] = (
            [report["stream_session_id"] for report in reports],
            [report["connection_attempts"] for report in reports],
            list(_journal_sessions(binding, root)),
            sorted(_status(root)),
        )

    assert results["OFF"][0] == [str(_old(binding, number)) for number in (1, 2, 3)]
    assert results["ON"] == results["OFF"]
    assert _reuse_lines(capsys) == []


def test_off_every_attempt_of_a_session_uses_the_old_id(tmp_path, monkeypatch):
    """Every attempt number the runtime can reach (ceiling 12 + extension, capped at 64) against the old derivation."""
    binding = _binding(12)
    _install_runtime_fakes(monkeypatch, binding)
    (tmp_path / "status.json").write_text(json.dumps({
        "schema": runtime.ACQUISITION_STATUS_SCHEMA,
        "binding_sha256": binding.binding_sha256,
        "owner_id": str(binding.owner_id),
        "journal_generation": str(binding.authority.journal_generation),
        "state": "FAILED_NO_EVIDENCE",
        "connection_attempts": 0,
        "decoded_messages": 0,
        "decoded_bytes": 0,
        "transport_gaps": [],
        runtime.OPERATOR_EXTRA_CONNECTION_ATTEMPTS: 1000,
    }), encoding="utf-8")
    connects = []

    class _Gateway:
        def __init__(self, _configuration, _manifest, _buffer, *, session_id_factory, **_kwargs):
            self._session_id_factory = session_id_factory
            self.received_messages = 0
            self.received_bytes = 0

        async def run_session(self, **_kwargs):
            connects.append(self._session_id_factory())
            raise ConnectionError("provider-free disconnect")

    class _NoWait(threading.Event):
        def wait(self, timeout=None):
            return self.is_set()

    monkeypatch.setattr(runtime, "AdvancedGateway", _Gateway)
    monkeypatch.setattr(
        runtime,
        "journal_holds_stream_session",
        lambda *_a, **_k: pytest.fail("OFF read the journal"),
    )
    with pytest.raises(RuntimeError, match="no T/Q evidence"):
        run_acquisition(
            binding,
            provider=_Provider(),
            api_key="provider-free",
            journal_root=tmp_path / "journal",
            status_path=tmp_path / "status.json",
            lock_path=tmp_path / "socket.lock",
            stop_event=_NoWait(),
            clock=lambda: NOW,
            monotonic_ns=lambda: 100,
        )

    assert connects == [_old(binding, number) for number in range(1, 65)]


# ------------------------------------------------------------------------------------------------- restart / resume


def test_on_restart_resumes_and_derives_the_same_ids_again_from_the_journal(tmp_path, monkeypatch):
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")
    session = binding.stream_session_id
    journal = _journal_path(binding, tmp_path)

    first = _start(binding, tmp_path)
    second = _start(binding, tmp_path)  # a plain restart: the next attempt number, today's id
    assert [first["stream_session_id"], second["stream_session_id"]] == [str(_old(binding, 1)), str(_old(binding, 2))]
    assert second["last_raw_offset"] > first["last_raw_offset"]
    assert second["decoded_messages"] > first["decoded_messages"]
    assert second["transport_gaps"][0]["status"] == "RECONNECTED"

    _set_counter_back(tmp_path, 0)
    third = _start(binding, tmp_path)  # attempt 1 again
    fourth = _start(binding, tmp_path)  # a plain restart in the middle of the re-used numbers: attempt 2 again
    _set_counter_back(tmp_path, 0)
    fifth = _start(binding, tmp_path)  # attempt 1 a third time

    assert [report["connection_attempts"] for report in (third, fourth, fifth)] == [1, 2, 1]
    assert [report["stream_session_id"] for report in (third, fourth, fifth)] == [
        str(attempt_stream_session_id(session, 1, 1)),
        str(attempt_stream_session_id(session, 2, 1)),
        str(attempt_stream_session_id(session, 1, 2)),
    ]
    assert fifth["state"] == "PAUSED"
    assert fifth["last_raw_offset"] > fourth["last_raw_offset"] > third["last_raw_offset"] > second["last_raw_offset"]
    assert fifth["decoded_messages"] > fourth["decoded_messages"]  # budgets carry on from the status file
    held = _journal_sessions(binding, tmp_path)
    assert len(held) == 5 and all(first_number == 0 for _count, first_number in held.values())
    # Nothing but the journal decides: asked again (as the next start would), each number gets its next unused id.
    assert select_attempt_stream_session_id(session, 1, unique=True, journal_path=journal) == (
        attempt_stream_session_id(session, 1, 3), 3,
    )
    assert select_attempt_stream_session_id(session, 2, unique=True, journal_path=journal) == (
        attempt_stream_session_id(session, 2, 2), 2,
    )
    assert select_attempt_stream_session_id(session, 3, unique=True, journal_path=journal) == (_old(binding, 3), 0)


def test_a_lost_status_file_off_collides_on_starts_clean(tmp_path, monkeypatch):
    """No hand edit needed: a status file that is gone (or replaced by another session's) restarts the count at 0."""
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)
    for mode in ("OFF", "ON"):
        root = tmp_path / mode
        root.mkdir()
        _start(binding, root)
        (root / "status.json").unlink()
        if mode == "OFF":
            with pytest.raises(AdvancedJournalDecodeError) as caught:
                _start(binding, root)
            assert CONFLICT in str(caught.value.__cause__)
            continue
        monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")
        report = _start(binding, root)
        assert report["state"] == "PAUSED"
        assert report["connection_attempts"] == 1
        assert report["stream_session_id"] == str(attempt_stream_session_id(binding.stream_session_id, 1, 1))


def test_on_a_switch_back_to_off_keeps_reading_and_writing(tmp_path, monkeypatch):
    """ON -> OFF in the same session: OFF writes today's ids again (and can collide again), the reuse rows stay."""
    binding = _binding()
    _nov18_setup(binding, tmp_path, monkeypatch)
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")
    _start(binding, tmp_path)  # attempt 1 under reuse 1
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "OFF")

    with pytest.raises(AdvancedJournalDecodeError) as caught:
        _start(binding, tmp_path)  # attempt 2: today's id, which holds messages
    assert CONFLICT in str(caught.value.__cause__)
    # R100d (permanent since r189): the conflict is a local failure, so the next start waits first; the test's stop
    # ends the wait (PAUSED, no socket, the pending flag cleared), and the start after it connects at once.
    waited = _start(binding, tmp_path)
    assert waited["state"] == "PAUSED" and waited["connection_attempts"] == 2
    assert waited["local_failures"]["pending"] is False and waited["local_failures"]["backoff_seconds"] == 15.0
    third = _start(binding, tmp_path)  # attempt 3 was never used

    assert third["state"] == "PAUSED"
    assert third["stream_session_id"] == str(_old(binding, 3))
    assert list(_journal_sessions(binding, tmp_path)) == [
        _old(binding, 1),
        _old(binding, 2),
        attempt_stream_session_id(binding.stream_session_id, 1, 1),
        _old(binding, 3),
    ]


# ------------------------------------------------------------------------------------------------- refusals


def test_invalid_switch_refuses_before_any_socket_or_status(tmp_path, monkeypatch):
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "YES")
    sockets = _SOCKETS[0]

    with pytest.raises(ValueError, match=UNIQUE_ATTEMPT_IDS_SETTING):
        _start(binding, tmp_path)

    assert _SOCKETS[0] == sockets
    assert not (tmp_path / "status.json").exists()
    assert not (tmp_path / "journal").exists()


def test_on_an_attempt_number_with_every_id_used_opens_no_socket(tmp_path, monkeypatch):
    binding = _binding()
    _install_runtime_fakes(monkeypatch, binding)
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")
    asked = []

    def held(_path, stream_session_id):
        asked.append(stream_session_id)
        return True

    monkeypatch.setattr(runtime, "journal_holds_stream_session", held)
    sockets = _SOCKETS[0]

    with pytest.raises(RuntimeError, match="attempt 1 has no unused stream session id"):
        _start(binding, tmp_path)

    assert _SOCKETS[0] == sockets
    assert asked == [
        attempt_stream_session_id(binding.stream_session_id, 1, reuse)
        for reuse in range(MAXIMUM_ATTEMPT_ID_REUSE + 1)
    ]
