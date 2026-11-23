"""G102 R100c unique attempt ids: derivation, OFF parity, switch validation and what the readers accept.

Attempt N streams under uuid5(bound session, "connection-attempt:N"). With
REALTIME_V3_ACQUISITION_UNIQUE_ATTEMPT_IDS=ON an attempt whose id already holds journal messages streams under
"connection-attempt:N:reuse:k" instead. Readers have no switch: they accept the whole series always.
"""
from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import replace
from uuid import UUID, uuid5

import pytest

from realtime import advanced_options_acquisition_runtime as runtime
from realtime import advanced_options_ingress as ingress
from realtime.advanced_options_acquisition_runtime import (
    MAXIMUM_EFFECTIVE_CONNECTION_ATTEMPTS,
    UNIQUE_ATTEMPT_IDS_SETTING,
    journal_holds_stream_session,
    select_attempt_stream_session_id,
    unique_attempt_ids_enabled,
)
from realtime.advanced_options_ingress import (
    MAXIMUM_ATTEMPT_ID_REUSE,
    _MAXIMUM_DERIVED_CONNECTION_ATTEMPTS,
    AdvancedOptionsJournalPump,
    AdvancedOptionsJournalSource,
    _journal_session_ids,
    attempt_stream_session_id,
    build_advanced_options_journal_registration,
)
from realtime.contracts import MarketFeed, RawMessageEnvelope
from realtime.journal import RawJournalWriter
from realtime.normalizer import NORMALIZER_VERSION
from tests.realtime.test_advanced_options_ingress import (
    NOW,
    _admissions,
    _buffer,
    _control_plane,
    _payload,
)


SESSION = UUID("90950d31-0000-5000-8000-000000000001")
OTHER_SESSION = UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")


def _old(session, number):
    """The derivation as it was before this change, written out."""
    return uuid5(session, f"connection-attempt:{number}")


def _old_accepted(sessions):
    """advanced_options_ingress._journal_session_ids as it was before this change."""
    return frozenset(sessions) | frozenset(
        uuid5(session, f"connection-attempt:{number}")
        for session in sessions
        for number in range(1, 257)
    )


# ------------------------------------------------------------------------------------------------- OFF parity


def test_off_gives_the_old_id_for_every_attempt_number_and_never_reads_the_journal(tmp_path, monkeypatch):
    def no_read(*_args, **_kwargs):
        raise AssertionError("OFF must not read the journal")

    monkeypatch.setattr(runtime, "journal_holds_stream_session", no_read)
    assert _MAXIMUM_DERIVED_CONNECTION_ATTEMPTS == 256
    for number in range(1, _MAXIMUM_DERIVED_CONNECTION_ATTEMPTS + 1):
        assert select_attempt_stream_session_id(SESSION, number, unique=False) == (_old(SESSION, number), 0)
        assert select_attempt_stream_session_id(
            SESSION, number, unique=False, journal_path=tmp_path / "options.sqlite",
        ) == (_old(SESSION, number), 0)
        assert attempt_stream_session_id(SESSION, number) == _old(SESSION, number)
        assert attempt_stream_session_id(SESSION, number, 0) == _old(SESSION, number)


def test_on_with_an_unused_id_gives_the_old_id_too(tmp_path):
    missing = tmp_path / "no-journal-yet.sqlite"
    for number in range(1, MAXIMUM_EFFECTIVE_CONNECTION_ATTEMPTS + 1):
        assert select_attempt_stream_session_id(
            SESSION, number, unique=True, journal_path=missing,
        ) == (_old(SESSION, number), 0)


def test_reuse_ids_are_new_distinct_and_bound_to_the_session():
    series = {
        (number, reuse): attempt_stream_session_id(SESSION, number, reuse)
        for number in range(1, 257)
        for reuse in range(MAXIMUM_ATTEMPT_ID_REUSE + 1)
    }
    assert MAXIMUM_ATTEMPT_ID_REUSE == 8
    assert len(set(series.values())) == 256 * 9
    old = {_old(SESSION, number) for number in range(1, 257)}
    assert {value for (_number, reuse), value in series.items() if reuse == 0} == old
    assert not old & {value for (_number, reuse), value in series.items() if reuse}
    assert SESSION not in series.values()
    assert series[(10, 1)] == uuid5(SESSION, "connection-attempt:10:reuse:1")
    assert series[(10, 8)] == uuid5(SESSION, "connection-attempt:10:reuse:8")
    assert attempt_stream_session_id(OTHER_SESSION, 10, 1) != series[(10, 1)]


@pytest.mark.parametrize(
    ("number", "reuse"),
    [(0, 0), (-1, 0), (True, 0), ("1", 0), (1.0, 0), (1, -1), (1, 9), (1, True), (1, "1")],
)
def test_invalid_attempt_or_reuse_is_refused(number, reuse):
    with pytest.raises(ValueError, match="connection attempt id is invalid"):
        attempt_stream_session_id(SESSION, number, reuse)


# ------------------------------------------------------------------------------------------------- readers


def test_readers_accept_every_old_id_and_the_reuse_series_and_nothing_else():
    accepted = _journal_session_ids((SESSION,))
    old = _old_accepted((SESSION,))

    assert old <= accepted
    assert len(old) == 257
    assert len(accepted) == 1 + 256 * (MAXIMUM_ATTEMPT_ID_REUSE + 1)
    assert accepted - old == {
        attempt_stream_session_id(SESSION, number, reuse)
        for number in range(1, 257)
        for reuse in range(1, MAXIMUM_ATTEMPT_ID_REUSE + 1)
    }
    # Only ids derived from the bound session (as before).
    assert OTHER_SESSION not in accepted
    assert attempt_stream_session_id(OTHER_SESSION, 1) not in accepted
    assert attempt_stream_session_id(OTHER_SESSION, 1, 1) not in accepted
    assert uuid5(SESSION, "connection-attempt:257") not in accepted
    assert uuid5(SESSION, "connection-attempt:1:reuse:9") not in accepted
    assert uuid5(SESSION, "connection-attempt:1:reuse:0") not in accepted
    both = _journal_session_ids((SESSION, OTHER_SESSION))
    assert _old_accepted((SESSION, OTHER_SESSION)) <= both
    assert attempt_stream_session_id(OTHER_SESSION, 7, 3) in both


def test_every_id_the_acquisition_can_select_is_accepted_by_the_readers():
    accepted = _journal_session_ids((SESSION,))
    # The acquisition ceiling is capped at 64; a binding may carry more (up to the readers' 256).
    for number in (1, 12, 13, 64, 65, 256):
        for reuse in range(MAXIMUM_ATTEMPT_ID_REUSE + 1):
            assert attempt_stream_session_id(SESSION, number, reuse) in accepted


def _journal_under(tmp_path, stream_session_id):
    control = _control_plane()
    buffer = _buffer()
    buffer.put_nowait(RawMessageEnvelope(
        stream_session_id,
        0,
        MarketFeed.OPTIONS,
        NOW,
        time.monotonic_ns(),
        _payload(),
    ))
    path = tmp_path / "mounted" / "options.sqlite"
    pump = AdvancedOptionsJournalPump(
        buffer,
        path,
        control.source_flow.journal_generation,
        _admissions(),
        maximum_batch_messages=4,
        maximum_batch_bytes=64 * 1024,
    )
    pump.start()
    pump.request_stop()
    progress = pump.join(5)
    bound = control.source_flow.stream_session_ids[0]
    registration = replace(
        build_advanced_options_journal_registration(
            control_plane=control,
            root=path.parent,
            path=path,
            stream_session_id=bound,
            owner_epoch=1,
            normalizer_version=NORMALIZER_VERSION,
            shard_ids=(0,),
            shard_map_sha256="f" * 64,
        ),
        status="DRAINING",
        raw_committed_offset=progress.last_raw_offset,
        normalized_committed_offset=progress.last_event_offset,
    )
    source = AdvancedOptionsJournalSource(
        root=path.parent,
        registration=registration,
        source_flow=control.source_flow,
    )
    return control, bound, source


@pytest.mark.parametrize(("number", "reuse"), [(10, 0), (10, 1), (12, 8), (64, 3)])
def test_journal_source_reads_a_reuse_attempt_like_any_attempt(tmp_path, number, reuse):
    control = _control_plane()
    bound = control.source_flow.stream_session_ids[0]
    attempt_id = attempt_stream_session_id(bound, number, reuse)
    _control, _bound, source = _journal_under(tmp_path, attempt_id)

    raw = source.read_after(0)
    normalized = source.read_normalized_after(0)

    assert [record.stream_session_id for record in raw] == [attempt_id]  # flow sees the attempt (a reconnect)
    assert normalized and {record.stream_session_id for record in normalized} == {bound}  # market state: the bound id
    assert source.registered_session_id(attempt_id) == bound


def test_journal_source_still_refuses_an_id_of_another_session(tmp_path):
    foreign = attempt_stream_session_id(OTHER_SESSION, 10, 1)
    _control, _bound, source = _journal_under(tmp_path, foreign)

    with pytest.raises(ValueError, match="journal source identity mismatch"):
        source.read_after(0)
    with pytest.raises(ValueError, match="normalized source identity mismatch"):
        source.read_normalized_after(0)
    with pytest.raises(ValueError, match="not bound to this source"):
        source.registered_session_id(foreign)


def test_mismatch_a_reader_from_before_this_change_refuses_a_reuse_id_loudly(tmp_path, monkeypatch):
    """The one possible mismatch: acquisition ON beside a reader image that predates this change. It stops with an
    identity error (it never reads the rows as another session's); an old id is read by both."""
    control = _control_plane()
    bound = control.source_flow.stream_session_ids[0]
    reuse_id = attempt_stream_session_id(bound, 10, 1)
    _control, _bound, source = _journal_under(tmp_path, reuse_id)
    assert len(source.read_after(0)) == 1

    monkeypatch.setattr(ingress, "_journal_session_ids", _old_accepted)
    with pytest.raises(ValueError, match="journal source identity mismatch"):
        source.read_after(0)
    with pytest.raises(ValueError, match="normalized source identity mismatch"):
        source.read_normalized_after(0)
    with pytest.raises(ValueError, match="not bound to this source"):
        source.registered_session_id(reuse_id)
    assert source.registered_session_id(attempt_stream_session_id(bound, 10)) == bound


# ------------------------------------------------------------------------------------------------- switch


def test_switch_is_off_by_default_and_refuses_unknown_values():
    assert UNIQUE_ATTEMPT_IDS_SETTING == "REALTIME_V3_ACQUISITION_UNIQUE_ATTEMPT_IDS"
    assert unique_attempt_ids_enabled({}) is False
    assert unique_attempt_ids_enabled({UNIQUE_ATTEMPT_IDS_SETTING: ""}) is False
    assert unique_attempt_ids_enabled({UNIQUE_ATTEMPT_IDS_SETTING: "  "}) is False
    assert unique_attempt_ids_enabled({UNIQUE_ATTEMPT_IDS_SETTING: " off "}) is False
    assert unique_attempt_ids_enabled({UNIQUE_ATTEMPT_IDS_SETTING: "OFF"}) is False
    assert unique_attempt_ids_enabled({UNIQUE_ATTEMPT_IDS_SETTING: "on"}) is True
    assert unique_attempt_ids_enabled({UNIQUE_ATTEMPT_IDS_SETTING: "ON"}) is True
    for value in ("RECORD", "1", "true", "ENABLED", "ON,OFF"):
        with pytest.raises(ValueError, match="must be OFF or ON"):
            unique_attempt_ids_enabled({UNIQUE_ATTEMPT_IDS_SETTING: value})


def test_switch_reads_the_process_environment(monkeypatch):
    monkeypatch.delenv(UNIQUE_ATTEMPT_IDS_SETTING, raising=False)
    assert unique_attempt_ids_enabled() is False
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "ON")
    assert unique_attempt_ids_enabled() is True
    monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, "maybe")
    with pytest.raises(ValueError, match=UNIQUE_ATTEMPT_IDS_SETTING):
        unique_attempt_ids_enabled()


def test_process_start_checks_and_announces_the_switch(capsys):
    from scripts.run_advanced_options_v3_acquisition import announce_unique_attempt_ids

    assert announce_unique_attempt_ids({}) is False
    assert announce_unique_attempt_ids({UNIQUE_ATTEMPT_IDS_SETTING: " "}) is False
    assert capsys.readouterr().err == ""  # unset stays silent, as before
    assert announce_unique_attempt_ids({UNIQUE_ATTEMPT_IDS_SETTING: "OFF"}) is False
    assert announce_unique_attempt_ids({UNIQUE_ATTEMPT_IDS_SETTING: "ON"}) is True
    lines = capsys.readouterr().err.splitlines()
    assert all(line.startswith("ACQUISITION_UNIQUE_ATTEMPT_IDS_SETTING ") for line in lines)
    assert [json.loads(line.split(" ", 1)[1])["mode"] for line in lines] == ["OFF", "ON"]
    with pytest.raises(ValueError, match="must be OFF or ON"):
        announce_unique_attempt_ids({UNIQUE_ATTEMPT_IDS_SETTING: "on-ish"})


def test_process_start_refuses_an_invalid_value_before_anything_else(tmp_path, monkeypatch):
    """The live command line (docker-compose realtime-v3-options-acquisition): no database pool, no session."""
    from scripts import run_advanced_options_v3_acquisition as script

    def reached(name):
        def fail(*_args, **_kwargs):
            pytest.fail(f"{name} was reached")
        return fail

    monkeypatch.setattr(script, "run_acquisition", reached("run_acquisition"))
    monkeypatch.setattr(script, "ThreadedConnectionPool", reached("the database pool"))
    monkeypatch.setattr(script, "_read", reached("a file read"))
    arguments = [
        "run", "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
        "--state-source", "postgres", "--journal-root", str(tmp_path / "journal"),
        "--status-path", str(tmp_path / "status.json"), "--lock-path", str(tmp_path / "socket.lock"),
        "--continuous", "--execute",
    ]
    for value in ("YES", "RECORD", "0"):
        monkeypatch.setenv(UNIQUE_ATTEMPT_IDS_SETTING, value)
        with pytest.raises(ValueError, match=UNIQUE_ATTEMPT_IDS_SETTING):
            script.main(arguments)
    assert list(tmp_path.iterdir()) == []


# ------------------------------------------------------------------------------------------------- journal lookup


def _seed_journal(path, generation, rows):
    with RawJournalWriter(path, generation=generation) as writer:
        writer.append_batch(tuple(
            RawMessageEnvelope(
                stream_session_id,
                message_number,
                MarketFeed.OPTIONS,
                NOW,
                time.monotonic_ns(),
                payload,
            )
            for stream_session_id, message_number, payload in rows
        ))


def test_journal_lookup_finds_committed_sessions_only(tmp_path):
    path = tmp_path / "options.sqlite"
    assert journal_holds_stream_session(path, _old(SESSION, 1)) is False  # no journal yet

    path.write_bytes(b"")  # the pump has made the file but not its tables
    assert journal_holds_stream_session(path, _old(SESSION, 1)) is False
    path.unlink()

    _seed_journal(path, OTHER_SESSION, [
        (_old(SESSION, 10), 0, b'[{"ev":"T","n":1}]'),
        (_old(SESSION, 12), 0, b'[{"ev":"T","n":2}]'),
        (_old(SESSION, 12), 1, b'[{"ev":"T","n":3}]'),
    ])
    assert journal_holds_stream_session(path, _old(SESSION, 10)) is True
    assert journal_holds_stream_session(path, _old(SESSION, 12)) is True
    assert journal_holds_stream_session(path, _old(SESSION, 11)) is False  # Nov 18: rejected before any message
    assert journal_holds_stream_session(path, _old(SESSION, 5)) is False
    assert journal_holds_stream_session(path, SESSION) is False

    assert select_attempt_stream_session_id(SESSION, 10, unique=True, journal_path=path) == (
        uuid5(SESSION, "connection-attempt:10:reuse:1"), 1,
    )
    assert select_attempt_stream_session_id(SESSION, 11, unique=True, journal_path=path) == (_old(SESSION, 11), 0)
    assert select_attempt_stream_session_id(SESSION, 10, unique=False, journal_path=path) == (_old(SESSION, 10), 0)


def test_journal_lookup_does_not_write_and_fails_loudly_on_an_unreadable_journal(tmp_path):
    path = tmp_path / "options.sqlite"
    _seed_journal(path, OTHER_SESSION, [(_old(SESSION, 1), 0, b'[{"ev":"T"}]')])
    before = path.read_bytes()
    assert journal_holds_stream_session(path, _old(SESSION, 1)) is True
    assert path.read_bytes() == before

    broken = tmp_path / "broken.sqlite"
    broken.write_bytes(b"this is not a sqlite file, " * 64)
    with pytest.raises(sqlite3.DatabaseError):
        journal_holds_stream_session(broken, _old(SESSION, 1))
    with pytest.raises(sqlite3.DatabaseError):
        select_attempt_stream_session_id(SESSION, 1, unique=True, journal_path=broken)
    with pytest.raises(ValueError, match="need the journal path"):
        select_attempt_stream_session_id(SESSION, 1, unique=True)


def test_each_reuse_takes_the_next_id_and_the_ninth_reuse_is_refused(tmp_path):
    path = tmp_path / "options.sqlite"
    rows = []
    for reuse in range(MAXIMUM_ATTEMPT_ID_REUSE + 1):
        chosen = select_attempt_stream_session_id(SESSION, 10, unique=True, journal_path=path)
        assert chosen == (attempt_stream_session_id(SESSION, 10, reuse), reuse)
        # The same question gives the same answer until the id holds a message (a restart derives it again).
        assert select_attempt_stream_session_id(SESSION, 10, unique=True, journal_path=path) == chosen
        rows.append((chosen[0], 0, json.dumps([{"ev": "T", "n": reuse}]).encode("ascii")))
        if path.exists():
            with RawJournalWriter(path, generation=OTHER_SESSION) as writer:
                writer.append_batch((RawMessageEnvelope(
                    chosen[0], 0, MarketFeed.OPTIONS, NOW, time.monotonic_ns(), rows[-1][2],
                ),))
        else:
            _seed_journal(path, OTHER_SESSION, rows)
    with pytest.raises(RuntimeError, match="attempt 10 has no unused stream session id"):
        select_attempt_stream_session_id(SESSION, 10, unique=True, journal_path=path)
    # Other attempt numbers are untouched.
    assert select_attempt_stream_session_id(SESSION, 11, unique=True, journal_path=path) == (_old(SESSION, 11), 0)
