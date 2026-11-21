"""G102 R102 (Nov 21): REALTIME_V3_JOURNAL_BARRIER_SNAPSHOT. `RawJournalReader.offsets_at` ran its SELECTs in
autocommit, each in its own WAL snapshot; on Nov 20 (E:19:05) the first-later query ran just before the normalizer
committed the first event past the cutoff, and the "newest event" fallback then read that event: a barrier one event
past the cutoff. ON runs the statements in one read transaction and keeps the final answer per cutoff.

Gates here: the switch; the race (a writer commits the first after-cutoff frame between the reader's statements: OFF
overshoots, ON never); ON == OFF on a journal that keeps growing (late prints, frames spanning the cutoff, bad stamps);
the kept answer (only once a later event exists, bounded, tied to path + generation, checked against its rows); no
transaction left open. Built on the hold test's real journal (pump + normalizer)."""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from datetime import timedelta
from uuid import uuid4

import pytest

from realtime import journal as journal_module
from realtime.advanced_options_ingress import AdvancedOptionsJournalPump
from realtime.buffer import BufferLimits, RawMessageBuffer
from realtime.contracts import AssetClass, MarketFeed, RawMessageEnvelope
from realtime.journal import (
    JOURNAL_BARRIER_SNAPSHOT_ENV,
    JOURNAL_BARRIER_SNAPSHOT_SETTING_EVENT,
    PersistentRawJournalReader,
    RawJournalReader,
    _FIRST_CREDIBLE_EVENT_AFTER_SQL,
    _FIRST_EVENT_AFTER_SQL,
    _connect,
    announce_journal_barrier_snapshot,
    journal_barrier_snapshot_mode,
)
from realtime.normalizer import InstrumentAdmission
from tests.realtime import test_advanced_options_consumer_hold as hold

CUTOFF = hold.CUTOFF
_at = hold._at


class _Feed:
    """An Options journal the feed keeps appending to (pump + normalizer), with its own generation."""

    def __init__(self, path, generation=None):
        self.path = path
        self.generation = generation or uuid4()
        self.stream = uuid4()
        self.message_number = 0

    def append(self, *frames, received_at=None):
        buffer = RawMessageBuffer(
            BufferLimits(1000, 4 * 1024 * 1024, 60_000_000_000),
            monotonic_ns=time.monotonic_ns,
        )
        for times in frames:
            buffer.put_nowait(RawMessageEnvelope(
                self.stream,
                self.message_number,
                MarketFeed.OPTIONS,
                max(times) if received_at is None else received_at,
                time.monotonic_ns(),
                hold._frame(*times),
            ))
            self.message_number += 1
        pump = AdvancedOptionsJournalPump(
            buffer,
            self.path,
            self.generation,
            {hold.OPTION: InstrumentAdmission(101, hold.OPTION, "SPY", AssetClass.OPTION, 0)},
            maximum_batch_messages=4,
            maximum_batch_bytes=64 * 1024,
        )
        pump.start()
        pump.request_stop()
        return pump.join(10)


@pytest.fixture
def feed(tmp_path):
    return _Feed(tmp_path / "mounted" / "options.sqlite")


def _off(path):
    return RawJournalReader(path, barrier_snapshot=False)


def _on(path):
    return RawJournalReader(path, barrier_snapshot=True)


class _Statements:
    """Wraps a reader connection: records each statement and can run a writer commit right after one of them (its
    rows fully read first, so the statement holds no snapshot any more)."""

    def __init__(self, connection, log, after=None, action=None):
        self._connection = connection
        self._log = log
        self._after = after
        self._action = action

    def execute(self, sql, *args):
        cursor = self._connection.execute(sql, *args)
        self._log.append(sql)
        if self._action is not None and self._after is not None and self._after(sql, len(self._log)):
            rows = cursor.fetchall()
            action, self._action = self._action, None
            action()
            return _Rows(rows)
        return cursor

    @property
    def in_transaction(self):
        return self._connection.in_transaction

    def rollback(self):
        self._connection.rollback()


class _Rows:
    def __init__(self, rows):
        self._rows = list(rows)

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows


class _RacingReader(RawJournalReader):
    """A reader whose connection lets a writer commit between two of its statements (once)."""

    def __init__(self, path, *, after=None, action=None, **kwargs):
        super().__init__(path, **kwargs)
        self.log = []
        self.after = after
        self.action = action

    @contextmanager
    def _reader_connection(self):
        with closing(_connect(self.path, timeout_seconds=5.0, read_only=True)) as connection:
            action, self.action = self.action, None
            statements = _Statements(connection, self.log, self.after, action)
            try:
                yield statements
            finally:
                if statements._action is not None:  # not fired in this call: armed for the next one
                    self.action = statements._action


def _after_first_later(sql, _count):
    return sql == _FIRST_EVENT_AFTER_SQL


# --- the switch ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize(("value", "mode"), [(None, "OFF"), ("", "OFF"), ("  ", "OFF"), ("off", "OFF"),
                                             ("ON", "ON"), (" on ", "ON")])
def test_mode_reads_off_and_on(value, mode):
    environ = {} if value is None else {JOURNAL_BARRIER_SNAPSHOT_ENV: value}
    assert journal_barrier_snapshot_mode(environ) == mode


@pytest.mark.parametrize("value", ["RECORD", "1", "true", "yes", "ONN"])
def test_mode_refuses_anything_else(value):
    with pytest.raises(ValueError, match=JOURNAL_BARRIER_SNAPSHOT_ENV):
        journal_barrier_snapshot_mode({JOURNAL_BARRIER_SNAPSHOT_ENV: value})


def test_reader_reads_the_switch_once_and_refuses_a_bad_value(feed, monkeypatch):
    feed.append((_at(-1),))
    monkeypatch.delenv(JOURNAL_BARRIER_SNAPSHOT_ENV, raising=False)
    assert RawJournalReader(feed.path).barrier_snapshot is False
    monkeypatch.setenv(JOURNAL_BARRIER_SNAPSHOT_ENV, "ON")
    assert RawJournalReader(feed.path).barrier_snapshot is True
    assert PersistentRawJournalReader(feed.path).barrier_snapshot is True
    assert RawJournalReader(feed.path, barrier_snapshot=False).barrier_snapshot is False
    monkeypatch.setenv(JOURNAL_BARRIER_SNAPSHOT_ENV, "maybe")
    with pytest.raises(ValueError, match=JOURNAL_BARRIER_SNAPSHOT_ENV):
        RawJournalReader(feed.path)


def test_setting_line_only_when_the_key_is_set(capsys):
    assert announce_journal_barrier_snapshot("flow", {}) == "OFF"
    assert capsys.readouterr().err == ""
    assert announce_journal_barrier_snapshot("market-state", {JOURNAL_BARRIER_SNAPSHOT_ENV: "on"}) == "ON"
    err = capsys.readouterr().err.strip().splitlines()
    assert len(err) == 1 and err[0].startswith(JOURNAL_BARRIER_SNAPSHOT_SETTING_EVENT + " ")
    document = json.loads(err[0].split(" ", 1)[1])
    assert document == {"setting": JOURNAL_BARRIER_SNAPSHOT_ENV, "mode": "ON", "role": "market-state",
                        "cache_limit": journal_module.JOURNAL_BARRIER_CACHE_LIMIT}
    assert announce_journal_barrier_snapshot("window", {JOURNAL_BARRIER_SNAPSHOT_ENV: "OFF"}) == "OFF"
    assert json.loads(capsys.readouterr().err.split(" ", 1)[1])["mode"] == "OFF"
    with pytest.raises(ValueError, match=JOURNAL_BARRIER_SNAPSHOT_ENV):
        announce_journal_barrier_snapshot("flow", {JOURNAL_BARRIER_SNAPSHOT_ENV: "RECORD"})


# --- the race (Nov 20 E:19:05) ----------------------------------------------------------------------------------


def _race_journal(feed):
    """Events before the cutoff only; the next frame to commit holds the first event past it (12 ms after)."""
    feed.append((_at(-2),), (_at(-1), _at(-1)), (_at(-0.003),))
    barrier = _off(feed.path).offsets_at(CUTOFF)
    assert barrier == (3, 4)  # nothing later yet: the newest event
    return barrier


def test_race_off_publishes_the_event_past_the_cutoff(feed):
    barrier = _race_journal(feed)
    reader = _RacingReader(feed.path, barrier_snapshot=False, after=_after_first_later,
                           action=lambda: feed.append((_at(0.012),)))

    raced = reader.offsets_at(CUTOFF)

    # Today's reads: the first-later query saw no later event, the commit landed, the fallback read the newest event,
    # which is the event past the cutoff (as market-state's first hold at 19:09:48.152).
    assert raced == (4, 5)
    assert raced != barrier
    # One call later the barrier is right again (the second hold at 19:09:49.202): one event back.
    assert _off(feed.path).offsets_at(CUTOFF) == barrier


def test_race_on_never_publishes_past_the_cutoff(feed):
    barrier = _race_journal(feed)
    reader = _RacingReader(feed.path, barrier_snapshot=True, after=_after_first_later,
                           action=lambda: feed.append((_at(0.012),)))

    assert reader.offsets_at(CUTOFF) == barrier  # the snapshot from before the commit: still the newest event then
    assert reader.barrier_cache_misses == 1 and not reader._barrier_cache  # no later event in it: not kept
    assert reader.offsets_at(CUTOFF) == barrier  # the commit is visible now: the last event before its frame
    assert _off(feed.path).offsets_at(CUTOFF) == barrier
    assert len(reader._barrier_cache) == 1  # final now, kept
    assert reader.offsets_at(CUTOFF) == barrier
    assert reader.barrier_cache_hits == 1


@pytest.mark.parametrize("position", range(1, 10))
def test_race_on_at_every_statement_boundary(tmp_path, position):
    """The commit lands after each of ON's statements in turn (first call: BEGIN, newest frame, first later, newest
    event; then the second call's): the answer is always the right barrier."""
    feed = _Feed(tmp_path / "options.sqlite")
    barrier = _race_journal(feed)
    reader = _RacingReader(feed.path, barrier_snapshot=True, after=lambda _sql, count: count == position,
                           action=lambda: feed.append((_at(0.012),), (_at(0.5),)))

    assert reader.offsets_at(CUTOFF) == barrier
    assert reader.offsets_at(CUTOFF) == barrier
    assert reader.offsets_at(CUTOFF) == barrier
    assert reader.action is None  # the commit did land
    assert _off(feed.path).offsets_at(CUTOFF) == barrier


@pytest.mark.parametrize("position", range(1, 4))
def test_race_off_overshoots_only_between_first_later_and_the_barrier_read(tmp_path, position):
    feed = _Feed(tmp_path / "options.sqlite")
    barrier = _race_journal(feed)
    reader = _RacingReader(feed.path, barrier_snapshot=False, after=lambda _sql, count: count == position,
                           action=lambda: feed.append((_at(0.012),)))

    raced = reader.offsets_at(CUTOFF)

    assert reader.action is None  # the commit did land
    first_later_position = reader.log.index(_FIRST_EVENT_AFTER_SQL) + 1
    assert first_later_position == 2
    if position == first_later_position:
        assert raced == (4, 5)  # past the cutoff
    else:
        assert raced == barrier


def test_race_on_with_a_bad_stamp_first(tmp_path):
    """A bad stamp within reach makes the credible re-read a fourth statement; a commit landing after it cannot move
    ON either."""
    feed = _Feed(tmp_path / "options.sqlite")
    feed.append((_at(-1),))
    feed.append((_at(120),), received_at=_at(-0.5))  # 120 s past its frame: not credible
    feed.append((_at(-0.2),), received_at=_at(70))  # brings the bad stamp into reach
    barrier = _off(feed.path).offsets_at(CUTOFF)
    assert barrier == (3, 3)
    reader = _RacingReader(feed.path, barrier_snapshot=True,
                           after=lambda sql, _count: sql == _FIRST_CREDIBLE_EVENT_AFTER_SQL,
                           action=lambda: feed.append((_at(0.012),)))

    assert reader.offsets_at(CUTOFF) == barrier
    assert _FIRST_CREDIBLE_EVENT_AFTER_SQL in reader.log
    assert reader.offsets_at(CUTOFF) == barrier == _off(feed.path).offsets_at(CUTOFF)


# --- ON == OFF on a growing journal -----------------------------------------------------------------------------


_GROWTH = (
    ((_at(-3),), (_at(-2), _at(-2))),
    ((_at(-1),),),
    ((_at(-0.001), _at(0.001)),),  # one frame spans the cutoff
    ((_at(-0.5),),),  # a late print stamped before the cutoff
    ((_at(1),), (_at(2),)),
    ("bad", _at(2.5), (_at(3600),)),  # a stamp far past its frame
    ((_at(3),), (_at(5), _at(4))),
    ((_at(9.999),), (_at(10),), (_at(10.001),)),
    ("bad", _at(10.5), (_at(80),)),  # a bad stamp that comes into reach later
    ((_at(12),), (_at(30),), (_at(75),), (_at(90),)),
)
_CUTOFFS = tuple(
    _at(seconds)
    for seconds in (-10, -3, -2.5, -1, -0.5, -0.001, 0, 0.0005, 0.001, 1, 2.5, 3, 4, 9.999, 10, 10.0005, 20, 70, 80,
                    100, 3600)
)


def _grow(feed):
    for step in _GROWTH:
        if step[0] == "bad":
            feed.append(step[2], received_at=step[1])
        else:
            feed.append(*step)
        yield step


@pytest.mark.parametrize("reader_class", [RawJournalReader, PersistentRawJournalReader])
def test_on_equals_off_at_every_step_of_a_growing_journal(feed, reader_class):
    """One long-lived ON reader (kept answers and all) against a fresh OFF reader after every commit."""
    on = None
    compared = kept = 0
    for _step in _grow(feed):
        if on is None:
            on = reader_class(feed.path, barrier_snapshot=True)
        off = RawJournalReader(feed.path, barrier_snapshot=False)
        for cutoff in _CUTOFFS:
            assert on.offsets_at(cutoff) == off.offsets_at(cutoff), cutoff
            assert on.offsets_at(cutoff) == off.offsets_at(cutoff), cutoff
            compared += 1
        kept = len(on._barrier_cache)
        if isinstance(on, PersistentRawJournalReader):
            assert on._connection is not None and not on._connection.in_transaction
    assert compared == len(_GROWTH) * len(_CUTOFFS)
    assert 0 < kept < len(_CUTOFFS)  # the latest cutoffs have no later event yet
    assert on.barrier_cache_hits > 0
    if isinstance(on, PersistentRawJournalReader):
        on.close()


def test_on_equals_off_when_many_threads_share_one_reader(feed):
    for _step in _grow(feed):
        pass
    expected = {cutoff: _off(feed.path).offsets_at(cutoff) for cutoff in _CUTOFFS}
    shared = _on(feed.path)
    errors = []

    def run():
        try:
            for _round in range(5):
                for cutoff in _CUTOFFS:
                    assert shared.offsets_at(cutoff) == expected[cutoff]
        except BaseException as error:  # pragma: no cover - reported below
            errors.append(error)

    threads = [threading.Thread(target=run) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert not errors
    assert shared.barrier_cache_hits > 0


# --- the kept answer ---------------------------------------------------------------------------------------------


def test_not_kept_while_no_later_event_exists(feed):
    feed.append((_at(-2),))
    reader = _on(feed.path)
    assert reader.offsets_at(CUTOFF) == (1, 1)
    feed.append((_at(-1),))
    assert reader.offsets_at(CUTOFF) == (2, 2)  # follows the feed, as OFF
    assert not reader._barrier_cache and reader.barrier_cache_hits == 0
    feed.append((_at(1),))
    assert reader.offsets_at(CUTOFF) == (2, 2)
    assert len(reader._barrier_cache) == 1


def test_a_kept_answer_skips_the_walk(feed):
    feed.append((_at(-1),), (_at(1),), (_at(2),))
    reader = _RacingReader(feed.path, barrier_snapshot=True)
    assert reader.offsets_at(CUTOFF) == (1, 1)
    walked = reader.log.count(_FIRST_EVENT_AFTER_SQL)
    reader.log.clear()

    for _ in range(3):
        assert reader.offsets_at(CUTOFF) == (1, 1)

    assert walked == 1
    assert _FIRST_EVENT_AFTER_SQL not in reader.log
    assert reader.barrier_cache_hits == 3
    # Each kept answer is still read in one snapshot: BEGIN, the newest frame, two primary-key reads.
    assert reader.log.count("BEGIN") == 3 and len(reader.log) == 12


def test_kept_zero_barrier(feed):
    feed.append((_at(1),))
    reader = _on(feed.path)
    assert reader.offsets_at(CUTOFF) == (0, 0)
    assert reader.offsets_at(CUTOFF) == (0, 0)
    assert reader.barrier_cache_hits == 1


def test_kept_per_millisecond_cutoff(feed):
    exact = CUTOFF + timedelta(milliseconds=123)
    feed.append((exact,), (exact + timedelta(milliseconds=1),))
    reader = _on(feed.path)
    assert reader.offsets_at(exact + timedelta(microseconds=456)) == (1, 1)
    assert reader.offsets_at(exact + timedelta(microseconds=999)) == (1, 1)  # same millisecond, same key
    assert reader.barrier_cache_hits == 1
    assert reader.offsets_at(exact - timedelta(milliseconds=1)) == (0, 0)


def test_kept_answers_are_bounded(feed, monkeypatch):
    monkeypatch.setattr(journal_module, "JOURNAL_BARRIER_CACHE_LIMIT", 3)
    feed.append(*((_at(second),) for second in range(-5, 6)))
    reader = _on(feed.path)
    cutoffs = [_at(second) for second in range(-5, 0)]
    for cutoff in cutoffs:
        assert reader.offsets_at(cutoff) == _off(feed.path).offsets_at(cutoff)
    assert len(reader._barrier_cache) == 3
    kept_ms = sorted(key[2] for key in reader._barrier_cache)
    assert kept_ms == sorted(hold._ms(cutoff) for cutoff in cutoffs[-3:])  # the oldest went first
    assert reader.offsets_at(cutoffs[0]) == _off(feed.path).offsets_at(cutoffs[0])


def test_kept_answer_does_not_survive_a_new_journal_generation(tmp_path):
    """A different journal (another generation) at the same path, laid out so the kept rows would still pass the row
    check: only the generation tells them apart."""
    path = tmp_path / "options.sqlite"
    first = _Feed(path)
    first.append((_at(-2),), (_at(-1),), (_at(1),))
    reader = _on(path)
    assert reader.offsets_at(CUTOFF) == (2, 2)
    assert len(reader._barrier_cache) == 1

    other = _Feed(tmp_path / "other" / "options.sqlite")
    other.append((_at(-2),), (_at(1),), (_at(2),))
    assert other.generation != first.generation
    journal_module.checkpoint_journal_wal(path)
    journal_module.checkpoint_journal_wal(other.path)
    for suffix in ("-wal", "-shm"):
        for name in (str(path) + suffix, str(other.path) + suffix):
            if os.path.exists(name):
                os.remove(name)
    os.replace(other.path, path)

    assert reader.offsets_at(CUTOFF) == _off(path).offsets_at(CUTOFF) == (1, 1)
    assert reader._barrier_generation == (str(path), str(other.generation))
    assert reader.barrier_cache_hits == 0


def test_kept_answer_is_dropped_when_its_rows_are_gone(feed):
    feed.append((_at(-1),), (_at(1),), (_at(2),))
    reader = _on(feed.path)
    assert reader.offsets_at(CUTOFF) == (1, 1)
    with closing(sqlite3.connect(feed.path)) as connection:
        connection.execute("DELETE FROM normalized_events WHERE event_offset=1")
        connection.commit()

    assert reader.offsets_at(CUTOFF) == _off(feed.path).offsets_at(CUTOFF) == (0, 0)
    assert reader.barrier_cache_hits == 0


def test_kept_answer_is_per_path(tmp_path):
    one, two = _Feed(tmp_path / "a" / "options.sqlite"), _Feed(tmp_path / "b" / "options.sqlite")
    one.append((_at(-1),), (_at(1),))
    two.append((_at(-2),), (_at(-1),), (_at(1),))
    reader = _on(one.path)
    assert reader.offsets_at(CUTOFF) == (1, 1)
    reader.path = two.path
    assert reader.offsets_at(CUTOFF) == (2, 2) == _off(two.path).offsets_at(CUTOFF)


# --- transactions ------------------------------------------------------------------------------------------------


def test_off_runs_todays_statements_without_a_transaction(feed):
    feed.append((_at(-1),), (_at(1),))
    reader = _RacingReader(feed.path, barrier_snapshot=False)
    assert reader.offsets_at(CUTOFF) == (1, 1)
    assert "BEGIN" not in reader.log
    assert reader.log[0] == "SELECT received_at FROM raw_messages ORDER BY raw_offset DESC LIMIT 1"
    assert reader.log[1] == _FIRST_EVENT_AFTER_SQL
    assert len(reader.log) == 4
    assert not reader._barrier_cache


def test_on_ends_its_transaction_on_every_path(feed):
    feed.append((_at(-1),), (_at(1),))
    reader = PersistentRawJournalReader(feed.path, barrier_snapshot=True)
    for cutoff in (CUTOFF, CUTOFF, _at(5), _at(-5)):
        reader.offsets_at(cutoff)
        assert not reader._connection.in_transaction
    reader.close()


def test_on_with_an_empty_journal(tmp_path):
    feed = _Feed(tmp_path / "options.sqlite")
    feed.append((_at(-1),))
    with closing(sqlite3.connect(feed.path)) as connection:
        connection.execute("DELETE FROM normalized_events")
        connection.execute("DELETE FROM decoder_progress")
        connection.execute("DELETE FROM raw_messages")
        connection.commit()
    reader = PersistentRawJournalReader(feed.path, barrier_snapshot=True)
    assert reader.offsets_at(CUTOFF) == (0, 0) == _off(feed.path).offsets_at(CUTOFF)
    assert not reader._connection.in_transaction
    reader.close()


def test_on_drops_a_persistent_connection_after_an_sqlite_error(feed, monkeypatch):
    feed.append((_at(-1),), (_at(1),))
    reader = PersistentRawJournalReader(feed.path, barrier_snapshot=True)
    assert reader.offsets_at(CUTOFF) == (1, 1)
    monkeypatch.setattr(journal_module, "_FIRST_EVENT_AFTER_SQL", "SELECT broken FROM nowhere")
    with pytest.raises(sqlite3.Error):
        reader.offsets_at(_at(-5))
    assert reader._connection is None
    monkeypatch.undo()
    assert reader.offsets_at(CUTOFF) == (1, 1)
    assert not reader._connection.in_transaction
    reader.close()


def test_on_holds_no_snapshot_between_calls(feed):
    """A writer's WAL checkpoint can complete between two ON calls on a kept-open connection."""
    feed.append((_at(-1),), (_at(1),))
    reader = PersistentRawJournalReader(feed.path, barrier_snapshot=True)
    assert reader.offsets_at(CUTOFF) == (1, 1)
    feed.append((_at(2),))
    with closing(sqlite3.connect(feed.path)) as connection:
        busy, logged, checkpointed = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    assert busy == 0 and logged == checkpointed
    assert reader.offsets_at(CUTOFF) == (1, 1)
    reader.close()


# --- the role start ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ("MARKET_STATE", "FLOW", "WINDOW", "INGRESS"))
def test_role_service_checks_the_switch_at_start(monkeypatch, capsys, kind):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(JOURNAL_BARRIER_SNAPSHOT_ENV, "RECORD")
    with pytest.raises(ValueError, match=JOURNAL_BARRIER_SNAPSHOT_ENV):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    capsys.readouterr()

    monkeypatch.delenv(JOURNAL_BARRIER_SNAPSHOT_ENV)
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    assert JOURNAL_BARRIER_SNAPSHOT_SETTING_EVENT not in capsys.readouterr().err  # unset: silent, as before

    monkeypatch.setenv(JOURNAL_BARRIER_SNAPSHOT_ENV, "ON")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    lines = [line for line in capsys.readouterr().err.splitlines()
             if line.startswith(JOURNAL_BARRIER_SNAPSHOT_SETTING_EVENT + " ")]
    assert len(lines) == 1
    assert json.loads(lines[0].split(" ", 1)[1])["mode"] == "ON"
    assert json.loads(lines[0].split(" ", 1)[1])["role"] == kind
