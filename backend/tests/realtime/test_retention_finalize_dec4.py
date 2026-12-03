"""r206 maint (row 3): retention's pending-detach FINALIZE (REALTIME_V2_RETENTION_FINALIZE_DRAIN OFF / RECORD / ON).

Dec 1 20:34 - Dec 2 09:43 the retention cycle failed every hour with PARTITION_DROP_FAILED / LockNotAvailable on two
partitions stuck "detach pending". DETACH ... FINALIZE waits for every transaction of the database that holds a snapshot
(any table), each wait cut at the 10 s lock_timeout; CONCURRENTLY waits only for the lockers of the parent. Unit tests
use a scripted cursor; the PostgreSQL reproduction runs only with R206_MAINT_PG_DSN set (a throwaway PostgreSQL 17).
"""
from __future__ import annotations

import logging
import os
import threading
import time
from contextlib import closing
from datetime import date

import psycopg2
import psycopg2.errors
import pytest
from psycopg2 import sql

from realtime.partition_retention import PostgresPartitionRetentionRepository
from realtime.session_archive_repository import (
    FINALIZE_DRAIN_OFF,
    FINALIZE_DRAIN_ON,
    FINALIZE_DRAIN_RECORD,
    FINALIZE_DRAIN_SETTING,
    DetachFinalizeBlocked,
    PostgresSessionArchiveRepository,
    finalize_drain_mode,
)
from realtime.session_archive_worker import PartitionInfo

BOUND = "FOR VALUES FROM ('2026-10-19') TO ('2026-10-26')"
PARTITION = PartitionInfo("rt.option_flow_clusters", "option_flow_clusters_p20261019",
                          date(2026, 10, 19), date(2026, 10, 26), BOUND, True)
FINALIZE = "ALTER TABLE rt.option_flow_clusters DETACH PARTITION rt.option_flow_clusters_p20261019 FINALIZE"
CONCURRENTLY = "ALTER TABLE rt.option_flow_clusters DETACH PARTITION rt.option_flow_clusters_p20261019 CONCURRENTLY"
DROP = "DROP TABLE rt.option_flow_clusters_p20261019"


def _render(statement) -> str:
    if isinstance(statement, str):
        return statement
    if isinstance(statement, sql.Composed):
        return "".join(_render(part) for part in statement.seq)
    if isinstance(statement, sql.SQL):
        return statement.string
    if isinstance(statement, sql.Identifier):
        return ".".join(statement.strings)
    raise TypeError(type(statement))


def _lock_timeout() -> psycopg2.errors.LockNotAvailable:
    return psycopg2.errors.LockNotAvailable("canceling statement due to lock timeout\n")


class FakeDatabase:
    """Scripted catalog + DDL + pg_stat_activity / pg_locks; `clock` is advanced only by the repository's sleep."""

    def __init__(self, *, pending, finalize=(), concurrently=None, holders=(), open_by_poll=None):
        self.pending = pending
        self.finalize = list(finalize)  # per FINALIZE call: None (ok) or an exception
        self.concurrently = concurrently  # None ok; ("second", error) leaves pending; ("first", error) leaves nothing
        self.holders = list(holders)  # rows of the snapshot-holder query, per call (list of lists) or one list
        self.open_by_poll = open_by_poll or (lambda poll, pids: set())
        self.executed: list[str] = []
        self.clock = 0.0
        self.polls = 0
        self.closed = 0

    def sleep(self, seconds):
        self.clock += seconds

    def monotonic(self):
        return self.clock

    def connect(self):
        return FakeConnection(self)

    def run(self, text, params):
        self.executed.append(text)
        if text.startswith("SET "):
            return []
        if "FROM pg_inherits" in text:
            return [(BOUND, self.pending)]
        if "FROM pg_stat_activity a JOIN pg_locks" in text:
            rows = self.holders.pop(0) if self.holders and isinstance(self.holders[0], list) else self.holders
            return list(rows)
        if text.startswith("SELECT pid, virtualxid FROM pg_locks"):
            self.polls += 1
            return sorted(self.open_by_poll(self.polls, set(params[0])))
        if text.startswith("SELECT DISTINCT l.pid"):
            return [(4711, "realtime-v2-api")]
        if text == FINALIZE:
            outcome = self.finalize.pop(0) if self.finalize else None
            if outcome is not None:
                raise outcome
            self.pending = None  # detached
            return []
        if text == CONCURRENTLY:
            if self.concurrently is not None:
                step, error = self.concurrently
                if step == "second":
                    self.pending = True
                raise error
            self.pending = None
            return []
        if text == DROP:
            return []
        raise AssertionError(f"unexpected statement {text}")


class FakeCursor:
    def __init__(self, database):
        self._database = database
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement, params=None):
        self._rows = self._database.run(_render(statement), params)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class FakeConnection:
    def __init__(self, database):
        self._database = database
        self.autocommit = False

    def cursor(self):
        return FakeCursor(self._database)

    def close(self):
        self._database.closed += 1


def _repository(database, mode):
    return PostgresSessionArchiveRepository(database.connect, finalize_drain=mode,
                                            sleep=database.sleep, monotonic=database.monotonic)


def _ddl(database):
    return [text for text in database.executed if text.startswith(("ALTER TABLE", "DROP TABLE"))]


API = (4711, "1/4", "realtime-v2-api", "", "", None)
SHORT = (4800, "2/9", "realtime-v3-options-p8-flow", "", "", None)
LATE = (5000, "3/1", "realtime-v2-advanced-scheduler", "", "", None)


# --- the setting ---------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, mode", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD"),
                                       ("ON", "ON")])
def test_mode_values(raw, mode):
    environ = {} if raw is None else {FINALIZE_DRAIN_SETTING: raw}
    assert finalize_drain_mode(environ) == mode


def test_unknown_mode_is_refused():
    with pytest.raises(ValueError, match=FINALIZE_DRAIN_SETTING):
        finalize_drain_mode({FINALIZE_DRAIN_SETTING: "YES"})
    with pytest.raises(ValueError):
        PostgresSessionArchiveRepository(lambda: None, finalize_drain="DUAL")


def test_service_start_refuses_on_and_passes_record(monkeypatch):
    from scripts import run_realtime_v2_retention_service as service

    monkeypatch.delenv(FINALIZE_DRAIN_SETTING, raising=False)
    assert service.finalize_drain_at_start() == FINALIZE_DRAIN_OFF
    monkeypatch.setenv(FINALIZE_DRAIN_SETTING, "RECORD")
    assert service.finalize_drain_at_start() == FINALIZE_DRAIN_RECORD
    monkeypatch.setenv(FINALIZE_DRAIN_SETTING, "ON")
    with pytest.raises(SystemExit, match="refused"):
        service.finalize_drain_at_start()


def test_ordinary_retention_shares_the_mode():
    repository = PostgresPartitionRetentionRepository(lambda: None, finalize_drain=FINALIZE_DRAIN_RECORD)
    assert repository._admin.finalize_drain == FINALIZE_DRAIN_RECORD
    assert PostgresPartitionRetentionRepository(lambda: None)._admin.finalize_drain == FINALIZE_DRAIN_OFF


# --- OFF: exactly the r205 statements ------------------------------------------------------------------------------

def test_off_pending_runs_the_base_statements():
    database = FakeDatabase(pending=True)
    _repository(database, FINALIZE_DRAIN_OFF).detach_and_drop(PARTITION)
    assert database.executed[:2] == ["SET lock_timeout = '10s'", "SET statement_timeout = '120s'"]
    assert _ddl(database) == [FINALIZE, DROP]
    assert len(database.executed) == 5 and database.closed == 1


def test_off_lock_timeout_is_the_base_error():
    database = FakeDatabase(pending=True, finalize=[_lock_timeout()], holders=[API])
    with pytest.raises(psycopg2.errors.LockNotAvailable):
        _repository(database, FINALIZE_DRAIN_OFF).detach_and_drop(PARTITION)
    assert _ddl(database) == [FINALIZE]
    assert not any("pg_stat_activity" in text for text in database.executed)


# --- RECORD: same DDL, the holders named -------------------------------------------------------------------------

def test_record_names_the_snapshot_holder_and_does_not_retry(caplog):
    # API holds its snapshot for 3 polls (1.5 s) after the base FINALIZE timed out; SHORT is gone at the first poll.
    database = FakeDatabase(pending=True, finalize=[_lock_timeout()], holders=[API, SHORT],
                            open_by_poll=lambda poll, pids: {(4711, "1/4")} if poll <= 3 else set())
    caplog.set_level(logging.WARNING, logger="realtime.session_archive_repository")
    with pytest.raises(DetachFinalizeBlocked) as raised:
        _repository(database, FINALIZE_DRAIN_RECORD).detach_and_drop(PARTITION)
    message = str(raised.value)
    assert message.startswith("FINALIZE LockNotAvailable; 1 snapshot(s) held it: pid 4711 realtime-v2-api 2s")
    assert "drained after 2s" in message and message.endswith("next cycle retries")
    assert len(message) <= 200  # the alarm detail (first 200 characters) keeps it whole
    assert _ddl(database) == [FINALIZE]  # no retry, no DROP: the outcome is the base outcome
    line = next(record.getMessage() for record in caplog.records
                if record.getMessage().startswith("retention_detach_lock_wait"))
    assert '"on_would": "FINALIZE after the drain"' in line and '"parent_lockers"' in line


def test_record_concurrently_second_step_timeout_stays_pending():
    database = FakeDatabase(pending=False, concurrently=("second", _lock_timeout()), holders=[API],
                            open_by_poll=lambda poll, pids: set())
    with pytest.raises(DetachFinalizeBlocked, match="^CONCURRENTLY LockNotAvailable"):
        _repository(database, FINALIZE_DRAIN_RECORD).detach_and_drop(PARTITION)
    assert _ddl(database) == [CONCURRENTLY] and database.pending is True


# --- ON: drain without locks, then FINALIZE -----------------------------------------------------------------------

def test_on_drains_before_finalize_and_drops(caplog):
    # API and SHORT hold snapshots at the start; LATE begins afterwards and is never waited for.
    database = FakeDatabase(
        pending=True, holders=[API, SHORT],
        open_by_poll=lambda poll, pids: {(4711, "1/4")} if poll <= 4 else set(),
    )
    caplog.set_level(logging.WARNING, logger="realtime.session_archive_repository")
    _repository(database, FINALIZE_DRAIN_ON).detach_and_drop(PARTITION)
    assert _ddl(database) == [FINALIZE, DROP]
    finalize_at = database.executed.index(FINALIZE)
    last_poll = max(i for i, text in enumerate(database.executed) if text.startswith("SELECT pid, virtualxid"))
    assert last_poll < finalize_at  # the wait held no DDL lock
    assert database.clock == pytest.approx(2.5)  # 5 polls of 0.5 s
    line = next(record.getMessage() for record in caplog.records
                if record.getMessage().startswith("retention_detach_finalized"))
    assert '"attempts": 1' in line and '"pid": 4711' in line


def test_on_ignores_transactions_that_begin_after_the_wait():
    seen = []

    def open_by_poll(poll, pids):
        seen.append(pids)
        return {(5000, "3/1")} if 5000 in pids else set()

    database = FakeDatabase(pending=True, holders=[API], open_by_poll=open_by_poll)
    _repository(database, FINALIZE_DRAIN_ON).detach_and_drop(PARTITION)
    assert seen == [{4711}]  # only the holders present at the start are polled
    assert _ddl(database) == [FINALIZE, DROP]


def test_on_retries_finalize_when_a_new_holder_timed_it_out():
    database = FakeDatabase(pending=True, finalize=[_lock_timeout()], holders=[[API], [LATE]],
                            open_by_poll=lambda poll, pids: set())
    _repository(database, FINALIZE_DRAIN_ON).detach_and_drop(PARTITION)
    assert _ddl(database) == [FINALIZE, FINALIZE, DROP]


def test_on_bounded_wait_then_clear_failure(caplog):
    # A holder that never ends: the drain stops at the 90 s budget, FINALIZE times out once more, the partition stays
    # pending with one clear line and an alarm detail that names the holder; the next cycle retries.
    database = FakeDatabase(pending=True, finalize=[_lock_timeout()] * 5, holders=[API],
                            open_by_poll=lambda poll, pids: {(4711, "1/4")})
    caplog.set_level(logging.WARNING, logger="realtime.session_archive_repository")
    with pytest.raises(DetachFinalizeBlocked) as raised:
        _repository(database, FINALIZE_DRAIN_ON).detach_and_drop(PARTITION)
    message = str(raised.value)
    assert message == "FINALIZE blocked 90s (1 tries) by pid 4711 realtime-v2-api 90s; next cycle retries"
    assert database.clock == pytest.approx(90.0)
    assert _ddl(database) == [FINALIZE] and database.pending is True
    line = next(record.getMessage() for record in caplog.records
                if record.getMessage().startswith("retention_detach_finalize_blocked"))
    assert '"still_open": [4711]' in line and "next cycle retries" in line


def test_on_finalizes_a_concurrently_whose_second_step_timed_out_in_the_same_cycle():
    database = FakeDatabase(pending=False, concurrently=("second", _lock_timeout()), holders=[API],
                            open_by_poll=lambda poll, pids: set())
    _repository(database, FINALIZE_DRAIN_ON).detach_and_drop(PARTITION)
    assert _ddl(database) == [CONCURRENTLY, FINALIZE, DROP]


def test_on_concurrently_first_step_timeout_is_reported_without_finalize():
    database = FakeDatabase(pending=False, concurrently=("first", _lock_timeout()), holders=[API],
                            open_by_poll=lambda poll, pids: {(4711, "1/4")})
    with pytest.raises(DetachFinalizeBlocked, match="^CONCURRENTLY LockNotAvailable"):
        _repository(database, FINALIZE_DRAIN_ON).detach_and_drop(PARTITION)
    assert _ddl(database) == [CONCURRENTLY]
    assert database.clock <= 0.5  # not pending: no snapshot drain, one look only


@pytest.mark.parametrize("mode", [FINALIZE_DRAIN_RECORD, FINALIZE_DRAIN_ON])
def test_other_errors_are_not_reinterpreted(mode):
    database = FakeDatabase(pending=True, finalize=[psycopg2.errors.InsufficientPrivilege("must be owner")])
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        _repository(database, mode).detach_and_drop(PARTITION)


@pytest.mark.parametrize("mode", [FINALIZE_DRAIN_RECORD, FINALIZE_DRAIN_ON])
def test_catalog_checks_are_unchanged(mode):
    moved = PartitionInfo(PARTITION.relation, PARTITION.name, PARTITION.lower, PARTITION.upper,
                          "FOR VALUES FROM ('2026-10-20') TO ('2026-10-26')", True)
    database = FakeDatabase(pending=True)
    with pytest.raises(RuntimeError, match="bound changed"):
        _repository(database, mode).detach_and_drop(moved)
    assert _ddl(database) == []


# --- PostgreSQL 17 reproduction (opt-in) ---------------------------------------------------------------------------

PG_DSN = os.getenv("R206_MAINT_PG_DSN", "")
requires_pg = pytest.mark.skipif(
    not PG_DSN or getattr(psycopg2.connect, "__name__", "") == "reject_io",
    reason="set R206_MAINT_PG_DSN to a throwaway PostgreSQL 17 (never a live or shared database)")
SCHEMA = "rt_r206_maint"
PG_PARTITION = PartitionInfo(f"{SCHEMA}.flow_clusters", "flow_clusters_p20261019", date(2026, 10, 19),
                             date(2026, 10, 26), BOUND, True)


def _pg(application_name="r206-test"):
    connection = psycopg2.connect(PG_DSN, application_name=application_name)
    connection.autocommit = True
    return connection


def _pg_setup_pending():
    with closing(_pg()) as connection, connection.cursor() as cursor:
        cursor.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; CREATE SCHEMA {SCHEMA}")
        cursor.execute(f"CREATE TABLE {SCHEMA}.flow_clusters (session_date date NOT NULL, v int) "
                       "PARTITION BY RANGE (session_date)")
        cursor.execute(f"CREATE TABLE {SCHEMA}.flow_clusters_p20261019 PARTITION OF {SCHEMA}.flow_clusters {BOUND}")
        cursor.execute(f"CREATE TABLE {SCHEMA}.flow_clusters_p20261026 PARTITION OF {SCHEMA}.flow_clusters "
                       "FOR VALUES FROM ('2026-10-26') TO ('2026-11-02')")
        cursor.execute(f"INSERT INTO {SCHEMA}.flow_clusters VALUES ('2026-10-20', 1), ('2026-10-27', 2)")
        cursor.execute(f"CREATE TABLE {SCHEMA}.unrelated (x int)")
    # Dec 1 20:34: CONCURRENTLY's second step timed out on a locker of the parent -> "detach pending".
    with closing(_pg("parent-locker")) as locker, closing(_pg()) as detacher:
        locker.autocommit = False
        locker.cursor().execute(f"SELECT count(*) FROM {SCHEMA}.flow_clusters")
        with detacher.cursor() as cursor, pytest.raises(psycopg2.errors.LockNotAvailable):
            cursor.execute("SET lock_timeout = '1s'")
            cursor.execute(f"ALTER TABLE {SCHEMA}.flow_clusters DETACH PARTITION "
                           f"{SCHEMA}.flow_clusters_p20261019 CONCURRENTLY")
    with closing(_pg()) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT i.inhdetachpending FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                       "WHERE c.relname = 'flow_clusters_p20261019'")
        assert cursor.fetchone() == (True,)


def _hold_unrelated_snapshot(seconds, application_name="other-service-rr"):
    """Another service's REPEATABLE READ read of an unrelated table, open for `seconds`."""
    holder = _pg(application_name)
    holder.autocommit = False
    holder.set_session(isolation_level="REPEATABLE READ", readonly=True)
    holder.cursor().execute(f"SELECT count(*) FROM {SCHEMA}.unrelated")
    timer = threading.Timer(seconds, holder.close)
    timer.start()
    return timer


def _detached():
    with closing(_pg()) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM pg_class WHERE relname = 'flow_clusters_p20261019'")
        return cursor.fetchone()[0] == 0


@requires_pg
def test_pg_retention_itself_does_not_block_finalize():
    from scripts.run_realtime_v2_retention_service import retention_leadership

    _pg_setup_pending()
    with retention_leadership(lambda: _pg("retention-leadership")):  # the service's session lock stays open
        started = time.monotonic()
        PostgresSessionArchiveRepository(lambda: _pg("retention-admin")).detach_and_drop(PG_PARTITION)
    assert time.monotonic() - started < 2 and _detached()


@requires_pg
def test_pg_off_fails_on_an_unrelated_snapshot_like_dec2():
    _pg_setup_pending()
    timer = _hold_unrelated_snapshot(14)
    try:
        started = time.monotonic()
        with pytest.raises(psycopg2.errors.LockNotAvailable):
            PostgresSessionArchiveRepository(lambda: _pg("retention-admin")).detach_and_drop(PG_PARTITION)
        assert 9.5 < time.monotonic() - started < 13
        assert not _detached()
    finally:
        timer.cancel()
        timer.function()


@requires_pg
def test_pg_on_waits_without_locks_then_finalizes():
    _pg_setup_pending()
    timer = _hold_unrelated_snapshot(3)
    try:
        started = time.monotonic()
        PostgresSessionArchiveRepository(lambda: _pg("retention-admin"),
                                         finalize_drain=FINALIZE_DRAIN_ON).detach_and_drop(PG_PARTITION)
        assert 2.5 < time.monotonic() - started < 8 and _detached()
    finally:
        timer.cancel()
        timer.function()


@requires_pg
def test_pg_on_bounded_when_a_holder_stays():
    _pg_setup_pending()
    timer = _hold_unrelated_snapshot(30, "stuck-report")
    try:
        repository = PostgresSessionArchiveRepository(lambda: _pg("retention-admin"), finalize_drain=FINALIZE_DRAIN_ON,
                                                      drain_budget_seconds=4)
        started = time.monotonic()
        with pytest.raises(DetachFinalizeBlocked, match="stuck-report"):
            repository.detach_and_drop(PG_PARTITION)
        assert time.monotonic() - started < 4 + 10 + 3 and not _detached()
    finally:
        timer.cancel()
        timer.function()
    # the next cycle, once the holder has gone, finishes it
    PostgresSessionArchiveRepository(lambda: _pg("retention-admin"),
                                     finalize_drain=FINALIZE_DRAIN_ON).detach_and_drop(PG_PARTITION)
    assert _detached()


@requires_pg
def test_pg_record_names_the_holder_and_keeps_the_base_outcome():
    _pg_setup_pending()
    timer = _hold_unrelated_snapshot(12, "long-rr-read")
    try:
        with pytest.raises(DetachFinalizeBlocked, match="long-rr-read") as raised:
            PostgresSessionArchiveRepository(lambda: _pg("retention-admin"),
                                             finalize_drain=FINALIZE_DRAIN_RECORD).detach_and_drop(PG_PARTITION)
        assert "drained after" in str(raised.value) and not _detached()
    finally:
        timer.cancel()
        timer.function()
