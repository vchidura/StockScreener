"""r207 small [1] (Dec 3 14:33:02 UTC): the Options lifecycle exited on a psycopg2 SerializationFailure ("canceled on
identification as a pivot") inside the session activation's SERIALIZABLE prerequisites transaction, while it read the
Equity bar history (`load_equity_history_cursor` <- `_load_bars_and_metrics` <- `load_opening_reference_inputs_cursor`
<- `_activate_session`). Docker restarted it and the same activation succeeded 4 s later.

These tests run the retry through the real `V2ConnectionProvider.transaction` (commit on success, rollback on any
error, a failed COMMIT included) over a fake pool / connection that raises the conflict 1, 2 or 3+ times:
- the whole transaction is rolled back and run again from its first statement (never continued half-written);
- one log line per retry names the SQLSTATE; RECOVERED / RETRY_EXHAUSTED faults as `retry_transient` reports them;
- 40001 and 40P01 are retried, anything else (other SQLSTATEs, ValueError, preparation outcomes) is raised at once;
- no retry once the session's hard stop has passed;
- the success path runs the transaction once with the same inputs (byte-identical statements);
- the lifecycle's completion transaction gets the same bounded retry.
"""
from __future__ import annotations

import inspect
import logging
from datetime import date, datetime, timedelta, timezone
from uuid import UUID

import psycopg2.errors
import pytest

import realtime.advanced_options_automatic_preparation as preparation
import realtime.advanced_options_lifecycle as lifecycle
from realtime.advanced_options_automatic_preparation import PostgresAutomaticOptionsPreparationExecutor
from realtime.advanced_options_lifecycle import (
    AdvancedOptionsPreparationClaim,
    AdvancedOptionsPreparationRetryable,
    AdvancedOptionsStageResult,
)
from realtime.database_access_v2 import APP_ROLE, OWNER_POOL, V2AccessConfig, V2ConnectionProvider

UTC = timezone.utc
SESSION = date(2026, 12, 3)
NOW = datetime(2026, 12, 3, 14, 32, 55, tzinfo=UTC)
HARD_STOP = datetime(2026, 12, 3, 21, 5, tzinfo=UTC)
BARS_READ = "SELECT bar FROM rt.equity_minute_bars"


class _SerializationFailure(psycopg2.errors.SerializationFailure):
    pgcode = "40001"


class _Deadlock(psycopg2.errors.DeadlockDetected):
    pgcode = "40P01"


class _StatementTimeout(psycopg2.errors.QueryCanceled):
    pgcode = "57014"


def _pivot():
    return _SerializationFailure(
        "could not serialize access due to read/write dependencies among transactions\n"
        "DETAIL:  Reason code: Canceled on identification as a pivot, during conflict out checking."
    )


class _Cursor:
    def __init__(self, connection):
        self._connection = connection

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, statement, parameters=None):
        statement = str(statement)
        self._connection.log.append(("execute", self._connection.transaction, statement))
        if statement == BARS_READ and self._connection.read_failures:
            raise self._connection.read_failures.pop(0)

    def fetchone(self):
        return None


class _Connection:
    """One pooled connection: statements, commits and rollbacks are logged per transaction number."""

    def __init__(self, read_failures=(), commit_failures=()):
        self.closed = 0
        self.transaction = 1
        self.read_failures = list(read_failures)
        self.commit_failures = list(commit_failures)
        self.log = []

    def cursor(self, cursor_factory=None):
        return _Cursor(self)

    def commit(self):
        if self.commit_failures:
            error = self.commit_failures.pop(0)
            self.log.append(("commit-failed", self.transaction, type(error).__name__))
            raise error
        self.log.append(("commit", self.transaction, None))
        self.transaction += 1

    def rollback(self):
        self.log.append(("rollback", self.transaction, None))
        self.transaction += 1

    def outcomes(self):
        return [entry[0] for entry in self.log if entry[0] != "execute"]

    def statements(self, transaction):
        return [entry[2] for entry in self.log if entry[0] == "execute" and entry[1] == transaction]


class _Pool:
    def __init__(self, connection):
        self.connection = connection

    def getconn(self):
        return self.connection

    def putconn(self, connection, close=False):
        assert connection is self.connection


def _provider(connection):
    return V2ConnectionProvider({OWNER_POOL: _Pool(connection)}, V2AccessConfig())


def _claim(stage="SESSION_ACTIVATION"):
    return AdvancedOptionsPreparationClaim(
        revision_id=UUID(int=7),
        intent_id=UUID(int=8),
        session_date=SESSION,
        ticker="SPY",
        stage=stage,
        stage_order=50,
        attempt=1,
        owner_id=UUID(int=9),
        owner_epoch=3,
        lease_until=NOW + timedelta(seconds=60),
        watermark={},
        prior_evidence={},
        option_underlyings=("SPY",),
        desired_snapshot_sha256="a" * 64,
        desired_cohort_id=UUID(int=10),
        source_equity_cohort_id=UUID(int=11),
    )


INPUTS = dict(
    admission="admission",
    readiness="readiness",
    options_cohort_id=UUID(int=12),
    prepared_at=NOW - timedelta(minutes=3),
    reference_known_at=NOW,
    hard_stop=HARD_STOP,
    authorization_reference="advanced-realtime-v3:rev",
    capture={"captured_at_utc": NOW.isoformat()},
)


def _executor(connection, monkeypatch, clock=lambda: NOW):
    """The real retry wrapper over a stand-in for the prerequisites transaction body: the same transaction shape
    (SERIALIZABLE, a write, then the Equity bar history read where Dec 3 failed)."""
    executor = object.__new__(PostgresAutomaticOptionsPreparationExecutor)
    executor._provider = _provider(connection)
    executor._clock = clock
    calls = []

    def once(self, claim, **inputs):
        calls.append((claim, inputs))
        with self._provider.transaction(APP_ROLE, isolation_level="SERIALIZABLE") as unit:
            unit.cursor.execute("INSERT INTO rt.capability_profiles ... ON CONFLICT (profile_id) DO NOTHING")
            unit.cursor.execute(BARS_READ)
            unit.cursor.execute("INSERT INTO rt.advanced_options_reference_session_freezes ...")
        return ("plan", "history_binding", "history_evidence", "reference")

    monkeypatch.setattr(PostgresAutomaticOptionsPreparationExecutor, "_persist_session_prerequisites_once", once)
    waits = []
    monkeypatch.setattr(preparation, "_activation_conflict_wait", waits.append)
    return executor, calls, waits


def _retry_lines(caplog):
    return [record.getMessage() for record in caplog.records if "advanced_options_activation_retry" in record.getMessage()]


def _faults(capsys):
    return [line for line in capsys.readouterr().err.splitlines() if line.startswith("FAULT ")]


TRANSACTION = [
    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ WRITE",
    "SELECT set_config('statement_timeout', %s, true)",
    "INSERT INTO rt.capability_profiles ... ON CONFLICT (profile_id) DO NOTHING",
    BARS_READ,
    "INSERT INTO rt.advanced_options_reference_session_freezes ...",
]


def test_a_first_attempt_success_runs_the_transaction_once(monkeypatch, caplog, capsys):
    connection = _Connection()
    executor, calls, waits = _executor(connection, monkeypatch)
    with caplog.at_level(logging.WARNING):
        result = executor._persist_session_prerequisites(_claim(), **INPUTS)
    assert result == ("plan", "history_binding", "history_evidence", "reference")
    assert connection.outcomes() == ["commit"]
    assert connection.statements(1) == TRANSACTION
    assert len(calls) == 1 and calls[0][1] == INPUTS
    assert waits == [] and _retry_lines(caplog) == [] and _faults(capsys) == []


def test_one_pivot_conflict_rolls_back_and_runs_the_whole_transaction_again(monkeypatch, caplog, capsys):
    connection = _Connection(read_failures=[_pivot()])
    executor, calls, waits = _executor(connection, monkeypatch)
    with caplog.at_level(logging.WARNING):
        result = executor._persist_session_prerequisites(_claim(), **INPUTS)
    assert result[0] == "plan"
    assert connection.outcomes() == ["rollback", "commit"]
    # attempt 1 stopped at the read and was rolled back (its write never committed); attempt 2 ran from the start
    assert connection.statements(1) == TRANSACTION[:4]
    assert connection.statements(2) == TRANSACTION
    assert [inputs for _claim_value, inputs in calls] == [INPUTS, INPUTS]
    assert waits == [0.25]
    (line,) = _retry_lines(caplog)
    assert "unit=session-prerequisites" in line and "attempt=1/3" in line and "sqlstate=40001" in line
    assert "session=2026-12-03" in line
    (fault,) = _faults(capsys)
    assert '"severity": "RECOVERED"' in fault and "SerializationFailure:40001" in fault


def test_two_conflicts_then_success(monkeypatch, caplog, capsys):
    connection = _Connection(read_failures=[_pivot(), _Deadlock("deadlock detected")])
    executor, calls, waits = _executor(connection, monkeypatch)
    with caplog.at_level(logging.WARNING):
        executor._persist_session_prerequisites(_claim(), **INPUTS)
    assert connection.outcomes() == ["rollback", "rollback", "commit"]
    assert len(calls) == 3 and waits == [0.25, 0.5]
    lines = _retry_lines(caplog)
    assert ["sqlstate=40001" in lines[0], "sqlstate=40P01" in lines[1]] == [True, True]
    assert "attempt=2/3" in lines[1]
    assert '"severity": "RECOVERED"' in _faults(capsys)[0]


def test_three_conflicts_raise_the_last_as_today(monkeypatch, caplog, capsys):
    failures = [_pivot(), _pivot(), _pivot(), _pivot()]
    connection = _Connection(read_failures=failures)
    executor, calls, waits = _executor(connection, monkeypatch)
    with caplog.at_level(logging.WARNING), pytest.raises(psycopg2.errors.SerializationFailure):
        executor._persist_session_prerequisites(_claim(), **INPUTS)
    assert connection.outcomes() == ["rollback", "rollback", "rollback"]
    assert len(calls) == 3 and waits == [0.25, 0.5]
    assert len(_retry_lines(caplog)) == 2  # one per retry; the last failure is raised (and reported as a fault)
    (fault,) = _faults(capsys)
    assert '"kind": "RETRY_EXHAUSTED"' in fault and '"severity": "FATAL"' in fault
    assert len(connection.read_failures) == 1  # never a fourth attempt


def test_a_conflict_at_commit_is_rolled_back_and_retried(monkeypatch, caplog):
    connection = _Connection(commit_failures=[_pivot()])
    executor, calls, waits = _executor(connection, monkeypatch)
    with caplog.at_level(logging.WARNING):
        executor._persist_session_prerequisites(_claim(), **INPUTS)
    assert connection.outcomes() == ["commit-failed", "rollback", "commit"]
    assert connection.statements(1) == TRANSACTION and connection.statements(2) == TRANSACTION
    assert len(_retry_lines(caplog)) == 1


@pytest.mark.parametrize(
    "error",
    [
        _StatementTimeout("canceling statement due to statement timeout"),
        psycopg2.errors.UniqueViolation("duplicate key"),
        ValueError("opening reference inputs rejected"),
        AdvancedOptionsPreparationRetryable("opening reference inputs unavailable: SPY"),
        psycopg2.OperationalError("server closed the connection unexpectedly"),
    ],
)
def test_other_errors_are_raised_at_once(monkeypatch, caplog, capsys, error):
    connection = _Connection(read_failures=[error])
    executor, calls, waits = _executor(connection, monkeypatch)
    with caplog.at_level(logging.WARNING), pytest.raises(type(error)):
        executor._persist_session_prerequisites(_claim(), **INPUTS)
    assert connection.outcomes() == ["rollback"]
    assert len(calls) == 1 and waits == [] and _retry_lines(caplog) == [] and _faults(capsys) == []


def test_no_retry_after_the_hard_stop(monkeypatch, caplog):
    connection = _Connection(read_failures=[_pivot()])
    executor, calls, waits = _executor(connection, monkeypatch, clock=lambda: HARD_STOP)
    with caplog.at_level(logging.WARNING), pytest.raises(psycopg2.errors.SerializationFailure):
        executor._persist_session_prerequisites(_claim(), **INPUTS)
    assert len(calls) == 1 and waits == [] and _retry_lines(caplog) == []


def test_the_backoff_is_jittered_and_short(monkeypatch):
    slept = []
    monkeypatch.setattr(preparation.time, "sleep", slept.append)
    monkeypatch.setattr(preparation.random, "uniform", lambda low, high: high)
    preparation._activation_conflict_wait(0.5)
    monkeypatch.setattr(preparation.random, "uniform", lambda low, high: low)
    preparation._activation_conflict_wait(0.5)
    assert slept == [0.75, 0.25]
    # worst case over the 3 attempts: 0.25 * 1.5 + 0.5 * 1.5 s of waiting
    assert preparation.ACTIVATION_CONFLICT_ATTEMPTS == 3
    assert preparation.ACTIVATION_CONFLICT_SQLSTATES == frozenset({"40001", "40P01"})


def test_activation_calls_the_retrying_wrapper_and_the_body_keeps_one_transaction():
    activate = inspect.getsource(PostgresAutomaticOptionsPreparationExecutor._activate_session)
    assert "self._persist_session_prerequisites(" in activate
    assert "_persist_session_prerequisites_once" not in activate
    body = inspect.getsource(PostgresAutomaticOptionsPreparationExecutor._persist_session_prerequisites_once)
    assert body.count("self._provider.transaction(") == 1
    assert 'isolation_level="SERIALIZABLE"' in body


# --- the lifecycle's completion transaction ------------------------------------------------------------------------


class _Heartbeat:
    lost = False

    def close(self):
        pass


class _Executor:
    def provider_budget(self, claim):
        return None

    def execute(self, claim, *, provider_request_ids):
        return AdvancedOptionsStageResult(
            watermark={"session_binding_id": "b"},
            evidence={"status": "ACTIVE"},
            session_binding_id=UUID(int=99),
        )


def _finish(monkeypatch, failures):
    connection = _Connection()
    completions = []

    def complete(cursor, claim, result, *, provider_request_ids, completed_at):
        completions.append(completed_at)
        cursor.execute("UPDATE rt.advanced_options_preparation_work SET status='COMPLETE' ...")
        if failures:
            raise failures.pop(0)

    monkeypatch.setattr(lifecycle, "complete_advanced_options_preparation_cursor", complete)
    monkeypatch.setattr(lifecycle, "wake_dependents_after_completion", lambda *args, **kwargs: None)
    waits = []
    monkeypatch.setattr(lifecycle, "retry_transient", _no_sleep_retry(waits))
    report = lambda: lifecycle._finish_claimed_preparation(  # noqa: E731
        _provider(connection), _Executor(), _claim(), _Heartbeat(), checked=NOW, clock=lambda: NOW
    )
    return connection, completions, waits, report


def _no_sleep_retry(waits):
    original = lifecycle.retry_transient

    def wrapper(operation, **kwargs):
        kwargs["wait"] = waits.append
        return original(operation, **kwargs)

    return wrapper


def test_completion_conflict_is_retried_with_the_same_completion_time(monkeypatch, caplog):
    connection, completions, waits, run = _finish(monkeypatch, [_pivot(), _Deadlock("deadlock detected")])
    with caplog.at_level(logging.WARNING):
        report = run()
    assert report["status"] == "COMPLETE" and report["session_binding_id"] == str(UUID(int=99))
    # reservation (no budget: commits empty) + 2 rolled-back completions + the committed one
    assert connection.outcomes() == ["commit", "rollback", "rollback", "commit"]
    assert completions == [NOW, NOW, NOW] and waits == [0.1, 0.2]
    lines = [r.getMessage() for r in caplog.records if "advanced_options_preparation_retry" in r.getMessage()]
    assert len(lines) == 2 and "unit=completion" in lines[0] and "sqlstate=40001" in lines[0]
    assert "sqlstate=40P01" in lines[1] and "stage=SESSION_ACTIVATION" in lines[1]


def test_completion_three_conflicts_raise(monkeypatch):
    connection, completions, waits, run = _finish(monkeypatch, [_pivot(), _pivot(), _pivot()])
    with pytest.raises(psycopg2.errors.SerializationFailure):
        run()
    assert len(completions) == 3 and connection.outcomes() == ["commit", "rollback", "rollback", "rollback"]


def test_completion_lost_fence_is_raised_at_once(monkeypatch):
    connection, completions, waits, run = _finish(
        monkeypatch, [ValueError("Options preparation completion lost its fence")])
    with pytest.raises(ValueError, match="lost its fence"):
        run()
    assert len(completions) == 1 and waits == []


def test_completion_success_is_one_transaction(monkeypatch, caplog):
    connection, completions, waits, run = _finish(monkeypatch, [])
    with caplog.at_level(logging.WARNING):
        assert run()["status"] == "COMPLETE"
    assert connection.outcomes() == ["commit", "commit"] and completions == [NOW] and waits == []
    assert not [r for r in caplog.records if "advanced_options_preparation_retry" in r.getMessage()]
