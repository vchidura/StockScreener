"""r207 iso2 E12: one member's internal preparation error no longer ends the Advanced Equity preparation role.

Before: a ValueError (or TypeError / ArithmeticError / LookupError) from `_derive`, `_warmup`, the source, the one-time
bootstrap history or the chunk completion escaped `AdvancedEquityPreparationResident.run_once`, the role ended, and the
restarted role claimed the same row again after its lease (no attempt cap): preparation and the idle-slot refreshes
stalled. Now (REALTIME_V2_TICKER_SET_ASIDE=ON) the row retries with INTERNAL:<type> through
`retry_equity_preparation_work_cursor` (its backoff and member budget), one EQUITY_TICKER_SET_ASIDE line and one
ITEM_REJECTED fault after the write; unset / OFF preserve r208 and RECORD previews; the third consecutive internal
failure is terminal.
"""
from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_equity_preparation as preparation
import realtime.equity_ticker_set_aside as rule
from realtime.advanced_equity_lifecycle import AdvancedEquityLifecyclePhase
from realtime.advanced_equity_preparation import (
    AdvancedEquityPreparationResident,
    EquityPreparationChunk,
    EquityPreparationClaim,
    EquityPreparationSourceError,
    EquityPreparationStage,
)
from realtime.advanced_realtime_desired_state import DesiredMemberKind

UTC = timezone.utc
NOW = datetime(2026, 12, 4, 2, 0, tzinfo=UTC)
SWITCH = "REALTIME_V2_TICKER_SET_ASIDE"


def _claim(ticker="AMT", stage=EquityPreparationStage.NATIVE_INTRADAY, failure_streak=0, source_lineage=None):
    return EquityPreparationClaim(
        revision_id=UUID(int=1), intent_id=UUID(int=6), security_id=UUID(int=2), member_kind=DesiredMemberKind.EQUITY,
        ticker=ticker, stage=stage, stage_order=30, target={}, watermark={}, coverage={"available_intervals": {}},
        attempts=3, failure_streak=failure_streak, lease_owner=UUID(int=3), lease_epoch=1,
        lease_until=NOW + timedelta(minutes=5),
        source_cohort_id=UUID(int=4), instrument_id=10,
        source_lineage={} if source_lineage is None else source_lineage,
    )


class _Cursor:
    def __init__(self, members, failed=0):
        self.members, self.failed, self.statements = members, failed, []

    def execute(self, statement, parameters=()):
        self.statements.append((statement, parameters))

    def fetchone(self):
        # r209 review fix: the valve's durable count of the OTHER members already set aside for an internal error.
        if "internal_error_consecutive" in self.statements[-1][0]:
            return (self.failed,)
        return (self.members,)


@pytest.fixture
def harness(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    monkeypatch.setenv(SWITCH, "ON")
    rule._PREPARATION_FAILED.clear()
    faults, retries, completions, failures = [], [], [], []
    monkeypatch.setattr("realtime.fault_journal.emit_fault", lambda **fields: faults.append(fields))
    state = SimpleNamespace(claim=_claim(), members=147, failed=0, reservations=("r1", "r2"), faults=faults, retries=retries,
                            completions=completions, retry_error=None, complete_error=None)
    monkeypatch.setattr(preparation, "advanced_equity_live_priority_cursor", lambda *_a, **_k: False)
    monkeypatch.setattr(preparation, "claim_equity_preparation_work_cursor", lambda *_a, **_k: state.claim)
    monkeypatch.setattr(preparation, "reserve_equity_preparation_provider_requests_cursor",
                        lambda *_a, **_k: state.reservations)

    def retry(cursor, claim, **scope):
        if state.retry_error is not None:
            raise state.retry_error
        retries.append((claim.ticker, scope))
        return NOW + timedelta(seconds=60), None

    def complete(cursor, request, chunk):
        if state.complete_error is not None:
            raise state.complete_error
        completions.append((request.claim.ticker, chunk))
        return None

    monkeypatch.setattr(preparation, "retry_equity_preparation_work_cursor", retry)
    monkeypatch.setattr(preparation, "complete_equity_preparation_chunk_cursor", complete)
    monkeypatch.setattr(
        preparation,
        "fail_equity_preparation_work_cursor",
        lambda _cursor, claim, **scope: failures.append((claim.ticker, scope)) or "ACTIVATION_PENDING",
    )

    @contextmanager
    def transaction(*_args, **_kwargs):
        yield SimpleNamespace(cursor=_Cursor(state.members, state.failed))

    def resident(source, bootstrap=None):
        value = AdvancedEquityPreparationResident(
            SimpleNamespace(transaction=transaction), source, owner_id=UUID(int=5), clock=lambda: NOW,
            bootstrap_history=bootstrap, bootstrap_revision_id=None if bootstrap is None else UUID(int=1),
            ticker_rename_history=False,
        )
        value.planner = SimpleNamespace(plan=lambda **_k: SimpleNamespace(phase=AdvancedEquityLifecyclePhase.IDLE))
        return value

    state.resident, state.failures = resident, failures
    return state


def _raising(error):
    def fetch(_request):
        raise error

    return SimpleNamespace(fetch=fetch)


def _chunk(provider_requests=1, response_bytes=100):
    return EquityPreparationChunk(
        stage=EquityPreparationStage.NATIVE_INTRADAY, watermark_after={}, coverage_after={}, source_lineage={},
        complete=True, provider_requests=provider_requests, response_bytes=response_bytes,
    )


def _lines(capsys):
    return [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().out.splitlines()
            if line.startswith("EQUITY_TICKER_SET_ASIDE ")]


def test_an_internal_source_error_retries_the_row_with_its_type(harness, capsys):
    result = harness.resident(_raising(ValueError("bad provider row for AMT"))).run_once()
    assert result.status == "RETRY" and result.reason == "INTERNAL:ValueError" and result.ticker == "AMT"
    assert result.next_retry_at == NOW + timedelta(seconds=60)
    ((ticker, scope),) = harness.retries
    assert ticker == "AMT" and scope["reason"] == "INTERNAL:ValueError"
    assert scope["provider_requests"] == 2 and scope["response_bytes"] == 0          # reservations settled as used
    assert scope["provider_reservations"] == ("r1", "r2") and scope["checked_at"] == NOW
    assert scope["internal_error_count"] == 1
    (line,) = _lines(capsys)
    assert line["action"] == "RETRY" and line["stage"] == "EQUITY_PREPARATION"
    assert line["preparation_stage"] == "NATIVE_INTRADAY" and line["members"] == 147 and line["systemic_limit"] == 29
    assert line["items"] == [{"ticker": "AMT", "reason_code": "INTERNAL:ValueError", "attempts": 3,
                              "error_type": "ValueError", "error": "bad provider row for AMT"}]
    assert [(fault["kind"], fault["severity"]) for fault in harness.faults] == [("ITEM_REJECTED", "DEGRADED")]


def test_off_raises_as_before(harness, monkeypatch, capsys):
    monkeypatch.setenv(SWITCH, "OFF")
    with pytest.raises(ValueError, match="bad provider row"):
        harness.resident(_raising(ValueError("bad provider row"))).run_once()
    assert harness.retries == [] and _lines(capsys) == [] and harness.faults == []


def test_unset_is_silent_r208_and_record_only_previews(harness, monkeypatch, capsys):
    monkeypatch.delenv(SWITCH)
    with pytest.raises(ValueError, match="bad provider row"):
        harness.resident(_raising(ValueError("bad provider row"))).run_once()
    assert harness.retries == [] and harness.failures == [] and harness.faults == []
    assert _lines(capsys) == []
    monkeypatch.setenv(SWITCH, "RECORD")
    with pytest.raises(ValueError, match="bad provider row"):
        harness.resident(_raising(ValueError("bad provider row"))).run_once()
    (line,) = _lines(capsys)
    assert line["mode"] == "RECORD" and line["action"] == "WOULD_RETRY"


def test_type_arithmetic_and_lookup_errors_are_one_member_errors(harness):
    for error in (TypeError("t"), ZeroDivisionError("z"), KeyError("target_intervals"), IndexError("i")):
        result = harness.resident(_raising(error)).run_once()
        assert result.status == "RETRY" and result.reason == f"INTERNAL:{type(error).__name__}"


def test_provider_database_and_lease_errors_keep_their_handling(harness):
    result = harness.resident(_raising(EquityPreparationSourceError("HTTP_500"))).run_once()
    assert result.status == "RETRY" and result.reason == "HTTP_500"                   # the provider path, unchanged
    with pytest.raises(RuntimeError, match="lost"):
        harness.resident(_raising(RuntimeError("lease lost"))).run_once()


def test_a_completion_error_settles_the_chunks_requests(harness):
    harness.complete_error = ValueError("chunk coverage does not match")
    result = harness.resident(SimpleNamespace(fetch=lambda _request: _chunk(1, 100))).run_once()
    assert result.status == "RETRY" and result.reason == "INTERNAL:ValueError"
    ((_ticker, scope),) = harness.retries
    assert scope["provider_requests"] == 1 and scope["response_bytes"] == 100


def test_a_bootstrap_history_error_retries_without_reservations(harness):
    def bootstrap(_claim, _checked):
        raise ValueError("stored history does not cover the session")

    result = harness.resident(SimpleNamespace(), bootstrap=bootstrap).run_once()
    assert result.status == "RETRY" and result.reason == "INTERNAL:ValueError"
    ((_ticker, scope),) = harness.retries
    assert scope["provider_reservations"] == () and scope["provider_requests"] == 0


def test_each_claim_is_a_new_preparation_pass(harness, capsys):
    harness.members = 4
    assert harness.resident(_raising(ValueError("a"))).run_once().status == "RETRY"
    harness.claim = _claim("LEN")
    assert harness.resident(_raising(ValueError("b"))).run_once().status == "RETRY"
    actions = [line["action"] for line in _lines(capsys)]
    assert actions == ["RETRY", "RETRY"]
    assert len(harness.retries) == 2


def test_the_third_consecutive_internal_error_is_terminal(harness, capsys):
    harness.claim = _claim(
        failure_streak=9,
        source_lineage={"internal_error_consecutive": 2},
    )
    result = harness.resident(_raising(ValueError("deterministic"))).run_once()
    assert result.status == "FAILED" and result.reason == "INTERNAL_ATTEMPTS_EXHAUSTED:ValueError"
    assert harness.retries == [] and len(harness.failures) == 1
    assert _lines(capsys)[0]["action"] == "FAILED_ATTEMPTS_EXHAUSTED"
    assert harness.faults[0]["recoverable"] is False


def test_provider_failures_do_not_count_toward_the_internal_error_cap(harness):
    harness.claim = _claim(
        failure_streak=8,
        source_lineage={
            "failure": "HTTP_503",
            "failed_at": NOW.isoformat(),
        },
    )
    first = harness.resident(_raising(ValueError("first internal"))).run_once()
    assert first.status == "RETRY"
    assert harness.retries[-1][1]["internal_error_count"] == 1

    harness.claim = _claim(
        failure_streak=9,
        source_lineage={"internal_error_consecutive": 1},
    )
    second = harness.resident(_raising(ValueError("second internal"))).run_once()
    assert second.status == "RETRY"
    assert harness.retries[-1][1]["internal_error_count"] == 2

    harness.claim = _claim(
        failure_streak=10,
        source_lineage={"internal_error_consecutive": 2},
    )
    third = harness.resident(_raising(ValueError("third internal"))).run_once()
    assert third.status == "FAILED"


def test_terminal_internal_failure_is_fenced_and_marks_readiness(monkeypatch):
    executed, readiness = [], []

    class Cursor:
        rowcount = 1

        def execute(self, statement, parameters=()):
            executed.append((statement, parameters))

    monkeypatch.setattr(preparation, "_verify_running_claim_cursor", lambda *_a: None)
    monkeypatch.setattr(preparation, "reconcile_equity_preparation_provider_requests_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(
        preparation,
        "set_desired_member_preparation_cursor",
        lambda *_a, **scope: readiness.append(scope),
    )
    result = preparation.fail_equity_preparation_work_cursor(
        Cursor(),
        _claim(failure_streak=2),
        checked_at=NOW,
        reason="INTERNAL_ATTEMPTS_EXHAUSTED:ValueError",
        internal_error_count=3,
    )
    assert result == "ACTIVATION_PENDING"
    assert "status='FAILED'" in executed[0][0]
    assert "status='RUNNING' AND lease_owner=%s AND lease_epoch=%s" in executed[0][0]
    assert readiness[0]["status"].value == "FAILED"


def test_a_retry_that_cannot_be_recorded_raises_without_a_false_retry_line(harness, capsys):
    harness.retry_error = RuntimeError("Advanced Equity preparation retry lost its lease")
    with pytest.raises(ValueError, match="bad"):
        harness.resident(_raising(ValueError("bad"))).run_once()
    assert _lines(capsys) == [] and harness.faults == []


def test_the_member_progressing_again_is_reported_recovered_once(harness):
    harness.resident(_raising(ValueError("bad"))).run_once()
    result = harness.resident(SimpleNamespace(fetch=lambda _request: _chunk())).run_once()
    assert result.status == "COMPLETE"
    harness.resident(SimpleNamespace(fetch=lambda _request: _chunk())).run_once()
    assert [fault["kind"] for fault in harness.faults] == ["ITEM_REJECTED", "MEMBER_RECOVERED"]


def test_a_clean_pass_is_unchanged_and_silent(harness, capsys):
    result = harness.resident(SimpleNamespace(fetch=lambda _request: _chunk())).run_once()
    assert result.status == "COMPLETE" and harness.retries == [] and len(harness.completions) == 1
    assert _lines(capsys) == [] and harness.faults == []


def test_the_valve_trips_when_many_members_already_failed_internally(harness, capsys):
    """r209 review fix: a systemic bug hitting many members raises as before instead of marking every member FAILED.
    147 members: limit 29. 28 others already set aside + this one = 29 (isolated); 29 others + this one = 30 (raised)."""
    harness.failed = 28
    assert harness.resident(_raising(ValueError("one more"))).run_once().status == "RETRY"
    harness.failed = 29
    with pytest.raises(ValueError, match="systemic"):
        harness.resident(_raising(ValueError("systemic"))).run_once()
    lines = _lines(capsys)
    assert [line["action"] for line in lines] == ["RETRY", "SYSTEMIC_REFUSED"]
    assert lines[1]["failed_members"] == 30 and lines[1]["systemic_limit"] == 29
    assert len(harness.retries) == 1 and harness.failures == []
    assert any(fault["kind"] == "TICKER_SET_ASIDE_SYSTEMIC" for fault in harness.faults)


def test_the_valve_counts_other_members_durably(harness):
    """The count statement excludes this member and completed rows, and reads the internal-error marker."""
    statements = []

    @contextmanager
    def transaction(*_args, **_kwargs):
        cursor = _Cursor(harness.members, 0)
        yield SimpleNamespace(cursor=cursor)
        statements.extend(cursor.statements)

    resident = harness.resident(_raising(ValueError("x")))
    resident.provider = SimpleNamespace(transaction=transaction)
    assert resident.run_once().status == "RETRY"
    counted = [(sql, args) for sql, args in statements if "internal_error_consecutive" in sql]
    assert len(counted) == 1
    sql, args = counted[0]
    assert "ticker<>%s" in sql and "status<>'COMPLETE'" in sql and args == (str(UUID(int=1)), "AMT")


def test_valve_rule_counts_failed_members():
    assert rule.preparation_set_aside(revision_id=1, stage="S", ticker="A", error=ValueError("x"), member_count=147,
                                      failed_members=29, environ={SWITCH: "ON"})
    assert not rule.preparation_set_aside(revision_id=1, stage="S", ticker="A", error=ValueError("x"),
                                          member_count=147, failed_members=30, environ={SWITCH: "ON"})
