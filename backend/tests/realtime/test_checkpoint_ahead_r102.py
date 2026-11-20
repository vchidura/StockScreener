"""G102 R102 (Nov 19): a window whose resident consumer is already past its planned offset ends at once (ON only).

Nov 19 E:18:00 (window d6bc781e): completions at 19,724,996 (the journal's barrier for 18:05:00), the market-state
checkpoint and option heads past it at the rolling check; the window deferred to its 18:10:00 deadline and held both
consumers there, so E:18:05 ran 257 s after its release."""
from __future__ import annotations

import inspect
import json
import threading
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from realtime import advanced_options_p8_production as production
from realtime.advanced_options_checkpoint_ahead import (
    CHECKPOINT_AHEAD_SETTING,
    CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW,
    checkpoint_ahead_ends_window,
    checkpoint_ahead_mode,
)
from realtime.advanced_options_control_plane import CANONICAL_MARKET_STATE_OWNER
from realtime.advanced_options_mark_producer import (
    AdvancedOptionsMarkEvidence,
    AdvancedOptionsMarkPreflight,
    AdvancedOptionsMarkPreflightBlocked,
    AdvancedOptionsMarkStatus,
)
from realtime.advanced_options_rolling_producer import (
    AdvancedOptionsRollingPreflightBlocked,
    RollingProducerStatus,
    _checkpoints,
    _result,
)
from realtime.option_source_flow import CANONICAL_OPTION_FLOW_OWNER
from tests.realtime import test_advanced_options_rolling_producer as producer
from tests.realtime.test_advanced_options_window_tolerance import _window_role

UTC = timezone.utc
MISMATCH = "CONSUMER_CHECKPOINT_OFFSET_MISMATCH"
AHEAD = CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW
# The Nov 19 E:18:00 offsets: normalized barrier and raw barrier (flow checkpoint).
MARKET_OFFSET = 19_724_996
FLOW_OFFSET = 11_330_748


def _set_mode(monkeypatch, mode):
    if mode is None:
        monkeypatch.delenv(CHECKPOINT_AHEAD_SETTING, raising=False)
    else:
        monkeypatch.setenv(CHECKPOINT_AHEAD_SETTING, mode)


def _plan():
    return producer._plan(market_state_committed_offset=MARKET_OFFSET, flow_committed_offset=FLOW_OFFSET)


def _rows(plan, *, market=MARKET_OFFSET, flow=FLOW_OFFSET):
    generation = str(plan.source_flow.journal_generation)

    def row(owner, shard_map, offset):
        return {
            "consumer_name": owner,
            "journal_generation": generation,
            "shard_id": 0,
            "shard_map_sha256": shard_map,
            "owner_epoch": 1,
            "committed_offset": offset,
            "checkpoint_id": str(uuid4()),
            "state_hash": "c" * 64,
            "committed_at": plan.known_at + timedelta(seconds=2),
        }

    return (
        row(CANONICAL_MARKET_STATE_OWNER, plan.market_state_shard_map_sha256, market),
        row(CANONICAL_OPTION_FLOW_OWNER, plan.flow_shard_map_sha256, flow),
    )


def _check(plan, rows):
    evidence = []
    digests = _checkpoints(producer._HeadCursor(rows), plan, evidence)
    return digests, evidence, _result(plan, evidence, None)


# --- the switch --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "mode"),
    ((None, "OFF"), ("", "OFF"), ("  ", "OFF"), ("off", "OFF"), ("record", "RECORD"), (" ON ", "ON")),
)
def test_mode_values(raw, mode):
    environ = {} if raw is None else {CHECKPOINT_AHEAD_SETTING: raw}
    assert checkpoint_ahead_mode(environ) == mode


@pytest.mark.parametrize("raw", ("1", "TRUE", "ENABLED", "OFFF"))
def test_an_unknown_value_refuses(raw):
    with pytest.raises(ValueError, match=CHECKPOINT_AHEAD_SETTING):
        checkpoint_ahead_mode({CHECKPOINT_AHEAD_SETTING: raw})


def test_the_window_service_checks_the_switch_at_start():
    from scripts import run_advanced_options_v3_production as script

    assert "checkpoint_ahead_mode()" in inspect.getsource(script)


# --- the rolling check -------------------------------------------------------------


@pytest.mark.parametrize("mode", (None, "OFF"))
def test_off_names_nothing_new(monkeypatch, mode):
    _set_mode(monkeypatch, mode)
    plan = _plan()

    digests, evidence, result = _check(plan, _rows(plan, market=MARKET_OFFSET + 504))

    assert digests is None
    assert result.status is RollingProducerStatus.BLOCKED
    assert result.reason_codes == (MISMATCH,)
    assert [row.reason_codes for row in evidence] == [(MISMATCH,), ()]


@pytest.mark.parametrize("mode", ("RECORD", "ON"))
@pytest.mark.parametrize(("market", "flow", "member"), (
    (MARKET_OFFSET + 504, FLOW_OFFSET, 0),
    (MARKET_OFFSET, FLOW_OFFSET + 1, 1),
))
def test_record_and_on_name_a_consumer_past_the_window(monkeypatch, mode, market, flow, member):
    _set_mode(monkeypatch, mode)
    plan = _plan()

    digests, evidence, result = _check(plan, _rows(plan, market=market, flow=flow))

    assert digests is None
    assert result.reason_codes == (AHEAD, MISMATCH)
    assert evidence[member].reason_codes == (AHEAD, MISMATCH)
    assert evidence[1 - member].reason_codes == ()


@pytest.mark.parametrize("mode", (None, "RECORD", "ON"))
def test_a_consumer_behind_the_window_is_not_named(monkeypatch, mode):
    _set_mode(monkeypatch, mode)
    plan = _plan()

    _digests, _evidence, result = _check(plan, _rows(plan, market=MARKET_OFFSET - 1, flow=FLOW_OFFSET - 7))

    assert result.reason_codes == (MISMATCH,)


def test_a_consumer_at_the_window_is_ready_in_every_mode(monkeypatch):
    plan = _plan()
    rows = _rows(plan)
    outcomes = []
    for mode in (None, "RECORD", "ON"):
        _set_mode(monkeypatch, mode)
        digests, evidence, _result_ = _check(plan, rows)
        outcomes.append((digests, tuple(evidence)))

    assert outcomes[0][0] is not None
    assert outcomes[0] == outcomes[1] == outcomes[2]


def test_ahead_does_not_change_the_off_evidence(monkeypatch):
    plan = _plan()
    rows = _rows(plan, market=MARKET_OFFSET + 504)
    _set_mode(monkeypatch, "OFF")
    _digests, off, off_result = _check(plan, rows)
    _set_mode(monkeypatch, None)
    _digests, unset, unset_result = _check(plan, rows)

    assert off == unset
    assert off_result.preflight_sha256 == unset_result.preflight_sha256


# --- the window loop ---------------------------------------------------------------


def _rolling_blocked(market=MARKET_OFFSET + 504, flow=FLOW_OFFSET):
    plan = _plan()
    _digests, _evidence, result = _check(plan, _rows(plan, market=market, flow=flow))
    return AdvancedOptionsRollingPreflightBlocked(result)


def _mark_blocked():
    return AdvancedOptionsMarkPreflightBlocked(
        AdvancedOptionsMarkPreflight(
            status=AdvancedOptionsMarkStatus.BLOCKED,
            plan_id=uuid4(),
            preflight_sha256="7" * 64,
            marks_sha256="8" * 64,
            marks=(),
            evidence=(
                AdvancedOptionsMarkEvidence(1, "O:SPY", AdvancedOptionsMarkStatus.BLOCKED, "9" * 64, (AHEAD,)),
            ),
        )
    )


def _run(monkeypatch, errors, *, fail_result=None, stop_after=1):
    stopped = threading.Event()
    attempts = []
    failed = []

    def serial(**_kwargs):
        attempts.append(1)
        if len(attempts) >= stop_after:
            stopped.set()
        raise errors[min(len(attempts), len(errors)) - 1]

    def fail(**kwargs):
        failed.append(kwargs)
        stopped.set()
        return fail_result or {"status": "FINISHED", "window_state": "FAILED",
                               "reason_codes": list(kwargs["reason_codes"])}

    monkeypatch.setattr(production, "fail_v3_window_attempt", fail)
    result = _window_role(monkeypatch, serial)(stopped)
    return result, attempts, failed


def test_on_ends_the_window_at_once_and_reports_it(monkeypatch, capsys):
    _set_mode(monkeypatch, "ON")
    error = _rolling_blocked()

    result, attempts, failed = _run(monkeypatch, (error,))

    assert len(attempts) == 1
    assert len(failed) == 1
    assert failed[0]["reason_codes"] == (AHEAD,)
    assert str(failed[0]["window_id"]) == next(iter(result["windows"]))
    window = next(iter(result["windows"].values()))
    assert window["window_state"] == "FAILED"
    assert window["reason_codes"] == [AHEAD]
    captured = capsys.readouterr()
    faults = [json.loads(line[len("FAULT "):]) for line in captured.err.splitlines() if line.startswith("FAULT ")]
    assert [(row["kind"], row["action"], row["severity"]) for row in faults] == [
        ("WINDOW_ENDED", "WINDOW_FAILED_HOLD_RELEASED", "DEGRADED"),
    ]
    assert faults[0]["context"]["reason_codes"] == [AHEAD, MISMATCH]
    attempt_lines = [json.loads(line) for line in captured.out.splitlines() if '"advanced_options_window_attempt"' in line]
    assert [(row["status"], row["window_state"], row["reason_codes"]) for row in attempt_lines] == [
        ("FINISHED", "FAILED", [AHEAD]),
    ]


@pytest.mark.parametrize("mode", (None, "OFF", "RECORD"))
def test_off_and_record_defer_as_today(monkeypatch, mode):
    _set_mode(monkeypatch, mode)
    error = _rolling_blocked()

    result, attempts, failed = _run(monkeypatch, (error,))

    assert failed == []
    assert next(iter(result["windows"].values())) == {
        "status": "DEFERRED",
        "reason_codes": list(error.result.reason_codes),
    }
    assert (AHEAD in error.result.reason_codes) == (mode == "RECORD")


def test_on_defers_a_consumer_behind_the_window(monkeypatch):
    _set_mode(monkeypatch, "ON")
    error = _rolling_blocked(market=MARKET_OFFSET - 1)

    result, _attempts, failed = _run(monkeypatch, (error,))

    assert failed == []
    assert next(iter(result["windows"].values())) == {"status": "DEFERRED", "reason_codes": [MISMATCH]}


def test_on_ends_only_on_the_rolling_check(monkeypatch):
    _set_mode(monkeypatch, "ON")
    error = _mark_blocked()

    assert not checkpoint_ahead_ends_window(error)
    result, _attempts, failed = _run(monkeypatch, (error,))

    assert failed == []
    assert next(iter(result["windows"].values()))["status"] == "DEFERRED"


def test_on_retries_when_the_window_is_still_leased(monkeypatch):
    _set_mode(monkeypatch, "ON")
    error = _rolling_blocked()
    stopped = threading.Event()
    attempts = []
    failed = []

    def serial(**_kwargs):
        attempts.append(1)
        raise error

    def fail(**kwargs):
        failed.append(kwargs)
        if len(failed) == 2:
            stopped.set()
            return {"status": "FINISHED", "window_state": "FAILED", "reason_codes": [AHEAD]}
        return {"status": "NOT_CLAIMED", "persisted": False}

    monkeypatch.setattr(production, "fail_v3_window_attempt", fail)
    result = _window_role(monkeypatch, serial)(stopped)

    assert len(attempts) == 2
    assert len(failed) == 2
    assert next(iter(result["windows"].values()))["window_state"] == "FAILED"


def test_ended_window_is_not_attempted_again(monkeypatch):
    _set_mode(monkeypatch, "ON")
    error = _rolling_blocked()
    stopped = threading.Event()
    attempts = []
    passes = []

    def serial(**_kwargs):
        attempts.append(1)
        raise error

    def fail(**kwargs):
        return {"status": "FINISHED", "window_state": "FAILED", "reason_codes": list(kwargs["reason_codes"])}

    monkeypatch.setattr(production, "fail_v3_window_attempt", fail)
    runner = _window_role(monkeypatch, serial)
    loader = production.load_v3_pending_window_bindings

    def pending(**kwargs):
        passes.append(1)
        if len(passes) >= 3:
            stopped.set()
        return loader(**kwargs)

    monkeypatch.setattr(production, "load_v3_pending_window_bindings", pending)
    runner(stopped)

    assert len(attempts) == 1


# --- the failed-attempt path -------------------------------------------------------


class _Repository:
    calls: list = []

    def __init__(self, _provider):
        pass

    def claim_window(self, window_id, owner_id, now, lease_seconds):
        _Repository.calls.append(("claim", window_id))
        return "claim"

    def recover_orphans(self, claim, now):
        _Repository.calls.append(("recover", claim))

    def finish_window(self, claim, state, now):
        _Repository.calls.append(("finish", state))


@pytest.mark.parametrize(("codes", "expected"), (
    (None, ["WINDOW_RETRY_DIVERGED"]),
    ((AHEAD,), [AHEAD]),
))
def test_failed_attempt_reports_its_reason_codes(monkeypatch, codes, expected):
    _Repository.calls = []
    monkeypatch.setattr(production, "PostgresOrchestrationRepository", _Repository)
    window_id = uuid4()
    extra = {} if codes is None else {"reason_codes": codes}

    result = production.fail_v3_window_attempt(
        provider=object(),
        window_id=window_id,
        reason="x",
        checked_at=datetime(2026, 11, 19, 18, 5, 34, tzinfo=UTC),
        **extra,
    )

    assert result == {"status": "FINISHED", "window_state": "FAILED", "reason_codes": expected}
    assert _Repository.calls == [("claim", window_id), ("recover", "claim"), ("finish", "FAILED")]
