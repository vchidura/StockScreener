"""Nov 24 (105 members): three Equity windows, and the Options window of each cutoff, were lost on one member minute
without a trade (AMT 16:53, 17:37; TMO 18:09).

Covers the three additions: a recorded empty minute is no longer a hole for the repair, a hole that only a few members
have is planned early, and the input gate waits a bounded time for the record. All off unless switched on."""
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest

import realtime.stage_runners_advanced_equity as gate
from realtime import confirmed_empty_minutes as rule
from realtime.advanced_ingress_controller import HybridBarIdentity, reconcile_hybrid_minute_closure
from realtime.advanced_stream_gap_repair import load_stored_minutes_cursor, member_only_hole
from scripts import run_realtime_v2_advanced_controller as script

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
CUTOFF = datetime(2026, 11, 24, 16, 55, tzinfo=UTC)
START = CUTOFF - 5 * MINUTE
EMPTY = datetime(2026, 11, 24, 16, 53, tzinfo=UTC)                 # AMT had no trade in this minute
MEMBERS = tuple(range(1, 106))                                      # 105 members
AMT = 7
PLAN = UUID(int=500)
ON, GRACE, WAIT = rule.CONFIRMED_EMPTY_MINUTES_SWITCH, rule.MEMBER_HOLE_GRACE_SWITCH, rule.INPUT_GATE_WAIT_SWITCH


def _present(*, lacking=((AMT, EMPTY),), minutes=5):
    return {(member, START + MINUTE * index) for member in MEMBERS for index in range(minutes)} - set(lacking)


# ---- switches

def test_both_new_switches_are_off_unless_set_and_need_the_empty_minute_rule():
    assert rule.member_hole_grace_seconds({}) is None and rule.input_gate_empty_minute_wait_seconds({}) is None
    assert rule.member_hole_grace_seconds({GRACE: "65"}) is None             # the rule itself is off
    assert rule.input_gate_empty_minute_wait_seconds({WAIT: "75"}) is None
    assert rule.member_hole_grace_seconds({ON: "ON", GRACE: " 65 "}) == 65
    assert rule.input_gate_empty_minute_wait_seconds({ON: "ON", WAIT: "75"}) == 75
    assert rule.member_hole_grace_seconds({ON: "ON", GRACE: " "}) is None
    for name, read, bad in ((GRACE, rule.member_hole_grace_seconds, ("180", "4", "x", "65.5")),
                            (WAIT, rule.input_gate_empty_minute_wait_seconds, ("0", "121", "ON"))):
        for value in bad:
            with pytest.raises(ValueError, match=name):
                read({ON: "ON", name: value})


# ---- the repair no longer finds a recorded empty minute again

def _cursor(*results):
    cursor = MagicMock()
    cursor.fetchall.side_effect = results
    return cursor


def test_stored_minutes_count_recorded_empty_minutes_only_when_asked_and_switched_on(monkeypatch):
    bars = [(member, minute) for member, minute in _present()]
    monkeypatch.delenv(ON, raising=False)
    cursor = _cursor(bars)
    assert load_stored_minutes_cursor(cursor, cohort_id=UUID(int=1), instrument_ids=MEMBERS, start=START,
                                      end=CUTOFF, confirmed_empty_plan_id=PLAN) == _present()
    assert cursor.execute.call_count == 1                                   # off: the column is never read
    monkeypatch.setenv(ON, "ON")
    cursor = _cursor(bars)
    assert load_stored_minutes_cursor(cursor, cohort_id=UUID(int=1), instrument_ids=MEMBERS, start=START,
                                      end=CUTOFF) == _present()
    assert cursor.execute.call_count == 1                                   # not asked: as before
    cursor = _cursor(bars, [(AMT, EMPTY)])
    assert load_stored_minutes_cursor(cursor, cohort_id=UUID(int=1), instrument_ids=MEMBERS, start=START,
                                      end=CUTOFF, confirmed_empty_plan_id=PLAN) == _present(lacking=())
    statement, values = cursor.execute.call_args_list[1].args
    assert "recovery_status='REPAIRED'" in statement and "plan_id=%s" in statement and values[0] == str(PLAN)


def test_closure_counts_a_recorded_empty_minute():
    bars = tuple(HybridBarIdentity(member, minute, minute + MINUTE, "REALTIME_STREAM", ())
                 for member, minute in sorted(_present()))
    scope = dict(requested_from=START, requested_to=CUTOFF, instrument_ids=MEMBERS, bars=bars)
    assert reconcile_hybrid_minute_closure(**scope).complete_through == EMPTY            # as before: stuck here
    assert reconcile_hybrid_minute_closure(**scope, confirmed_empty={(AMT, EMPTY)}).complete_through == CUTOFF
    other = {(AMT, EMPTY - MINUTE), (999, EMPTY), (AMT, CUTOFF)}                         # none of them is the hole
    assert reconcile_hybrid_minute_closure(**scope, confirmed_empty=other).complete_through == EMPTY


# ---- a hole that only a few members have

def test_member_only_hole():
    scope = dict(instrument_ids=MEMBERS, start=START, end=CUTOFF)
    assert member_only_hole(_present(lacking=()), **scope) is None
    assert member_only_hole(_present(), **scope) == (EMPTY, EMPTY + MINUTE)
    three = tuple((member, EMPTY) for member in (7, 8, 9))
    assert member_only_hole(_present(lacking=three), **scope) == (EMPTY, EMPTY + MINUTE)
    four = tuple((member, EMPTY) for member in (7, 8, 9, 10))                 # a shard or the bridge is behind
    assert member_only_hole(_present(lacking=four), **scope) is None
    assert member_only_hole(_present(minutes=4), **scope) is None             # nobody has the last minute yet
    # the earliest hole decides; a second minute for the same member extends it
    assert member_only_hole(_present(lacking=((AMT, EMPTY), (AMT, EMPTY + MINUTE))), **scope) == (EMPTY, CUTOFF)
    assert member_only_hole({(1, START)}, instrument_ids=(1,), start=START, end=START + 2 * MINUTE) is None


def _coordinator(monkeypatch, present, now):
    reads = []

    def stored(_cursor, **kwargs):
        reads.append(kwargs)
        return {key for key in present if kwargs["start"] <= key[1] < kwargs["end"]}

    monkeypatch.setattr(script, "load_stored_minutes_cursor", stored)
    unit = SimpleNamespace(cursor=MagicMock())
    provider = SimpleNamespace(transaction=lambda *_a, **_k: nullcontext(unit))
    runtime = SimpleNamespace(plan_id=PLAN, cohort_id=UUID(int=1), authorized_end_at=now + timedelta(hours=3))
    coordinator = script._HybridRepairCoordinator(
        provider, SimpleNamespace(), runtime, session_open=START - timedelta(hours=2),
        deadline=now + timedelta(hours=3), journal_root=None, lease_seconds=60, settings=SimpleNamespace())
    return coordinator, reads


def test_the_controller_plans_a_member_hole_after_the_short_grace(monkeypatch):
    monkeypatch.setenv(ON, "ON")
    monkeypatch.setenv(GRACE, "65")
    ordinary = lambda moment: (moment - timedelta(seconds=180)).replace(second=0, microsecond=0)  # noqa: E731
    early = CUTOFF + timedelta(seconds=4)                 # 16:55:04: the 16:53 minute is 64 s old
    coordinator, reads = _coordinator(monkeypatch, _present(), early)
    assert coordinator._member_hole(early, ordinary(early), MEMBERS) == (None, None)
    due = CUTOFF + timedelta(seconds=5)                   # 16:55:05
    coordinator, reads = _coordinator(monkeypatch, _present(), due)
    assert coordinator._member_hole(due, ordinary(due), MEMBERS) == (EMPTY, EMPTY + MINUTE)
    assert reads[-1]["start"] == ordinary(due) and reads[-1]["end"] == EMPTY + MINUTE
    assert reads[-1]["confirmed_empty_plan_id"] == PLAN
    # once recorded (the stored read then includes it) nothing is planned again
    coordinator, reads = _coordinator(monkeypatch, _present(lacking=()), due)
    assert coordinator._member_hole(due, ordinary(due), MEMBERS) == (None, None)


def test_unset_the_controller_does_not_read_the_young_minutes(monkeypatch):
    for environment in ({}, {ON: "ON"}, {GRACE: "65"}):
        for name in (ON, GRACE):
            monkeypatch.delenv(name, raising=False)
        for name, value in environment.items():
            monkeypatch.setenv(name, value)
        now = CUTOFF + timedelta(seconds=30)
        coordinator, reads = _coordinator(monkeypatch, _present(), now)
        assert coordinator._member_hole(now, START, MEMBERS) == (None, None) and reads == []


# ---- the gate waits for the record

class _Clock:
    def __init__(self):
        self.now = CUTOFF + timedelta(seconds=15)
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += timedelta(seconds=seconds)


def _gate(monkeypatch, outcomes):
    # r207 iso2 E3: these tests pin the r206 gate (block after the wait); REALTIME_V2_TICKER_SET_ASIDE=OFF keeps it
    # (explicit ON sets the holed members aside instead: test_equity_ticker_set_aside_dec4.py).
    monkeypatch.setenv("REALTIME_V2_TICKER_SET_ASIDE", "OFF")
    calls = []

    def identity(_database, _context, *, session_close_work=False):
        assert session_close_work is False
        calls.append(1)
        outcome = outcomes[min(len(calls), len(outcomes)) - 1]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(gate, "advanced_input_gate_identity", identity)
    clock = _Clock()
    context = SimpleNamespace(window=SimpleNamespace(cutoff=CUTOFF, deadline=CUTOFF + timedelta(minutes=4)))
    return calls, clock, lambda: gate._gate_identity_waiting_for_empty_minutes(None, context, clock=clock,
                                                                              sleep=clock.sleep)


MISSING = gate.AdvancedInputGateMissingMinutes({(AMT, EMPTY)})


def test_the_missing_minute_error_is_the_old_value_error():
    assert isinstance(MISSING, ValueError) and MISSING.missing == ((AMT, EMPTY),)
    assert str(MISSING) == "Advanced input gate lacks exact stream/repair bar coverage"


def test_unset_the_gate_reads_once_and_blocks_as_before(monkeypatch):
    for environment in ({}, {ON: "ON"}, {WAIT: "75"}):
        for name in (ON, WAIT):
            monkeypatch.delenv(name, raising=False)
        for name, value in environment.items():
            monkeypatch.setenv(name, value)
        calls, clock, run = _gate(monkeypatch, [MISSING])
        with pytest.raises(ValueError, match="exact stream/repair bar coverage"):
            run()
        assert len(calls) == 1 and clock.sleeps == []


def test_the_gate_waits_for_the_record_and_then_passes(monkeypatch):
    monkeypatch.setenv(ON, "ON")
    monkeypatch.setenv(WAIT, "75")
    calls, clock, run = _gate(monkeypatch, [MISSING, MISSING, MISSING, "a" * 64])
    assert run() == "a" * 64
    assert len(calls) == 4 and clock.sleeps == [rule.INPUT_GATE_POLL_SECONDS] * 3


def test_the_wait_is_bounded_by_its_seconds_and_by_the_window_deadline(monkeypatch):
    monkeypatch.setenv(ON, "ON")
    monkeypatch.setenv(WAIT, "20")
    calls, clock, run = _gate(monkeypatch, [MISSING])
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        run()
    assert sum(clock.sleeps) == 20 and len(calls) == 11
    monkeypatch.setenv(WAIT, "120")
    calls, clock, run = _gate(monkeypatch, [MISSING])
    clock.now = CUTOFF + timedelta(minutes=4) - timedelta(seconds=10)        # 10 s before the deadline
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        run()
    assert sum(clock.sleeps) == 6                                           # stops 4 s before the deadline


def test_the_gate_does_not_wait_for_other_failures_or_for_many_members(monkeypatch):
    monkeypatch.setenv(ON, "ON")
    monkeypatch.setenv(WAIT, "75")
    for error in (ValueError("Advanced input gate lacks fenced stream finality"),
                  gate.AdvancedInputGateMissingMinutes({(member, EMPTY) for member in (1, 2, 3, 4)})):
        calls, clock, run = _gate(monkeypatch, [error])
        with pytest.raises(ValueError):
            run()
        assert len(calls) == 1 and clock.sleeps == []


def test_the_runner_blocks_with_the_same_reason_when_the_wait_ends(monkeypatch):
    monkeypatch.setattr(gate, "V2StageDatabase", lambda *_a, **_k: None)
    monkeypatch.setattr(gate, "_gate_identity_waiting_for_empty_minutes",
                        lambda *_a, **_k: (_ for _ in ()).throw(MISSING))
    outcome = gate.advanced_equity_input_gate_runner(None)(SimpleNamespace())
    assert outcome.state == "BLOCKED_POLICY" and outcome.reason_codes == (gate.ADVANCED_INPUT_NOT_READY,)
