"""Nov 24 rollover changes (evidence/pipeline-concurrency-20261124/DESIGN.md 2.3 / 2.4): one universe plan kept for
several actions with a per-member re-check, attempts counted per target session, adjusted daily bars first, and a
dividend query that stands for a set number of days with a weekly refresh. Every switch unset = the rollover as it was."""
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from options.calendar import OptionExchangeCalendar
from realtime import advanced_equity_rollover as rollover
from realtime.advanced_equity_lifecycle import AdvancedEquityLifecyclePhase
from realtime.advanced_equity_rollover import (
    AdvancedEquityRolloverResident, EquityRolloverMember, EquityRolloverPlan, EquityRolloverResult, EquityRolloverWork,
    REFERENCE_ACTION, dividend_coverage_refresh_due, order_rollover_work, rollover_authorization_reference,
)
from realtime.advanced_realtime_desired_state import DesiredMemberKind
from realtime.dividend_reference import DIVIDEND_COVERAGE_VALIDITY_SETTING, dividend_coverage_validity
from realtime.equity_history import EquityHistoryRead, equity_history_coordinates
from realtime.equity_portal_history import build_realtime_equity_portal_history_plan

UTC = timezone.utc
SWITCHES = (rollover.ROLLOVER_PLAN_SWITCH, rollover.ROLLOVER_ATTEMPT_KEY_SWITCH, rollover.ROLLOVER_ORDER_SWITCH,
            rollover.DIVIDEND_REFRESH_SWITCH, DIVIDEND_COVERAGE_VALIDITY_SETTING)
TARGET, COMPLETED = date(2026, 11, 24), date(2026, 11, 23)


def _member(number, ticker):
    return EquityRolloverMember(UUID(int=number), ticker, DesiredMemberKind.EQUITY, UUID(int=100 + number), number)


AAPL, MSFT, NVDA = _member(1, "AAPL"), _member(2, "MSFT"), _member(3, "NVDA")
WORK = tuple(EquityRolloverWork(member, action, () if action == REFERENCE_ACTION else (COMPLETED,))
             for member in (AAPL, MSFT, NVDA) for action in (REFERENCE_ACTION, "ADJUSTED_1D", "ADJUSTED_1WK", "ADJUSTED_1MO"))
PLAN = EquityRolloverPlan(UUID(int=9), UUID(int=8), TARGET, COMPLETED, (AAPL, MSFT, NVDA), WORK)


@pytest.fixture(autouse=True)
def _switches_unset(monkeypatch):
    for name in SWITCHES:
        monkeypatch.delenv(name, raising=False)


# ---- switches

def test_unset_switches_are_todays_rollover():
    assert not rollover.rollover_plan_per_member({}) and not rollover.rollover_attempt_key_session({})
    assert not rollover.rollover_order_daily_first({}) and not rollover.dividend_refresh_weekly({})
    assert dividend_coverage_validity({}) == timedelta(days=1) == rollover.DIVIDEND_COVERAGE_VALIDITY


@pytest.mark.parametrize("name,read,first,second", [
    (rollover.ROLLOVER_PLAN_SWITCH, rollover.rollover_plan_per_member, "ALL", "PER_MEMBER"),
    (rollover.ROLLOVER_ATTEMPT_KEY_SWITCH, rollover.rollover_attempt_key_session, "REVISION", "SESSION"),
    (rollover.ROLLOVER_ORDER_SWITCH, rollover.rollover_order_daily_first, "MEMBER", "DAILY_FIRST"),
    (rollover.DIVIDEND_REFRESH_SWITCH, rollover.dividend_refresh_weekly, "DAILY", "WEEKLY"),
])
def test_each_switch_takes_its_two_values_and_refuses_others(name, read, first, second):
    assert not read({name: first}) and not read({name: " "}) and read({name: second.lower()})
    with pytest.raises(ValueError, match=name):
        read({name: "ON"})


def test_validity_days_is_bounded():
    assert dividend_coverage_validity({DIVIDEND_COVERAGE_VALIDITY_SETTING: "8"}) == timedelta(days=8)
    for bad in ("0", "11", "week", "1.5"):
        with pytest.raises(ValueError, match=DIVIDEND_COVERAGE_VALIDITY_SETTING):
            dividend_coverage_validity({DIVIDEND_COVERAGE_VALIDITY_SETTING: bad})


# ---- attempt key and order

def test_attempts_are_keyed_by_revision_unless_the_session_is_asked_for():
    work = EquityRolloverWork(AAPL, REFERENCE_ACTION)
    old = f"advanced-equity-rollover:{PLAN.revision_id}:AAPL:REFERENCE"
    assert rollover_authorization_reference(PLAN, work) == old
    by_session = rollover_authorization_reference(PLAN, work, by_session=True)
    assert by_session == f"advanced-equity-rollover:{PLAN.revision_id}:2026-11-24:AAPL:REFERENCE"
    next_day = EquityRolloverPlan(PLAN.revision_id, PLAN.source_cohort_id, date(2026, 11, 25), TARGET, PLAN.members, ())
    assert rollover_authorization_reference(next_day, work, by_session=True) != by_session
    assert rollover_authorization_reference(next_day, work) == old       # the Nov 23 exhaustion: same key every day


def test_daily_first_order():
    ordered = order_rollover_work(WORK, frozenset({"NVDA"}))
    assert [(item.member.ticker, item.action) for item in ordered] == [
        ("NVDA", "REFERENCE"),
        ("AAPL", "ADJUSTED_1D"), ("MSFT", "ADJUSTED_1D"), ("NVDA", "ADJUSTED_1D"),
        ("AAPL", "REFERENCE"), ("MSFT", "REFERENCE"),
        ("AAPL", "ADJUSTED_1WK"), ("MSFT", "ADJUSTED_1WK"), ("NVDA", "ADJUSTED_1WK"),
        ("AAPL", "ADJUSTED_1MO"), ("MSFT", "ADJUSTED_1MO"), ("NVDA", "ADJUSTED_1MO"),
    ]
    assert set(ordered) == set(WORK)


# ---- when a dividend refresh is due

def _old_rule(received_at, checked_at, session_open):
    if received_at is None:
        return True
    needed_through = session_open + timedelta(hours=9)
    if checked_at + timedelta(days=1) <= needed_through:
        return False
    return received_at + timedelta(days=1) <= needed_through


def test_default_arguments_decide_exactly_as_before():
    opens = datetime(2026, 11, 24, 14, 30, tzinfo=UTC)
    stamps = [opens + timedelta(hours=hours) for hours in range(-96, 12, 3)]
    for received in (None, *stamps):
        for checked in stamps:
            assert dividend_coverage_refresh_due(received, checked_at=checked, session_open=opens) \
                == _old_rule(received, checked, opens)


def test_a_query_that_stands_eight_days_is_not_renewed_daily():
    week = timedelta(days=8)
    friday_refresh = datetime(2026, 11, 20, 21, 30, tzinfo=UTC)
    for day in (23, 24, 25, 27):                    # boot of each session of the next week (Nov 26 is a holiday)
        opens = datetime(2026, 11, day, 14, 30, tzinfo=UTC)
        assert not dividend_coverage_refresh_due(friday_refresh, checked_at=opens - timedelta(minutes=55),
                                                 session_open=opens, validity=week)
        assert _old_rule(friday_refresh, opens - timedelta(minutes=55), opens)      # one day: due every morning
    late = datetime(2026, 11, 30, 14, 30, tzinfo=UTC)   # ten days on it would run out before that close
    assert dividend_coverage_refresh_due(friday_refresh, checked_at=late - timedelta(minutes=55), session_open=late, validity=week)


def test_weekly_refresh_is_due_once_after_the_weeks_last_close_and_not_again():
    week = timedelta(days=8)
    monday_open = datetime(2026, 11, 30, 14, 30, tzinfo=UTC)
    friday_close = datetime(2026, 11, 27, 18, 0, tzinfo=UTC)
    older = datetime(2026, 11, 20, 21, 30, tzinfo=UTC)
    evening = datetime(2026, 11, 27, 21, 30, tzinfo=UTC)
    assert dividend_coverage_refresh_due(older, checked_at=evening, session_open=monday_open, validity=week,
                                         weekly_refresh_after=friday_close)
    assert not dividend_coverage_refresh_due(evening, checked_at=evening + timedelta(minutes=5), session_open=monday_open,
                                             validity=week, weekly_refresh_after=friday_close)
    # a one-day query refreshed on Friday evening would not last to Monday's close: the old guard still holds
    assert not dividend_coverage_refresh_due(older, checked_at=evening, session_open=monday_open,
                                             weekly_refresh_after=friday_close)


# ---- the plan

def _plan(monkeypatch, members, **arguments):
    calendar = OptionExchangeCalendar("XNYS")
    cursor = MagicMock()
    cursor.fetchone.return_value = {"revision_id": PLAN.revision_id, "source_cohort_id": PLAN.source_cohort_id,
                                    "effective_session_date": arguments.pop("target", TARGET)}
    cursor.fetchall.return_value = [{"ticker": "NVDA"}]
    history_calls, reference_calls = [], []

    def history(_cursor, **scope):
        history_calls.append(scope["ticker"])
        return EquityHistoryRead(tuple(
            {"session_date": session,
             "bar_start": equity_history_coordinates(calendar, scope["interval"], session)[0][0],
             "bar_end": equity_history_coordinates(calendar, scope["interval"], session)[0][1],
             "stale_adjustment_lineage": session == scope["sessions"][-1] and scope["interval"] == "1d"}
            for session in scope["sessions"]), None)

    def reference(_cursor, member, **scope):
        reference_calls.append((member.ticker, scope))
        return EquityRolloverWork(member, REFERENCE_ACTION)

    monkeypatch.setattr(rollover, "load_equity_history_cursor", history)
    monkeypatch.setattr(rollover, "_member_rows_cursor", lambda *_a: members)
    monkeypatch.setattr(rollover, "_reference_work_cursor", reference)
    monkeypatch.setattr(rollover, "latest_security_reference_cursor", lambda *_a: {})
    plan = rollover.plan_equity_rollover_cursor(
        cursor, checked_at=datetime(2026, 11, 23, 21, 10, tzinfo=UTC), calendar=calendar, **arguments)
    return plan, history_calls, reference_calls


def test_a_plan_for_one_member_reads_only_that_member_and_holds_the_same_work(monkeypatch):
    whole, calls, _ = _plan(monkeypatch, (AAPL, MSFT, NVDA))
    assert sorted(set(calls)) == ["AAPL", "MSFT", "NVDA"] and len(calls) == 9
    one, calls, _ = _plan(monkeypatch, (AAPL, MSFT, NVDA), only_intent_id=MSFT.intent_id)
    assert calls == ["MSFT"] * 3 and one.members == (MSFT,)
    assert one.work == tuple(work for work in whole.work if work.member == MSFT) and len(one.work) == 2
    for work in whole.work:                         # every planned action is confirmed by its own member's plan
        mine, _, _ = _plan(monkeypatch, (AAPL, MSFT, NVDA), only_intent_id=work.member.intent_id)
        assert work in mine.work


def test_default_plan_keeps_member_order_and_daily_first_reorders_it(monkeypatch):
    whole, _, _ = _plan(monkeypatch, (AAPL, MSFT, NVDA))
    assert [(w.member.ticker, w.action) for w in whole.work] == [
        ("AAPL", "REFERENCE"), ("AAPL", "ADJUSTED_1D"), ("MSFT", "REFERENCE"), ("MSFT", "ADJUSTED_1D"),
        ("NVDA", "REFERENCE"), ("NVDA", "ADJUSTED_1D")]
    first, _, _ = _plan(monkeypatch, (AAPL, MSFT, NVDA), daily_first=True)
    assert [(w.member.ticker, w.action) for w in first.work] == [
        ("NVDA", "REFERENCE"), ("AAPL", "ADJUSTED_1D"), ("MSFT", "ADJUSTED_1D"), ("NVDA", "ADJUSTED_1D"),
        ("AAPL", "REFERENCE"), ("MSFT", "REFERENCE")]


def test_weekly_refresh_time_is_passed_only_for_a_weeks_first_session(monkeypatch):
    calendar = OptionExchangeCalendar("XNYS")
    _, _, mid_week = _plan(monkeypatch, (AAPL,), weekly_dividend_refresh=True, dividend_validity=timedelta(days=8))
    assert mid_week[0][1]["weekly_refresh_after"] is None and mid_week[0][1]["dividend_validity"] == timedelta(days=8)
    _, _, monday = _plan(monkeypatch, (AAPL,), weekly_dividend_refresh=True, target=date(2026, 11, 30))
    assert monday[0][1]["weekly_refresh_after"] == calendar.session_close(date(2026, 11, 27))
    _, _, unset = _plan(monkeypatch, (AAPL,), target=date(2026, 11, 30))
    assert unset[0][1]["weekly_refresh_after"] is None and unset[0][1]["dividend_validity"] == timedelta(days=1)


# ---- the resident: one plan for many actions

class _Provider:
    @contextmanager
    def transaction(self, *_a, **_k):
        yield SimpleNamespace(cursor=MagicMock())


def _resident(monkeypatch, outcomes=None, **environment):
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    now = [datetime(2026, 11, 23, 21, 10, tzinfo=UTC)]
    resident = AdvancedEquityRolloverResident(_Provider(), MagicMock(), owner_id=UUID(int=77), clock=lambda: now[0])
    resident.planner = SimpleNamespace(plan=lambda **_k: SimpleNamespace(
        phase=AdvancedEquityLifecyclePhase.IDLE, target_session_date=TARGET))
    monkeypatch.setattr(rollover, "advanced_equity_live_priority_cursor", lambda *_a, **_k: False)
    plans, executed, done = [], [], set()

    def plan(_checked):
        plans.append(now[0])
        return EquityRolloverPlan(PLAN.revision_id, PLAN.source_cohort_id, TARGET, COMPLETED, PLAN.members,
                                  tuple(work for work in WORK if work.key not in done))

    def execute(plan_, work, checked, remaining):
        executed.append(work.key)
        status, reason = (outcomes or {}).get(work.key, ("PROGRESSED", None))
        if status == "PROGRESSED":
            done.add(work.key)
        return EquityRolloverResult(status, checked, plan_.target_session_date, work.key, reason=reason, remaining=remaining)

    resident.plan, resident._execute = plan, execute
    return resident, now, plans, executed


def test_unset_plans_the_universe_before_every_action(monkeypatch):
    resident, _now, plans, executed = _resident(monkeypatch)
    for _ in range(4):
        assert resident.run_once().status == "PROGRESSED"
    assert len(plans) == 4 and executed == [work.key for work in WORK[:4]]


def test_per_member_keeps_one_plan_for_all_its_actions_then_plans_again(monkeypatch):
    resident, _now, plans, executed = _resident(monkeypatch, **{rollover.ROLLOVER_PLAN_SWITCH: "PER_MEMBER"})
    results = [resident.run_once() for _ in range(len(WORK))]
    assert all(result.status == "PROGRESSED" for result in results) and len(plans) == 1
    assert executed == [work.key for work in WORK]
    assert [result.remaining for result in results] == list(range(len(WORK), 0, -1))
    idle = resident.run_once()
    assert (idle.status, idle.reason) == ("IDLE", "NO_DUE_ROLLOVER_WORK") and len(plans) == 2


def test_a_kept_plan_is_dropped_after_five_minutes(monkeypatch):
    resident, now, plans, executed = _resident(monkeypatch, **{rollover.ROLLOVER_PLAN_SWITCH: "PER_MEMBER"})
    resident.run_once()
    now[0] += timedelta(seconds=rollover.ROLLOVER_PLAN_REUSE_SECONDS + 1)
    resident.run_once()
    assert len(plans) == 2 and executed == [WORK[0].key, WORK[1].key]


def test_a_failing_action_is_tried_once_per_plan_and_does_not_hold_the_others(monkeypatch):
    outcomes = {WORK[0].key: ("RETRY", "ROLLOVER_CHUNK_INCOMPLETE"), WORK[1].key: ("RETRY", "ROLLOVER_BACKOFF")}
    resident, _now, plans, executed = _resident(monkeypatch, outcomes, **{rollover.ROLLOVER_PLAN_SWITCH: "PER_MEMBER"})
    first, second = resident.run_once(), resident.run_once()
    assert (first.status, first.action) == ("RETRY", WORK[0].key)
    assert (second.status, second.action) == ("PROGRESSED", WORK[2].key)     # the backoff is skipped, as before
    assert executed == [WORK[0].key, WORK[1].key, WORK[2].key] and len(plans) == 1


def test_a_changed_lease_or_scope_drops_the_kept_plan(monkeypatch):
    for reason in sorted(rollover.ROLLOVER_PLAN_INVALID_REASONS):
        outcomes = {WORK[0].key: ("BLOCKED", reason)}
        resident, _now, plans, executed = _resident(monkeypatch, outcomes, **{rollover.ROLLOVER_PLAN_SWITCH: "PER_MEMBER"})
        assert resident.run_once().status == "BLOCKED"
        resident.run_once()
        assert len(plans) == 2 and executed == [WORK[0].key, WORK[0].key]   # the plan is made again: the scope decides


def test_an_action_blocked_for_its_own_reason_is_held_and_every_other_action_runs(monkeypatch):
    blocked = WORK[0].key                                 # AAPL:REFERENCE, first in every plan
    outcomes = {blocked: ("BLOCKED", "rollover request attempts exhausted")}
    resident, now, plans, executed = _resident(monkeypatch, outcomes, **{rollover.ROLLOVER_PLAN_SWITCH: "PER_MEMBER"})
    results = [resident.run_once() for _ in range(len(WORK))]
    assert (results[0].status, results[0].action) == ("BLOCKED", blocked)
    assert all(result.status == "PROGRESSED" for result in results[1:]) and len(plans) == 1
    assert executed == [work.key for work in WORK] and executed.count(blocked) == 1
    held = resident.run_once()                            # only the held action is left: said, not hidden as idle
    assert held.status == "BLOCKED" and held.action == blocked and held.remaining == 1
    assert held.reason.startswith("ROLLOVER_HELD_ACTIONS AAPL:REFERENCE=rollover request attempts exhausted")
    assert held.next_retry_at == results[0].checked_at + timedelta(seconds=rollover.ROLLOVER_BLOCKED_HOLD_SECONDS)
    assert executed.count(blocked) == 1 and len(plans) == 2
    now[0] += timedelta(seconds=rollover.ROLLOVER_BLOCKED_HOLD_SECONDS + 1)
    assert resident.run_once().action == blocked and executed.count(blocked) == 2   # tried again after the hold


def test_a_busy_rollover_keeps_its_plan_untouched(monkeypatch):
    outcomes = {WORK[0].key: ("BUSY", "ROLLOVER_ACTIVE_OWNER")}
    resident, _now, plans, executed = _resident(monkeypatch, outcomes, **{rollover.ROLLOVER_PLAN_SWITCH: "PER_MEMBER"})
    assert [resident.run_once().status for _ in range(3)] == ["BUSY"] * 3
    assert executed == [WORK[0].key] * 3 and len(plans) == 1 and len(resident._kept_work) == len(WORK)


def test_the_resident_reads_every_switch_once_and_passes_them_to_the_plan(monkeypatch):
    resident, _now, _plans, _executed = _resident(monkeypatch, **{
        rollover.ROLLOVER_PLAN_SWITCH: "PER_MEMBER", rollover.ROLLOVER_ATTEMPT_KEY_SWITCH: "SESSION",
        rollover.ROLLOVER_ORDER_SWITCH: "DAILY_FIRST", rollover.DIVIDEND_REFRESH_SWITCH: "WEEKLY",
        DIVIDEND_COVERAGE_VALIDITY_SETTING: "8"})
    assert (resident.per_member, resident.attempt_key_session) == (True, True)
    arguments = resident._plan_arguments()
    assert (arguments["daily_first"], arguments["weekly_dividend_refresh"], arguments["dividend_validity"]) == (
        True, True, timedelta(days=8))


def test_a_longer_validity_alone_keeps_the_daily_refresh(monkeypatch):
    resident, _now, _plans, _executed = _resident(monkeypatch, **{DIVIDEND_COVERAGE_VALIDITY_SETTING: "7"})
    arguments = resident._plan_arguments()
    assert resident.dividend_validity == timedelta(days=7)            # what the readers accept
    assert (arguments["dividend_validity"], arguments["weekly_dividend_refresh"]) == (timedelta(days=1), False)
    monkeypatch.setenv(rollover.ROLLOVER_PLAN_SWITCH, "FAST")
    with pytest.raises(ValueError, match=rollover.ROLLOVER_PLAN_SWITCH):
        AdvancedEquityRolloverResident(_Provider(), MagicMock(), owner_id=UUID(int=1))


def test_default_resident_passes_todays_arguments(monkeypatch):
    resident, _now, _plans, _executed = _resident(monkeypatch)
    assert resident._plan_arguments() == dict(
        maximum_facts_per_chunk=resident.limits.maximum_facts_per_chunk, ticker_rename_history=False,
        dividend_validity=timedelta(days=1), weekly_dividend_refresh=False, daily_first=False)
    assert not (resident.per_member or resident.attempt_key_session)


# ---- one dividend freshness policy: reader, producer plan and valuation

def test_the_options_reference_producer_takes_its_dividend_age_from_the_coverage_validity(monkeypatch):
    from realtime import advanced_options_reference_producer as producer

    assert producer._dividend_maximum_age_seconds() == 86_400 == producer._DIVIDEND_MAXIMUM_AGE_SECONDS
    monkeypatch.setenv(DIVIDEND_COVERAGE_VALIDITY_SETTING, "7")
    assert producer._dividend_maximum_age_seconds() == 7 * 86_400
    assert dividend_coverage_validity().total_seconds() == producer._dividend_maximum_age_seconds()
    import inspect
    source = inspect.getsource(producer)
    assert source.count("dividend_maximum_age_seconds=_DIVIDEND_MAXIMUM_AGE_SECONDS") == 0     # no path keeps one day
    assert "maximum_age_seconds=min(plan.dividend_maximum_age_seconds, _DIVIDEND_MAXIMUM_AGE_SECONDS)" in source
    assert inspect.signature(producer.build_advanced_options_reference_producer_plan).parameters[
        "dividend_maximum_age_seconds"].default is None
