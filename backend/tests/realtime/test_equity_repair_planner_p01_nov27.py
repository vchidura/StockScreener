"""Nov 27 (fix session Nov 28, item P0-1): AMT had no trade 15:11-15:12 and 17:00-17:01. The member-hole repair asked
for 15:11 before any provider bar after it could exist, the healthy-answer rule refused and the row was waived; the
grown hole 15:11-15:13 then got the id of that waived row (attempts were counted per start AND end, the id holds only
the start), every plan failed "gap repair plan conflicts with durable gap state", and the planner, oldest hole first,
never repaired a newer hole. E:15:15, E:15:35 and E:17:05 were lost.

Covers REALTIME_V2_CONFIRMED_EMPTY_RECHECK (pending a later bar, attempts per start) and
REALTIME_V2_REPAIR_TERMINAL_HOLE_SKIP (look past a blocked hole); both OFF unless set."""
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest

import realtime.advanced_stream_gap_repair as repair
from realtime import confirmed_empty_minutes as rule
from scripts import run_realtime_v2_advanced_controller as script

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
H1511 = datetime(2026, 11, 27, 15, 11, tzinfo=UTC)
AMT = 39515
MEMBER = repair.StreamGapMember(AMT, UUID(int=8), "AMT")
SCOPE = SimpleNamespace(cohort_id=UUID(int=9), session_date=date(2026, 11, 27), plan_id=UUID(int=500))
ON, RECHECK, SKIP = rule.CONFIRMED_EMPTY_MINUTES_SWITCH, rule.CONFIRMED_EMPTY_RECHECK_SWITCH, rule.REPAIR_TERMINAL_HOLE_SKIP_SWITCH


def _env(monkeypatch, **values):
    for name in (ON, RECHECK, SKIP):
        monkeypatch.delenv(name, raising=False)
    for name, value in values.items():
        monkeypatch.setenv({"on": ON, "recheck": RECHECK, "skip": SKIP}[name], value)


def _row(minute):
    return {"t": int(minute.timestamp() * 1000), "o": 1.0, "h": 1.0, "l": 1.0, "c": 1.0, "v": 10.0, "vw": 1.0, "n": 1}


def _hole_facts(rows, hole_end):
    return repair._repair_hole_facts(SCOPE, MEMBER, tuple(_row(m) for m in rows), request_id=UUID(int=10),
                                     hole_start=H1511, hole_end=hole_end, observed_at=hole_end + MINUTE)


# ---- switches

def test_modes_default_off_and_recheck_needs_the_empty_minute_rule():
    assert rule.confirmed_empty_recheck_mode({}) == "OFF" and rule.repair_terminal_hole_skip_mode({}) == "OFF"
    assert rule.confirmed_empty_recheck_mode({RECHECK: "ON"}) == "OFF"            # the rule itself is off
    assert rule.confirmed_empty_recheck_mode({ON: "ON", RECHECK: " record "}) == "RECORD"
    assert rule.confirmed_empty_recheck_mode({ON: "ON", RECHECK: "ON"}) == "ON"
    assert rule.repair_terminal_hole_skip_mode({SKIP: "on"}) == "ON"
    for read, name in ((rule.repair_terminal_hole_skip_mode, SKIP), (rule.confirmed_empty_recheck_mode, RECHECK)):
        with pytest.raises(ValueError, match=name):
            read({ON: "ON", name: "YES"})


# ---- the child: a hole the provider cannot prove empty yet

def test_off_refuses_as_before(monkeypatch):
    _env(monkeypatch, on="ON")
    with pytest.raises(ValueError) as caught:                                   # 15:13:05: no bar after 15:11 yet
        _hole_facts((H1511 - MINUTE,), H1511 + MINUTE)
    assert type(caught.value) is ValueError and str(caught.value) == "provider did not return every missing minute"


def test_on_names_the_pending_case_and_record_marks_it(monkeypatch):
    _env(monkeypatch, on="ON", recheck="ON")
    with pytest.raises(repair.ConfirmedEmptyPending):
        _hole_facts((H1511 - MINUTE,), H1511 + MINUTE)
    _env(monkeypatch, on="ON", recheck="RECORD")
    with pytest.raises(ValueError, match=repair.RECHECK_RECORD_MARK) as caught:
        _hole_facts((H1511 - MINUTE,), H1511 + MINUTE)
    assert type(caught.value) is ValueError


@pytest.mark.parametrize("mode", ("OFF", "RECORD", "ON"))
def test_a_later_bar_confirms_the_hole_in_every_mode(monkeypatch, mode):
    _env(monkeypatch, on="ON", recheck=mode)
    facts, _segment, empty = _hole_facts((H1511 - MINUTE, H1511 + 2 * MINUTE), H1511 + 2 * MINUTE)   # 15:14:05
    assert facts == () and empty == (H1511, H1511 + MINUTE)


def test_other_refusals_stay_plain_value_errors(monkeypatch):
    _env(monkeypatch, on="ON", recheck="ON")
    six = H1511 + 6 * MINUTE                                                  # longer than 5 minutes: an outage
    with pytest.raises(ValueError) as caught:
        _hole_facts((H1511 - MINUTE,), six)
    assert type(caught.value) is ValueError
    _env(monkeypatch, recheck="ON")                                            # the empty-minute rule off
    with pytest.raises(ValueError) as caught:
        _hole_facts((H1511 - MINUTE,), H1511 + MINUTE)
    assert type(caught.value) is ValueError


def _member_repair(monkeypatch, rows):
    cursor = MagicMock()
    provider = SimpleNamespace(transaction=lambda *_a, **_k: nullcontext(SimpleNamespace(cursor=cursor)))
    finished = []
    monkeypatch.setattr(repair, "_reserve_member_repair_cursor",
                        lambda *_a, **_k: (SimpleNamespace(repair_id=UUID(int=77)), UUID(int=78)))
    monkeypatch.setattr(repair, "finish_provider_request_cursor", lambda _c, _r, completion: finished.append(completion))
    client = MagicMock()
    client.fetch_native_bars.return_value = [_row(m) for m in rows]
    client.chunk_metrics.return_value = (1, 500)
    result = repair._repair_member(provider, client, SCOPE, MEMBER, hole_start=H1511, hole_end=H1511 + MINUTE,
                                   clock=lambda: H1511 + 2 * MINUTE + timedelta(seconds=5), response_byte_limit=10_000)
    statements = [c.args[0] for c in cursor.execute.call_args_list]
    return result, finished, statements


def test_member_result_row_and_ledger(monkeypatch):
    _env(monkeypatch, on="ON")
    result, finished, statements = _member_repair(monkeypatch, (H1511 - MINUTE,))
    assert result.status == "FAILED" and finished[0].failure_code == "STREAM_GAP_REPAIR_FAILED"
    assert statements[-1] == ("UPDATE rt.stream_gaps SET recovery_status='WAIVED',"
                              "repair_status='BLOCKED',operator_alert_required=true WHERE repair_id=%s")
    _env(monkeypatch, on="ON", recheck="ON")
    result, finished, statements = _member_repair(monkeypatch, (H1511 - MINUTE,))
    assert result.status == repair.PENDING_LATER_BAR
    assert finished[0].failure_code == "STREAM_GAP_REPAIR_PENDING_LATER_BAR"
    assert "operator_alert_required=false" in statements[-1] and "recovery_status='WAIVED'" in statements[-1]


def test_attempts_are_counted_per_start_only_when_on(monkeypatch):
    def supersede(mode):
        _env(monkeypatch, on="ON", recheck=mode)
        cursor = MagicMock()
        # the waived first attempt of 15:11-15:12 exists; now the hole is 15:11-15:13
        cursor.fetchall.return_value = [(UUID(int=1), "WAIVED", UUID(int=2))] if mode == "ON" else []
        attempt = repair._supersede_unfinished_repairs_cursor(cursor, SCOPE, MEMBER, hole_start=H1511,
                                                              hole_end=H1511 + 2 * MINUTE)
        return attempt, cursor.execute.call_args_list[0].args

    attempt, (statement, values) = supersede("OFF")
    assert attempt == 1                                                       # the colliding id of Nov 27
    assert statement.endswith("AND gap_start=%s AND gap_end=%s ORDER BY recorded_at FOR UPDATE")
    assert values[-1] == H1511 + 2 * MINUTE
    attempt, (statement, values) = supersede("ON")
    assert attempt == 2 and "gap_end" not in statement and values[-1] == H1511


# ---- the controller

def _coordinator(monkeypatch, now, present=None, members=(AMT, 1, 2)):
    finished = []
    monkeypatch.setattr(script, "_finish_hybrid_window_cursor",
                        lambda _c, repair_id, *, state, checked_at: finished.append(state))
    if present is not None:
        monkeypatch.setattr(script, "load_stored_minutes_cursor",
                            lambda _c, **kw: {k for k in present if kw["start"] <= k[1] < kw["end"]})
    unit = SimpleNamespace(cursor=MagicMock())
    provider = SimpleNamespace(transaction=lambda *_a, **_k: nullcontext(unit))
    runtime = SimpleNamespace(plan_id=SCOPE.plan_id, cohort_id=SCOPE.cohort_id,
                              authorized_end_at=now + timedelta(hours=3))
    coordinator = script._HybridRepairCoordinator(
        provider, SimpleNamespace(), runtime, session_open=datetime(2026, 11, 27, 14, 30, tzinfo=UTC),
        deadline=now + timedelta(hours=3), journal_root=None, lease_seconds=60, settings=SimpleNamespace())
    coordinator.window = SimpleNamespace(identity=SimpleNamespace(repair_id=UUID(int=3)))
    coordinator.planned_hole = (H1511, H1511 + MINUTE)
    return coordinator, finished


PENDING_REPORT = {"status": "RETRYABLE_COVERAGE_PENDING",
                  "members": [{"ticker": "AMT", "status": repair.PENDING_LATER_BAR, "detail": "x"}]}


def test_on_waits_for_the_next_minute_instead_of_blocking(monkeypatch, capsys):
    _env(monkeypatch, on="ON", recheck="ON")
    now = datetime(2026, 11, 27, 15, 13, 19, tzinfo=UTC)
    coordinator, finished = _coordinator(monkeypatch, now)
    assert coordinator._wait_for_later_bar(now, PENDING_REPORT) is True
    assert finished == ["RETAINED_GAP"] and coordinator.window is None and coordinator.repair_blocked is None
    assert coordinator.next_plan_at == datetime(2026, 11, 27, 15, 14, 5, tzinfo=UTC)   # the 15:13 bar can exist
    assert "waits for a later provider bar (AMT); re-check at 2026-11-27T15:14:05+00:00 (1/5)" in capsys.readouterr().err
    for _ in range(rule.MAX_CONFIRMED_EMPTY_RECHECKS - 1):
        coordinator.window = SimpleNamespace(identity=SimpleNamespace(repair_id=UUID(int=3)))
        assert coordinator._wait_for_later_bar(now, PENDING_REPORT) is True
    assert coordinator._wait_for_later_bar(now, PENDING_REPORT) is False        # out of re-checks: today's path


def test_not_pending_off_and_record_keep_todays_path(monkeypatch, capsys):
    now = datetime(2026, 11, 27, 15, 13, 19, tzinfo=UTC)
    failed = {"status": "RETRYABLE_COVERAGE_PENDING",
              "members": [{"ticker": "AMT", "status": repair.PENDING_LATER_BAR},
                          {"ticker": "LEN", "status": "FAILED", "detail": "ValueError:x"}]}
    _env(monkeypatch, on="ON", recheck="ON")
    coordinator, finished = _coordinator(monkeypatch, now)
    assert coordinator._wait_for_later_bar(now, failed) is False and finished == []
    _env(monkeypatch, on="ON")
    coordinator, finished = _coordinator(monkeypatch, now)
    assert coordinator._wait_for_later_bar(now, PENDING_REPORT) is False and finished == []
    _env(monkeypatch, on="ON", recheck="RECORD")
    coordinator, finished = _coordinator(monkeypatch, now)
    marked = {"status": "RETRYABLE_COVERAGE_PENDING",
              "members": [{"ticker": "AMT", "status": "FAILED", "detail": f"ValueError:... ({repair.RECHECK_RECORD_MARK})"}]}
    assert coordinator._wait_for_later_bar(now, marked) is False
    assert coordinator._wait_for_later_bar(now, marked) is False and finished == []
    assert capsys.readouterr().err.count("RECORD: hole 2026-11-27T15:11:00+00:00") == 1


def test_block_names_the_child_failure(monkeypatch, capsys):
    _env(monkeypatch)
    now = datetime(2026, 11, 27, 15, 18, 22, tzinfo=UTC)
    coordinator, _ = _coordinator(monkeypatch, now)
    stderr = "Traceback (most recent call last):\n  ...\nValueError: gap repair plan conflicts with durable gap state\n"
    coordinator._block_repair(now, "BLOCKED_CONFIGURATION", detail=coordinator._child_failure_detail(None, stderr))
    err = capsys.readouterr().err
    assert "Advanced hybrid repair blocked: BLOCKED_CONFIGURATION\n" in err
    assert ("failure detail (hole 2026-11-27T15:11:00+00:00 - 2026-11-27T15:12:00+00:00): ValueError: gap repair plan "
            "conflicts with durable gap state") in err
    assert coordinator.terminal_holes == {}                                    # OFF: nothing remembered
    assert coordinator.next_plan_at == now + timedelta(seconds=script.REPAIR_BLOCKED_RETRY_SECONDS)


def test_skip_on_looks_past_a_blocked_hole_until_its_back_off_ends(monkeypatch):
    _env(monkeypatch, on="ON", skip="ON")
    now = datetime(2026, 11, 27, 15, 18, 22, tzinfo=UTC)
    coordinator, _ = _coordinator(monkeypatch, now)
    coordinator.planned_hole = (H1511, H1511 + 2 * MINUTE)
    coordinator._block_repair(now, "BLOCKED_CONFIGURATION")
    assert coordinator.next_plan_at == now + timedelta(seconds=5)             # newer holes need not wait 300 s
    assert coordinator._skip_holes(now) == ((H1511, H1511 + 2 * MINUTE),)
    assert coordinator._skip_holes(now + timedelta(seconds=300)) == ()       # tried again after the back-off
    coordinator._block_repair(now, "AUTHORIZATION_EXHAUSTED")                 # the budget is not the hole's fault
    assert coordinator.terminal_holes[H1511][2] == 1
    for blocks in range(2, script.REPAIR_MAXIMUM_RETRIES + 1):
        coordinator._block_repair(now, "BLOCKED_GAP")
    assert coordinator._skip_holes(now + timedelta(hours=1)) == ((H1511, H1511 + 2 * MINUTE),)   # out of tries


def test_planner_and_member_hole_look_past_skipped_minutes(monkeypatch):
    _env(monkeypatch, on="ON", skip="ON")
    members = (AMT, 1, 2)
    start = datetime(2026, 11, 27, 15, 0, tzinfo=UTC)
    minutes = [start + MINUTE * i for i in range(40)]
    lacking = {(AMT, H1511), (AMT, H1511 + MINUTE), (AMT, datetime(2026, 11, 27, 15, 31, tzinfo=UTC))}
    present = {(m, t) for m in members for t in minutes} - lacking
    cursor = MagicMock()
    cursor.fetchone.return_value = (start,)
    cursor.fetchall.return_value = [(m,) for m in members]
    monkeypatch.setattr(script, "load_stored_minutes_cursor",
                        lambda _c, **kw: {k for k in present if kw["start"] <= k[1] < kw["end"]})
    through = datetime(2026, 11, 27, 15, 35, tzinfo=UTC)
    plain = script._load_hybrid_progress_cursor(cursor, SCOPE.plan_id, SCOPE.cohort_id, session_open=start,
                                                through=through)
    assert plain[1:3] == (H1511, H1511 + 2 * MINUTE)                          # OFF: the oldest hole, forever
    skipped = script._load_hybrid_progress_cursor(cursor, SCOPE.plan_id, SCOPE.cohort_id, session_open=start,
                                                  through=through, skip_holes=((H1511, H1511 + 2 * MINUTE),))
    assert skipped[1:3] == (datetime(2026, 11, 27, 15, 31, tzinfo=UTC), datetime(2026, 11, 27, 15, 32, tzinfo=UTC))
    monkeypatch.setenv(rule.MEMBER_HOLE_GRACE_SWITCH, "65")
    now = datetime(2026, 11, 27, 15, 13, 5, tzinfo=UTC) + timedelta(minutes=1)
    coordinator, _ = _coordinator(monkeypatch, now, present=present)
    assert coordinator._member_hole(now, H1511 - MINUTE, members) == (H1511, H1511 + 2 * MINUTE)
    assert coordinator._member_hole(now, H1511 - MINUTE, members,
                                    skip_holes=((H1511, H1511 + 2 * MINUTE),)) == (None, None)
