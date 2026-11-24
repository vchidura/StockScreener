"""G106 F0DTE management status (Nov 23): REALTIME_V3_F0DTE_MANAGEMENT on the Options window (OFF / RECORD / ON).

Each window marks the session's F0DTE alerts at the cutoff (the window's NBBO midpoint marks) against the alert's own
management rule (options/outcomes.py detector_management_crossing: stop -35%, target +50% of the ask at detection);
MONITORING until the first crossing, which sticks; EXPIRED at the exit deadline without one. OFF keeps no marks, runs no
SQL, logs and writes nothing; RECORD logs; ON writes `management_status`, the refreshed `current_mark` and
`management_follow` on the alert."""

import inspect
import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_f0dte_management as management
from realtime.advanced_options_f0dte_management import (
    CLOSED,
    EXPIRED,
    F0DTE_MANAGEMENT_POLICY_SHA256,
    F0DTE_MANAGEMENT_RECORD_EVENT,
    F0DTE_MANAGEMENT_RECORD_FAILED_EVENT,
    F0DTE_MANAGEMENT_SETTING,
    FOLLOW_KEY,
    MANAGEMENT_STATUSES,
    MONITORING,
    OPEN,
    STOP_LOSS_HIT,
    TARGET_MET,
    F0DTEManagementMode,
    WindowMark,
    apply_f0dte_management_cursor,
    f0dte_management_mode,
    follow_management,
    managed_alert,
    remember_f0dte_management_marks,
)
from realtime.contracts import canonical_json, canonical_sha256

SESSION = date(2026, 11, 20)
TRIGGER = datetime(2026, 11, 20, 14, 59, 19, 672186, tzinfo=UTC)
CLOSE = datetime(2026, 11, 20, 21, 0, tzinfo=UTC)
COHORT = UUID(int=9)
INSTRUMENT = 27890
POLICY = {"mark_basis": "NBBO_MIDPOINT", "entry_basis": "ASK_AT_DETECTION", "strategy_name": "ZERO_DTE_INTRADAY",
          "policy_version": "f0dte_intraday_management_v1", "stop_loss_fraction": "0.35",
          "maximum_hold_seconds": 2700, "take_profit_fraction": "0.5", "exit_before_close_minutes": 15}
DETECTION_MARK = {"status": "FRESH", "estimated_cost": "1.30", "market_time": "2026-11-20T14:59:19.542000+00:00",
                  "package_price": "390.00000000", "valuation_policy_sha256": "a" * 64}


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(F0DTE_MANAGEMENT_SETTING, raising=False)
    management._MARKS.clear()
    management._BLOCKS.clear()
    management._BLOCKS_SESSION[0] = None


def _projection(**extra):
    """The stored F0DTE session alert (AVGO 335 C, Nov 20: entry 4.10 at the ask, stop 2.665, target 6.15)."""
    document = {
        "detector_id": "F0DTE", "underlyer": "AVGO", "session_date": SESSION.isoformat(), "direction": 1,
        "triggered_at": TRIGGER.isoformat(), "exit_deadline": (TRIGGER + timedelta(seconds=2700)).isoformat(),
        "management_status": "UNAVAILABLE", "management_policy": dict(POLICY), "current_mark": dict(DETECTION_MARK),
        "observation": {"contract": "f0dte-evaluation-v1", "instrument_id": INSTRUMENT,
                        "contract_ticker": "O:AVGO261120C00335000", "entry_limit": "4.1000"},
        "original_package": {"net_premium": "-410.00000000", "capital_at_risk": "410.00000000",
                             "expiration_date": "2026-11-20",
                             "legs": [{"side": "BUY", "ratio": 1, "multiplier": 100, "contract_id": 55,
                                       "contract_ticker": "O:AVGO261120C00335000", "expiration_date": "2026-11-20"}]},
    }
    document.update(extra)
    return document


def _alert(**extra):
    found = managed_alert("a-avgo", _projection(**extra), session_close=CLOSE, expiry_close=CLOSE)
    assert not isinstance(found, str), found
    return found


def _mark(minutes, bid, ask, seconds=0):
    at = TRIGGER + timedelta(minutes=minutes, seconds=seconds)
    return WindowMark(Decimal(bid), Decimal(ask), at, at + timedelta(milliseconds=100))


def _cutoff(minutes, seconds=1):
    return TRIGGER + timedelta(minutes=minutes, seconds=seconds)


# --- switch and wiring ---------------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert f0dte_management_mode({}) is F0DTEManagementMode.OFF
    assert f0dte_management_mode({F0DTE_MANAGEMENT_SETTING: " "}) is F0DTEManagementMode.OFF
    assert f0dte_management_mode({F0DTE_MANAGEMENT_SETTING: "record"}) is F0DTEManagementMode.RECORD
    assert f0dte_management_mode({F0DTE_MANAGEMENT_SETTING: " On "}) is F0DTEManagementMode.ON
    for bad in ("YES", "1", "TRUE"):
        with pytest.raises(ValueError, match=F0DTE_MANAGEMENT_SETTING):
            f0dte_management_mode({F0DTE_MANAGEMENT_SETTING: bad})


def test_prepare_checks_the_switch_and_returns_its_mode():
    assert management.prepare_f0dte_management({}) is F0DTEManagementMode.OFF
    assert management.prepare_f0dte_management({F0DTE_MANAGEMENT_SETTING: "RECORD"}) is F0DTEManagementMode.RECORD
    with pytest.raises(ValueError, match=F0DTE_MANAGEMENT_SETTING):
        management.prepare_f0dte_management({F0DTE_MANAGEMENT_SETTING: "MAYBE"})


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "YES")
    with pytest.raises(ValueError, match=F0DTE_MANAGEMENT_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    for value in ("RECORD", "ON"):
        monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, value)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_the_projection_writer_runs_the_step_after_the_session_alerts_and_the_os_follow_up():
    from realtime import advanced_options_projection as projection

    source = inspect.getsource(projection.persist_advanced_options_projection_cursor)
    assert (source.index("persist_options_session_alerts_cursor") < source.index("apply_os_alert_follow_cursor")
            < source.index("apply_f0dte_management_cursor"))


def test_the_window_keeps_its_marks_right_after_producing_them():
    from realtime import advanced_options_p8_window as window

    source = inspect.getsource(window.build_and_run_p8_serial_window)
    assert source.index(".produce()") < source.index("remember_f0dte_management_marks(cutoff, marks)") < source.index(
        "run_f0dte_window(")


def test_statuses_are_the_storage_check_values():
    assert MANAGEMENT_STATUSES == ("MONITORING", "TARGET_MET", "STOP_LOSS_HIT", "EXPIRED")


# --- the rule ------------------------------------------------------------------------------------------------------------------

def test_inputs_name_the_deadline_rule_and_refuse_what_cannot_be_followed():
    alert = _alert()
    assert alert.exit_deadline == TRIGGER + timedelta(seconds=2700) and alert.deadline_reason == "MAXIMUM_HOLD"
    late = TRIGGER.replace(hour=20, minute=30)
    found = managed_alert("x", _projection(triggered_at=late.isoformat(), exit_deadline=None), session_close=CLOSE,
                          expiry_close=CLOSE)
    assert found.exit_deadline == CLOSE - timedelta(minutes=15) and found.deadline_reason == "BEFORE_CLOSE"
    assert managed_alert("x", _projection(management_policy={}), session_close=CLOSE) == "NO_MANAGEMENT_POLICY"
    assert managed_alert("x", _projection(management_policy={**POLICY, "mark_basis": "LAST"}),
                         session_close=CLOSE) == "MARK_BASIS_UNSUPPORTED"
    broken = _projection()
    broken["observation"].pop("instrument_id")
    assert managed_alert("x", broken, session_close=CLOSE) == "MANAGEMENT_INPUTS_INCOMPLETE"


def test_the_trigger_window_is_monitoring_and_the_detection_mark_never_counts():
    alert = _alert()
    block = follow_management(alert, None, _mark(0, "3.70", "4.10", -1), cutoff=TRIGGER)
    assert (block["status"], block["window"], block["marks_checked"]) == (MONITORING, "TRIGGER_WINDOW", 0)
    assert (block["entry"], block["stop"], block["target"]) == ("4.1", "2.665", "6.15")
    assert block["policy_sha256"] == F0DTE_MANAGEMENT_POLICY_SHA256 and block["tracking"] == OPEN


def test_a_stop_crossing_sticks_and_never_flips_back():
    alert = _alert()
    first = follow_management(alert, None, _mark(3, "2.71", "2.87"), cutoff=_cutoff(4))
    assert first["status"] == MONITORING and first["last_mark"]["mid"] == "2.79" and first["marks_checked"] == 1
    hit = follow_management(alert, first, _mark(8, "2.39", "2.53"), cutoff=_cutoff(9))
    assert hit["status"] == STOP_LOSS_HIT and hit["status_at"] == _mark(8, "1", "1").market_time.isoformat()
    assert hit["crossing"]["mark"] == "2.46" and hit["crossing"]["threshold"] == "2.665"
    assert hit["crossing"]["minutes_after_trigger"] == 8.0
    back = follow_management(alert, hit, _mark(14, "6.20", "6.40"), cutoff=_cutoff(15))  # above the target later
    assert back["status"] == STOP_LOSS_HIT and back["crossing"] == hit["crossing"]
    assert back["last_mark"]["mid"] == "6.3"  # the current mark is still followed until the deadline
    done = follow_management(alert, back, _mark(46, "0.20", "0.30"), cutoff=_cutoff(46))
    assert done["status"] == STOP_LOSS_HIT and done["tracking"] == CLOSED and done["expired"] is None
    assert done["window"] == "MARK_AFTER_EXIT_DEADLINE"
    assert follow_management(alert, done, _mark(50, "9", "9.2"), cutoff=_cutoff(50)) == done  # closed: unchanged


def test_a_target_crossing_at_the_threshold():
    alert = _alert()
    block = follow_management(alert, None, _mark(10, "6.10", "6.20"), cutoff=_cutoff(10))
    assert block["status"] == TARGET_MET and block["crossing"]["threshold"] == "6.15"


def test_no_crossing_by_the_deadline_is_expired_after_the_last_mark_is_checked():
    alert = _alert()
    block = follow_management(alert, None, _mark(20, "3.00", "3.20"), cutoff=_cutoff(20))
    # The deadline window: its mark (before the deadline) is checked first, then the time exit.
    last = follow_management(alert, block, _mark(44, "3.40", "3.60"), cutoff=_cutoff(45, 30))
    assert last["status"] == EXPIRED and last["status_at"] == alert.exit_deadline.isoformat()
    assert last["expired"]["reason"] == "MAXIMUM_HOLD" and last["expired"]["last_mark"]["mid"] == "3.5"
    assert last["tracking"] == CLOSED and last["marks_checked"] == 2
    crossed_at_deadline = follow_management(alert, block, _mark(44, "6.50", "6.60"), cutoff=_cutoff(45, 30))
    assert crossed_at_deadline["status"] == TARGET_MET and crossed_at_deadline["expired"] is None


def test_missing_and_unusable_marks_never_cross():
    alert = _alert()
    block = follow_management(alert, None, None, cutoff=_cutoff(5))
    assert (block["status"], block["window"], block["marks_missing"]) == (MONITORING, "NO_MARK", 1)
    for mark, reason in ((_mark(-1, "1", "1.1"), "MARK_AT_OR_BEFORE_TRIGGER"), (_mark(9, "1", "1.1"),
                                                                                "MARK_AFTER_CUTOFF"),
                         (WindowMark(Decimal("2"), Decimal("1"), _cutoff(4) - timedelta(seconds=2)), "INVALID_QUOTE")):
        found = follow_management(alert, None, mark, cutoff=_cutoff(5))
        assert (found["status"], found["window"]) == (MONITORING, reason)


def test_a_rerun_of_the_same_window_changes_nothing():
    alert = _alert()
    block = follow_management(alert, None, _mark(3, "2.71", "2.87"), cutoff=_cutoff(4))
    assert follow_management(alert, block, _mark(3, "1.0", "1.1"), cutoff=_cutoff(4)) == block
    assert follow_management(alert, block, _mark(2, "1.0", "1.1"), cutoff=_cutoff(3)) == block  # an older window


# --- the window's step ---------------------------------------------------------------------------------------------------------

class ManagementCursor:
    """The projection transaction's TUPLE cursor: the alert read and the update."""

    def __init__(self, alerts, fail_read=False):
        self.alerts, self.statements, self.result, self.description = dict(alerts), [], [], None
        self.fail_read = fail_read

    def execute(self, sql, params=()):
        self.statements.append(sql)
        if sql.split()[0] in {"SAVEPOINT", "RELEASE", "ROLLBACK"}:
            self.result, self.description = [], None
        elif sql in (management._ALERTS_SQL, management._ALERTS_FOR_UPDATE_SQL):
            if self.fail_read:
                raise RuntimeError("read failed")
            cohort, start, end, schema, session, detector = params
            assert (cohort, schema, session, detector) == (str(COHORT), "options-alert-session-v1",
                                                           SESSION.isoformat(), "F0DTE")
            assert end - start == timedelta(days=1)
            self.description = (("alert_id",), ("projection",))
            self.result = [(key, json.loads(value)) for key, value in sorted(self.alerts.items())
                           if json.loads(value)["detector_id"] == "F0DTE"]
        elif sql == management._UPDATE_SQL:
            sha, projection, alert_id = params
            assert sha == canonical_sha256(json.loads(projection))
            self.alerts[alert_id] = projection
        else:
            raise AssertionError(f"unexpected statement: {sql}")

    def fetchall(self):
        return self.result


def _table():
    return {"a-avgo": canonical_json(_projection()),
            "b-o1": canonical_json({"detector_id": "O1", "session_date": SESSION.isoformat()})}


def _lines(text, event=F0DTE_MANAGEMENT_RECORD_EVENT):
    return [json.loads(line.split(" ", 1)[1]) for line in text.strip().splitlines() if line.split(" ", 1)[0] == event]


def _evidence(mark: WindowMark, instrument=INSTRUMENT):
    return SimpleNamespace(instrument_id=instrument, bid=mark.bid, ask=mark.ask, market_time=mark.market_time,
                           observed_time=mark.observed_time, midpoint=mark.mid)


def _run(cursor, cutoff, mark=None):
    remember_f0dte_management_marks(cutoff, [] if mark is None else [_evidence(mark), _evidence(mark, 1)])
    return apply_f0dte_management_cursor(cursor, cohort_id=COHORT, session_date=SESSION.isoformat(), cutoff=cutoff)


def test_off_keeps_no_marks_runs_no_sql_and_logs_nothing(monkeypatch, capsys):
    for value in (None, "OFF", " "):
        if value is not None:
            monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, value)
        cursor = ManagementCursor(_table())
        before = dict(cursor.alerts)
        assert _run(cursor, _cutoff(9), _mark(8, "2.39", "2.53")) == 0
        assert cursor.statements == [] and cursor.alerts == before and management._MARKS == {}
    assert capsys.readouterr().err == ""


def test_record_logs_the_would_be_status_and_writes_nothing(monkeypatch, capsys):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "RECORD")
    before = _table()
    cursor = ManagementCursor(before)
    assert _run(cursor, TRIGGER, _mark(0, "3.70", "4.10", -1)) == 0
    assert _run(cursor, _cutoff(4), _mark(3, "2.71", "2.87")) == 0
    assert _run(cursor, _cutoff(9), _mark(8, "2.39", "2.53")) == 0
    assert cursor.alerts == before and management._UPDATE_SQL not in cursor.statements
    assert management._ALERTS_FOR_UPDATE_SQL not in cursor.statements  # RECORD takes no row lock
    lines = _lines(capsys.readouterr().err)
    assert [line["counts"]["by_status"] for line in lines] == [{MONITORING: 1}, {MONITORING: 1}, {STOP_LOSS_HIT: 1}]
    assert lines[2]["counts"]["status_changes"] == {STOP_LOSS_HIT: 1} and lines[2]["counts"]["written"] == 0
    row = lines[2]["alerts"][0]
    assert (row["status"], row["mark"], row["stop"], row["status_changed"]) == (STOP_LOSS_HIT, "2.46", "2.665", True)
    assert (lines[2]["mode"], lines[2]["applied"], lines[2]["marks"], lines[2]["marks_state"]) == (
        "RECORD", False, 2, "KEPT")


def test_on_writes_status_current_mark_and_block_and_keeps_the_first_crossing(monkeypatch, capsys):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "ON")
    cursor = ManagementCursor(_table())
    assert _run(cursor, TRIGGER, _mark(0, "3.70", "4.10", -1)) == 1  # MONITORING from the trigger window
    stored = json.loads(cursor.alerts["a-avgo"])
    assert stored["management_status"] == MONITORING and stored["current_mark"] == DETECTION_MARK
    assert management._ALERTS_FOR_UPDATE_SQL in cursor.statements
    assert _run(cursor, _cutoff(9), _mark(8, "2.39", "2.53")) == 1
    management._BLOCKS.clear()  # a restarted process reads the stored block back
    assert _run(cursor, _cutoff(15), _mark(14, "6.20", "6.40")) == 1  # current mark refreshed, status kept
    stored = json.loads(cursor.alerts["a-avgo"])
    assert stored["management_status"] == STOP_LOSS_HIT and stored[FOLLOW_KEY]["crossing"]["mark"] == "2.46"
    mark = stored["current_mark"]
    assert mark["status"] == "FRESH" and Decimal(mark["signed_package_mark"]) == Decimal(-630)
    assert Decimal(mark["package_price"]) == Decimal(630)
    assert Decimal(mark["gross_pnl"]) == Decimal(220) and Decimal(mark["net_pnl"]) == Decimal("218.70")
    assert mark["estimated_cost"] == "1.30" and mark["market_time"] == _mark(14, "1", "1").market_time.isoformat()
    assert stored["observation"]["instrument_id"] == INSTRUMENT and stored["detector_id"] == "F0DTE"
    assert json.loads(cursor.alerts["b-o1"]) == {"detector_id": "O1", "session_date": SESSION.isoformat()}
    cursor.statements.clear()
    assert _run(cursor, _cutoff(15), _mark(14, "6.20", "6.40")) == 0  # the same window again: nothing to write
    assert management._UPDATE_SQL not in cursor.statements
    assert _run(cursor, _cutoff(46), None) == 1  # past the deadline: closed with the crossing status
    assert _run(cursor, _cutoff(51), _mark(50, "1", "1.1")) == 0  # closed: never written again
    stored = json.loads(cursor.alerts["a-avgo"])
    assert stored[FOLLOW_KEY]["tracking"] == CLOSED and stored["management_status"] == STOP_LOSS_HIT
    lines = _lines(capsys.readouterr().err)
    assert [line["counts"]["written"] for line in lines] == [1, 1, 1, 0, 1, 0]


def test_on_restores_the_status_a_session_alert_merge_overwrote(monkeypatch, capsys):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "ON")
    cursor = ManagementCursor(_table())
    _run(cursor, _cutoff(9), _mark(8, "2.39", "2.53"))
    stored = json.loads(cursor.alerts["a-avgo"])
    stored["management_status"] = "UNAVAILABLE"  # persist_options_session_alerts_cursor rewrites it on a merge
    cursor.alerts["a-avgo"] = canonical_json(stored)
    assert _run(cursor, _cutoff(9), _mark(8, "2.39", "2.53")) == 1
    assert json.loads(cursor.alerts["a-avgo"])["management_status"] == STOP_LOSS_HIT


def test_without_kept_marks_the_window_checks_nothing_and_says_so(monkeypatch, capsys):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "RECORD")
    cursor = ManagementCursor(_table())
    assert apply_f0dte_management_cursor(cursor, cohort_id=COHORT, session_date=SESSION, cutoff=_cutoff(9)) == 0
    (line,) = _lines(capsys.readouterr().err)
    assert line["marks_state"] == "NOT_KEPT_FOR_THIS_CUTOFF" and line["counts"]["windows"] == {"NO_MARK": 1}
    assert line["alerts"][0]["status"] == MONITORING


def test_an_alert_without_its_management_rule_is_skipped_and_named(monkeypatch, capsys):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "ON")
    cursor = ManagementCursor({"a-avgo": canonical_json(_projection(management_policy={}))})
    assert _run(cursor, _cutoff(9), _mark(8, "2.39", "2.53")) == 0
    (line,) = _lines(capsys.readouterr().err)
    assert line["counts"]["skipped"] == {"NO_MANAGEMENT_POLICY": 1} and line["counts"]["followed"] == 0


def test_an_alert_triggered_after_the_cutoff_is_not_followed_yet(monkeypatch, capsys):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "ON")
    before = _table()
    cursor = ManagementCursor(before)
    assert _run(cursor, TRIGGER - timedelta(minutes=5), None) == 0 and cursor.alerts == before
    (line,) = _lines(capsys.readouterr().err)
    assert line["counts"]["skipped"] == {"TRIGGERED_AFTER_THE_CUTOFF": 1} and line["alerts"] == []


def test_an_error_rolls_back_to_the_savepoint_and_never_fails_the_window(monkeypatch, capsys):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "ON")
    before = _table()
    cursor = ManagementCursor(before, fail_read=True)
    assert _run(cursor, _cutoff(9), _mark(8, "2.39", "2.53")) == 0 and cursor.alerts == before
    assert cursor.statements[-2:] == ["ROLLBACK TO SAVEPOINT f0dte_management", "RELEASE SAVEPOINT f0dte_management"]
    (failure,) = _lines(capsys.readouterr().err, F0DTE_MANAGEMENT_RECORD_FAILED_EVENT)
    assert failure["status"] == "RECORD_FAILED" and "read failed" in failure["reason"]


def test_kept_marks_are_bounded_to_the_last_cutoffs(monkeypatch):
    monkeypatch.setenv(F0DTE_MANAGEMENT_SETTING, "RECORD")
    for minute in range(10):
        remember_f0dte_management_marks(_cutoff(minute), [_evidence(_mark(minute, "1", "1.1"))])
    assert len(management._MARKS) == 4 and max(management._MARKS) == _cutoff(9).isoformat()
    remember_f0dte_management_marks(_cutoff(10), [SimpleNamespace(instrument_id="x")])  # never raises
    assert management._MARKS[_cutoff(10).isoformat()] == {}
