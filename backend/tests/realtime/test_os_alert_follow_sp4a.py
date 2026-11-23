"""G106 SP4a (Nov 22): REALTIME_V3_OS_ALERT_FOLLOW on the Options window (OFF / RECORD / ON).

The follow-up status of a published OS1 / OS2 alert from the stock's 5m bars after the signal bar: ACTIVE, FADED (a close
back inside the level), STOPPED (the stop touched), REVERSED (a close beyond the opposite level), TARGET_REACHED. Stored
events are never removed, so an alert never returns to ACTIVE. OFF runs no SQL; RECORD logs and writes nothing; ON
writes `setup_follow` on the alert."""

import inspect
import json
from datetime import UTC, date, datetime, timedelta
from uuid import UUID

import pytest

import realtime.advanced_options_os_alert_follow as follow
import realtime.equity_bar_repository as bar_repository
from realtime.advanced_options_os_alert_follow import (
    ACTIVE,
    FADED,
    FOLLOW_KEY,
    OS_ALERT_FOLLOW_POLICY_SHA256,
    OS_ALERT_FOLLOW_RECORD_EVENT,
    OS_ALERT_FOLLOW_RECORD_FAILED_EVENT,
    OS_ALERT_FOLLOW_SETTING,
    REVERSED,
    STOPPED,
    TARGET_REACHED,
    OSAlertFollowMode,
    apply_os_alert_follow_cursor,
    follow_setup,
    os_alert_follow_mode,
)
from realtime.contracts import canonical_json, canonical_sha256

SESSION = date(2026, 11, 20)
SIGNAL_AT = datetime(2026, 11, 20, 15, 0, tzinfo=UTC)
CUTOFF = datetime(2026, 11, 20, 16, 0, tzinfo=UTC)
COHORT = UUID(int=7)
SECURITY = "00000000-0000-0000-0000-000000000070"
# Bullish OS1: prior close 100, threshold 1 -> level 101, stop 100, opposite 99; trigger 101.1 -> target 102.2.
BULL = {"direction": 1, "prior_close": "100", "threshold": "1", "stop": "100", "target": "102.2",
        "trigger_price": "101.1", "market_time": SIGNAL_AT.isoformat(), "security_id": SECURITY, "signal_id": "s-1"}
BEAR = {**BULL, "direction": -1, "target": "97.8", "trigger_price": "98.9"}


@pytest.fixture(autouse=True)
def _switch_unset(monkeypatch):
    monkeypatch.delenv(OS_ALERT_FOLLOW_SETTING, raising=False)


def _bar(minutes, high, low, close):
    return {"bar_end": SIGNAL_AT + timedelta(minutes=minutes), "high": high, "low": low, "close": close}


def _statuses(block):
    return [event["status"] for event in block["events"]]


# --- switch ------------------------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert os_alert_follow_mode({}) is OSAlertFollowMode.OFF
    assert os_alert_follow_mode({OS_ALERT_FOLLOW_SETTING: " "}) is OSAlertFollowMode.OFF
    assert os_alert_follow_mode({OS_ALERT_FOLLOW_SETTING: "record"}) is OSAlertFollowMode.RECORD
    assert os_alert_follow_mode({OS_ALERT_FOLLOW_SETTING: " On "}) is OSAlertFollowMode.ON
    for bad in ("YES", "1", "TRUE"):
        with pytest.raises(ValueError, match=OS_ALERT_FOLLOW_SETTING):
            os_alert_follow_mode({OS_ALERT_FOLLOW_SETTING: bad})


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(OS_ALERT_FOLLOW_SETTING, "YES")
    with pytest.raises(ValueError, match=OS_ALERT_FOLLOW_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    for value in ("RECORD", "ON"):
        monkeypatch.setenv(OS_ALERT_FOLLOW_SETTING, value)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_the_projection_writer_calls_the_step_after_the_session_alerts():
    from realtime import advanced_options_projection as projection

    source = inspect.getsource(projection.persist_advanced_options_projection_cursor)
    assert source.index("persist_options_session_alerts_cursor") < source.index("apply_os_alert_follow_cursor")


# --- the rule ----------------------------------------------------------------------------------------------------------------

def test_a_breakout_that_holds_is_active_and_names_its_levels():
    block = follow_setup(BULL, [_bar(5, "101.6", "101.2", "101.5"), _bar(10, "101.9", "101.3", "101.8")], None, CUTOFF)
    assert (block["status"], block["events"], block["first_change"]) == (ACTIVE, [], None)
    assert (block["level"], block["stop"], block["target"], block["opposite_level"]) == ("101", "100", "102.2", "99")
    assert block["bars_followed"] == 2 and block["last_close"] == "101.8"
    assert block["policy_sha256"] == OS_ALERT_FOLLOW_POLICY_SHA256


def test_a_close_back_inside_the_level_is_faded_then_stopped_then_reversed():
    bars = [_bar(5, "101.4", "100.7", "100.8"),   # closes inside the level: FADED
            _bar(10, "100.9", "99.95", "100.3"),  # touches the stop: STOPPED
            _bar(15, "100.4", "98.8", "98.9"),    # closes beyond the opposite level: REVERSED
            _bar(20, "103", "98", "102.5")]       # after REVERSED nothing is added
    block = follow_setup(BULL, bars, None, CUTOFF)
    assert _statuses(block) == [FADED, STOPPED, REVERSED] and block["status"] == REVERSED
    assert block["first_change"] == {"status": FADED, "at": (SIGNAL_AT + timedelta(minutes=5)).isoformat()}
    assert [event["price"] for event in block["events"]] == ["100.8", "100", "98.9"]


def test_a_wick_back_inside_without_a_close_is_still_active():
    assert follow_setup(BULL, [_bar(5, "101.5", "100.6", "101.2")], None, CUTOFF)["status"] == ACTIVE


def test_target_reached_ends_the_follow_up():
    bars = [_bar(5, "102.3", "101.2", "102.1"), _bar(10, "102", "100.5", "100.6")]
    block = follow_setup(BULL, bars, None, CUTOFF)
    assert _statuses(block) == [TARGET_REACHED] and block["status"] == TARGET_REACHED


def test_target_after_a_fade_is_the_latest_status_and_the_fade_stays_first():
    bars = [_bar(5, "101.2", "100.7", "100.8"), _bar(10, "102.4", "100.8", "102.3")]
    block = follow_setup(BULL, bars, None, CUTOFF)
    assert _statuses(block) == [FADED, TARGET_REACHED] and block["status"] == TARGET_REACHED
    assert block["first_change"]["status"] == FADED


def test_one_bar_with_a_target_touch_and_a_close_inside_reads_faded():
    block = follow_setup(BULL, [_bar(5, "102.3", "100.7", "100.9")], None, CUTOFF)
    assert _statuses(block) == [TARGET_REACHED, FADED] and block["status"] == FADED


def test_bearish_is_the_mirror():
    bars = [_bar(5, "99.4", "98.7", "99.2"),     # closes back above the level 99: FADED
            _bar(10, "100.1", "99.1", "99.6"),   # touches the stop 100: STOPPED
            _bar(15, "101.4", "99.5", "101.2")]  # closes above the opposite level 101: REVERSED
    block = follow_setup(BEAR, bars, None, CUTOFF)
    assert _statuses(block) == [FADED, STOPPED, REVERSED]
    assert follow_setup(BEAR, [_bar(5, "98.8", "97.7", "98.0")], None, CUTOFF)["status"] == TARGET_REACHED


def test_only_bars_after_the_signal_bar_and_known_by_the_cutoff_count():
    bars = [_bar(0, "101.2", "100.5", "100.6"),    # the signal bar itself
            _bar(-5, "100.9", "100.1", "100.2"),   # before it
            _bar(65, "100.5", "99.0", "99.1")]     # ends after the cutoff
    block = follow_setup(BULL, bars, None, CUTOFF)
    assert block["status"] == ACTIVE and block["bars_followed"] == 0


def test_stored_events_are_kept_and_an_alert_never_returns_to_active():
    first = follow_setup(BULL, [_bar(5, "101.2", "100.7", "100.8")], None, CUTOFF)
    assert first["status"] == FADED
    # The bar is revised to a close above the level, and the price recovers: the stored fade stays.
    revised = [_bar(5, "101.4", "101.0", "101.3"), _bar(10, "101.8", "101.2", "101.6")]
    again = follow_setup(BULL, revised, first, CUTOFF)
    assert again["status"] == FADED and again["events"] == first["events"] and again["bars_followed"] == 2
    later = follow_setup(BULL, [*revised, _bar(15, "101.5", "99.9", "100.2")], again, CUTOFF)
    assert _statuses(later) == [FADED, STOPPED]  # FADED is not recorded twice


# --- the window's step ---------------------------------------------------------------------------------------------------------

def _projection(detector="OS1", signal=BULL, **extra):
    return {"detector_id": detector, "underlyer": "AAPL", "session_date": SESSION.isoformat(), "direction": 1,
            "triggered_at": (SIGNAL_AT + timedelta(minutes=3)).isoformat(),
            "observation": {"contract": "advanced-options-stock-first-evaluation-v2", "signal": dict(signal)}, **extra}


class FollowCursor:
    """The projection transaction's TUPLE cursor: the alert read, the instruments read and the update."""

    def __init__(self, alerts, fail_instruments=False):
        self.alerts, self.statements, self.result, self.description = dict(alerts), [], [], None
        self.fail_instruments = fail_instruments

    def execute(self, sql, params=()):
        self.statements.append(sql)
        if sql.split()[0] in {"SAVEPOINT", "RELEASE", "ROLLBACK"}:
            self.result, self.description = [], None
        elif sql == follow._ALERTS_SQL:
            cohort, start, end, schema, session = params
            assert (cohort, schema, session) == (str(COHORT), "options-alert-session-v1", SESSION.isoformat())
            assert end - start == timedelta(days=1)
            self.description = (("alert_id",), ("projection",))
            self.result = [(key, json.loads(value)) for key, value in sorted(self.alerts.items())
                           if json.loads(value)["detector_id"] in ("OS1", "OS2")]
        elif sql == follow._INSTRUMENTS_SQL:
            if self.fail_instruments:
                raise RuntimeError("read failed")
            self.description = (("instrument_id",), ("security_id",))
            self.result = [(70, SECURITY)]
        elif sql == follow._UPDATE_SQL:
            sha, projection, alert_id = params
            assert sha == canonical_sha256(json.loads(projection))
            self.alerts[alert_id] = projection
        else:
            raise AssertionError(f"unexpected statement: {sql}")

    def fetchall(self):
        return self.result


def _bars(monkeypatch, bars):
    calls = []

    def fake(cursor, **kwargs):
        calls.append(kwargs)
        return {70: [{"bar_end": bar["bar_end"], "high_price": bar["high"], "low_price": bar["low"],
                      "close_price": bar["close"], "is_final": True, "session_date": SESSION,
                      "observed_at": bar["bar_end"] + timedelta(seconds=20)} for bar in bars]}

    monkeypatch.setattr(bar_repository, "load_known_bar_revisions_cursor", fake)
    return calls


def _lines(text, event=OS_ALERT_FOLLOW_RECORD_EVENT):
    return [json.loads(line.split(" ", 1)[1]) for line in text.strip().splitlines() if line.split(" ", 1)[0] == event]


def _run(cursor, cutoff=CUTOFF):
    return apply_os_alert_follow_cursor(cursor, cohort_id=COHORT, session_date=SESSION.isoformat(), cutoff=cutoff)


def _table():
    return {"a-os1": canonical_json(_projection()),
            "b-o3": canonical_json({"detector_id": "O3", "session_date": SESSION.isoformat()})}


def test_off_runs_no_sql_and_logs_nothing(monkeypatch, capsys):
    calls = _bars(monkeypatch, [_bar(5, "101.2", "100.7", "100.8")])
    for value in (None, "OFF"):
        if value:
            monkeypatch.setenv(OS_ALERT_FOLLOW_SETTING, value)
        cursor = FollowCursor(_table())
        assert _run(cursor) == 0 and cursor.statements == []
    assert calls == [] and capsys.readouterr().err == ""


def test_record_logs_the_status_and_writes_nothing(monkeypatch, capsys):
    monkeypatch.setenv(OS_ALERT_FOLLOW_SETTING, "RECORD")
    calls = _bars(monkeypatch, [_bar(5, "101.2", "100.7", "100.8")])
    before = _table()
    cursor = FollowCursor(before)
    assert _run(cursor) == 0 and cursor.alerts == before
    assert follow._UPDATE_SQL not in cursor.statements
    assert cursor.statements[0] == "SAVEPOINT os_alert_follow" and cursor.statements[-1] == "RELEASE SAVEPOINT os_alert_follow"
    (call,) = calls  # one bar read: this session's final 5m bars known by the cutoff
    assert (call["interval"], call["basis"], call["known_by"], call["end"]) == ("5m", "RAW_UNADJUSTED", CUTOFF, CUTOFF)
    (line,) = _lines(capsys.readouterr().err)
    assert (line["mode"], line["applied"], line["status"]) == ("RECORD", False, "OK")
    assert line["counts"]["os_alerts"] == 1 and line["counts"]["by_status"] == {FADED: 1}
    assert line["counts"]["status_changes"] == {FADED: 1} and line["counts"]["written"] == 0
    assert line["alerts"][0]["status"] == FADED and line["alerts"][0]["status_changed"] is True


def test_on_writes_the_block_once_and_only_again_when_it_changes(monkeypatch, capsys):
    monkeypatch.setenv(OS_ALERT_FOLLOW_SETTING, "ON")
    _bars(monkeypatch, [_bar(5, "101.2", "100.7", "100.8")])
    cursor = FollowCursor(_table())
    assert _run(cursor) == 1
    stored = json.loads(cursor.alerts["a-os1"])
    block = stored[FOLLOW_KEY]
    assert block["status"] == FADED and block["checked_cutoff"] == CUTOFF.isoformat()
    assert stored["observation"]["signal"] == BULL and stored["detector_id"] == "OS1"  # nothing else changes
    assert json.loads(cursor.alerts["b-o3"]) == {"detector_id": "O3", "session_date": SESSION.isoformat()}
    cursor.statements.clear()
    assert _run(cursor) == 0 and follow._UPDATE_SQL not in cursor.statements  # same bars: nothing to write
    _bars(monkeypatch, [_bar(5, "101.2", "100.7", "100.8"), _bar(10, "100.9", "99.9", "100.2")])
    assert _run(cursor) == 1
    assert [e["status"] for e in json.loads(cursor.alerts["a-os1"])[FOLLOW_KEY]["events"]] == [FADED, STOPPED]
    lines = _lines(capsys.readouterr().err)
    assert [line["counts"]["written"] for line in lines] == [1, 0, 1]
    assert lines[1]["counts"]["status_changes"] == {} and lines[2]["counts"]["status_changes"] == {STOPPED: 1}


def test_an_alert_without_signal_levels_is_skipped_and_named(monkeypatch, capsys):
    monkeypatch.setenv(OS_ALERT_FOLLOW_SETTING, "ON")
    _bars(monkeypatch, [])
    signal = {key: value for key, value in BULL.items() if key != "threshold"}
    cursor = FollowCursor({"a-os2": canonical_json(_projection("OS2", signal))})
    assert _run(cursor) == 0
    (line,) = _lines(capsys.readouterr().err)
    assert line["counts"]["skipped"] == {"NO_SIGNAL_LEVELS": 1} and line["counts"]["followed"] == 0


def test_an_error_rolls_back_to_the_savepoint_and_never_fails_the_window(monkeypatch, capsys):
    monkeypatch.setenv(OS_ALERT_FOLLOW_SETTING, "ON")
    _bars(monkeypatch, [_bar(5, "101.2", "100.7", "100.8")])
    before = _table()
    cursor = FollowCursor(before, fail_instruments=True)
    assert _run(cursor) == 0 and cursor.alerts == before
    assert cursor.statements[-2:] == ["ROLLBACK TO SAVEPOINT os_alert_follow", "RELEASE SAVEPOINT os_alert_follow"]
    (failure,) = _lines(capsys.readouterr().err, OS_ALERT_FOLLOW_RECORD_FAILED_EVENT)
    assert failure["status"] == "RECORD_FAILED" and "read failed" in failure["reason"]
