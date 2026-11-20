"""G106 D12 V-SKEW (W1-D, Nov 19 night): 25-delta put/call skew at 7 and 30 days per name against its own daily history,
RECORD only.

`REALTIME_V3_OPTIONS_VSKEW` (options-scheduler): OFF (default) = no SQL, no line, no key in the cycle result and no
argument in the cycle call; RECORD = after each window's chain capture one read-only transaction (the band rows of the
window's COMPLETE captures; the session's first window also the daily history), one `OPTIONS_VSKEW_RECORD` line per window
and one `OPTIONS_VSKEW_HISTORY` line per session. Matched deltas and maturities, interpolation only (an uncovered tenor is
UNAVAILABLE and never enters a percentile or an extreme); anything but OFF / RECORD refuses start."""
from __future__ import annotations

import importlib
import json
import math
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from statistics import median

import pytest

from realtime import advanced_options_vskew as vskew
from realtime.advanced_options_levels import LINE_BYTE_LIMIT, render_line
from test_advanced_options_levels import (
    RECEIPT,
    Cursor,
    Lines,
    Provider,
    _attached_cycle,
    _service,
)

UTC = timezone.utc
SWITCH = vskew.VSKEW_SETTING
SESSION = date(2026, 11, 19)
CUTOFF = datetime(2026, 11, 19, 18, 0, tzinfo=UTC)
OBSERVED = CUTOFF + timedelta(seconds=75)
SPOT = Decimal("600")


def expiry_rows(days, put25, call25, *, name="SPY", observed=OBSERVED, sides=("put", "call"), spot=SPOT):
    """Two puts (delta -.30 / -.20) and two calls (.30 / .20) whose 25-delta IVs are `put25` / `call25` (the midpoint
    of a linear interpolation in delta)."""
    expiry = SESSION + timedelta(days=days)
    rows = []
    for kind, legs in (("put", ((-0.30, put25 + 0.01, 590), (-0.20, put25 - 0.01, 580))),
                       ("call", ((0.30, call25 - 0.01, 610), (0.20, call25 + 0.01, 620)))):
        if kind not in sides:
            continue
        for delta, iv, strike in legs:
            rows.append({
                "underlying": name, "contract_type": kind, "expiration_date": expiry, "strike_price": Decimal(strike),
                "local_iv": iv, "local_delta": delta, "spot": spot, "underlying_price": spot, "risk_free_rate": 0.04,
                "dividend_yield": 0.0, "observed_at": observed,
            })
    return rows


def chain(overrides=None):
    """Expiries 5 / 12 / 26 / 33 days: 7d between 5 and 12, 30d between 26 and 33; `overrides` {days: (put25, call25)
    or None}."""
    plan = {5: (0.30, 0.20), 12: (0.28, 0.21), 26: (0.27, 0.22), 33: (0.26, 0.22)}
    plan.update(overrides or {})
    rows = []
    for days, values in sorted(plan.items()):
        if values is not None:
            rows += expiry_rows(days, *values)
    return rows


def expected(target_days, near, far, value_near, value_far):
    t1, t2, t = near / 365.0, far / 365.0, target_days / 365.0
    w1, w2 = value_near ** 2 * t1, value_far ** 2 * t2
    return math.sqrt((w1 + (w2 - w1) * (t - t1) / (t2 - t1)) / t)


def as_tuples(rows):
    return [tuple(row[name] for name in vskew.READ_COLUMNS) for row in rows]


# ---- the switch -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, expected_mode", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD")])
def test_mode_values(raw, expected_mode):
    assert vskew.vskew_mode({} if raw is None else {SWITCH: raw}).value == expected_mode


@pytest.mark.parametrize("raw", ["ON", "SHADOW", "1"])
def test_an_invalid_value_raises_naming_the_key(raw):
    with pytest.raises(ValueError, match=SWITCH):
        vskew.vskew_mode({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        vskew.start_vskew(raw)
    with pytest.raises(ValueError, match=SWITCH):
        vskew.parse_vskew_mode(1.5)


def test_the_options_scheduler_refuses_to_start_on_an_invalid_value(monkeypatch):
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    script_module = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    argv = ["--database", EXPECTED_V2_DATABASE_NAME, "--confirm-database-name", EXPECTED_V2_DATABASE_NAME,
            "--continuous", "--execute"]
    monkeypatch.setenv(SWITCH, "ON")
    with pytest.raises(ValueError, match=SWITCH):
        script_module.parse_args(argv)
    for good in ("", "OFF", "RECORD"):
        monkeypatch.setenv(SWITCH, good)
        assert script_module.parse_args(argv).continuous


# ---- the skew of one capture --------------------------------------------------------------------------------------------

def test_the_constant_maturities_interpolate_total_variance_between_matched_expiries():
    document = vskew.skew_document(chain(), observed_at=OBSERVED)
    assert document["available"] is True and document["expiries"] == 4 and document["matched"] == 4
    week, month = document["tenors"]["7"], document["tenors"]["30"]
    put7, call7 = expected(7, 5, 12, 0.30, 0.28), expected(7, 5, 12, 0.20, 0.21)
    assert week["put"] == pytest.approx(put7, abs=1e-4) and week["call"] == pytest.approx(call7, abs=1e-4)
    assert week["skew"] == pytest.approx(put7 - call7, abs=1e-4)
    assert week["method"] == "TOTAL_VARIANCE_INTERPOLATION" and week["skipped"] == 0
    assert week["bracket"] == [str(SESSION + timedelta(days=5)), str(SESSION + timedelta(days=12))]
    assert month["skew"] == pytest.approx(expected(30, 26, 33, 0.27, 0.26) - expected(30, 26, 33, 0.22, 0.22), abs=1e-4)


def test_an_expiry_on_the_tenor_is_exact():
    document = vskew.skew_document(chain({7: (0.31, 0.19)}), observed_at=OBSERVED)
    assert document["tenors"]["7"]["method"] == "EXACT_EXPIRY"
    assert document["tenors"]["7"]["skew"] == pytest.approx(0.12, abs=1e-4)


def test_no_extrapolation_an_uncovered_tenor_is_unavailable():
    document = vskew.skew_document(chain({5: None}), observed_at=OBSERVED)
    week = document["tenors"]["7"]
    assert week["skew"] is None and week["reason"] == "TENOR_OUTSIDE_COVERAGE_BEFORE_FIRST_EXPIRY:5D"
    document = vskew.skew_document(chain({33: None}), observed_at=OBSERVED)
    assert document["tenors"]["30"]["reason"] == "TENOR_OUTSIDE_COVERAGE_AFTER_LAST_EXPIRY:4D"
    assert document["available"] is True  # 7d is still there


def test_an_expiry_with_one_side_only_is_not_a_point_and_is_counted_as_skipped():
    rows = chain() + expiry_rows(8, 0.50, 0.10, sides=("put",))
    document = vskew.skew_document(rows, observed_at=OBSERVED)
    assert document["expiries"] == 5 and document["matched"] == 4
    week = document["tenors"]["7"]
    assert week["bracket"] == [str(SESSION + timedelta(days=5)), str(SESSION + timedelta(days=12))]
    assert week["skipped"] == 1
    # Without its 5-day partner the one-sided 8-day put is still not used: nothing brackets 7 days.
    document = vskew.skew_document(chain({5: None}) + expiry_rows(5, 0.30, 0.20, sides=("put",)),
                                   observed_at=OBSERVED)
    assert document["tenors"]["7"]["skew"] is None


def test_same_day_rows_are_ignored_and_missing_inputs_are_unavailable():
    rows = chain() + expiry_rows(0, 0.9, 0.1)
    assert vskew.skew_document(rows, observed_at=OBSERVED)["expiries"] == 4
    assert vskew.skew_document([], observed_at=OBSERVED) == {"available": False, "reason": "NO_BAND_ROWS", "rows": 0}
    no_spot = [dict(row, spot=None, underlying_price=None) for row in chain()]
    assert vskew.skew_document(no_spot, observed_at=OBSERVED)["reason"] == "SPOT_UNAVAILABLE"
    only_puts = [row for row in chain() if row["contract_type"] == "put"]
    document = vskew.skew_document(only_puts, observed_at=OBSERVED)
    assert document["available"] is False and document["tenors"]["7"]["reason"] == "NO_MATCHED_EXPIRIES"


def test_the_band_read_gives_the_iv_summarys_25_delta_ivs():
    """The A2 IV summary over a full chain (ATM rows and far wings added) has the same 25-delta IVs at both tenors."""
    from realtime.options_iv_summary_read import compute_iv_summary

    band = chain()
    extra = []
    for row in band:
        if row["local_delta"] in (0.30, -0.30):
            extra.append(dict(row, local_delta=0.5 if row["local_delta"] > 0 else -0.5, local_iv=0.25,
                              strike_price=Decimal(600)))
            extra.append(dict(row, local_delta=0.05 if row["local_delta"] > 0 else -0.05, local_iv=0.45,
                              strike_price=Decimal(680) if row["local_delta"] > 0 else Decimal(520)))
    full = [dict(row, day_volume=10, open_interest=100, bid=Decimal("1"), ask=Decimal("1.1"), implied_volatility=None,
                 delta=None) for row in band + extra]
    summary = compute_iv_summary(full, underlyer="SPY", session_date=SESSION, observed_at=OBSERVED, source="TEST")
    document = vskew.skew_document(band, observed_at=OBSERVED)
    for tenor in summary["tenors"]:
        if tenor["days"] in (7, 30):
            mine = document["tenors"][str(tenor["days"])]
            assert mine["skew"] == pytest.approx(-tenor["risk_reversal_25_delta"], abs=1e-4)
            assert mine["put"] == pytest.approx(tenor["put_25_delta_iv"], abs=1e-4)


# ---- the history comparison ---------------------------------------------------------------------------------------------

def test_percentile_is_mid_rank():
    assert vskew.percentile(5.0, [1.0, 2.0, 3.0, 4.0]) == 100.0
    assert vskew.percentile(0.0, [1.0, 2.0]) == 0.0
    assert vskew.percentile(2.0, [1.0, 2.0, 3.0, 4.0]) == 37.5
    assert vskew.percentile(1.0, []) is None


def history(values):
    return [(SESSION - timedelta(days=len(values) - index), value) for index, value in enumerate(values)]


@pytest.mark.parametrize("values, skew, pct, extreme, reason", [
    ([0.01, 0.02, 0.03, 0.04, 0.05], 0.06, 100.0, "HIGH", None),
    ([0.01, 0.02, 0.03, 0.04, 0.05], 0.005, 0.0, "LOW", None),
    ([0.01, 0.02, 0.03, 0.04, 0.05], 0.035, 60.0, None, None),
    ([0.01, 0.02, 0.03, 0.04], 0.06, 100.0, None, "HISTORY_SHORT:4"),
])
def test_compare_flags_extremes_only_with_enough_history(values, skew, pct, extreme, reason):
    entry = vskew.compare({"skew": skew, "put": 0.3, "call": 0.25}, history(values), state="LOADED")
    assert entry["pct"] == pct and entry["extreme"] == extreme and entry.get("extreme_reason") == reason
    assert entry["n"] == len(values) and entry["since"] == str(history(values)[0][0])
    assert entry["range"] == [round(min(values), 4), round(median(values), 4), round(max(values), 4)]


def test_compare_leaves_an_unavailable_tenor_alone_and_says_when_history_is_missing():
    unavailable = {"skew": None, "reason": "TENOR_OUTSIDE_COVERAGE_AFTER_LAST_EXPIRY:1D"}
    assert vskew.compare(unavailable, history([0.1] * 6), state="LOADED") == unavailable
    entry = vskew.compare({"skew": 0.05}, None, state="FAILED")
    assert entry == {"skew": 0.05, "n": 0, "pct": None, "extreme": None, "history": "FAILED"}


def test_history_values_group_by_session_and_name_and_isolate_failures():
    rows = {
        (SESSION - timedelta(days=2), "SPY"): chain(),
        (SESSION - timedelta(days=1), "SPY"): chain({5: None}),
        (SESSION - timedelta(days=1), "QQQ"): [{"spot": SPOT, "expiration_date": "not a date", "observed_at": OBSERVED}],
        (SESSION - timedelta(days=1), "IWM"): [{"spot": None, "underlying_price": None, "observed_at": OBSERVED}],
    }
    values, failed = vskew.history_values(rows)
    assert [session for session, _value in values["SPY"]["7"]] == [SESSION - timedelta(days=2)]
    assert len(values["SPY"]["30"]) == 2 and "QQQ" not in values and "IWM" not in values  # IWM: no spot, no value
    assert list(failed) == [f"{SESSION - timedelta(days=1)}:QQQ"]


# ---- the recorder -------------------------------------------------------------------------------------------------------

PAST = (date(2026, 11, 17), date(2026, 11, 18))


def history_rows():
    rows = []
    for session in PAST:
        observed = datetime(session.year, session.month, session.day, 20, 56, tzinfo=UTC)
        for row in chain({5: (0.25, 0.20), 12: (0.24, 0.21)}):
            shift = (SESSION - session).days
            moved = dict(row, observed_at=observed, expiration_date=row["expiration_date"] - timedelta(days=shift))
            rows.append((session,) + tuple(moved[name] for name in vskew.READ_COLUMNS))
    return rows


def script(rows=None, *, captures=None, sessions=PAST, past=None, history_error=None, error=None):
    rows = chain() if rows is None else rows
    names = sorted({row["underlying"] for row in rows}) or ["SPY"]
    answers = [
        ("rt.option_breadth_captures", captures if captures is not None
         else [(name, "COMPLETE", OBSERVED) for name in names]),
        ("FROM rt.option_breadth_current", as_tuples(rows)),
        ("SELECT DISTINCT session_date", history_error if history_error is not None
         else [(session,) for session in sorted(sessions, reverse=True)]),
        ("FROM rt.option_breadth_daily WHERE session_date=ANY", history_rows() if past is None else past),
    ]
    if error is not None:
        answers.insert(0, ("rt.option_breadth_captures", error))
    return answers


def recorder(lines, mode="RECORD", **kwargs):
    return vskew.VskewRecorder(mode, emit=lines.emit, fault=lines.fault, **kwargs)


def run(recorder_, provider, *, cutoff=CUTOFF, breadth=None, session=SESSION):
    return recorder_.record_window(provider, session_date=session, equity_cutoff=cutoff, window_id="w-1",
                                   breadth=breadth)


def test_off_reads_nothing_and_logs_nothing(monkeypatch, capsys):
    monkeypatch.delenv(SWITCH, raising=False)
    assert vskew.start_vskew(None) is None and vskew.start_vskew("OFF") is None
    lines = Lines()
    off = recorder(lines, "OFF")
    off.start()
    provider = Provider(Cursor(script()))
    assert run(off, provider) is None
    assert provider.transactions == [] and lines.lines == [] and lines.faults == []
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""


def test_the_first_window_reads_the_history_once_in_the_same_read_only_transaction():
    lines = Lines()
    recorder_ = recorder(lines)
    recorder_.start()
    assert lines.lines[0][0] == vskew.VSKEW_SETTING_EVENT and lines.lines[0][1]["policy"] == vskew.POLICY
    cursor = Cursor(script())
    provider = Provider(cursor)
    result = run(recorder_, provider, breadth={"SPY": {"state": "COMPLETE"}, "QQQ": {"state": "FAILED"}})
    assert provider.transactions == [("app", {"read_only": True})]
    statements = [statement for statement, _ in cursor.statements]
    assert statements[0] == "SET LOCAL statement_timeout = '20s'"
    assert [statement.split(" ")[0] for statement in statements] == [
        "SET", "SELECT", "SELECT", "SAVEPOINT", "SELECT", "SELECT", "RELEASE"]
    assert cursor.statements[2][1] == {"session": SESSION, "names": ["SPY"], "observed": [OBSERVED],
                                       "low": 0.0999, "high": 0.4001}
    assert cursor.statements[4][1] == (SESSION, vskew.HISTORY_MAX_SESSIONS)
    assert cursor.statements[5][1] == {"sessions": list(PAST), "low": 0.0999, "high": 0.4001}
    assert result == {"status": "RECORDED", "mode": "RECORD", "applied": False, "complete": 1, "recorded": 1,
                      "available_7d": 1, "available_30d": 1, "extremes": 0, "history_sessions": 2,
                      "seconds": result["seconds"]}
    events = lines.events()
    assert events == [vskew.VSKEW_SETTING_EVENT, vskew.VSKEW_HISTORY_EVENT, vskew.VSKEW_RECORD_EVENT]
    (history_line,) = [document for event, document in lines.lines if event == vskew.VSKEW_HISTORY_EVENT]
    assert history_line["sessions"] == [str(item) for item in PAST] and history_line["rows"] == 32
    assert sorted(history_line["names"]["SPY"]) == ["30", "7"] and len(history_line["names"]["SPY"]["7"]) == 2
    assert all(value is not None and 0 < value < 0.1 for value in history_line["names"]["SPY"]["7"])
    document = lines.lines[-1][1]
    assert document["unavailable"] == {"QQQ": "NOT_CAPTURED"} and document["failed"] == {}
    spy = document["names"]["SPY"]
    assert spy["7"]["n"] == 2 and spy["7"]["since"] == "2026-11-17" and spy["7"]["pct"] == 100.0
    assert spy["7"]["extreme"] is None and spy["7"]["extreme_reason"] == "HISTORY_SHORT:2"
    assert document["extremes"] == []
    assert document["history"] == {"state": "LOADED", "sessions": 2, "first": "2026-11-17", "last": "2026-11-18",
                                   "attempts": 1, "error": None}
    assert document["coverage"] == {"7": {"available": 1, "unavailable": 1}, "30": {"available": 1, "unavailable": 1}}
    assert document["applied"] is False and document["execution_permission"] is False

    # The next window: no history read, no history line.
    cursor = Cursor(script())
    run(recorder_, Provider(cursor), cutoff=CUTOFF + timedelta(minutes=5))
    assert not any("option_breadth_daily" in statement for statement, _ in cursor.statements)
    assert lines.events().count(vskew.VSKEW_HISTORY_EVENT) == 1
    # A new session loads its own history.
    cursor = Cursor(script())
    run(recorder_, Provider(cursor), session=SESSION + timedelta(days=1), cutoff=CUTOFF + timedelta(days=1))
    assert any("option_breadth_daily" in statement for statement, _ in cursor.statements)


def test_extremes_need_five_sessions():
    sessions = tuple(date(2026, 11, day) for day in (10, 11, 12, 13, 16, 17))
    past = []
    for session in sessions:
        observed = datetime(session.year, session.month, session.day, 20, 56, tzinfo=UTC)
        for row in chain({5: (0.25, 0.20), 12: (0.24, 0.21), 26: (0.24, 0.22), 33: (0.24, 0.22)}):
            shift = (SESSION - session).days
            moved = dict(row, observed_at=observed, expiration_date=row["expiration_date"] - timedelta(days=shift))
            past.append((session,) + tuple(moved[name] for name in vskew.READ_COLUMNS))
    lines = Lines()
    result = run(recorder(lines), Provider(Cursor(script(sessions=sessions, past=past))))
    document = lines.lines[-1][1]
    assert result["extremes"] == 2 and result["history_sessions"] == 6
    assert sorted(item[1] for item in document["extremes"]) == [7, 30]
    assert all(item[0] == "SPY" and item[5] == "HIGH" and item[4] == 6 for item in document["extremes"])


def test_a_failed_history_read_still_records_the_window_and_retries_a_bounded_number_of_times():
    lines = Lines()
    recorder_ = recorder(lines)
    for attempt in (1, 2, 3):
        cursor = Cursor(script(history_error=RuntimeError("canceling statement due to statement timeout")))
        result = run(recorder_, Provider(cursor), cutoff=CUTOFF + timedelta(minutes=5 * attempt))
        assert result["status"] == "RECORDED" and result["history_sessions"] == 0
        assert "ROLLBACK TO SAVEPOINT vskew_history" in [statement for statement, _ in cursor.statements]
        document = lines.lines[-1][1]
        assert document["history"]["state"] == "FAILED" and document["history"]["attempts"] == attempt
        assert document["names"]["SPY"]["7"]["pct"] is None and document["names"]["SPY"]["7"]["history"] == "FAILED"
    assert [fault["action"] for fault in lines.faults] == ["RETRY_NEXT_WINDOW", "RETRY_NEXT_WINDOW", "NO_PERCENTILES"]
    cursor = Cursor(script())
    run(recorder_, Provider(cursor), cutoff=CUTOFF + timedelta(minutes=30))
    assert not any("option_breadth_daily" in statement for statement, _ in cursor.statements)


def test_a_session_without_capture_times_is_that_sessions_failure_only():
    past = history_rows()
    past = [row[:-1] + (None,) if row[0] == PAST[0] else row for row in past]
    lines = Lines()
    result = run(recorder(lines), Provider(Cursor(script(past=past))))
    assert result["history_sessions"] == 2
    (history_line,) = [document for event, document in lines.lines if event == vskew.VSKEW_HISTORY_EVENT]
    assert list(history_line["failed"]) == [f"{PAST[0]}:SPY"] and history_line["names"]["SPY"]["7"][0] is None


def test_a_history_that_cannot_be_computed_is_failed_not_a_failed_window(monkeypatch):
    def broken(groups, *, skew):
        raise TypeError("broken history")

    monkeypatch.setattr(vskew, "history_values", broken)
    lines = Lines()
    recorder_ = recorder(lines)
    result = run(recorder_, Provider(Cursor(script())))
    assert result["status"] == "RECORDED" and result["history_sessions"] == 0
    document = lines.lines[-1][1]
    assert document["history"]["state"] == "FAILED" and document["history"]["error"].startswith("COMPUTE: TypeError")
    assert vskew.VSKEW_HISTORY_EVENT not in lines.events()
    assert [fault["kind"] for fault in lines.faults] == ["OPTIONS_VSKEW_HISTORY_UNAVAILABLE"]
    # No attempt in a skipped window: no new fault.
    run(recorder_, Provider(Cursor(script())), breadth={"status": "FAILED"}, cutoff=CUTOFF + timedelta(minutes=5))
    assert len(lines.faults) == 1


def test_unavailable_names_and_a_failing_name_are_separate():
    rows = chain() + [dict(row, underlying="QQQ") for row in chain()]

    def skew(rows_, *, observed_at):
        if rows_[0]["underlying"] == "QQQ":
            raise ZeroDivisionError("boom")
        return vskew.skew_document(rows_, observed_at=observed_at)

    lines = Lines()
    captures = [("IWM", "PARTIAL", OBSERVED), ("NVDA", "COMPLETE", OBSERVED), ("QQQ", "COMPLETE", OBSERVED),
                ("SPY", "COMPLETE", OBSERVED)]
    result = run(recorder(lines, skew=skew), Provider(Cursor(script(rows, captures=captures))))
    document = lines.lines[-1][1]
    assert document["unavailable"] == {"IWM": "PARTIAL", "NVDA": "NO_BAND_ROWS"}
    assert list(document["failed"]) == ["QQQ"] and document["failed"]["QQQ"].startswith("COMPUTE: ZeroDivisionError")
    assert list(document["names"]) == ["SPY"] and result["recorded"] == 1
    assert document["coverage"]["7"] == {"available": 1, "unavailable": 3}
    assert [fault["kind"] for fault in lines.faults] == ["OPTIONS_VSKEW_NAME_FAILED"]


def test_a_window_without_a_complete_capture_reads_nothing():
    lines = Lines()
    provider = Provider(Cursor(script()))
    result = run(recorder(lines), provider, breadth={"SPY": {"state": "PARTIAL"}})
    assert provider.transactions == [] and result["recorded"] == 0
    assert lines.lines[-1][1]["read"] == "SKIPPED_NO_COMPLETE_CAPTURE"
    assert lines.lines[-1][1]["history"]["attempts"] == 0


@pytest.mark.parametrize("error, reason", [(RuntimeError("canceling statement due to statement timeout"), "RuntimeError"),
                                           (type("PoolError", (Exception,), {})("pool exhausted"), "NO_CONNECTION")])
def test_a_failed_read_is_one_failed_line_and_one_fault_and_never_raises(error, reason):
    lines = Lines()
    result = run(recorder(lines), Provider(Cursor(script(error=error))))
    assert result["status"] == "FAILED" and result["reason"] == reason
    assert lines.events() == [vskew.VSKEW_RECORD_FAILED_EVENT]
    assert lines.faults[0]["kind"] == "OPTIONS_VSKEW_RECORD_FAILED"


def test_an_emit_that_raises_never_escapes():
    def broken(event, document):
        raise OSError("pipe closed")

    recorder_ = vskew.VskewRecorder("RECORD", emit=broken, fault=lambda **_: None)
    recorder_.start()
    assert run(recorder_, Provider(Cursor(script())))["status"] == "FAILED"


def test_every_line_stays_under_the_docker_limit():
    names = ["SPY", "QQQ", "IWM", "AAPL", "AMD", "AMZN", "AVGO", "COIN", "GOOGL", "MSFT", "MSTR", "MU", "NFLX", "NVDA",
             "PLTR", "TSLA"]
    rows = [dict(row, underlying=name) for name in names for row in chain()]
    sessions = tuple(date(2026, 10, 20) + timedelta(days=index) for index in range(20))
    past = []
    for session in sessions:
        for name in names:
            for row in chain():
                past.append((session,) + tuple(dict(row, underlying=name)[column] for column in vskew.READ_COLUMNS))
    lines = Lines()
    run(recorder(lines), Provider(Cursor(script(rows, sessions=sessions, past=past))))
    for event, document in lines.lines:
        assert len(render_line(event, document).encode("utf-8")) <= LINE_BYTE_LIMIT
        assert "truncated" not in document


# ---- the scheduler hook -----------------------------------------------------------------------------------------------

def test_off_leaves_the_cycle_byte_identical(monkeypatch, capsys):
    baseline, base_provider, base_cursor = _attached_cycle(monkeypatch)
    off, off_provider, off_cursor = _attached_cycle(monkeypatch, vskew=vskew.start_vskew("OFF"))
    assert json.dumps(off, sort_keys=True) == json.dumps(baseline, sort_keys=True) and "vskew" not in off
    assert off_cursor.statements == base_cursor.statements and off_provider.transactions == base_provider.transactions
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""


def test_record_adds_one_key_and_one_read_only_transaction(monkeypatch):
    baseline, base_provider, base_cursor = _attached_cycle(monkeypatch)
    lines = Lines()
    observed = RECEIPT[1] + timedelta(seconds=75)
    rows = [dict(row, observed_at=observed) for row in chain()]
    result, provider, cursor = _attached_cycle(
        monkeypatch, script=script(rows, captures=[("SPY", "COMPLETE", observed)]), vskew=recorder(lines))
    assert {key: value for key, value in result.items() if key != "vskew"} == baseline
    assert result["vskew"]["status"] == "RECORDED" and result["vskew"]["recorded"] == 1
    assert provider.transactions[len(base_provider.transactions):] == [("app", {"read_only": True})]
    assert cursor.statements[:len(base_cursor.statements)] == base_cursor.statements
    document = lines.lines[-1][1]
    assert document["window_id"] == baseline["window_id"] and document["equity_cutoff"] == RECEIPT[1].isoformat()


def test_a_raising_recorder_never_fails_the_cycle(monkeypatch):
    class Broken:
        def record_window(self, provider, **kwargs):
            assert set(kwargs) == {"session_date", "equity_cutoff", "window_id", "breadth"}
            raise RuntimeError("unexpected")

    result, _provider, _cursor = _attached_cycle(monkeypatch, vskew=Broken())
    assert result["status"] == "ATTACHED"
    assert result["vskew"] == {"status": "FAILED", "reason": "RuntimeError: unexpected"}


def test_the_public_cycle_passes_the_recorder_through(monkeypatch):
    from realtime import advanced_options_continuous_scheduler as scheduler

    seen = {}

    def fake_cycle(provider, **kwargs):
        seen.update(kwargs)
        return {"status": "ATTACHED"}

    monkeypatch.setattr(scheduler, "_run_schedule_cycle", fake_cycle)
    provider = Provider(Cursor([("pg_try_advisory_xact_lock", [(True,)])]))
    marker = object()
    scheduler.run_continuous_options_schedule_cycle(provider, session_date=SESSION, api_key="k", vskew=marker)
    assert seen["vskew"] is marker and seen["uscan"] is None


# ---- the scheduler service --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", [None, "", "OFF"])
def test_the_service_off_passes_nothing_and_logs_no_line(monkeypatch, capsys, value):
    if value is None:
        monkeypatch.delenv(SWITCH, raising=False)
    else:
        monkeypatch.setenv(SWITCH, value)
    monkeypatch.delenv("REALTIME_V3_OPTIONS_USCAN", raising=False)
    calls = _service(monkeypatch, None)
    assert "vskew" not in calls[0] and "uscan" not in calls[0]
    assert "OPTIONS_VSKEW" not in capsys.readouterr().err


def test_the_service_in_record_starts_one_recorder(monkeypatch, capsys):
    monkeypatch.setenv(SWITCH, "RECORD")
    monkeypatch.delenv("REALTIME_V3_OPTIONS_USCAN", raising=False)
    calls = _service(monkeypatch, None)
    assert isinstance(calls[0]["vskew"], vskew.VskewRecorder) and "uscan" not in calls[0]
    assert capsys.readouterr().err.count("OPTIONS_VSKEW_SETTING ") == 1


def test_the_service_with_both_lanes_passes_both(monkeypatch, capsys):
    monkeypatch.setenv(SWITCH, "RECORD")
    monkeypatch.setenv("REALTIME_V3_OPTIONS_USCAN", "RECORD")
    calls = _service(monkeypatch, None)
    assert isinstance(calls[0]["vskew"], vskew.VskewRecorder) and calls[0]["uscan"].mode.value == "RECORD"
    err = capsys.readouterr().err
    assert err.count("OPTIONS_VSKEW_SETTING ") == 1 and err.count("OPTIONS_USCAN_SETTING ") == 1
