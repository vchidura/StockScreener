"""r206 row 6 (G106 D5 / D15, Dec 4 2026): F0DTE gamma labels, RECORD labels only, no gate.

Switch REALTIME_V3_F0DTE_GAMMA_LABELS (OFF / RECORD; ON refused: walls are not support / resistance). OFF: the alert
context module as at 7f84322c (its O1 / OS lines unchanged, nothing noted for F0DTE). RECORD: F0DTE notes its
would-alerts (key = the alert's event id) and activity candidates; the window's alert-context record adds `labels`
(pin risk, flip distance in % and ATR14, minutes to the close) to each F0DTE line."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import realtime.advanced_options_alert_context as alert_context
from realtime.advanced_options_alert_context import (
    ALERT_CONTEXT_SETTING,
    F0DTE_LABELS_SETTING,
    AlertContextItem,
    AlertContextMode,
    atr14_from_daily,
    drain_alert_context_notes,
    f0dte_gamma_labels_mode,
    f0dte_labels,
    prepare_f0dte_gamma_labels,
    read_daily_atr_cursor,
    record_options_alert_context,
)
from test_options_alert_context import (
    CUTOFF as CONTEXT_CUTOFF,
    EQUITY_CUTOFF,
    SESSION as CONTEXT_SESSION,
    Cursor,
    Provider,
    all_lines,
    chain_rows,
    complete,
    script,
)

UTC = timezone.utc


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.delenv(ALERT_CONTEXT_SETTING, raising=False)
    monkeypatch.delenv(F0DTE_LABELS_SETTING, raising=False)
    alert_context._ATR_CACHE.clear()
    drain_alert_context_notes()
    yield
    drain_alert_context_notes()


def test_the_switch_parses_off_and_record_and_refuses_on():
    assert f0dte_gamma_labels_mode({}) is AlertContextMode.OFF
    assert f0dte_gamma_labels_mode({F0DTE_LABELS_SETTING: "record"}) is AlertContextMode.RECORD
    with pytest.raises(ValueError, match="no gate"):
        f0dte_gamma_labels_mode({F0DTE_LABELS_SETTING: "ON"})
    with pytest.raises(ValueError):
        prepare_f0dte_gamma_labels({F0DTE_LABELS_SETTING: "maybe"})
    assert prepare_f0dte_gamma_labels({F0DTE_LABELS_SETTING: "RECORD"}) is AlertContextMode.RECORD
    assert alert_context.f0dte_gamma_labels_on({F0DTE_LABELS_SETTING: "ON"}) is False


def _f0dte_window(monkeypatch, labels):
    from test_f0dte import _window

    if labels:
        monkeypatch.setenv(F0DTE_LABELS_SETTING, "RECORD")
    output, _calls = _window(None)
    return output


def test_off_notes_nothing_and_record_notes_the_alert_by_its_event_id(monkeypatch, capsys):
    output = _f0dte_window(monkeypatch, labels=False)
    assert drain_alert_context_notes() == [] and len(output.evaluations) == 1
    capsys.readouterr()
    output = _f0dte_window(monkeypatch, labels=True)
    notes = drain_alert_context_notes()
    (alert,) = [note for note in notes if note.kind == "WOULD_ALERT"]
    assert alert.detector == "F0DTE" and alert.key == str(output.evaluations[0].event_id)
    assert alert.direction == 1 and alert.contract_type == "CALL" and alert.dte == 0
    assert alert.detail["verdict"] == "ALERT" and alert.detail["minutes_to_close"] == 300.0
    # The PUT is SOLD with $40k premium (below the $100k index floor): not an activity candidate.
    assert [note.kind for note in notes] == ["WOULD_ALERT"]
    capsys.readouterr()


def test_candidates_are_activity_passes_that_are_not_alerts_capped_at_24():
    from realtime.advanced_options_f0dte import F0DTE_SOLD
    from test_f0dte import CALL, PUT, _tally

    def row(contract, reasons, premium):
        return SimpleNamespace(contract=contract, reasons=tuple(reasons), tally=_tally(premium, 0), spot=None,
                               delta=0.4)

    sold = row(PUT, [F0DTE_SOLD], 200_000)
    quiet = row(PUT, ["F0DTE_VOLUME_BELOW_THRESHOLD"], 300_000)
    result = SimpleNamespace(in_entry_time=True, alerts=(), capped=(), candidates=[sold, quiet] + [
        row(CALL, [F0DTE_SOLD], 100_000 + index) for index in range(30)])
    alert_context.note_f0dte_alert_context(CONTEXT_CUTOFF, result, cohort_id="c",
                                           session_close=CONTEXT_CUTOFF + timedelta(hours=2),
                                           environ={F0DTE_LABELS_SETTING: "RECORD"})
    notes = drain_alert_context_notes()
    assert len(notes) <= 24 and all(note.kind == "CANDIDATE" for note in notes)
    assert notes[0].contract_ticker == PUT.contract_ticker and notes[0].detail["reasons"] == [F0DTE_SOLD]
    assert all("VOLUME" not in reason for note in notes for reason in note.detail["reasons"])


def test_labels_are_pin_risk_and_flip_distance_in_percent_and_atr():
    level = {"available": True, "spot": 100.0, "flip": 98.5,
             "top_gamma": [{"strike": 101.0, "share": 0.3}, {"strike": 97.0, "share": 0.2}],
             "zero_dte_peak": {"strike": 100.5, "share_of_0dte": 0.4}}
    cutoff = datetime(2026, 12, 2, 19, 0, tzinfo=UTC)
    labels = f0dte_labels(level, direction=1, strike="101", cutoff=cutoff,
                          session_close=datetime(2026, 12, 2, 21, 0, tzinfo=UTC), atr=(2.0, 14))
    assert labels["gate"] is False and labels["available"] is True and labels["minutes_to_close"] == 120.0
    assert (labels["pin_strike"], labels["pin_source"], labels["pin_share"]) == (100.5, "ZERO_DTE_PEAK", 0.4)
    assert (labels["pin_distance_pct"], labels["pin_distance_atr"], labels["pin_in_direction"]) == (0.5, 0.25, True)
    assert (labels["strike_to_pin_pct"], labels["strike_to_pin_atr"]) == (-0.5, -0.25)
    assert (labels["flip_distance_pct"], labels["flip_distance_atr"], labels["flip_in_direction"]) == (-1.5, -0.75,
                                                                                                       False)
    bearish = f0dte_labels(level, direction=-1, strike="99", cutoff=cutoff, session_close=None, atr=None)
    assert bearish["pin_in_direction"] is False and bearish["pin_distance_atr"] is None
    assert bearish["flip_in_direction"] is True and bearish["minutes_to_close"] is None
    assert f0dte_labels({"available": False}, direction=1, strike=None, cutoff=cutoff, session_close=None,
                        atr=None)["available"] is False


def _day(index, high, low, close):
    day = date(2026, 11, 1) + timedelta(days=index)
    return {"bar_start": datetime.combine(day, datetime.min.time(), UTC), "session_date": day, "is_final": True,
            "high_price": high, "low_price": low, "close_price": close}


def test_atr14_is_the_mean_true_range_of_the_last_14_sessions():
    rows = [_day(index, 102, 98, 100) for index in range(16)]
    assert atr14_from_daily(rows) == (4.0, 14)
    gap = rows[:-1] + [_day(16, 111, 109, 110)]                           # a gap up: the true range uses the close
    value, ranges = atr14_from_daily(gap)
    assert ranges == 14 and value == pytest.approx((13 * 4 + 11) / 14)
    assert atr14_from_daily(rows[:10]) == (None, 9)


class _AtrCursor:
    def __init__(self, fail=False):
        self.fail, self.statements, self._rows = fail, [], []

    def execute(self, sql, params=()):
        self.statements.append(sql)
        if self.fail and "security_revisions" in sql:
            raise RuntimeError("timeout")
        self._rows = [("SPY", 7)] if "security_revisions" in sql else []

    def fetchall(self):
        return self._rows


def test_the_atr_read_takes_completed_sessions_once_per_name_and_survives_a_failure(monkeypatch):
    calls = []
    session = date(2026, 11, 18)
    rows = [_day(index, 102, 98, 100) for index in range(16)] + [
        {**_day(17, 140, 60, 100), "session_date": session}]                # today's bar: never used
    monkeypatch.setattr("realtime.equity_bar_repository.load_known_bar_revisions_cursor",
                        lambda cursor, **kwargs: calls.append(kwargs) or {7: rows})
    cursor = _AtrCursor()
    known = datetime(2026, 11, 18, 16, 0, tzinfo=UTC)
    assert read_daily_atr_cursor(cursor, names=["spy"], session_date=session, known_by=known) == {"SPY": (4.0, 14)}
    assert calls[0]["interval"] == "1d" and calls[0]["basis"] == "RAW_UNADJUSTED" and calls[0]["known_by"] == known
    assert cursor.statements[0] == "SAVEPOINT alert_context_atr" and cursor.statements[-1].startswith("RELEASE")
    again = _AtrCursor()
    assert read_daily_atr_cursor(again, names=["SPY"], session_date=session, known_by=known) == {"SPY": (4.0, 14)}
    assert again.statements == [] and len(calls) == 1                     # cached for the session
    failed = _AtrCursor(fail=True)
    assert read_daily_atr_cursor(failed, names=["QQQ"], session_date=session, known_by=known) == {"QQQ": (None, 0)}
    assert "ROLLBACK TO SAVEPOINT alert_context_atr" in failed.statements


def _f0dte_item(direction=1, key="f0dte-event"):
    return AlertContextItem(cutoff=CONTEXT_CUTOFF, detector="F0DTE", kind="WOULD_ALERT", key=key, underlyer="SPY",
                            direction=direction, contract_ticker="O:SPY261117C00101000", contract_type="CALL", dte=0,
                            detail={"strike": "101", "verdict": "ALERT"})


def test_record_adds_labels_to_f0dte_lines_only_and_runs_with_the_context_switch_off(monkeypatch, capsys):
    monkeypatch.setattr(alert_context, "read_daily_atr_cursor", lambda cursor, **kwargs: {"SPY": (2.0, 14)})
    spy = chain_rows()
    provider = Provider(Cursor(script({"SPY": spy}, [complete("SPY", spy)])))
    alert_context._note([_f0dte_item()])
    assert record_options_alert_context(provider, session_date=CONTEXT_SESSION, cutoff=CONTEXT_CUTOFF,
                                        equity_cutoff=EQUITY_CUTOFF) is None          # both switches OFF: nothing
    assert provider.transactions == []
    drain_alert_context_notes()
    monkeypatch.setenv(F0DTE_LABELS_SETTING, "RECORD")
    alert_context._note([_f0dte_item()])
    result = record_options_alert_context(provider, session_date=CONTEXT_SESSION, cutoff=CONTEXT_CUTOFF,
                                          equity_cutoff=EQUITY_CUTOFF, window_id="w")
    assert result == {"status": "RECORDED", "items": 1, "available": 1}
    lines_ = all_lines(capsys)
    assert [event for event, _ in lines_] == ["OPTIONS_ALERT_CONTEXT_RECORD", "OPTIONS_ALERT_CONTEXT_WINDOW"]
    document = json.loads(lines_[0][1])
    labels, levels = document["labels"], document["levels"]
    assert document["detector"] == "F0DTE" and document["context"]["flip_side"] in ("WITH", "AGAINST", None)
    assert labels["gate"] is False and labels["atr14"] == 2.0 and labels["available"] is True
    pins = {row["strike"] for row in levels["top_gamma"]} | {levels["zero_dte_peak"]["strike"]}
    assert labels["pin_strike"] in {float(value) for value in pins}
    assert labels["pin_distance_atr"] == pytest.approx(round((labels["pin_strike"] - float(levels["spot"])) / 2.0, 3))
    assert labels["minutes_to_close"] == pytest.approx((datetime(2026, 11, 17, 21, 0, tzinfo=UTC)
                                                        - CONTEXT_CUTOFF).total_seconds() / 60)
    window = json.loads(lines_[1][1])
    assert window["by_detector"] == {"F0DTE:WOULD_ALERT": 1}


def test_o1_lines_have_no_labels_when_both_switches_record(monkeypatch, capsys):
    monkeypatch.setattr(alert_context, "read_daily_atr_cursor", lambda cursor, **kwargs: {"SPY": (2.0, 14)})
    monkeypatch.setenv(F0DTE_LABELS_SETTING, "RECORD")
    monkeypatch.setenv(ALERT_CONTEXT_SETTING, "RECORD")
    spy = chain_rows()
    provider = Provider(Cursor(script({"SPY": spy}, [complete("SPY", spy)])))
    o1 = AlertContextItem(cutoff=CONTEXT_CUTOFF, detector="O1", kind="SELECTED", key="o1", underlyer="SPY",
                          direction=1, contract_ticker="O:SPY261124C00101000", contract_type="CALL", dte=7)
    alert_context._note([o1, _f0dte_item()])
    record_options_alert_context(provider, session_date=CONTEXT_SESSION, cutoff=CONTEXT_CUTOFF,
                                 equity_cutoff=EQUITY_CUTOFF)
    documents = {json.loads(text)["key"]: json.loads(text) for event, text in all_lines(capsys)
                 if event == "OPTIONS_ALERT_CONTEXT_RECORD"}
    assert "labels" not in documents["o1"] and "labels" in documents["f0dte-event"]


def test_the_window_service_start_check_covers_the_new_switches():
    from pathlib import Path

    text = (Path(__file__).resolve().parents[2] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    assert "prepare_f0dte_gamma_labels()" in text and "prepare_f0dte_relative_activity()" in text


# ---- the W4 after-close job: the labels as columns -----------------------------------------------------------------

def _context_line(key, *, detector="F0DTE", cutoff="2026-12-01T14:50:00+00:00", labels=True, gex="NEGATIVE"):
    document = {"contract": "options-alert-context-record-v1", "detector": detector, "kind": "WOULD_ALERT",
                "key": key, "cutoff": cutoff, "available": True, "reason": None,
                "capture": {"age_at_cutoff_s": 140.0},
                "context": {"gex_sign": gex, "flip_side": "WITH", "room_to_wall_pct": 1.2, "regime_at_spot": "SHORT",
                            "zero_dte_share": 0.4, "dex_tilt_in_direction": 0.1, "wall": "CALL_WALL",
                            "wall_strike": 101}}
    if labels:
        document["labels"] = {"pin_strike": 100.5, "pin_source": "ZERO_DTE_PEAK", "pin_distance_pct": 0.3,
                              "pin_distance_atr": 0.4, "pin_in_direction": True, "flip_distance_pct": -1.0,
                              "flip_distance_atr": -1.3, "flip_in_direction": False, "minutes_to_close": 130.0,
                              "atr14": 2.0}
    return f"2026-12-01T14:51:02.123Z OPTIONS_ALERT_CONTEXT_RECORD {json.dumps(document)}\n"


def test_w4_columns_come_from_the_windows_lines_and_nothing_changes_without_them(tmp_path, capsys):
    from realtime import options_alert_outcomes_daily as daily
    from test_options_alert_outcomes_daily_dec2 import run

    records, _cursor = run()
    plain = daily.dump_jsonl(records)
    log = tmp_path / "window.log"
    log.write_text("noise\n" + _context_line("e-a1") + _context_line("e-a1", cutoff="2026-12-01T14:55:00+00:00",
                                                                     gex="POSITIVE") + "broken OPTIONS_ALERT_"
                   "CONTEXT_RECORD {\n", encoding="utf-8")
    contexts = daily.read_context_lines([str(log)])
    assert set(contexts) == {"e-a1"} and contexts["e-a1"]["context"]["gex_sign"] == "NEGATIVE"   # earliest cutoff
    annotated = daily.with_gamma_columns(records, contexts)
    assert daily.dump_jsonl(records) == plain                                  # the input records are not changed
    (alert,) = [record for record in annotated if record["record"] == "alert"]
    gamma = alert["gamma"]
    assert gamma["available"] is True and gamma["gex_sign"] == "NEGATIVE" and gamma["pin_distance_atr"] == 0.4
    assert gamma["pin_distance_atr_bucket"] == "[0.25,0.5)ATR" and gamma["flip_distance_atr_bucket"] == ">=1ATR"
    assert gamma["minutes_to_close_bucket"] == "[120,240)min" and gamma["labels"] is True
    assert annotated[0]["gamma_context"] == {"lines": 1, "matched_alerts": 1}
    lanes = [record for record in annotated if record["record"] == "gamma_lane"]
    assert {(lane["label"], lane["value"]) for lane in lanes} >= {("gex_sign", "NEGATIVE"), ("flip_side", "WITH")}
    assert all(lane["gate"] is False and lane["alerts"] == 1 for lane in lanes)
    assert daily.with_gamma_columns(records, {})[1]["gamma"] == {"available": False, "reason": "NO_CONTEXT_LINE"}
    # --annotate (no database) and --combine over annotated files.
    saved = tmp_path / "options-alert-outcomes-2026-12-01.jsonl"
    saved.write_text(plain, encoding="utf-8")
    assert daily.main(["--annotate", str(saved), "--context-lines", str(log), "--out-dir", str(tmp_path / "o")]) == 0
    written = (tmp_path / "o" / "options-alert-outcomes-2026-12-01-gamma.jsonl").read_text(encoding="utf-8")
    assert written == daily.dump_jsonl(annotated)
    capsys.readouterr()
    assert daily.main(["--combine", str(saved)]) == 0
    assert [json.loads(line)["record"] for line in capsys.readouterr().out.splitlines()] == ["combined", "lane"]
    assert daily.main(["--combine", str(tmp_path / "o" / "options-alert-outcomes-2026-12-01-gamma.jsonl")]) == 0
    kinds = [json.loads(line)["record"] for line in capsys.readouterr().out.splitlines()]
    assert kinds[:2] == ["combined", "lane"] and set(kinds[2:]) == {"gamma_lane"}


def test_w4_main_takes_the_context_lines_only_when_given(monkeypatch, tmp_path, capsys):
    from realtime import options_alert_outcomes_daily as daily
    from test_options_alert_outcomes_daily_dec2 import FakeConnection, ScriptedCursor, clock, tables

    monkeypatch.setattr(daily, "open_read_only", lambda dsn, **kwargs: (FakeConnection(), ScriptedCursor(tables())))
    monkeypatch.setattr(daily, "session_clock", lambda session, close, use_calendar: (clock(), "TEST"))
    dsn = tmp_path / "dsn"
    dsn.write_text("dbname=x\n", encoding="utf-8")
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01", "--sleep-ms", "0"]) == 0
    plain = capsys.readouterr().out
    log = tmp_path / "window.log"
    log.write_text(_context_line("e-a1", detector="OS1", labels=False), encoding="utf-8")
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01", "--sleep-ms", "0", "--context-lines",
                       str(log)]) == 0
    annotated = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [record["record"] for record in annotated][:3] == ["session", "alert", "lane"]
    assert annotated[1]["gamma"]["detector"] == "OS1" and annotated[1]["gamma"]["labels"] is False
    stripped = [{key: value for key, value in record.items() if key not in ("gamma", "gamma_context")}
                for record in annotated if record["record"] != "gamma_lane"]
    assert daily.dump_jsonl(stripped) == plain
