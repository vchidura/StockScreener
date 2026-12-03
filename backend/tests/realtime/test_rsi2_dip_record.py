"""RSI(2) dip record line (Dec 3 2026): the rule equals the lab's RSI2_DIP_ABOVE_H5; the hook is OFF by default, never
raises, writes one line (and a file) under RECORD and changes nothing of the daily products job."""
from __future__ import annotations

import json
import random
import sys
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import numpy as np
import pandas as pd
import pytest

import realtime.daily_products as job
from realtime import rsi2_dip_record as module

SESSION = date(2026, 12, 3)
CUTOFF = datetime(2026, 12, 3, 21, 5, tzinfo=timezone.utc)


def _days(count: int, last: date = SESSION) -> list[date]:
    return [last - timedelta(days=count - 1 - index) for index in range(count)]


def _rows(closes, last: date = SESSION, opens=None):
    days = _days(len(closes), last)
    return [(day, close if opens is None else opens[index], close)
            for index, (day, close) in enumerate(zip(days, closes))]


def _rising(count: int, start: float = 100.0, step: float = 0.1) -> list[float]:
    return [start + step * index for index in range(count)]


def _lab_rsi(close: np.ndarray, period: int = 2) -> np.ndarray:
    """The Model Lab's own function (research/model_lab/reversal_daily_validation.py, Dec 2 2026), copied as the
    reference: that module lives on the lab's branch."""
    result = np.full(len(close), np.nan)
    if len(close) <= period:
        return result
    change = np.diff(close)
    gain, loss = np.maximum(change, 0.0), np.maximum(-change, 0.0)

    def smoothed(values):
        seeded = np.concatenate(([values[:period].mean()], values[period:]))
        return pd.Series(seeded).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy()

    average_gain, average_loss = smoothed(gain), smoothed(loss)
    with np.errstate(divide="ignore", invalid="ignore"):
        score = 100.0 - 100.0 / (1.0 + average_gain / average_loss)
    score = np.where(average_loss == 0, 100.0, score)
    score = np.where(average_gain == 0, 0.0, score)
    score = np.where((average_gain == 0) & (average_loss == 0), 50.0, score)
    result[period:] = score
    return result


def _walk(seed: int, count: int, drift: float = 0.0008, spread: float = 0.015) -> list[float]:
    source, price, closes = random.Random(seed), 100.0, []
    for _ in range(count):
        price *= 1.0 + drift + spread * source.gauss(0, 1)
        closes.append(price)
    return closes


# ---- the rule ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5])
def test_rsi_and_signal_equal_the_lab_formula(seed):
    closes = _walk(seed, 320)
    lab = _lab_rsi(np.array(closes))
    ours = module.wilder_rsi(closes)
    assert ours[:2] == [None, None] and np.isnan(lab[:2]).all()
    assert ours[2:] == pytest.approx(lab[2:].tolist(), abs=1e-9)
    series = pd.Series(closes)
    lab_signal = ((pd.Series(lab) < 10.0) & (series > series.rolling(200).mean())).tolist()
    rsi, line, signals = module.dip_signals(closes)
    assert signals == lab_signal
    assert line[199:] == pytest.approx(series.rolling(200).mean().tolist()[199:], rel=1e-12)
    assert line[:199] == [None] * 199


def test_rsi_at_the_edges():
    assert module.wilder_rsi([10.0, 10.0, 10.0, 10.0])[2:] == [50.0, 50.0]      # no change at all
    assert module.wilder_rsi([10.0, 11.0, 12.0, 13.0])[2:] == [100.0, 100.0]    # only rises
    assert module.wilder_rsi([13.0, 12.0, 11.0, 10.0])[2:] == [0.0, 0.0]        # only falls
    assert module.wilder_rsi([10.0, 11.0]) == [None, None]                      # two closes are one change


def test_signal_needs_a_low_rsi_and_a_close_above_the_line():
    closes = _rising(250) + [123.9]                 # one sharp fall after a long rise
    rsi, line, signals = module.dip_signals(closes)
    assert rsi[-1] == pytest.approx(100 - 100 / (1 + 0.05 / 0.5)) and rsi[-1] < 10      # 9.09
    assert closes[-1] > line[-1] and signals[-1] and not any(signals[:-1])
    falling = [200.0 - 0.1 * index for index in range(250)] + [174.0]
    rsi, line, signals = module.dip_signals(falling)
    assert rsi[-1] < 10 and falling[-1] < line[-1] and not any(signals)          # the same dip under the line
    assert module.dip_signals(_rising(199) + [118.0])[2][-1]                     # 200 closes: the line starts there
    short = module.dip_signals(_rising(198) + [118.0])                           # 199 closes: no line, no signal
    assert short[0][-1] < 10 and short[1][-1] is None and not any(short[2])


def test_never_two_trades_at_once():
    signals = [False] * 16
    for position in (3, 4, 5, 8, 9, 13):
        signals[position] = True
    belongs = module.new_trades(signals)
    assert {position: belongs[position] for position in (3, 4, 5, 8, 9, 13)} == {3: 3, 4: 3, 5: 3, 8: 8, 9: 8, 13: 13}
    assert all(belongs[position] is None for position in range(16) if not signals[position])


def test_a_signal_reads_no_bar_after_its_session():
    cohort = {f"S{number}": _rows(_walk(20 + number, 300)) for number in range(8)}
    days = _days(300)
    for back in (0, 1, 7, 30):
        session = days[-1 - back]
        cut = {ticker: [row for row in rows if row[0] <= session] for ticker, rows in cohort.items()}
        assert module.evaluate(cohort, session) == module.evaluate(cut, session)


def _dip_cohort():
    """A (a dip six sessions ago, then +3% open to open), B (+1%), C (-1%): the others of A's trade average 0%."""
    count = 260
    a = _rising(count)
    a[-7] = a[-8] - 1.0                                   # the dip at the close six sessions before the last one
    for index in range(count - 6, count):
        a[index] = a[index - 1] + 0.1
    opens = {"A": list(a), "B": _rising(count, 50.0), "C": _rising(count, 80.0)}
    opens["A"][-6], opens["A"][-1] = 100.0, 103.0
    opens["B"][-6], opens["B"][-1] = 100.0, 101.0
    opens["C"][-6], opens["C"][-1] = 100.0, 99.0
    return {"A": _rows(a, opens=opens["A"]), "B": _rows(_rising(count, 50.0), opens=opens["B"]),
            "C": _rows(_rising(count, 80.0), opens=opens["C"])}


def test_a_trade_that_ended_is_graded_against_the_other_stocks():
    cohort = _dip_cohort()
    days = _days(260)
    document = module.evaluate(cohort, SESSION)
    assert document["status"] == "OK" and document["evaluated"] == 3 and document["signals"] == []
    ended = document["ended"]
    assert (ended["signal_session"], ended["entry_session"], ended["exit_session"]) == (
        days[-7].isoformat(), days[-6].isoformat(), days[-1].isoformat())
    assert ended["stocks_with_both_opens"] == 3 and ended["all_stocks_pct"] == pytest.approx(1.0)
    assert ended["trades"] == [{"ticker": "A", "status": "OK", "entry_open": 100.0, "exit_price": 103.0,
                                "exit_at_last_bar": False, "move_pct": 3.0, "others": 2, "others_pct": 0.0,
                                "excess_pct": 3.0}]
    # On the day of the dip the same stock is the session's one new signal.
    on_the_day = module.evaluate(cohort, days[-7])
    assert [(item["ticker"], item["new"], item["counted_session"]) for item in on_the_day["signals"]] == [
        ("A", True, days[-7].isoformat())]
    assert on_the_day["new_signals"] == 1 and on_the_day["rsi_under_10_share"] == pytest.approx(1 / 3, abs=1e-4)


def test_a_stock_with_no_open_at_the_exit_leaves_at_its_last_close():
    cohort = _dip_cohort()
    cohort["A"] = cohort["A"][:-1]                         # halted on the exit session
    document = module.evaluate(cohort, SESSION)
    assert document["not_evaluated"] == {"NO_BAR_FOR_SESSION": ["A"]} and document["evaluated"] == 2
    trade = document["ended"]["trades"][0]
    assert trade["exit_at_last_bar"] and trade["exit_price"] == pytest.approx(cohort["A"][-1][2], abs=1e-4)
    assert trade["others"] == 2 and trade["others_pct"] == 0.0      # A has no open-to-open move of its own to leave out
    cohort["A"] = [row if row[0] != _days(260)[-6] else (row[0], None, row[2]) for row in _dip_cohort()["A"]]
    assert module.evaluate(cohort, SESSION)["ended"]["trades"] == [{"ticker": "A", "status": "NO_ENTRY_OPEN"}]


def test_stocks_that_cannot_be_evaluated_are_named_with_the_reason():
    full = _rising(260)
    cohort = {
        "FULL": _rows(full), "SHORT": _rows(_rising(150)), "NONE": [], "LATE": _rows(full, last=SESSION - timedelta(days=1)),
        "TWICE": _rows(full) + [(SESSION, 1.0, 1.0)], "BADCLOSE": _rows(full[:-1] + [float("nan")]),
    }
    document = module.evaluate(cohort, SESSION)
    assert document["status"] == "OK" and document["stocks"] == 6 and document["evaluated"] == 1
    assert document["not_evaluated"] == {
        "FEWER_THAN_200_BARS": ["SHORT"], "NO_DAILY_BARS": ["NONE"], "NO_BAR_FOR_SESSION": ["BADCLOSE", "LATE"],
        "MORE_THAN_ONE_BAR_A_SESSION": ["TWICE"]}
    stale = module.evaluate({"LATE": cohort["LATE"]}, SESSION)
    assert stale["status"] == "NO_BARS_FOR_SESSION" and stale["last_session"] == (SESSION - timedelta(days=1)).isoformat()
    assert module.evaluate({}, SESSION)["status"] == "NO_BARS_FOR_SESSION"


# ---- the hook ---------------------------------------------------------------------------------------------------------

def _bar(ticker, row):
    return {"ticker": ticker, "interval": "1d", "adjustment_basis": "ADJUSTED", "session_date": row[0],
            "open": Decimal(str(round(row[1], 4))), "close": Decimal(str(round(row[2], 4)))}


def _inputs(cohort=None):
    cohort = cohort or {"A": _rows(_rising(250) + [123.9]), "B": _rows(_rising(251, 50.0))}
    funds = {"SPY": _rows(_rising(251, 400.0)), "QQQ": _rows(_rising(250, 300.0) + [320.0])}   # QQQ dips too: a fund
    bars = [_bar(ticker, row) for ticker, rows in {**cohort, **funds}.items() for row in rows]
    bars += [dict(_bar("A", cohort["A"][-1]), adjustment_basis="RAW_UNADJUSTED", close=Decimal("1")),
             dict(_bar("A", cohort["A"][-1]), interval="1h", close=Decimal("1"))]
    members = [{"ticker": ticker, "security_type": "CS"} for ticker in cohort]
    members += [{"ticker": ticker, "security_type": "ETF"} for ticker in funds]
    return SimpleNamespace(cohort_id=uuid4(), cutoff=CUTOFF, session=SESSION, members=tuple(members), bars=tuple(bars))


def _lines(capsys):
    return [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().err.splitlines()
            if line.startswith(module.RSI2_DIP_RECORD_EVENT + " ")]


def test_off_is_the_default_and_does_nothing(capsys, tmp_path):
    for environ in ({}, {module.RSI2_DIP_SETTING: ""}, {module.RSI2_DIP_SETTING: " off "}):
        assert module.record_rsi2_dip(object(), path=tmp_path / "record.json", environ=environ) is None
    assert capsys.readouterr().err == "" and list(tmp_path.iterdir()) == []
    assert module.mode({}) == "OFF" and module.mode({module.RSI2_DIP_SETTING: "record"}) == "RECORD"


def test_record_writes_one_line_and_the_file_for_the_stocks_only(capsys, tmp_path):
    inputs = _inputs()
    path = module.record_path(tmp_path / "daily-products" / "2026-12-03-abcd1234-AFTER_CLOSE-20261203T210500Z.json")
    assert path.name == "2026-12-03-abcd1234-AFTER_CLOSE-20261203T210500Z.rsi2-dip-record.json"
    document = module.record_rsi2_dip(inputs, trigger="AFTER_CLOSE", path=path,
                                      environ={module.RSI2_DIP_SETTING: "RECORD"})
    assert document["status"] == "OK" and document["applied"] is False and document["mode"] == "RECORD"
    assert document["policy_sha256"] == module.POLICY_SHA256 and document["trigger"] == "AFTER_CLOSE"
    assert document["members"] == 4 and document["stocks"] == 2 and document["evaluated"] == 2   # the funds are left out
    assert [item["ticker"] for item in document["signals"]] == ["A"] and document["new_signals"] == 1
    assert document["signals"][0]["rsi2"] == pytest.approx(9.0909, abs=1e-4)
    assert document["market_above_line"] is True and document["dry_run"] is False
    assert document["file"] == path.name
    lines = _lines(capsys)
    assert lines == [document]
    stored = module.read_records([path.read_text(encoding="utf-8")])
    assert len(stored) == 1 and stored[0]["signals"] == document["signals"]
    assert module.record_counts(document) == {"status": "OK", "evaluated": 2, "signals": 1, "new_signals": 1,
                                             "ended_trades": 0}
    assert module.record_path(None) is None


def test_record_never_raises(capsys, tmp_path):
    record = {module.RSI2_DIP_SETTING: "RECORD"}
    failed = module.record_rsi2_dip(object(), environ=record)
    assert failed["status"] == "FAILED" and failed["reason"].startswith("AttributeError")
    invalid = module.record_rsi2_dip(object(), environ={module.RSI2_DIP_SETTING: "ON"})
    assert invalid["status"] == "INVALID_SETTING" and "ON" in invalid["reason"]
    blocker = tmp_path / "a-file"
    blocker.write_text("x", encoding="utf-8")
    unwritable = module.record_rsi2_dip(_inputs(), path=blocker / "record.json", environ=record)
    assert unwritable["status"] == "OK" and unwritable["file"].startswith("NOT_WRITTEN:")
    assert [line["status"] for line in _lines(capsys)] == ["FAILED", "INVALID_SETTING", "OK"]
    assert module.record_counts(failed) == {"status": "FAILED"}


def test_the_job_fixtures_own_input_is_read_as_the_job_loads_it():
    """The repository's own daily input (the shape `load_daily_products_input` returns): every CS member is read."""
    from tests.realtime.test_daily_scanner_vertical_slice import daily_scanner_fixture

    inputs = daily_scanner_fixture()
    document = module.record_rsi2_dip(inputs, trigger="AFTER_CLOSE", environ={module.RSI2_DIP_SETTING: "RECORD"})
    stocks = sorted(row["ticker"] for row in inputs.members if row["security_type"] == "CS")
    assert document["status"] == "OK" and document["session"] == inputs.session.isoformat()
    assert document["stocks"] == len(stocks) > 0 and document["members"] == len(inputs.members)
    named = sorted(ticker for tickers in document["not_evaluated"].values() for ticker in tickers)
    assert document["evaluated"] + len(named) == len(stocks)
    assert document["evaluated"] > 0 or set(document["not_evaluated"]) == {"FEWER_THAN_200_BARS"}


def test_a_long_line_is_shortened_and_still_read():
    signals = [{"ticker": f"T{number:03d}", "close": 100.1234, "rsi2": 4.1234, "line": 90.1234, "above_line_pct": 11.1,
                "new": number % 2 == 0, "counted_session": "2026-12-03"} for number in range(140)]
    trades = [{"ticker": f"T{number:03d}", "status": "OK", "entry_open": 100.0, "exit_price": 101.0,
               "exit_at_last_bar": False, "move_pct": 1.0, "others": 139, "others_pct": 0.25, "excess_pct": 0.75}
              for number in range(140)]
    document = {"contract": module.RECORD_CONTRACT, "status": "OK", "session": "2026-12-03", "trigger": "AFTER_CLOSE",
                "cutoff": "2026-12-03T21:05:00+00:00", "dry_run": False, "signals": signals, "new_signals": 70,
                "not_evaluated": {"FEWER_THAN_200_BARS": ["NEW1", "NEW2"]},
                "ended": {"signal_session": "2026-11-24", "entry_session": "2026-11-25", "exit_session": "2026-12-03",
                          "trades": trades}}
    assert len(json.dumps(document)) > module.LINE_BYTE_LIMIT
    line = module.render_line(document)
    assert len(line.encode()) < module.LINE_BYTE_LIMIT
    compact = module.read_records([line])[0]
    assert compact["line"] == "COMPACT" and compact["not_evaluated"] == {"FEWER_THAN_200_BARS": 2}
    assert compact["signals"][0] == {"ticker": "T000", "new": True}
    assert compact["ended"]["trades"][0] == {"ticker": "T000", "status": "OK", "excess_pct": 0.75}
    short = module.render_line(document, limit=6_000)
    counts = module.read_records([short])[0]
    assert len(short.encode()) < 6_000 and counts["line"] == "COUNTS" and counts["signals"] == 140
    assert counts["ended"]["trades"] == 140 and len(counts["new_tickers"]) == 70
    assert module.render_line({"contract": module.RECORD_CONTRACT, "status": "OK"}) == (
        module.RSI2_DIP_RECORD_EVENT + ' {"contract": "rsi2-dip-record-v1", "status": "OK"}')
    # A shortened line still gives the trade its result; the whole document wins when both were saved.
    on_the_day = dict(document, session="2026-11-24", cutoff="2026-11-24T21:05:00+00:00", ended=None)
    from_lines = module.evidence(module.read_records([module.render_line(on_the_day), line]))
    assert from_lines["summary"]["trades"] == 70 and from_lines["summary"]["excess_pct"] == 0.75
    assert from_lines["summary"]["move_pct"] is None and from_lines["differences"][0]["kind"] == "RESULT_WITHOUT_SIGNAL"
    both = module.evidence([compact, document, on_the_day])
    assert both["summary"]["move_pct"] == 1.0 and both["second_reading_differences"] == []
    assert module.evidence([counts, on_the_day])["unusable_documents"] == 1


def test_the_record_stays_out_of_the_stock_alerts_code_hash():
    """The live alert rules keep their saved state: this module is not one of the hashed research files."""
    from realtime import canonical_stock_alert_research as alerts

    hashed = {Path(path).resolve() for path in alerts._CODE_PATHS}
    assert Path(module.__file__).resolve() not in hashed and Path(job.__file__).resolve() not in hashed


def _job_databases():
    from realtime.database_access import RealtimeDatabaseRole
    from realtime.stage_database_v2 import V2WorkerDatabase

    class Provider:
        @contextmanager
        def transaction(self, **_options):
            yield SimpleNamespace(cursor="cursor")

    provider = Provider()
    return (V2WorkerDatabase(provider, RealtimeDatabaseRole.COMPUTE),
            V2WorkerDatabase(provider, RealtimeDatabaseRole.PUBLICATION))


@pytest.mark.parametrize("setting,prepared,recorded", [
    (None, False, False), ("OFF", False, False), ("RECORD", False, True), ("RECORD", True, False)])
def test_the_job_records_after_a_run_that_computed_and_only_under_record(monkeypatch, capsys, tmp_path, setting,
                                                                        prepared, recorded):
    if setting is None:
        monkeypatch.delenv(module.RSI2_DIP_SETTING, raising=False)
    else:
        monkeypatch.setenv(module.RSI2_DIP_SETTING, setting)
    inputs = _inputs()
    snapshot = SimpleNamespace(snapshot_type="DAILY_STRATEGY_HISTORY_V1", snapshot_key="COHORT", snapshot_id=uuid4())
    products = job.DailyProducts(inputs, "0" * 64, job.MODE_STRATEGIES, strategy=SimpleNamespace(snapshot=snapshot),
                                 prepared=prepared)
    monkeypatch.setattr(job, "compute_daily_products", lambda *a, **k: (products, None))
    compute, publication = _job_databases()
    path = tmp_path / "report.rsi2-dip-record.json"
    outcome = job.run_daily_products(compute, publication, cohort_id=inputs.cohort_id, session=SESSION, cutoff=CUTOFF,
                                     mode=job.MODE_STRATEGIES, dry_run=True, trigger="AFTER_CLOSE", record_path=path)
    assert outcome.status == job.COMPUTED
    lines = _lines(capsys)
    if recorded:
        assert outcome.counts == {"rsi2_dip_record": {"status": "OK", "evaluated": 2, "signals": 1, "new_signals": 1,
                                                      "ended_trades": 0}}
        assert len(lines) == 1 and lines[0]["dry_run"] is True and lines[0]["trigger"] == "AFTER_CLOSE"
        assert path.exists()
    else:
        assert outcome.counts == {} and lines == [] and not path.exists()


# ---- reading the record -----------------------------------------------------------------------------------------------

def _recorded_sessions(sessions: int = 24, stocks: int = 12):
    """One after-close record per session over a made-up cohort, each from the bars known at that close."""
    days = _days(300)
    cohort = {f"S{number:02d}": _rows(_walk(100 + number, 300)) for number in range(stocks)}
    documents = []
    for session in days[-sessions:]:
        cut = {ticker: [row for row in rows if row[0] <= session] for ticker, rows in cohort.items()}
        documents.append({"contract": module.RECORD_CONTRACT, "trigger": "AFTER_CLOSE", "dry_run": False,
                          "cutoff": f"{session.isoformat()}T21:05:00+00:00", **module.evaluate(cut, session)})
    return cohort, days, documents


def test_evidence_counts_a_signal_recorded_on_the_day_with_its_result_six_sessions_later():
    cohort, days, documents = _recorded_sessions()
    report = module.evidence(documents)
    position = {day.isoformat(): index for index, day in enumerate(days)}
    opens = {ticker: {row[0].isoformat(): row[1] for row in rows} for ticker, rows in cohort.items()}
    assert report["sessions"] == 24 and len(report["trades"]) >= 5       # the made-up cohort does dip
    assert report["differences"] == [] and report["second_reading_differences"] == []
    for trade in report["trades"]:
        at = position[trade["signal_session"]]
        entry, leave = days[at + 1].isoformat(), days[at + 6].isoformat()
        assert (trade["entry_session"], trade["exit_session"]) == (entry, leave)
        moves = {ticker: values[leave] / values[entry] - 1 for ticker, values in opens.items()}
        others = [move for ticker, move in moves.items() if ticker != trade["ticker"]]
        assert trade["move_pct"] == pytest.approx(moves[trade["ticker"]] * 100, abs=1e-4)
        assert trade["excess_pct"] == pytest.approx((moves[trade["ticker"]] - sum(others) / len(others)) * 100, abs=2e-4)
    new_by_session = {document["session"]: {item["ticker"] for item in document["signals"] if item["new"]}
                      for document in documents}
    last_graded = days[-7].isoformat()
    expected = sum(len(tickers) for session, tickers in new_by_session.items() if session <= last_graded)
    assert len(report["trades"]) == expected
    assert len(report["waiting_for_result"]) == sum(len(tickers) for session, tickers in new_by_session.items()
                                                    if session > last_graded)
    # The first six records carry results of signals from before the record began: listed, never counted.
    first = days[-24].isoformat()
    assert all(item["session"] < first for item in report["results_before_the_record"])
    summary = report["summary"]
    assert summary["trades"] == expected and summary["excess_pct"] == pytest.approx(
        sum(trade["excess_pct"] for trade in report["trades"]) / expected, abs=1e-4)


def test_evidence_lists_differences_and_second_readings_without_counting_them():
    _cohort, _days_, documents = _recorded_sessions()
    clean = module.evidence(documents)
    counted = clean["trades"][0]
    changed = json.loads(json.dumps(documents))
    for document in changed:
        if document["session"] == counted["signal_session"]:
            document["signals"] = [item for item in document["signals"] if item["ticker"] != counted["ticker"]]
    report = module.evidence(changed)
    assert {"session": counted["signal_session"], "ticker": counted["ticker"],
            "kind": "RESULT_WITHOUT_SIGNAL"} in report["differences"]
    assert len(report["trades"]) == len(clean["trades"]) - 1
    # A later reading of the same session (the next morning's cohort) never replaces the one made on the day.
    second = json.loads(json.dumps(next(document for document in documents
                                        if document["session"] == counted["signal_session"])))
    second.update(trigger="PRE_OPEN", cutoff="2099-01-01T00:00:00+00:00", signals=[])
    again = module.evidence(documents + [second])
    assert len(again["trades"]) == len(clean["trades"])
    assert again["second_reading_differences"][0]["session"] == counted["signal_session"]
    assert counted["ticker"] in again["second_reading_differences"][0]["only_on_the_day"]
    # Dry runs and failed records are left out.
    rehearsal = [dict(document, dry_run=True) for document in documents]
    assert module.evidence(rehearsal)["sessions"] == 0 and module.evidence(rehearsal, include_dry_runs=True)["sessions"] == 24
    assert module.evidence(documents + [{"contract": module.RECORD_CONTRACT, "status": "FAILED"}])["unusable_documents"] == 1


def test_records_are_read_from_files_and_from_log_lines():
    _cohort, _days_, documents = _recorded_sessions(sessions=3, stocks=4)
    as_file = json.dumps(documents[0]) + "\n"
    as_log = "\n".join([
        "2026-12-03T21:05:01Z scheduler | Daily products started: AFTER_CLOSE",
        f"2026-12-03T21:05:09Z scheduler | {module.RSI2_DIP_RECORD_EVENT} {json.dumps(documents[1])}",
        f"{module.RSI2_DIP_RECORD_EVENT} {json.dumps(documents[2])}",
        f"{module.RSI2_DIP_RECORD_EVENT} {{not json",
        'DAILY_PRODUCTS {"status": "PUBLISHED"}',
    ])
    assert module.read_records([as_file, as_log]) == documents


def test_the_report_tool_reads_a_folder(tmp_path, capsys):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
    import rsi2_dip_record_report as tool

    _cohort, _days_, documents = _recorded_sessions()
    folder = tmp_path / "daily-products"
    folder.mkdir()
    for document in documents[:12]:
        (folder / f"{document['session']}-AFTER_CLOSE.rsi2-dip-record.json").write_text(json.dumps(document) + "\n",
                                                                                         encoding="utf-8")
    (tmp_path / "scheduler.log").write_text("\n".join(f"{module.RSI2_DIP_RECORD_EVENT} {json.dumps(document)}"
                                                      for document in documents[12:]), encoding="utf-8")
    assert tool.main([str(tmp_path), "--csv", str(tmp_path / "trades.csv"), "--json", str(tmp_path / "report.json")]) == 0
    out = capsys.readouterr().out
    expected = module.evidence(documents)
    assert "Files read: 13, records found: 24" in out and "Sessions recorded: 24" in out
    assert f"Trades with a result: {expected['summary']['trades']} over" in out
    assert json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))["summary"] == expected["summary"]
    assert len((tmp_path / "trades.csv").read_text(encoding="utf-8").splitlines()) == expected["summary"]["trades"] + 1
    # An interval needs enough entry days; with them it is the whole-day resampling of the lab.
    assert tool.day_interval(expected["trades"][:3]) is None
    many = [dict(trade, entry_session=f"2026-{1 + index // 28:02d}-{1 + index % 28:02d}", excess_pct=0.5 + 0.01 * index)
            for index, trade in enumerate(expected["trades"] * 6)][:40]
    low, high = tool.day_interval(many)
    assert low < sum(trade["excess_pct"] for trade in many) / len(many) < high
