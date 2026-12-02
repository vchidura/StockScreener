"""G106 W4 (r204, Dec 2): the daily Options alert outcome job (realtime/options_alert_outcomes_daily.py) on in-memory
fakes: a scripted cursor that answers SELECTs only, the W1-C valuation underneath, the chain history and X5 quotes as
sources, the mark-source class, the underlying's moves, the lane records, the read budget, determinism and the stdin
run. The replays on the Dec 1 / Nov 27 / Nov 25 copies are in the ops evidence (rollout/r204/w4)."""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from realtime import options_alert_outcomes as oao
from realtime import options_alert_outcomes_daily as daily

UTC = timezone.utc
SESSION = date(2026, 12, 1)
CALL = "O:MSTR261211C00090000"
PUT = "O:MSFT261218P00480000"
SHORT = "O:MSTR261211C00095000"
MSTR, MSFT = "00000000-0000-0000-0000-0000000000a1", "00000000-0000-0000-0000-0000000000a2"


def t(hhmmss: str) -> datetime:
    h, m, *rest = (int(x) for x in hhmmss.split(":"))
    return datetime(2026, 12, 1, h, m, rest[0] if rest else 0, tzinfo=UTC)


def clock(close: str = "21:00:00") -> oao.SessionClock:
    return oao.SessionClock(SESSION, t("14:30:00"), t(close), lambda day: datetime(day.year, day.month, day.day, 21,
                                                                                    tzinfo=UTC))


def leg(ticker, contract_id, mark, side="BUY", source="ADVANCED_CANONICAL_PACKAGE", at="14:49:59"):
    parsed = oao.parse_contract_ticker(ticker)
    return {"side": side, "ratio": 1, "multiplier": 100, "model_mark": str(mark), "contract_id": contract_id,
            "contract_ticker": ticker, "contract_type": parsed["contract_type"], "strike": str(parsed["strike"]),
            "expiration_date": parsed["expiration_date"].isoformat(), "mark_source": source,
            "leg_market_data_basis": "WINDOW_CUTOFF_CONTRACT_FACTS", "source_market_time": t(at).isoformat()}


def alert_row(alert_id, legs, *, detector="OS1", direction=1, trig="14:50:00", underlyer="MSTR", as_of=None,
              candidate="00000000-0000-0000-0000-00000000c001", extra=None):
    for index, item in enumerate(legs):
        item["leg_index"] = index
    projection = {
        "session_date": SESSION.isoformat(), "detector_id": detector, "category": detector, "underlyer": underlyer,
        "direction": direction, "triggered_at": t(trig).isoformat(), "first_selected_at": t(trig).isoformat(),
        "exit_deadline": t("21:00:00").isoformat(), "hit_count": 1, "candidate_id": candidate,
        "outcome_status": "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES",
        "original_package": {"legs": legs, "market_data_time": legs[0]["source_market_time"] if legs else None,
                             "status": "AVAILABLE", "capital_at_risk": "440", "net_premium": "-440"},
        "setup_follow": {"status": "FADED", "status_at": t("15:10:00").isoformat(), "first_change": None},
        **(extra or {}),
    }
    return {"alert_id": alert_id, "event_id": f"e-{alert_id}", "alert_kind": "OPTION", "lifecycle": "OPEN",
            "as_of": as_of or t(trig), "valid_until": t("21:00:00"), "projection": projection,
            "signal_ids": {"signal_id": f"s-{alert_id}", "signal_market_time": t("14:35:00").isoformat()}}


def bar_rows(instrument_id, start="14:30:00", end="21:00:00", price=100.0, step=0.0):
    rows, at, index = [], t(start), 0
    while at < t(end):
        close = price + step * index
        rows.append({"instrument_id": instrument_id, "bar_start": at, "bar_end": at + timedelta(minutes=1),
                     "high_price": close + 0.5, "low_price": close - 0.5, "close_price": close, "is_final": True})
        at += timedelta(minutes=1)
        index += 1
    return rows


def tables(**overrides):
    base = {
        "alerts": [alert_row("a1", [leg(CALL, 11, "4.40")])],
        "contracts": [{"contract_id": 11, "contract_ticker": CALL, "underlying_security_id": MSTR,
                       "instrument_id": 501},
                      {"contract_id": 12, "contract_ticker": PUT, "underlying_security_id": MSFT, "instrument_id": 502},
                      {"contract_id": 13, "contract_ticker": SHORT, "underlying_security_id": MSTR,
                       "instrument_id": 503}],
        "packages": [],
        "marks": [{"evidence_id": "m1", "instrument_id": 501, "contract_id": 11, "market_time": t("14:49:59"),
                   "bid": 4.30, "ask": 4.50, "mark": 4.40}],
        "history": [  # the RB1 chain history: one row per capture in which the contract's day block changed
            {"session_date": SESSION, "contract_ticker": CALL, "bid": 4.90, "ask": 5.10, "quote_at": t("15:05:30"),
             "equity_cutoff": t("15:05:00"), "observed_at": t("15:06:00")},
            {"session_date": SESSION, "contract_ticker": CALL, "bid": 5.40, "ask": 5.60, "quote_at": t("15:20:40"),
             "equity_cutoff": t("15:20:00"), "observed_at": t("15:21:00")},
            {"session_date": SESSION, "contract_ticker": CALL, "bid": 3.90, "ask": 4.10, "quote_at": t("15:50:30"),
             "equity_cutoff": t("15:50:00"), "observed_at": t("15:51:00")},
            {"session_date": SESSION, "contract_ticker": CALL, "bid": 4.40, "ask": 4.60, "quote_at": t("20:56:30"),
             "equity_cutoff": t("20:55:00"), "observed_at": t("20:56:40")},
        ],
        "last": [{"session_date": SESSION, "contract_ticker": CALL, "bid": 4.40, "ask": 4.60, "quote_at": t("20:56:30"),
                  "equity_cutoff": t("20:55:00"), "observed_at": t("20:56:40")}],
        "x5": [],
        "underlyings": [{"instrument_id": 901, "security_id": MSTR}, {"instrument_id": 902, "security_id": MSFT}],
        "bars": bar_rows(901, price=85.0, step=0.01) + bar_rows(902, price=480.0, step=-0.02),
    }
    base.update(overrides)
    return base


class ScriptedCursor:
    """A read-only stand-in: answers the job's SELECTs from tables, refuses anything else, and checks every read is
    capped (LIMIT) and parameterised."""

    def __init__(self, data):
        self.data = data
        self.statements = []
        self.description = None
        self._rows = []

    def execute(self, statement, params=None):
        text = " ".join(statement.split())
        upper = text.upper()
        assert not any(word in upper for word in ("INSERT ", "UPDATE ", "DELETE ", "CREATE ", "ALTER ", "DROP ")), text
        self.statements.append((text, params))
        d = self.data
        if "JOIN rt.bar_head AS head" in text:  # the bar repository's own read (load_bar_range_cursor)
            assert upper.startswith("WITH CANDIDATE AS (SELECT") and params["interval"] == "1m", text
            assert (params["basis"], params["scope"], params["as_of"]) == ("RAW_UNADJUSTED", "RTH", None)
            rows = [{"key_text": str(r["instrument_id"]), **r} for r in d["bars"] if r["instrument_id"] in params["ids"]
                    and params["start"] <= r["bar_start"] and r["bar_end"] <= params["end"]]
            self._rows = rows
            return
        assert upper.startswith("SELECT"), text
        assert "LIMIT %(limit)s" in text and params["limit"] >= 2, text
        if "FROM rt.alert_current" in text:
            rows = [r for r in d["alerts"] if r["projection"]["session_date"] == params["session"]]
        elif "FROM ref.option_contracts" in text:
            rows = [r for r in d["contracts"] if r["contract_id"] in params["contract_ids"]
                    or r["contract_ticker"] in params["tickers"]]
        elif "FROM rt.option_packages" in text:
            rows = [r for r in d["packages"] if r["candidate_id"] in params["candidate_ids"]]
        elif "FROM rt.option_mark_evidence" in text:
            rows = [r for r in d["marks"] if r["instrument_id"] in params["instrument_ids"]
                    and params["start"] <= r["market_time"] <= params["end"]]
        elif "FROM rt.option_breadth_observations" in text:
            rows = [r for r in d["history"] if r["contract_ticker"] in params["tickers"]]
        elif "FROM rt.option_breadth_daily" in text:
            rows = [r for r in d["last"] if r["contract_ticker"] in params["tickers"]]
        elif "FROM rt.option_rest_cutoff_quotes" in text:
            rows = [r for r in d["x5"] if r["contract_ticker"] in params["tickers"]]
        elif "FROM rt.instruments" in text:
            rows = [r for r in d["underlyings"] if r["security_id"] in params["security_ids"]]
        else:
            raise AssertionError(text)
        self._rows = rows[: params["limit"]]
        self.description = [(k,) for k in (rows[0].keys() if rows else ["x"])]

    def fetchall(self):
        return [dict(row) for row in self._rows]


def run(data=None, *, close="21:00:00", **reader):
    cursor = ScriptedCursor(data or tables())
    inputs = daily.read_daily_inputs(cursor, SESSION, clock(close), **reader)
    return daily.daily_report(SESSION, clock(close), inputs, close_basis="TEST"), cursor


def by_kind(records, kind):
    return [r for r in records if r["record"] == kind]


# ---------------------------------------------------------------------------------------------------------- the reads

def test_reads_are_capped_selects_and_cover_every_source():
    records, cursor = run()
    names = [next(name for name in ("alert_current", "option_contracts", "option_packages", "option_mark_evidence",
                                    "option_breadth_observations", "option_breadth_daily", "option_rest_cutoff_quotes",
                                    "rt.bar_head", "rt.instruments") if name in text) for text, _ in cursor.statements]
    assert names == ["alert_current", "option_contracts", "option_packages", "option_mark_evidence",
                     "option_breadth_observations", "option_breadth_daily", "option_rest_cutoff_quotes",
                     "rt.instruments", "rt.bar_head"]
    header = records[0]
    assert header["complete"] is True and header["alerts"] == 1
    assert header["reads"]["breadth_history"] == 4 and header["reads"]["marks"] == 1
    assert header["reads"]["bars_1m"] == 390 and header["reads"]["underlyings"] == 1  # MSTR only, one session of 1m
    assert header["source_resolution"]["CHAIN"]["quotes"] == 4  # the daily row is the last history row (deduplicated)
    assert set(daily.READ_SQL) and all("LIMIT %(limit)s" in sql for sql in daily.READ_SQL)


def test_chain_history_marks_the_horizons_the_w1c_reader_could_not():
    records, _ = run()
    alert = by_kind(records, "alert")[0]
    # entry 4.40 x 100 = 440; +15 target 15:05 -> the history row observed 15:06 (mid 5.00): +13.64 %
    plus15 = alert["horizons"]["+15"]
    assert plus15["status"] == "OK" and plus15["source"] == "CHAIN"
    assert plus15["quote_refs"] == ["breadth_history@15:05"]
    assert plus15["return_mid_pct"] == pytest.approx(13.6364)
    assert alert["horizons"]["+30"]["return_mid_pct"] == pytest.approx(25.0)   # 15:21 mid 5.50
    assert alert["horizons"]["+60"]["return_mid_pct"] == pytest.approx(-9.0909)  # 15:51 mid 4.00
    assert alert["close"]["return_mid_pct"] == pytest.approx(2.2727)  # 20:56:40 mid 4.50, age 200 s
    assert alert["excursion"]["mfe_pct"] == pytest.approx(25.0)
    assert alert["excursion"]["mae_pct"] == pytest.approx(-9.0909)
    # Without the history (only the newest row per contract, what W1-C read) the horizons are missing, never guessed.
    records, _ = run(tables(history=[]))
    alert = by_kind(records, "alert")[0]
    assert {alert["horizons"][h]["status"] for h in ("+15", "+30", "+60")} == {"MISSING"}
    assert alert["horizons"]["+15"]["reason"] in (oao.NO_QUOTE, oao.STALE)
    assert alert["close"]["status"] == "OK"


def test_x5_quotes_are_file_quotes_valid_at_the_cutoff():
    x5 = [{"contract_ticker": CALL, "cutoff": t("15:05:00"), "quote_at": t("15:04:58"), "bid": 4.60, "ask": 4.80,
           "quote_id": "q1"}]
    quotes = daily.x5_quotes_from_rows(x5)
    assert [(q.source, q.valid_at, q.ref) for q in quotes] == [(oao.SOURCE_FILE, t("15:05:00"), "X5@15:05:00")]
    records, _ = run(tables(history=[], x5=x5))
    alert = by_kind(records, "alert")[0]
    assert alert["horizons"]["+15"]["source"] == oao.SOURCE_FILE
    assert alert["horizons"]["+15"]["quote_refs"] == ["X5@15:05:00"]
    assert alert["horizons"]["+15"]["return_mid_pct"] == pytest.approx(6.8182)
    assert records[0]["source_resolution"]["X5"] == {"contracts": 1, "quotes": 1, "gap_median_s": None,
                                                     "gap_p90_s": None}


# ------------------------------------------------------------------------------------------------- mark source class

def test_mark_source_class():
    streamed = alert_row("s", [leg(CALL, 11, "4.40")])["projection"]
    assert daily.mark_source_class(streamed) == (daily.MARK_STREAMED, ["ADVANCED_CANONICAL_PACKAGE"])
    rest = alert_row("r", [leg(CALL, 11, "4.40", source="REST_CUTOFF")])["projection"]
    assert daily.mark_source_class(rest)[0] == daily.MARK_REST_CUTOFF
    flagged_basis = alert_row("b", [leg(CALL, 11, "4.40")])["projection"]
    flagged_basis["original_package"]["legs"][0]["leg_market_data_basis"] = "REST_CUTOFF_QUOTE"
    assert daily.mark_source_class(flagged_basis)[0] == daily.MARK_REST_CUTOFF
    legs = [leg(CALL, 11, "4.40"), leg(SHORT, 13, "2.0", side="SELL", source="PERSISTED")]
    mixed = alert_row("m", legs)["projection"]
    assert daily.mark_source_class(mixed) == (daily.MARK_OTHER, ["ADVANCED_CANONICAL_PACKAGE", "PERSISTED"])
    assert daily.mark_source_class({})[0] == daily.MARK_OTHER


def test_lane_records_split_by_mark_source_only_when_a_lane_has_more_than_one():
    data = tables(alerts=[alert_row("a1", [leg(CALL, 11, "4.40")]),
                          alert_row("a2", [leg(CALL, 11, "4.40", source="REST_CUTOFF")], trig="14:51:00",
                                    candidate="00000000-0000-0000-0000-00000000c002"),
                          alert_row("a3", [leg(PUT, 12, "15.40", at="16:22:08")], detector="OS2", direction=-1,
                                    trig="16:22:08", underlyer="MSFT",
                                    candidate="00000000-0000-0000-0000-00000000c003")])
    records, _ = run(data)
    lanes = {(r["lane"], r["mark_source"]): r for r in by_kind(records, "lane")}
    assert set(lanes) == {("OS1", "ALL"), ("OS1", "REST_CUTOFF"), ("OS1", "STREAMED"), ("OS2", "ALL")}
    assert lanes[("OS1", "ALL")]["alerts"] == 2 and lanes[("OS1", "REST_CUTOFF")]["alerts"] == 1
    assert records[0]["mark_sources"] == {"OS1:REST_CUTOFF": 1, "OS1:STREAMED": 1, "OS2:STREAMED": 1}
    os2 = lanes[("OS2", "ALL")]
    assert os2["outcomes"]["+15"]["ok"] == 0 and sum(os2["outcomes"]["+15"]["missing"].values()) == 1  # no quotes: said
    assert os2["outcomes"]["+15"]["return_mid_pct"] == {"n": 0}
    os1 = lanes[("OS1", "ALL")]["outcomes"]["+30"]
    assert os1["ok"] == 2 and os1["return_mid_pct"]["n"] == 2 and os1["sources"] == {"CHAIN": 2}
    assert lanes[("OS1", "ALL")]["follow_status"] == {"setup_follow:FADED": 2}


def test_stats():
    assert daily.stats([None]) == {"n": 0}
    assert daily.stats([1.0, -3.0, 2.0, None]) == {"n": 3, "mean": 0.0, "median": 1.0, "win": 0.6667, "min": -3.0,
                                                   "max": 2.0}
    assert daily.stats([1.0, 3.0])["median"] == 2.0


# ------------------------------------------------------------------------------------------------------ the underlying

def test_underlying_moves_match_the_option_quote_times_and_are_signed():
    records, _ = run()
    under = by_kind(records, "alert")[0]["underlying"]
    # bars: 85.00 + 0.01 per minute from 14:30; t0 14:50 -> the bar ending 14:50 closes at 85.19
    assert under["status"] == "OK" and under["t0_price"] == pytest.approx(85.19) and under["direction"] == 1
    plus15 = under["at"]["+15"]
    assert plus15["basis"] == "OPTION_QUOTE_TIME" and plus15["at"] == t("15:06:00").isoformat()
    assert plus15["price"] == pytest.approx(85.35) and plus15["signed_move_pct"] == pytest.approx(0.1878, abs=1e-4)
    assert under["excursion"]["max_up_pct"] > 0 and under["excursion"]["favourable_pct"] == under["excursion"][
        "max_up_pct"]
    bearish = tables(alerts=[alert_row("p", [leg(PUT, 12, "15.40", at="16:22:08")], detector="OS1", direction=-1,
                                       trig="16:22:08", underlyer="MSFT")],
                     history=[{"session_date": SESSION, "contract_ticker": PUT, "bid": 15.9, "ask": 16.1,
                               "quote_at": t("16:37:30"), "equity_cutoff": t("16:37:00"),
                               "observed_at": t("16:38:00")}])
    under = by_kind(run(bearish)[0], "alert")[0]["underlying"]
    assert under["direction"] == -1  # MSFT falls 0.02 a minute: a favourable move for a bearish alert
    assert under["at"]["+15"]["move_pct"] < 0 < under["at"]["+15"]["signed_move_pct"]
    assert under["excursion"]["favourable_pct"] == pytest.approx(-under["excursion"]["max_down_pct"])


def test_underlying_missing_is_said():
    record = {"t0": t("14:50:00").isoformat(), "direction": 1, "legs": [], "horizons": {},
              "excursion": {"end": t("21:00:00").isoformat()}}
    assert daily.underlying_block(record, [], t("21:00:00"))["reason"] == "NO_UNDERLYING_BARS"
    late = [daily.Bar(t("14:00:00"), t("14:01:00"), 1.0, 1.0, 1.0)]
    assert daily.underlying_block(record, late, t("21:00:00"))["reason"] == "T0_BAR_OLDER_THAN_MAX_AGE"
    assert daily.price_at(late, t("13:00:00")) == (None, "NO_BAR_AT_OR_BEFORE")
    assert daily.direction_of({"direction": 0, "legs": [{"side": "BUY", "contract_type": "PUT"}]}) == (
        -1, "FIRST_BOUGHT_LEG_TYPE")
    assert daily.direction_of({"direction": 0, "legs": []}) == (0, "UNKNOWN")


def test_after_close_horizons_and_early_close():
    data = tables(alerts=[alert_row("late", [leg(CALL, 11, "4.40", at="17:50:00")], trig="17:50:00")])
    records, _ = run(data, close="18:00:00")
    alert = by_kind(records, "alert")[0]
    assert alert["horizons"]["+15"]["reason"] == oao.AFTER_CLOSE
    assert alert["horizons"]["+60"]["reason"] == oao.AFTER_CLOSE
    assert alert["underlying"]["at"]["+15"]["reason"] == "AFTER_CLOSE"


# ------------------------------------------------------------------------------------------------- odd input, budget

def test_an_alert_without_a_trigger_time_is_reported_not_raised():
    bad = alert_row("bad", [leg(CALL, 11, "4.40")])
    del bad["projection"]["triggered_at"], bad["projection"]["first_selected_at"]
    records, _ = run(tables(alerts=[bad, alert_row("a1", [leg(CALL, 11, "4.40")])]))
    assert records[0]["alerts"] == 1
    assert [item["alert_id"] for item in records[0]["unparsed_alerts"]] == ["bad"]


def test_row_budget_overflow_writes_only_an_incomplete_session_record():
    records, cursor = run(max_rows=3)  # the chain history has 4 rows
    assert len(records) == 1 and records[0]["complete"] is False
    assert records[0]["reason"] == "BUDGET_EXCEEDED:ROW_BUDGET_BREADTH_HISTORY"
    assert all(params["limit"] == 4 for _, params in cursor.statements)
    assert "INCOMPLETE" in daily.text_summary(records)


def test_time_budget_stops_before_the_next_read():
    ticks = iter([0.0, 0.0, 0.0, 999.0, 999.0])
    reader = daily.Reader(ScriptedCursor(tables()), max_rows=100, max_seconds=10, clock=lambda: next(ticks),
                          sleep=lambda _: None)
    inputs = daily.read_daily_inputs(None, SESSION, clock(), reader=reader)
    assert inputs.exceeded == "TIME_BUDGET_BEFORE_PACKAGES" and set(reader.counts) == {"alerts", "contracts"}
    with pytest.raises(ValueError):
        daily.Reader(None, max_rows=0)


def test_no_alerts():
    records, cursor = run(tables(alerts=[]))
    assert records[0]["alerts"] == 0 and by_kind(records, "lane") == [] and len(cursor.statements) == 1


# ---------------------------------------------------------------------------------------------- determinism, the CLI

def test_the_file_is_deterministic_and_has_no_run_clock():
    first = daily.dump_jsonl(run()[0])
    second = daily.dump_jsonl(run()[0])
    assert first == second
    header = json.loads(first.splitlines()[0])
    assert header["record"] == "session" and "generated_at" not in first
    assert header["daily_sha256"] == daily.DAILY_SHA256
    assert [json.loads(line)["record"] for line in first.splitlines()] == ["session", "alert", "lane"]


class FakeConnection:
    def __init__(self):
        self.rolled_back = self.closed = False

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


def test_main_writes_the_jsonl_to_stdout_and_the_summary_to_stderr(monkeypatch, tmp_path, capsys):
    connection = FakeConnection()
    seen = {}

    def fake_open(dsn, *, role, statement_timeout_ms, dbname=None):
        seen.update(dsn=dsn, role=role, timeout=statement_timeout_ms, dbname=dbname)
        return connection, ScriptedCursor(tables())

    monkeypatch.setattr(daily, "open_read_only", fake_open)
    monkeypatch.setattr(daily, "session_clock", lambda session, close, use_calendar: (clock(), "TEST"))
    dsn = tmp_path / "dsn"
    dsn.write_text("dbname=x\n", encoding="utf-8")
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01", "--sleep-ms", "0"]) == 0
    out, err = capsys.readouterr()
    assert [json.loads(line)["record"] for line in out.splitlines()] == ["session", "alert", "lane"]
    assert "OS1 [ALL] 1 alerts" in err and "OPTIONS_ALERT_OUTCOMES_RUN" in err and "dbname" not in err + out
    assert seen == {"dsn": "dbname=x", "role": "stocks_realtime_v2_api", "timeout": 10_000, "dbname": None}
    assert connection.rolled_back and connection.closed
    # --out-dir: the two files, nothing on stdout
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01", "--out-dir", str(tmp_path / "o"),
                       "--sleep-ms", "0", "--role", "", "--dbname", "copy_db"]) == 0
    assert capsys.readouterr().out == "" and seen["role"] is None and seen["dbname"] == "copy_db"
    assert (tmp_path / "o" / "options-alert-outcomes-2026-12-01.jsonl").read_text(encoding="utf-8") == out
    assert (tmp_path / "o" / "options-alert-outcomes-2026-12-01.summary.txt").exists()


def test_main_exit_codes(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(daily, "session_clock", lambda session, close, use_calendar: (clock(), "TEST"))
    monkeypatch.delenv("REALTIME_V2_API_DSN", raising=False)
    assert daily.main(["--session", "2026-12-01"]) == 2  # no DSN
    dsn = tmp_path / "dsn"
    dsn.write_text("dbname=x", encoding="utf-8")
    monkeypatch.setattr(daily, "open_read_only", lambda *a, **k: (FakeConnection(), ScriptedCursor(tables(alerts=[]))))
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01", "--sleep-ms", "0"]) == 2  # no alerts
    monkeypatch.setattr(daily, "open_read_only", lambda *a, **k: (FakeConnection(), ScriptedCursor(tables())))
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01", "--max-rows", "2", "--sleep-ms", "0"]) == 1

    def refuse(*a, **k):
        raise RuntimeError("the transaction is not read-only; nothing was read")

    monkeypatch.setattr(daily, "open_read_only", refuse)
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01"]) == 1
    assert "OPTIONS_ALERT_OUTCOMES_FAILED" in capsys.readouterr().err


def test_combine_pools_complete_session_files_without_a_database(tmp_path, capsys):
    first = tmp_path / "options-alert-outcomes-2026-12-01.jsonl"
    first.write_text(daily.dump_jsonl(run()[0]), encoding="utf-8")
    second_records = run(tables(alerts=[alert_row("b1", [leg(CALL, 11, "4.40")], trig="15:00:00")]))[0]
    for record in second_records:  # the same data dated another session
        if record["record"] == "alert":
            record["session_date"] = "2026-12-02"
        record["session"] = "2026-12-02" if record["record"] in ("session", "lane") else record.get("session")
    second = tmp_path / "options-alert-outcomes-2026-12-02.jsonl"
    second.write_text(daily.dump_jsonl(second_records), encoding="utf-8")
    broken = tmp_path / "options-alert-outcomes-2026-12-03.jsonl"
    broken.write_text(daily.dump_jsonl(run(max_rows=3)[0]), encoding="utf-8")
    combined = daily.combine_files([str(second), str(broken), str(first)])
    header, lanes = combined[0], combined[1:]
    assert header["record"] == "combined" and header["sessions"] == ["2026-12-01", "2026-12-02"]
    assert header["incomplete"] == ["2026-12-01"] and header["alerts"] == 2  # the overflow file says 2026-12-01 too
    assert [(lane["lane"], lane["mark_source"], lane["alerts"], lane["sessions"]) for lane in lanes] == [
        ("OS1", "ALL", 2, 2)]
    assert lanes[0]["session"] == "2026-12-01..2026-12-02" and lanes[0]["outcomes"]["close"]["ok"] == 2
    assert daily.main(["--combine", str(first), str(second)]) == 0
    out, err = capsys.readouterr()
    assert [json.loads(line)["record"] for line in out.splitlines()] == ["combined", "lane"]
    assert "2 sessions, 2 alerts" in err


def test_alerts_file_rows_replace_the_alert_read_and_shadows_get_their_own_lane(monkeypatch, tmp_path, capsys):
    shadow = alert_row("O1-SHADOW:2026-12-01:" + CALL + ":", [leg(CALL, 11, "4.40")], detector="O1", direction=-1)
    shadow["lifecycle"] = "SHADOW_NOT_PUBLISHED"
    for key in ("as_of", "valid_until", "signal_ids"):
        shadow.pop(key)
    cursor = ScriptedCursor(tables())
    inputs = daily.read_daily_inputs(cursor, SESSION, clock(), alert_rows=[shadow, {"alert_kind": "STOCK"}])
    assert not any("rt.alert_current" in text for text, _ in cursor.statements)
    records = daily.daily_report(SESSION, clock(), inputs, close_basis="TEST", alerts_source="FILE:x")
    assert records[0]["alerts_source"] == "FILE:x" and records[0]["reads"]["alerts_file"] == 1
    alert = by_kind(records, "alert")[0]
    assert alert["lane"] == "O1_SHADOW" and alert["horizons"]["+15"]["status"] == "OK"
    assert [lane["lane"] for lane in by_kind(records, "lane")] == ["O1_SHADOW"]
    assert daily.lane_of({"detector": "OS1"}, {"lifecycle": "OPEN"}) == "OS1"
    # the CLI: the rows come from the file, the output names it
    rows = tmp_path / "o1-shadow-20261201.jsonl"
    rows.write_text(json.dumps(shadow, default=str) + "\n", encoding="utf-8")
    dsn = tmp_path / "dsn"
    dsn.write_text("dbname=x", encoding="utf-8")
    monkeypatch.setattr(daily, "open_read_only", lambda *a, **k: (FakeConnection(), ScriptedCursor(tables())))
    monkeypatch.setattr(daily, "session_clock", lambda session, close, use_calendar: (clock(), "TEST"))
    assert daily.main(["--dsn-file", str(dsn), "--session", "2026-12-01", "--alerts-file", str(rows), "--out-dir",
                       str(tmp_path / "o"), "--sleep-ms", "0"]) == 0
    written = (tmp_path / "o" / "options-alert-outcomes-2026-12-01-o1-shadow-20261201.jsonl").read_text(
        encoding="utf-8")
    header = json.loads(written.splitlines()[0])
    assert header["alerts_source"].startswith("FILE:o1-shadow-20261201.jsonl:sha256=") and header["alerts"] == 1
    assert "O1_SHADOW [ALL] 1 alerts" in capsys.readouterr().err


def test_runs_from_stdin_like_the_dual_check():
    """`python -B - < options_alert_outcomes_daily.py` inside a container: absolute imports only, backend found."""
    backend = Path(daily.__file__).resolve().parent.parent
    source = Path(daily.__file__).read_text(encoding="utf-8")
    assert "\nfrom ." not in source and "\nimport realtime" not in source.split("_backend_on_path()\n\nfrom", 1)[0]
    result = subprocess.run([sys.executable, "-B", "-", "--help"], input=source, capture_output=True, text=True,
                            cwd=str(backend), timeout=60)
    assert result.returncode == 0, result.stderr
    assert "--dsn-file" in result.stdout and "--max-rows" in result.stdout


def test_the_script_wrapper_points_at_the_module():
    script = Path(daily.__file__).resolve().parent.parent / "scripts" / "report_options_alert_outcomes.py"
    assert "from realtime.options_alert_outcomes_daily import main" in script.read_text(encoding="utf-8")
