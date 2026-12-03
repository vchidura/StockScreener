"""r206 row 7 (Dec 4 2026): F0DTE's activity test side by side with the relative rule (r206 row 8's), RECORD only.

Switch REALTIME_V3_F0DTE_RELATIVE_ACTIVITY (OFF / RECORD; ON refused at start). OFF: F0DTE exactly as at 7f84322c (no
read, no line). RECORD: one F0DTE_ACTIVITY_RECORD line per entry-time window after the lane's output is handed over;
no evaluation, alert or line of F0DTE's own changes."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

import realtime.advanced_options_f0dte_activity as activity
import realtime.advanced_options_o3_relative_activity as rel
from realtime.advanced_options_f0dte import F0DTE_VOLUME_BELOW_THRESHOLD, F0DTEState
from realtime.advanced_options_f0dte_activity import (
    EVENT,
    RELATIVE_BELOW,
    SETTING,
    RecordMode,
    f0dte_relative_activity_mode,
    prepare_f0dte_relative_activity,
    side_by_side,
)
from realtime.advanced_options_o3_relative_activity import RelativeInputs
from realtime.options_broad_selector import Baseline, Trailing, selector_policy
from test_f0dte import CALL, CALL_2, CUTOFF, PUT, SESSION, _Calls, _lines, _tally, _window

COLUMNS = ["underlying", "contract_type", "slot", "dte_group", "mny_bin", "sessions", "n", "volume", "v15_median",
           "v15_p95", "v15_p99", "p15_p99", "p15_median", "p15_p95"]


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(SETTING, raising=False)
    yield


def _baseline(p99=1000.0):
    """SPY 0DTE calls and puts, ATM+-1%, the 10:30 slot (CUTOFF 16:00 UTC = 11:00 ET, trail midpoint 10:52:30)."""
    rows = [["SPY", kind, "10:30", "0", "ATM+-1%", 12, 30, 1.0, p99 / 5, p99 / 2, p99, 0.0, 0.0, 0.0]
            for kind in ("CALL", "PUT")]
    empty = {"columns": COLUMNS, "key": COLUMNS[:5], "rows": []}
    return Baseline({"buckets_moneyness": {"columns": COLUMNS, "key": COLUMNS[:5], "rows": rows},
                     "buckets_delta": empty, "pooled_by_profile": empty}, file_sha256="f" * 64)


def _inputs(volumes, status="OK"):
    return RelativeInputs(policy=activity.load_policy(), session_date=SESSION, cutoff=CUTOFF, now_at=CUTOFF,
                          trailing={ticker: Trailing("OK", 900.0, float(value)) for ticker, value in volumes.items()},
                          status=status)


class _Provider:
    def __init__(self, fail=False):
        self.fail, self.calls = fail, 0

    @contextmanager
    def transaction(self, role, *, read_only=False, dict_cursor=False):
        self.calls += 1
        assert read_only is True
        if self.fail:
            raise RuntimeError("pool exhausted")
        yield SimpleNamespace(cursor=object())


@pytest.fixture()
def record(monkeypatch):
    """RECORD with a synthetic baseline and trailing volumes (the read is the row-8 reader, tested there)."""
    holder = {"volumes": {}}
    monkeypatch.setenv(SETTING, "RECORD")
    monkeypatch.setattr(rel, "selector_parts", lambda policy: (selector_policy(), _baseline()))
    monkeypatch.setattr(rel, "read_trailing_cursor", lambda cursor, **kwargs: _inputs(holder["volumes"]))
    return holder


def test_the_switch_parses_off_and_record_and_refuses_on():
    assert f0dte_relative_activity_mode({}) is RecordMode.OFF
    assert f0dte_relative_activity_mode({SETTING: "record"}) is RecordMode.RECORD
    for value in ("ON", "yes"):
        with pytest.raises(ValueError):
            f0dte_relative_activity_mode({SETTING: value})
        with pytest.raises(ValueError):
            prepare_f0dte_relative_activity({SETTING: value})
    assert prepare_f0dte_relative_activity({SETTING: "RECORD"}) is RecordMode.RECORD
    policy = activity.load_policy()
    selector = selector_policy()
    assert (policy.baseline_file, policy.baseline_sha256) == (selector.baseline_file, selector.baseline_file_sha256)
    assert policy.document["applied"] is False


def test_off_is_f0dte_as_today_no_read_no_line(capsys):
    output, calls = _window(None)                     # provider=object(): any read would fail loudly
    assert len(output.evaluations) == 1
    assert [event for event, _ in _lines(capsys.readouterr().err)] == ["F0DTE_RECORD", "F0DTE_ALERT_RECORD"]


def test_record_adds_one_line_and_changes_no_f0dte_output(capsys, record, monkeypatch):
    monkeypatch.delenv(SETTING)
    today, _ = _window(None)
    today_lines = _lines(capsys.readouterr().err)
    monkeypatch.setenv(SETTING, "RECORD")
    record["volumes"] = {CALL.contract_ticker: 1500, PUT.contract_ticker: 1500, CALL_2.contract_ticker: 1500}
    provider = _Provider()
    from realtime import advanced_options_f0dte as f0dte
    from test_f0dte import FLOW_ENVIRONMENT, _binding, _marks, _rolling

    calls = _Calls()
    output = f0dte.run_f0dte_window(
        provider=provider, binding=_binding(), rolling=_rolling(), marks=_marks(CUTOFF), flow_environment=FLOW_ENVIRONMENT,
        barrier_offset=1234, cutoff=CUTOFF, state=F0DTEState(), environ={}, read_tallies=calls.read_tallies,
        db_reads=calls.db_reads, now=CUTOFF + timedelta(seconds=75))
    lines = _lines(capsys.readouterr().err)
    assert [len(item.evaluations) for item in (today, output)] == [1, 1]
    assert [event for event, _ in lines] == ["F0DTE_RECORD", "F0DTE_ALERT_RECORD", EVENT]
    assert [body for event, body in lines if event != EVENT] == [body for _event, body in today_lines]
    (document,) = [body for event, body in lines if event == EVENT]
    assert provider.calls == 1 and document["status"] == "RECORDED" and document["applied"] is False
    counts = document["counts"]
    assert counts["today_alerts"] == 1 and counts["relative_would_alert"] == 1 and counts["both_eligible"] == 1
    assert document["today_would_alert"] == document["relative_would_alert"] == [CALL.contract_ticker]
    row = next(item for item in document["rows"] if item["ticker"] == CALL.contract_ticker.removeprefix("O:"))
    assert (row["today"], row["relative"], row["rel_state"], row["rel_bucket"]) == ("ALERT", "ALERT", "PASS",
                                                                                  "MONEYNESS")
    assert row["rel_v15_level"] == 1000.0 and row["rel_ratio"] == 1.5


def _result(tallies, *, volumes=None):
    from realtime.advanced_options_f0dte import F0DTEQuote, evaluate_f0dte_window
    from test_f0dte import CLOSE, OPEN

    contracts = (CALL, PUT, CALL_2)
    quotes = {CALL.contract_ticker: F0DTEQuote(Decimal("1.00"), Decimal("1.04")),
              PUT.contract_ticker: F0DTEQuote(Decimal("0.90"), Decimal("0.94")),
              CALL_2.contract_ticker: F0DTEQuote(Decimal("0.70"), Decimal("0.73"))}
    day = volumes or {row.contract_ticker: 20_000 for row in contracts}
    return evaluate_f0dte_window(cutoff=CUTOFF, session_open=OPEN, session_close=CLOSE, contracts=contracts,
                                 tallies=tallies, quotes=quotes, day_volumes=day, spot={"SPY": Decimal("680")},
                                 spot_before={"SPY": Decimal("679")})


def test_side_by_side_counts_today_only_and_relative_only():
    tallies = {CALL.contract_ticker: _tally(90_000, 30_000),                   # today: volume 4,000 passes
               PUT.contract_ticker: _tally(10_000, 30_000),                    # SOLD: rejected under both
               CALL_2.contract_ticker: _tally(90_000, 30_000, volume=100)}     # today: volume below its 3x threshold
    result = _result(tallies)
    assert F0DTE_VOLUME_BELOW_THRESHOLD in next(row for row in result.candidates if row.contract == CALL_2).reasons
    selector, baseline = selector_policy(), _baseline()
    compared = side_by_side(result, _inputs({CALL.contract_ticker: 500, PUT.contract_ticker: 5000,
                                             CALL_2.contract_ticker: 2000}), selector=selector, baseline=baseline)
    counts = compared["counts"]
    assert (counts["today_eligible"], counts["relative_eligible"], counts["today_only"], counts["relative_only"]) == (
        1, 1, 1, 1)
    assert compared["today_would_alert"] == [CALL.contract_ticker]
    assert compared["relative_would_alert"] == [CALL_2.contract_ticker]
    rows = {row["ticker"]: row for row in compared["rows"]}
    call = rows[CALL.contract_ticker.removeprefix("O:")]
    assert (call["today"], call["relative"], call["rel_state"]) == ("ALERT", "REJECTED", "FAIL")
    second = rows[CALL_2.contract_ticker.removeprefix("O:")]
    assert (second["today"], second["relative"], second["today_volume_pass"]) == ("REJECTED", "ALERT", False)
    assert compared["relative_states"] == {"FAIL:BUCKET_MONEYNESS": 1, "PASS:BUCKET_MONEYNESS": 2}
    # Unavailable inputs: every relative verdict says why, nothing is selected under the relative rule.
    unread = side_by_side(result, _inputs({}, status="READ_FAILED:Timeout"), selector=selector, baseline=baseline)
    assert unread["counts"]["relative_eligible"] == 0 and unread["relative_states"] == {"UNAVAILABLE:NO_INPUTS": 3}


def test_the_relative_reason_replaces_only_the_volume_reasons():
    result = _result({CALL.contract_ticker: _tally(90_000, 30_000)})
    compared = side_by_side(result, _inputs({CALL.contract_ticker: 10}), selector=selector_policy(),
                            baseline=_baseline())
    (row,) = [item for item in compared["rows"] if item["ticker"] == CALL.contract_ticker.removeprefix("O:")]
    assert row["relative"] == "REJECTED" and row["other_reasons"] == []
    assert RELATIVE_BELOW not in row["other_reasons"]


def test_outside_the_entry_time_nothing_is_read_and_a_failed_read_is_one_line(record):
    provider = _Provider(fail=True)
    seen = []
    result = SimpleNamespace(in_entry_time=False, candidates=(), alerts=(), capped=())
    assert activity.record_f0dte_activity(provider, result=result, rolling=None, cohort_id="c", session_date=SESSION,
                                          cutoff=CUTOFF, contracts=(CALL,), emit=lambda e, b: seen.append(b)) is None
    assert provider.calls == 0 and seen == []
    result = _result({CALL.contract_ticker: _tally(90_000, 30_000)})
    out = activity.record_f0dte_activity(provider, result=result, rolling=None, cohort_id="c", session_date=SESSION,
                                         cutoff=CUTOFF, contracts=(CALL,), emit=lambda e, b: seen.append((e, b)))
    assert out == {"status": "RECORD_FAILED"} and seen[0][0] == EVENT and seen[0][1]["status"] == "RECORD_FAILED"
    assert "pool exhausted" in seen[0][1]["reason"]
