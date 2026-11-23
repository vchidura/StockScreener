"""G102 R106 / A2.2 (Nov 22): REALTIME_V3_SNAPSHOT_UNDERLYING_DEGRADE on the Options scheduler - RECORD only.

Nov 20: all 24 AMZN contracts quiet in the chain snapshot -> E:14:40 skipped (SNAPSHOT_STALE_SKIPPED); 14 of 24 AMZN
quiet at 14:38:06 -> the E:14:35 cutoff pulled to 14:39:08 for every name. RECORD says, per snapshot attempt, which
names the per-underlying rule would set aside, the validity and cutoff it would give, and whether a skip would have
been avoided. It changes nothing: the capture, its hashes and every decision are those of OFF. ON is refused at start.
"""
from __future__ import annotations

import importlib
import json
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from realtime import advanced_options_continuous_scheduler as scheduler
from realtime import advanced_options_snapshot_underlying_degrade as module
from realtime.advanced_options_quiet_contracts import quiet_tolerant_valid_until
from realtime.advanced_options_snapshot_underlying_degrade import (
    OPTION_UNDERLYING_SNAPSHOT_QUIET,
    SNAPSHOT_UNDERLYING_DEGRADE_EVENT,
    SNAPSHOT_UNDERLYING_DEGRADE_SETTING,
    SNAPSHOT_UNDERLYING_DEGRADE_SETTING_EVENT,
    SnapshotUnderlyingDegradeRecord,
    degrade_tolerant_valid_until,
    snapshot_underlying_degrade_mode,
    start_snapshot_underlying_degrade,
)
from tests.realtime.test_advanced_options_continuous_scheduler import (
    NOW,
    Harness,
    _CycleProvider,
    _snapshots,
)

UTC = timezone.utc
AGE = timedelta(seconds=300)
NAMES = ("AAPL", "AMD", "AMZN", "AVGO", "COIN", "GOOGL", "IWM", "META", "MSFT", "MSTR", "NFLX", "NVDA", "PLTR", "QQQ",
         "SPY", "TSLA")


# ---- the switch --------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("raw", "mode"), ((None, "OFF"), ("", "OFF"), ("  ", "OFF"), ("off", "OFF"),
                                           (" Record ", "RECORD")))
def test_switch_values(raw, mode):
    assert snapshot_underlying_degrade_mode({} if raw is None else {SNAPSHOT_UNDERLYING_DEGRADE_SETTING: raw}) == mode


@pytest.mark.parametrize("raw", ("ON", " on ", "YES", "1", "RECORDED"))
def test_on_and_anything_else_are_refused(raw):
    with pytest.raises(ValueError, match=SNAPSHOT_UNDERLYING_DEGRADE_SETTING):
        snapshot_underlying_degrade_mode({SNAPSHOT_UNDERLYING_DEGRADE_SETTING: raw})


def test_on_is_refused_with_its_reason():
    with pytest.raises(ValueError, match="only OFF or RECORD") as refused:
        snapshot_underlying_degrade_mode({SNAPSHOT_UNDERLYING_DEGRADE_SETTING: "ON"})
    assert "reload check" in str(refused.value)


def test_start_unset_logs_nothing_and_record_gives_the_recorder(capsys):
    assert start_snapshot_underlying_degrade({}) is None
    assert capsys.readouterr().err == ""
    assert start_snapshot_underlying_degrade({SNAPSHOT_UNDERLYING_DEGRADE_SETTING: "OFF"}) is None
    assert json.loads(capsys.readouterr().err.strip().split(" ", 1)[1])["mode"] == "OFF"
    recorder = start_snapshot_underlying_degrade({SNAPSHOT_UNDERLYING_DEGRADE_SETTING: "record"})
    assert isinstance(recorder, SnapshotUnderlyingDegradeRecord)
    line = capsys.readouterr().err.strip()
    assert line.startswith(SNAPSHOT_UNDERLYING_DEGRADE_SETTING_EVENT + " ")
    assert json.loads(line.split(" ", 1)[1])["mode"] == "RECORD"


# ---- the rule (pure), on the Nov 20 snapshot shapes --------------------------------------------------------------------

def _chain(reviewed, *, amzn_quiet_calls=0, amzn_quiet_puts=0, others_at=None, other_quiet=None):
    """16 names x 24 contracts (12 calls, 12 puts). Fresh quotes at `others_at` (default: 20 s before the review); the
    first `amzn_quiet_*` AMZN contracts of a side quoted 4 min 30 s before it (quiet: they expire within the 60 s
    margin); `other_quiet`: {name: quiet contracts} for other names."""
    fresh = (reviewed - timedelta(seconds=20)) if others_at is None else others_at
    quiet = reviewed - timedelta(seconds=270)
    rows = []
    for name in NAMES:
        for side, count in (("C", amzn_quiet_calls), ("P", amzn_quiet_puts)):
            for index in range(12):
                is_quiet = (name == "AMZN" and index < count) or (
                    name != "AMZN" and index < (other_quiet or {}).get(name, 0) and side == "C")
                rows.append((name, side, quiet if is_quiet else fresh))
    return rows


def _today(rows, reviewed):
    return quiet_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)


def test_no_quiet_contract_is_todays_rule_and_sets_no_one_aside():
    reviewed = datetime(2026, 11, 20, 14, 50, 50, tzinfo=UTC)
    rows = _chain(reviewed)
    judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)
    assert judged["today_valid_until"] == judged["valid_until"] == _today(rows, reviewed)
    assert judged["at_fault"] == {} and judged["set_aside"] == {} and judged["quiet_contracts"] == 0
    assert (judged["underlyings"], judged["cap"], judged["contracts"]) == (16, 2, 384)


def test_a_quiet_minority_of_a_name_is_todays_rule():
    reviewed = datetime(2026, 11, 20, 14, 50, 50, tzinfo=UTC)
    rows = _chain(reviewed, amzn_quiet_calls=6, amzn_quiet_puts=6)  # 12 of 24: not more than half, each side fresh
    judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)
    assert judged["set_aside"] == {} and judged["valid_until"] == judged["today_valid_until"] == _today(rows, reviewed)


def test_nov20_e1435_fourteen_of_twenty_four_amzn_quiet_no_longer_pulls_the_validity():
    """14:38:06: 14 AMZN contracts quiet, each side still with a fresh contract. Today the snapshot is valid, but only
    as long as AMZN's freshest stalled quote; with AMZN set aside it is valid as long as the other names' quotes."""
    reviewed = datetime(2026, 11, 20, 14, 38, 6, tzinfo=UTC)
    stalled = datetime(2026, 11, 20, 14, 34, 8, tzinfo=UTC)  # AMZN's other 10 quotes: the freshest of the stalled ones
    rows = [(name, side, stalled if name == "AMZN" and at > reviewed - timedelta(seconds=100) else at)
            for name, side, at in _chain(reviewed, amzn_quiet_calls=7, amzn_quiet_puts=7)]
    judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)
    assert judged["today_valid_until"] == _today(rows, reviewed) == stalled + AGE  # 14:39:08, as on Nov 20
    assert list(judged["set_aside"]) == ["AMZN"]
    assert judged["set_aside"]["AMZN"] == {"quiet": 14, "contracts": 24, "sides_without_fresh_contract": []}
    assert judged["valid_until"] == reviewed - timedelta(seconds=20) + AGE  # the other names' quotes


def test_nov20_e1440_all_amzn_quiet_is_stale_today_and_fresh_with_amzn_set_aside():
    reviewed = datetime(2026, 11, 20, 14, 40, 51, tzinfo=UTC)
    rows = _chain(reviewed, amzn_quiet_calls=12, amzn_quiet_puts=12)
    amzn_last = reviewed - timedelta(seconds=270)
    rows = [(name, side, amzn_last - timedelta(seconds=90) if name == "AMZN" else at) for name, side, at in rows]
    judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)
    assert judged["today_valid_until"] == _today(rows, reviewed) <= reviewed  # stale: the window is skipped
    assert judged["at_fault"]["AMZN"]["sides_without_fresh_contract"] == ["C", "P"]
    assert list(judged["set_aside"]) == ["AMZN"] and judged["valid_until"] > reviewed + timedelta(seconds=200)


def test_one_side_without_a_fresh_contract_is_a_name_at_fault():
    reviewed = datetime(2026, 11, 20, 15, 0, 0, tzinfo=UTC)
    rows = _chain(reviewed, amzn_quiet_calls=12)  # 12 of 24 quiet: not more than half, but no fresh call
    judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)
    assert judged["at_fault"]["AMZN"] == {"quiet": 12, "contracts": 24, "sides_without_fresh_contract": ["C"]}
    assert list(judged["set_aside"]) == ["AMZN"] and judged["valid_until"] > judged["today_valid_until"]


def test_two_names_are_within_the_cap_three_are_not():
    reviewed = datetime(2026, 11, 20, 15, 0, 0, tzinfo=UTC)
    two = _chain(reviewed, amzn_quiet_calls=12, amzn_quiet_puts=12, other_quiet={"NFLX": 12})
    judged = degrade_tolerant_valid_until(two, reviewed_at=reviewed, maximum_age=AGE)
    assert sorted(judged["set_aside"]) == ["AMZN", "NFLX"] and judged["valid_until"] > reviewed
    three = _chain(reviewed, amzn_quiet_calls=12, amzn_quiet_puts=12, other_quiet={"NFLX": 12, "TSLA": 12})
    judged = degrade_tolerant_valid_until(three, reviewed_at=reviewed, maximum_age=AGE)
    assert sorted(judged["at_fault"]) == ["AMZN", "NFLX", "TSLA"] and judged["set_aside"] == {}
    assert judged["valid_until"] == judged["today_valid_until"] == _today(three, reviewed)


def test_the_other_names_still_follow_todays_rule():
    """AMZN set aside; among the other 15 names a quiet minority is tolerated as today."""
    reviewed = datetime(2026, 11, 20, 15, 0, 0, tzinfo=UTC)
    rows = _chain(reviewed, amzn_quiet_calls=12, amzn_quiet_puts=12, other_quiet={"SPY": 3})
    judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)
    rest = [row for row in rows if row[0] != "AMZN"]
    assert list(judged["set_aside"]) == ["AMZN"] and judged["valid_until"] == _today(rest, reviewed)


def test_every_name_at_fault_is_todays_rule():
    reviewed = datetime(2026, 11, 20, 15, 0, 0, tzinfo=UTC)
    rows = [("AMZN", side, reviewed - timedelta(seconds=280)) for side in ("C", "P") for _ in range(12)]
    judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed, maximum_age=AGE)
    assert list(judged["at_fault"]) == ["AMZN"] and judged["set_aside"] == {}
    assert judged["valid_until"] == judged["today_valid_until"]


def test_the_rule_needs_a_contract():
    with pytest.raises(ValueError):
        degrade_tolerant_valid_until((), reviewed_at=NOW, maximum_age=AGE)


# ---- the capture loop: RECORD changes nothing --------------------------------------------------------------------------

def _rows(*, fresh_at, stale_at, underlyings=16, stale=("TAB",)):
    rows = _snapshots(underlyings, fresh_at)
    old = _snapshots(underlyings, stale_at)
    # The stalled name's option quotes are old; its stock price is not (Nov 20: AMZN stock traded normally).
    rows.update({ticker: {**row, "underlying_asset": rows[ticker]["underlying_asset"]}
                 for ticker, row in old.items() if ticker[2:5] in stale})
    return rows


def _capture(harness, record=None):
    kwargs = {} if record is None else {"snapshot_degrade": record}
    return scheduler._capture(
        harness.ledger, state=harness.state, receipt=harness.receipt, budget=harness.budget,
        api_key="provider-free", clock=harness.clock, transport_factory=harness.transport,
        deadline=harness.deadline, **kwargs,
    )


def _events(err):
    prefix = SNAPSHOT_UNDERLYING_DEGRADE_EVENT + " "
    return [json.loads(line[len(prefix):]) for line in err.splitlines() if line.startswith(prefix)]


def _stale_harness(monkeypatch, **rows):
    harness = Harness(monkeypatch, underlyings=16)
    harness.rows = _rows(fresh_at=NOW, stale_at=NOW - timedelta(seconds=360), **rows)
    return harness


def test_record_a_stale_window_stays_skipped_and_says_the_skip_would_be_avoided(monkeypatch, capsys):
    off = _stale_harness(monkeypatch)
    with pytest.raises(scheduler.OptionsSnapshotStale, match="retry budget exhausted"):
        _capture(off)
    assert capsys.readouterr().err == ""

    harness = _stale_harness(monkeypatch)
    record = SnapshotUnderlyingDegradeRecord()
    with pytest.raises(scheduler.OptionsSnapshotStale, match="retry budget exhausted"):
        _capture(harness, record)
    # The same 3 attempts, the same requests: nothing waited, nothing changed.
    assert len(harness.calls) == len(off.calls) == 3
    lines = _events(capsys.readouterr().err)
    assert [line["attempt"] for line in lines] == [1, 2, 3]
    first = lines[0]
    assert first["set_aside"] == ["TAB"] and first["reason_code"] == OPTION_UNDERLYING_SNAPSHOT_QUIET
    assert first["at_fault"] == {"TAB": {"quiet": 8, "contracts": 8, "sides_without_fresh_contract": ["C", "P"]}}
    assert (first["underlyings"], first["cap"], first["contracts"], first["quiet_contracts"]) == (16, 2, 128, 8)
    assert first["today"]["fresh"] is False and first["today"]["options_cutoff"] is None
    assert first["would"]["fresh"] is True and first["stale_answer_would_be_fresh"] is True
    # The cutoff the rule would give: the Equity cutoff + 300 s (the other names' quotes are valid past it).
    assert first["would"]["options_cutoff"] == (harness.receipt[1] + timedelta(seconds=300)).isoformat()
    assert first["equity_receipt_id"] == harness.receipt[0]

    skipped = record.skipped(receipt=harness.receipt, reason="OPTIONS_SNAPSHOT_RETRY_BUDGET_EXHAUSTED")
    assert skipped["skip_avoided"] is True and skipped["attempts_judged"] is True
    assert _events(capsys.readouterr().err)[0]["status"] == "SKIPPED"


def test_record_three_stale_names_would_still_be_skipped(monkeypatch, capsys):
    harness = _stale_harness(monkeypatch, stale=("TAB", "TAC", "TAD"))
    record = SnapshotUnderlyingDegradeRecord()
    with pytest.raises(scheduler.OptionsSnapshotStale):
        _capture(harness, record)
    lines = _events(capsys.readouterr().err)
    assert lines[0]["set_aside"] == [] and sorted(lines[0]["at_fault"]) == ["TAB", "TAC", "TAD"]
    assert lines[0]["would"]["fresh"] is False and lines[0]["stale_answer_would_be_fresh"] is False
    assert record.skipped(receipt=harness.receipt, reason="x")["skip_avoided"] is False


def test_record_a_fresh_capture_is_the_same_capture_and_logs_nothing(monkeypatch, capsys):
    off = _capture(Harness(monkeypatch, underlyings=16))
    on = _capture(Harness(monkeypatch, underlyings=16), SnapshotUnderlyingDegradeRecord())
    assert on.selection.contracts == off.selection.contracts
    assert (on.selection.valid_until - on.selection.reviewed_at) == (off.selection.valid_until - off.selection.reviewed_at)
    assert capsys.readouterr().err == ""  # no name at fault and fresh today: no line


def test_record_a_fresh_capture_pulled_by_one_name_keeps_its_validity_and_names_the_name(monkeypatch, capsys):
    """Nov 20 E:14:35: valid today, but only as long as the stalled name's freshest quote."""
    def harness_with_one_slow_name():
        harness = Harness(monkeypatch, underlyings=16)
        rows = _snapshots(16, NOW)
        slow = _snapshots(16, NOW - timedelta(seconds=235))   # still fresh (65 s left), every side
        quiet = _snapshots(16, NOW - timedelta(seconds=280))  # quiet
        tab = sorted(ticker for ticker in rows if ticker[2:5] == "TAB")
        calls = [ticker for ticker in tab if "261106C" in ticker]
        puts = [ticker for ticker in tab if "261106P" in ticker]
        for ticker in (*calls[:3], *puts[:2]):
            rows[ticker] = {**quiet[ticker], "underlying_asset": rows[ticker]["underlying_asset"]}  # 5 of 8 quiet
        for ticker in (*calls[3:], *puts[2:]):
            rows[ticker] = {**slow[ticker], "underlying_asset": rows[ticker]["underlying_asset"]}
        harness.rows = rows
        return harness

    off = _capture(harness_with_one_slow_name())
    assert capsys.readouterr().err == ""
    harness = harness_with_one_slow_name()
    on = _capture(harness, SnapshotUnderlyingDegradeRecord())
    # RECORD changed nothing: the same selection, the same validity (still bounded by the slow name), the same hash
    # inputs (the two harnesses' clocks tick alike).
    assert on.selection.valid_until == off.selection.valid_until == NOW - timedelta(seconds=235) + AGE
    assert on.selection.source_sha256 == off.selection.source_sha256
    assert on.evidence["selection_sha256"] == off.evidence["selection_sha256"]
    (line,) = _events(capsys.readouterr().err)
    assert line["set_aside"] == ["TAB"] and line["at_fault"]["TAB"]["quiet"] == 5
    assert line["today"]["fresh"] is True and line["stale_answer_would_be_fresh"] is False
    assert line["today"]["valid_until"] == on.selection.valid_until.isoformat()
    assert line["would"]["valid_until"] == (NOW + AGE).isoformat()
    today_cutoff = datetime.fromisoformat(line["today"]["options_cutoff"])
    would_cutoff = datetime.fromisoformat(line["would"]["options_cutoff"])
    assert today_cutoff == on.selection.valid_until - timedelta(microseconds=1)
    assert would_cutoff == harness.receipt[1] + timedelta(seconds=300) and would_cutoff > today_cutoff


def test_a_failure_inside_the_recorder_changes_nothing(monkeypatch, capsys):
    monkeypatch.setattr(module, "degrade_tolerant_valid_until", lambda *a, **k: 1 / 0)
    harness = _stale_harness(monkeypatch)
    with pytest.raises(scheduler.OptionsSnapshotStale):
        _capture(harness, SnapshotUnderlyingDegradeRecord())
    assert len(harness.calls) == 3
    assert [line["status"] for line in _events(capsys.readouterr().err)] == ["FAILED"] * 3


def test_the_recorder_never_calls_the_clock(monkeypatch):
    ticks = []

    def harness_counting():
        harness = _stale_harness(monkeypatch)
        clock = harness.clock

        def counted():
            ticks.append(1)
            return clock()

        harness.clock_counted = counted
        return harness

    def run(record):
        harness = harness_counting()
        ticks.clear()
        with pytest.raises(scheduler.OptionsSnapshotStale):
            scheduler._capture(
                harness.ledger, state=harness.state, receipt=harness.receipt, budget=harness.budget,
                api_key="provider-free", clock=harness.clock_counted, transport_factory=harness.transport,
                deadline=harness.deadline, **({} if record is None else {"snapshot_degrade": record}),
            )
        return len(ticks)

    assert run(None) == run(SnapshotUnderlyingDegradeRecord())


# ---- the cycle and the service pass it only when RECORD ----------------------------------------------------------------

def _cycle_capture_kwargs(monkeypatch, **cycle_kwargs):
    receipt = ("receipt-1", NOW - timedelta(seconds=20), NOW - timedelta(seconds=15), "a" * 64)
    acquisition = SimpleNamespace(
        authority=SimpleNamespace(acquisition_stop=NOW + timedelta(hours=6), authorization_id="auth"),
        contract_tickers=("O:SPY261106C00700000",),
    )
    state = SimpleNamespace(
        load_package=lambda: {"authorization_reference": "ref"},
        load_bundle_document=lambda: {}, load_preopen_session_binding=lambda bundle: "session",
        load_downstream_bindings=lambda session: (), load_acquisition_binding=lambda: acquisition,
    )
    monkeypatch.setattr(scheduler, "PostgresContinuousSessionStateRepository", lambda *a, **k: state)
    monkeypatch.setattr(scheduler, "_scheduler_budget", lambda *a, **k: "budget")
    seen = []

    def fake_capture(*_args, **kwargs):
        seen.append(kwargs)
        raise scheduler.OptionsSnapshotStale("Options snapshot interval retry budget exhausted")

    monkeypatch.setattr(scheduler, "_capture", fake_capture)
    result = scheduler._run_schedule_cycle(
        _CycleProvider(receipt), session_date=NOW.date(), api_key="k", clock=lambda: NOW,
        transport_factory=None, skipped_receipts=frozenset(), **cycle_kwargs,
    )
    return seen[0], result


def test_the_cycle_passes_the_recorder_only_when_record_and_the_skip_is_todays(monkeypatch, capsys):
    kwargs, off = _cycle_capture_kwargs(monkeypatch)
    assert "snapshot_degrade" not in kwargs
    kwargs, _none = _cycle_capture_kwargs(monkeypatch, snapshot_degrade=None)
    assert "snapshot_degrade" not in kwargs
    assert capsys.readouterr().err == ""
    record = SnapshotUnderlyingDegradeRecord()
    kwargs, on = _cycle_capture_kwargs(monkeypatch, snapshot_degrade=record)
    assert kwargs["snapshot_degrade"] is record
    assert on == off and on["status"] == scheduler.STALE_SNAPSHOT_SKIPPED  # the cycle's result is today's
    (line,) = _events(capsys.readouterr().err)
    assert line["status"] == "SKIPPED" and line["skip_avoided"] is False and line["attempts_judged"] is False


def test_the_public_cycle_passes_it_through_only_when_record(monkeypatch):
    seen = []

    def fake_cycle(provider, **kwargs):
        seen.append(kwargs)
        return {"status": "WAITING_FOR_SESSION"}

    class _LockCursor:
        def execute(self, *_args):
            pass

        def fetchone(self):
            return (True,)

    class _LockProvider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=_LockCursor())

    monkeypatch.setattr(scheduler, "_run_schedule_cycle", fake_cycle)
    scheduler.run_continuous_options_schedule_cycle(_LockProvider(), session_date=NOW.date(), api_key="k")
    record = SnapshotUnderlyingDegradeRecord()
    scheduler.run_continuous_options_schedule_cycle(
        _LockProvider(), session_date=NOW.date(), api_key="k", snapshot_degrade=record,
    )
    assert "snapshot_degrade" not in seen[0] and seen[1]["snapshot_degrade"] is record


def _service(monkeypatch, value):
    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    stop = threading.Event()
    if value is None:
        monkeypatch.delenv(SNAPSHOT_UNDERLYING_DEGRADE_SETTING, raising=False)
    else:
        monkeypatch.setenv(SNAPSHOT_UNDERLYING_DEGRADE_SETTING, value)
    monkeypatch.delenv("REALTIME_V3_STALE_SNAPSHOT_RETRY_WAIT", raising=False)
    monkeypatch.setenv("POLYGON_API_KEY", "test-key")
    monkeypatch.setattr(script, "validate_target_database_v2", lambda *a, **k: None)
    monkeypatch.setattr(script, "_provider", lambda: (object(), SimpleNamespace(closeall=lambda: None)))
    monkeypatch.setattr(script.signal, "signal", lambda *a: None)
    monkeypatch.setattr(script.threading, "Event", lambda: stop)
    monkeypatch.setattr(script, "AdvancedEquityLifecyclePlanner", lambda: SimpleNamespace(
        plan=lambda **_: SimpleNamespace(processing_session_date=NOW.date())))
    calls = []

    def cycle(*_args, **kwargs):
        calls.append(kwargs)
        stop.set()
        return {"status": "WAITING_FOR_SESSION"}

    monkeypatch.setattr(script, "run_continuous_options_schedule_cycle", cycle)
    argv = ["--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
            "--poll-seconds", "0.001", "--continuous", "--execute"]
    assert script.main(argv) == 0
    return calls


@pytest.mark.parametrize("value", [None, "", "OFF"])
def test_the_service_off_passes_nothing(monkeypatch, capsys, value):
    calls = _service(monkeypatch, value)
    assert "snapshot_degrade" not in calls[0] and "stale_retry" not in calls[0]
    assert (SNAPSHOT_UNDERLYING_DEGRADE_SETTING_EVENT in capsys.readouterr().err) is (value == "OFF")


def test_the_service_record_passes_the_recorder(monkeypatch, capsys):
    calls = _service(monkeypatch, "RECORD")
    assert isinstance(calls[0]["snapshot_degrade"], SnapshotUnderlyingDegradeRecord)
    assert "stale_retry" not in calls[0]
    assert capsys.readouterr().err.count(SNAPSHOT_UNDERLYING_DEGRADE_SETTING_EVENT + " ") == 1


@pytest.mark.parametrize("value", ["ON", "YES", "1"])
def test_the_service_refuses_on_and_invalid_values_at_start(monkeypatch, value):
    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    monkeypatch.setenv(SNAPSHOT_UNDERLYING_DEGRADE_SETTING, value)
    monkeypatch.setattr(script, "validate_target_database_v2", lambda *a, **k: None)
    with pytest.raises(ValueError, match=SNAPSHOT_UNDERLYING_DEGRADE_SETTING):
        script.parse_args(["--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
                           "--continuous", "--execute"])


def test_module_exports():
    assert set(module.__all__) <= set(dir(module))
