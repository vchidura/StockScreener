"""G102 R104 / R105 / R106 (Nov 21): a window the per-underlying excluded limit blocks.

Nov 20 E:14:35 (window e869fefb, cutoff 14:39:08): the provider's AMZN option quotes stopped ~14:35-14:46, so 24 of 24
AMZN contracts had no quote of the session at the barrier. The rolling check returned OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT
about every 35 s until 14:44:10, while the hold kept both consumers at the barrier and the attempt line stayed silent.
- R104 (logging only): the attempt line names the names above the limit ({"AMZN": "24/24"}); a repeated outcome logs a
  count line about every 60 s.
- R105 REALTIME_V3_EXCLUDED_AT_BARRIER OFF / RECORD / ON: consumers held at the barrier + every completion + that block =
  no retry can pass; RECORD says "would end", ON ends the window FAILED (OPTION_HEADS_EXCLUDED_AT_BARRIER).
- R106 REALTIME_V3_ONE_NAME_BLOCK_RECORD OFF / RECORD: one line per attempt naming each stock that blocks on its own.
"""
from __future__ import annotations

import inspect
import json
import threading
from types import SimpleNamespace
from uuid import uuid4

import pytest

from realtime import advanced_options_p8_production as production
from realtime import advanced_options_p8_roles as roles_module
from realtime.advanced_options_excluded_at_barrier import (
    EXCLUDED_AT_BARRIER_EVENT,
    EXCLUDED_AT_BARRIER_SETTING,
    OPTION_HEADS_EXCLUDED_AT_BARRIER,
    excluded_above_limit_names,
    excluded_at_barrier_ends_window,
    excluded_at_barrier_facts,
    excluded_at_barrier_mode,
)
from realtime.advanced_options_mark_producer import (
    AdvancedOptionsMarkEvidence,
    AdvancedOptionsMarkPreflight,
    AdvancedOptionsMarkPreflightBlocked,
    AdvancedOptionsMarkStatus,
    assemble_advanced_options_marks_cursor,
)
from realtime.advanced_options_native_loader import AdvancedOptionsNativePreflightBlocked
from realtime.advanced_options_one_name_block import (
    ONE_NAME_BLOCK_EVENT,
    ONE_NAME_BLOCK_RECORD_SETTING,
    one_name_block_document,
    one_name_block_record_mode,
    record_one_name_block,
)
from realtime.advanced_options_checkpoint_ahead import (
    CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW,
)
from realtime.advanced_options_rolling_producer import (
    AdvancedOptionsRollingPreflightBlocked,
    RollingProducerStatus,
    _evidence,
    _market_state,
    _result,
    assemble_advanced_options_rolling_state_cursor,
)
from realtime.advanced_options_rolling_state import (
    OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT,
    ExcludedByUnderlying,
    RollingAvailability,
)
from tests.realtime import test_advanced_options_mark_producer as marks
from tests.realtime import test_advanced_options_rolling_producer as producer
from test_advanced_options_window_tolerance import (  # noqa: F401 - five_contract_marks is a fixture
    _five_contracts,
    _replace_row,
    _spoil,
    _window_role,
    five_contract_marks,
)

CHECKPOINT_AHEAD_SETTING = "REALTIME_V3_CHECKPOINT_AHEAD"  # ignored since r189 (permanent ON)
LIMIT = OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT
INCOMPLETE = "CANONICAL_CURRENT_HEADS_INCOMPLETE"
OTHER_SESSION = "CANONICAL_CURRENT_HEAD_OTHER_SESSION"
MISMATCH = "CONSUMER_CHECKPOINT_OFFSET_MISMATCH"
# Nov 20 E:14:35: all 24 AMZN contracts left out at the barrier (20 an older session's head, 4 no head).
AMZN = ExcludedByUnderlying(
    names=(("AAPL", 1, 24, ((INCOMPLETE, 1),)), ("AMZN", 24, 24, ((INCOMPLETE, 4), (OTHER_SESSION, 20)))),
    over_limit=("AMZN",),
    heads_reasons=(),
    ticks_judged=False,
)
COMPLETE = {
    "INGRESS": {"status": "COMPLETE", "raw_end_offset": 11_330_748, "normalized_end_offset": 19_724_996},
    "MARKET_STATE": {"status": "COMPLETE", "normalized_end_offset": 19_724_996},
    "FLOW": {"status": "COMPLETE", "raw_end_offset": 11_330_748, "checkpoint_end_offset": 11_330_748},
}


@pytest.fixture(autouse=True)
def _switches(monkeypatch):
    for key in (EXCLUDED_AT_BARRIER_SETTING, ONE_NAME_BLOCK_RECORD_SETTING, CHECKPOINT_AHEAD_SETTING):
        monkeypatch.delenv(key, raising=False)


def _set(monkeypatch, key, value):
    if value is None:
        monkeypatch.delenv(key, raising=False)
    else:
        monkeypatch.setenv(key, value)


def _rolling(*, checkpoint="READY", heads_reasons=(LIMIT, INCOMPLETE, OTHER_SESSION), others=(), names=AMZN,
             checkpoint_reasons=()):
    """A blocked rolling result: the market-state checkpoint row (READY = held at the barrier), the heads row, and any
    other blocking row; `names` is the heads' diagnostics."""
    plan = producer._plan()
    evidence = [
        _evidence("MARKET_STATE_CHECKPOINT", "market", RollingAvailability(checkpoint), ("m",),
                  reasons=tuple(checkpoint_reasons)),
        _evidence("FLOW_CHECKPOINT", "flow", RollingAvailability.READY, ("f",)),
        _evidence("EXCLUDED_CONTRACT", "1:O:AMZN", RollingAvailability.READY, ("x",),
                  reasons=("OPTION_CONTRACTS_EXCLUDED", OTHER_SESSION)),
        _evidence("MARKET_STATE_HEADS", "heads", RollingAvailability.UNAVAILABLE if heads_reasons
                  else RollingAvailability.READY, ("h",), reasons=tuple(heads_reasons)),
    ]
    for kind, reasons in others:
        evidence.append(_evidence(kind, kind.lower(), RollingAvailability.UNAVAILABLE, (kind,), reasons=reasons))
    return AdvancedOptionsRollingPreflightBlocked(_result(plan, evidence, None, names))


def _mark(names=None, reasons=(LIMIT,)):
    return AdvancedOptionsMarkPreflightBlocked(AdvancedOptionsMarkPreflight(
        status=AdvancedOptionsMarkStatus.BLOCKED, plan_id=uuid4(), preflight_sha256="7" * 64, marks_sha256="8" * 64,
        marks=(), evidence=(AdvancedOptionsMarkEvidence(1, "O:AMZN", AdvancedOptionsMarkStatus.BLOCKED, "9" * 64,
                                                        tuple(reasons)),),
        excluded_by_underlying=names))


def _stdout_events(text, event):
    return [json.loads(line) for line in text.splitlines() if line.startswith("{") and f'"{event}"' in line]


# --- the diagnostics (never hashed) -------------------------------------------------------------------------------------


def _three_of_five_out():
    plan, equity_rows, option_rows, contracts, equities, ids = _five_contracts()
    rows = _spoil(_spoil(_spoil(option_rows, ids[0], quality="CROSSED"), ids[1], quality="CROSSED"), ids[2],
                  quality="CROSSED")
    return plan, (*equity_rows, *rows), contracts, equities, ids


def test_market_state_names_the_underlying_over_the_limit_and_changes_nothing_else():
    plan, rows, contracts, equities, _ids = _three_of_five_out()
    plain, named, diagnostics = [], [], []

    assert _market_state(producer._HeadCursor(rows), plan, contracts, equities, plain) is None
    assert _market_state(producer._HeadCursor(rows), plan, contracts, equities, named,
                         diagnostics=diagnostics) is None

    assert plain == named  # the evidence (and so every hash) is the same with or without the diagnostics
    (names,) = diagnostics
    ticker = str(equities[0]["ticker"])
    assert names.over_limit == (ticker,)
    assert names.over_limit_counts() == {ticker: "3/5"}
    assert names.names == ((ticker, 3, 5, (("CANONICAL_CURRENT_HEAD_INVALID", 3),)),)
    assert names.heads_reasons == () and names.ticks_judged is False


def test_market_state_under_the_limit_names_no_one_over_it():
    plan, equity_rows, option_rows, contracts, equities, ids = _five_contracts()
    diagnostics = []
    assert _market_state(producer._HeadCursor((*equity_rows, *_spoil(option_rows, ids[0], quality="CROSSED"))), plan,
                         contracts, equities, [], diagnostics=diagnostics) is not None
    (names,) = diagnostics
    assert names.over_limit == () and names.over_limit_counts() == {}
    assert names.names[0][1:3] == (1, 5) and names.ticks_judged is True


def test_the_preflight_field_is_never_compared_or_hashed():
    plan = producer._plan()
    evidence = [_evidence("MARKET_STATE_HEADS", "heads", RollingAvailability.UNAVAILABLE, ("h",), reasons=(LIMIT,))]
    bare, named = _result(plan, evidence, None), _result(plan, evidence, None, AMZN)
    assert bare == named and bare.preflight_sha256 == named.preflight_sha256
    assert bare.excluded_by_underlying is None and named.excluded_by_underlying is AMZN
    assert "excluded_by_underlying" not in repr(named)


def test_the_assembly_hands_the_diagnostics_to_every_result():
    """Both results of the assembly (blocked and ready) carry the heads' diagnostics; neither hashes them."""
    source = inspect.getsource(assemble_advanced_options_rolling_state_cursor)
    assert "_result(plan, evidence, state, excluded_by_underlying)" in source
    assert "diagnostics=diagnostics" in source and "_result(plan, evidence, None, excluded_by_underlying)" in source


def test_marks_name_the_underlying_over_the_limit(five_contract_marks):
    plan, rows = five_contract_marks
    rows = _replace_row(_replace_row(_replace_row(rows, 0, quality="CROSSED"), 1, bid=None), 2, quality="CROSSED")

    result = assemble_advanced_options_marks_cursor(marks._QuoteCursor(rows), plan)

    assert result.status is AdvancedOptionsMarkStatus.BLOCKED
    names = result.excluded_by_underlying
    underlyer = plan.enrollment.activity_selection.contracts[0].underlyer
    assert names.over_limit == (underlyer,) and names.over_limit_counts() == {underlyer: "3/5"}
    assert excluded_above_limit_names(AdvancedOptionsMarkPreflightBlocked(result)) == {underlyer: "3/5"}
    stripped = AdvancedOptionsMarkPreflight(result.status, result.plan_id, result.preflight_sha256,
                                            result.marks_sha256, result.marks, result.evidence)
    assert stripped == result  # never compared


def test_names_are_empty_without_the_limit_or_the_diagnostics():
    assert excluded_above_limit_names(_rolling()) == {"AMZN": "24/24"}
    assert excluded_above_limit_names(_rolling(heads_reasons=(INCOMPLETE,))) == {}
    assert excluded_above_limit_names(_rolling(names=None)) == {}
    assert excluded_above_limit_names(_mark()) == {}
    assert excluded_above_limit_names(AdvancedOptionsNativePreflightBlocked(SimpleNamespace(reason_codes=(LIMIT,)))) == {}
    assert excluded_above_limit_names(ValueError("x")) == {}


# --- R104: the attempt line ----------------------------------------------------------------------------------------------


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now


def test_attempt_line_names_the_stocks_and_is_unchanged_without_them(monkeypatch, capsys):
    deferred = {"status": "DEFERRED", "reason_codes": [INCOMPLETE, OTHER_SESSION, LIMIT]}
    roles_module._log_window_attempt({}, "w1", deferred, 32.6, excluded_above_limit={"AMZN": "24/24"})
    roles_module._log_window_attempt({}, "w2", deferred, 32.6)
    roles_module._log_window_attempt({}, "w3", deferred, 32.6, excluded_above_limit={})
    first, second, third = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert first["excluded_above_limit"] == {"AMZN": "24/24"}
    assert sorted(second) == ["event", "executed", "lane_errors", "reason_codes", "seconds", "status", "window_id",
                              "window_state"]  # today's line, field for field
    assert sorted(third) == sorted(second)


def test_a_repeated_outcome_logs_a_count_about_every_minute(monkeypatch, capsys):
    clock = _Clock()
    monkeypatch.setattr(roles_module, "time", clock)
    logged = {}
    deferred = {"status": "DEFERRED", "reason_codes": [LIMIT]}
    names = {"AMZN": "24/24"}
    for step in range(9):  # an attempt every 35 s, as Nov 20: 0, 35, ..., 280 s
        clock.now = 1000.0 + 35 * step
        roles_module._log_window_attempt(logged, "w", deferred, 30.0, excluded_above_limit=names)
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [line["event"] for line in lines] == ["advanced_options_window_attempt"] + [
        "advanced_options_window_attempt_repeat"] * 4
    repeats = lines[1:]
    assert [line["attempts"] for line in repeats] == [3, 5, 7, 9]  # at 70, 140, 210 and 280 s
    assert {line["same_since"] for line in repeats} == {logged["w"].since}
    assert all(line["excluded_above_limit"] == names and line["reason_codes"] == [LIMIT] for line in repeats)


def test_a_change_of_outcome_or_of_names_is_a_new_line(monkeypatch, capsys):
    clock = _Clock()
    monkeypatch.setattr(roles_module, "time", clock)
    logged = {}
    deferred = {"status": "DEFERRED", "reason_codes": [LIMIT]}
    roles_module._log_window_attempt(logged, "w", deferred, 1.0, excluded_above_limit={"AMZN": "24/24"})
    roles_module._log_window_attempt(logged, "w", deferred, 1.0, excluded_above_limit={"AMZN": "13/24"})
    roles_module._log_window_attempt(logged, "w", {"status": "FINISHED", "window_state": "FAILED"}, 1.0)
    clock.now += 600
    roles_module._log_window_attempt(logged, "other", deferred, 1.0)
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [line["event"] for line in lines] == ["advanced_options_window_attempt"] * 4


def test_window_loop_names_the_stocks_and_keeps_the_result(monkeypatch, capsys):
    error = _rolling()

    def serial(**_kwargs):
        stopped.set()
        raise error

    stopped = threading.Event()
    result = _window_role(monkeypatch, serial)(stopped)

    assert next(iter(result["windows"].values())) == {"status": "DEFERRED",
                                                      "reason_codes": list(error.result.reason_codes)}
    (line,) = _stdout_events(capsys.readouterr().out, "advanced_options_window_attempt")
    assert line["excluded_above_limit"] == {"AMZN": "24/24"} and line["status"] == "DEFERRED"


# --- R105: the switch and the condition --------------------------------------------------------------------------------


@pytest.mark.parametrize(("raw", "mode"), ((None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD"),
                                           (" ON ", "ON")))
def test_excluded_at_barrier_values(raw, mode):
    assert excluded_at_barrier_mode({} if raw is None else {EXCLUDED_AT_BARRIER_SETTING: raw}) == mode


@pytest.mark.parametrize("raw", ("1", "TRUE", "YES", "ENABLED"))
def test_excluded_at_barrier_refuses_anything_else(raw):
    with pytest.raises(ValueError, match=EXCLUDED_AT_BARRIER_SETTING):
        excluded_at_barrier_mode({EXCLUDED_AT_BARRIER_SETTING: raw})


def test_the_condition_holds_only_when_held_at_the_barrier_with_every_completion():
    facts = excluded_at_barrier_facts(_rolling(), COMPLETE)
    assert facts["excluded_above_limit"] == {"AMZN": "24/24"}
    assert facts["barrier"] == {"market_state_normalized_end_offset": 19_724_996,
                                "flow_checkpoint_end_offset": 11_330_748, "ingress_raw_end_offset": 11_330_748}
    # the market-state consumer is not exactly at the barrier: not proven (R102 territory, or still catching up)
    assert excluded_at_barrier_facts(_rolling(checkpoint="UNAVAILABLE", checkpoint_reasons=(MISMATCH,)),
                                     COMPLETE) is None
    # a completion missing or not COMPLETE, or no positive barrier offset
    for member in COMPLETE:
        assert excluded_at_barrier_facts(_rolling(), {k: v for k, v in COMPLETE.items() if k != member}) is None
        assert excluded_at_barrier_facts(_rolling(), {**COMPLETE, member: {"status": "FAILED"}}) is None
    assert excluded_at_barrier_facts(_rolling(), {**COMPLETE, "MARKET_STATE": {"status": "COMPLETE"}}) is None
    assert excluded_at_barrier_facts(_rolling(), None) is None
    # another block, or another check
    assert excluded_at_barrier_facts(_rolling(heads_reasons=(INCOMPLETE,), others=(("X", ("Y",)),)), COMPLETE) is None
    assert excluded_at_barrier_facts(_mark(AMZN), COMPLETE) is None
    assert excluded_at_barrier_facts(AdvancedOptionsNativePreflightBlocked(SimpleNamespace(reason_codes=(LIMIT,))),
                                     COMPLETE) is None


def test_the_hook_by_mode(capsys):
    recorded = set()
    error = _rolling()
    assert excluded_at_barrier_ends_window(error, COMPLETE, window_key="w", recorded=recorded, environ={}) is False
    assert capsys.readouterr().out == "" and recorded == set()
    environ = {EXCLUDED_AT_BARRIER_SETTING: "RECORD"}
    for _ in range(3):
        assert excluded_at_barrier_ends_window(error, COMPLETE, window_key="w", recorded=recorded,
                                               environ=environ) is False
    (line,) = _stdout_events(capsys.readouterr().out, EXCLUDED_AT_BARRIER_EVENT)  # one line per window
    assert (line["mode"], line["action"], line["reason_code"]) == ("RECORD", "WOULD_END",
                                                                   OPTION_HEADS_EXCLUDED_AT_BARRIER)
    assert line["excluded_above_limit"] == {"AMZN": "24/24"} and line["window_id"] == "w"
    environ = {EXCLUDED_AT_BARRIER_SETTING: "ON"}
    assert excluded_at_barrier_ends_window(error, COMPLETE, window_key="v", recorded=set(), environ=environ) is True
    assert excluded_at_barrier_ends_window(_mark(AMZN), COMPLETE, window_key="v", recorded=set(),
                                           environ=environ) is False


# --- R105 in the window loop ---------------------------------------------------------------------------------------------


def _loop(monkeypatch, errors, *, dependencies=COMPLETE, fail_result=None):
    stopped = threading.Event()
    attempts, failed = [], []

    def serial(**_kwargs):
        attempts.append(1)
        if len(attempts) >= len(errors):
            stopped.set()
        return_error = errors[min(len(attempts), len(errors)) - 1]
        raise return_error

    def fail(**kwargs):
        failed.append(kwargs)
        stopped.set()
        return fail_result or {"status": "FINISHED", "window_state": "FAILED",
                               "reason_codes": list(kwargs["reason_codes"])}

    monkeypatch.setattr(production, "fail_v3_window_attempt", fail)
    runner = _window_role(monkeypatch, serial)
    monkeypatch.setattr(roles_module, "_v3_resident_dependencies", lambda *_args, **_kwargs: dict(dependencies))
    return runner(stopped), attempts, failed


def test_on_ends_the_window_at_once_and_reports_it(monkeypatch, capsys):
    _set(monkeypatch, EXCLUDED_AT_BARRIER_SETTING, "ON")
    error = _rolling()

    result, attempts, failed = _loop(monkeypatch, (error,))

    assert len(attempts) == 1 and len(failed) == 1
    assert failed[0]["reason_codes"] == (OPTION_HEADS_EXCLUDED_AT_BARRIER,)
    window = next(iter(result["windows"].values()))
    assert (window["window_state"], window["reason_codes"]) == ("FAILED", [OPTION_HEADS_EXCLUDED_AT_BARRIER])
    captured = capsys.readouterr()
    faults = [json.loads(line[len("FAULT "):]) for line in captured.err.splitlines() if line.startswith("FAULT ")]
    assert [(row["kind"], row["action"], row["severity"]) for row in faults] == [
        ("WINDOW_ENDED", "WINDOW_FAILED_HOLD_RELEASED", "DEGRADED")]
    assert faults[0]["context"]["excluded_above_limit"] == {"AMZN": "24/24"} and "AMZN 24/24" in faults[0]["message"]
    (ended,) = _stdout_events(captured.out, EXCLUDED_AT_BARRIER_EVENT)
    assert (ended["mode"], ended["action"]) == ("ON", "ENDED")
    (attempt,) = _stdout_events(captured.out, "advanced_options_window_attempt")
    assert (attempt["status"], attempt["window_state"], attempt["reason_codes"]) == (
        "FINISHED", "FAILED", [OPTION_HEADS_EXCLUDED_AT_BARRIER])
    assert attempt["excluded_above_limit"] == {"AMZN": "24/24"}


@pytest.mark.parametrize("mode", (None, "OFF", "RECORD"))
def test_off_and_record_defer_as_today(monkeypatch, capsys, mode):
    _set(monkeypatch, EXCLUDED_AT_BARRIER_SETTING, mode)
    error = _rolling()

    result, attempts, failed = _loop(monkeypatch, (error, error, error))

    assert failed == [] and len(attempts) == 3
    assert next(iter(result["windows"].values())) == {"status": "DEFERRED",
                                                      "reason_codes": list(error.result.reason_codes)}
    out = capsys.readouterr().out
    assert len(_stdout_events(out, EXCLUDED_AT_BARRIER_EVENT)) == (1 if mode == "RECORD" else 0)
    assert len(_stdout_events(out, "advanced_options_window_attempt")) == 1  # identical deferrals stay one line


@pytest.mark.parametrize(("error", "dependencies"), (
    (_rolling(checkpoint="UNAVAILABLE", checkpoint_reasons=(MISMATCH,)), COMPLETE),  # consumer not at the barrier
    (_rolling(), {"FLOW": {"status": "COMPLETE"}}),  # not every completion
    (_rolling(heads_reasons=(INCOMPLETE,), others=(("CLUSTER_WINDOWS", ("CLUSTER_WINDOW_MEMBERSHIP_INCOMPLETE",)),)),
     COMPLETE),  # another block
    (_mark(AMZN), COMPLETE),  # the mark check (its own limit) defers as today
))
def test_on_defers_whatever_it_cannot_prove(monkeypatch, error, dependencies):
    _set(monkeypatch, EXCLUDED_AT_BARRIER_SETTING, "ON")

    result, _attempts, failed = _loop(monkeypatch, (error,), dependencies=dependencies)

    assert failed == []
    assert next(iter(result["windows"].values()))["status"] == "DEFERRED"


def test_r102_keeps_its_own_ending_when_both_hold(monkeypatch, capsys):
    _set(monkeypatch, EXCLUDED_AT_BARRIER_SETTING, "ON")
    _set(monkeypatch, CHECKPOINT_AHEAD_SETTING, "ON")
    error = _rolling(others=(("FLOW_CHECKPOINT", (CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW, MISMATCH)),))

    result, _attempts, failed = _loop(monkeypatch, (error,))

    assert [call["reason_codes"] for call in failed] == [(CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW,)]
    assert next(iter(result["windows"].values()))["reason_codes"] == [CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW]
    assert _stdout_events(capsys.readouterr().out, EXCLUDED_AT_BARRIER_EVENT) == []


def test_on_retries_when_the_window_is_still_leased(monkeypatch):
    _set(monkeypatch, EXCLUDED_AT_BARRIER_SETTING, "ON")
    error = _rolling()
    stopped = threading.Event()
    attempts, failed = [], []

    def serial(**_kwargs):
        attempts.append(1)
        raise error

    def fail(**kwargs):
        failed.append(kwargs)
        if len(failed) == 2:
            stopped.set()
            return {"status": "FINISHED", "window_state": "FAILED", "reason_codes": [OPTION_HEADS_EXCLUDED_AT_BARRIER]}
        return {"status": "NOT_CLAIMED", "persisted": False}

    monkeypatch.setattr(production, "fail_v3_window_attempt", fail)
    runner = _window_role(monkeypatch, serial)
    monkeypatch.setattr(roles_module, "_v3_resident_dependencies", lambda *_args, **_kwargs: dict(COMPLETE))
    result = runner(stopped)

    assert len(attempts) == 2 and len(failed) == 2
    assert next(iter(result["windows"].values()))["window_state"] == "FAILED"


def test_the_window_service_checks_both_switches_at_start(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    source = inspect.getsource(cli)
    assert "excluded_at_barrier_mode()" in source and "one_name_block_record_mode()" in source

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    for key, bad, good in ((EXCLUDED_AT_BARRIER_SETTING, "YES", "ON"), (ONE_NAME_BLOCK_RECORD_SETTING, "ON", "RECORD")):
        monkeypatch.setenv(key, bad)
        with pytest.raises(ValueError, match=key):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
        monkeypatch.setenv(key, good)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


# --- R106: one name blocks the window -----------------------------------------------------------------------------------


@pytest.mark.parametrize(("raw", "mode"), ((None, "OFF"), ("", "OFF"), ("Off", "OFF"), (" record ", "RECORD")))
def test_one_name_block_values(raw, mode):
    assert one_name_block_record_mode({} if raw is None else {ONE_NAME_BLOCK_RECORD_SETTING: raw}) == mode


@pytest.mark.parametrize("raw", ("ON", "1", "TRUE", "RECORDED"))
def test_one_name_block_refuses_anything_else(raw):
    with pytest.raises(ValueError, match=ONE_NAME_BLOCK_RECORD_SETTING):
        one_name_block_record_mode({ONE_NAME_BLOCK_RECORD_SETTING: raw})


def test_the_record_names_amzn_alone(capsys):
    record_one_name_block("w", _rolling(), environ={ONE_NAME_BLOCK_RECORD_SETTING: "RECORD"})
    (line,) = _stdout_events(capsys.readouterr().out, ONE_NAME_BLOCK_EVENT)
    assert line["check"] == "ROLLING" and line["blocking_names"] == 1
    assert line["blocking"] == {"AMZN": {"excluded": 24, "contracts": 24,
                                         "reasons": {INCOMPLETE: 4, OTHER_SESSION: 20}}}
    assert line["excluded_below_limit"] == {"AAPL": "1/24"}
    assert line["other_blockers"] == [] and line["alone"] is True and line["ticks_judged"] is False
    assert line["scheduler_quiet_rule"] == "NOT_VISIBLE_IN_THE_WINDOW"


def test_the_record_lists_what_else_blocks():
    names = ExcludedByUnderlying(names=(("AMZN", 24, 24, ()), ("NFLX", 13, 24, ())), over_limit=("AMZN", "NFLX"),
                                 heads_reasons=("CANONICAL_CURRENT_HEAD_INVALID",))
    error = _rolling(names=names, checkpoint="UNAVAILABLE", checkpoint_reasons=(MISMATCH,),
                     others=(("CLUSTER_WINDOWS", ("CLUSTER_WINDOW_MEMBERSHIP_INCOMPLETE",)),))
    document = one_name_block_document("w", error)
    assert document["blocking_names"] == 2 and set(document["blocking"]) == {"AMZN", "NFLX"}
    assert document["other_blockers"] == ["CANONICAL_CURRENT_HEAD_INVALID", "CLUSTER_WINDOW_MEMBERSHIP_INCOMPLETE",
                                          MISMATCH]
    assert document["alone"] is False


def test_the_record_for_the_mark_check_and_nothing_else():
    document = one_name_block_document("w", _mark(AMZN))
    assert document["check"] == "MARKS" and document["alone"] is True and document["other_blockers"] == []
    assert one_name_block_document("w", _mark(None)) is None
    assert one_name_block_document("w", _rolling(heads_reasons=(INCOMPLETE,))) is None
    assert one_name_block_document("w", _rolling(names=ExcludedByUnderlying(names=(("AMZN", 1, 24, ()),)))) is None
    assert one_name_block_document("w", AdvancedOptionsNativePreflightBlocked(
        SimpleNamespace(reason_codes=(LIMIT,)))) is None


def test_off_logs_nothing_and_the_record_never_raises(capsys):
    record_one_name_block("w", _rolling(), environ={})
    record_one_name_block("w", _rolling(), environ={ONE_NAME_BLOCK_RECORD_SETTING: "YES"})  # refused at start only
    record_one_name_block("w", object(), environ={ONE_NAME_BLOCK_RECORD_SETTING: "RECORD"})
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("mode", (None, "RECORD"))
def test_the_window_loop_records_each_attempt_and_changes_nothing(monkeypatch, capsys, mode):
    _set(monkeypatch, ONE_NAME_BLOCK_RECORD_SETTING, mode)
    error = _rolling()

    result, attempts, failed = _loop(monkeypatch, (error, error))

    assert failed == [] and len(attempts) == 2
    assert next(iter(result["windows"].values())) == {"status": "DEFERRED",
                                                      "reason_codes": list(error.result.reason_codes)}
    lines = _stdout_events(capsys.readouterr().out, ONE_NAME_BLOCK_EVENT)
    assert len(lines) == (2 if mode == "RECORD" else 0)
