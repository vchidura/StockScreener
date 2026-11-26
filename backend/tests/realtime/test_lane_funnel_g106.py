"""G106 FU1 (Nov 19 2026): REALTIME_V3_LANE_FUNNEL, the per-stage counts of every Options lane (RECORD only).

OFF is today byte for byte (no line, identical outputs); RECORD adds one LANE_FUNNEL_RECORD line per lane per window
from what the window computed, with UNAVAILABLE / REJECTED / ZERO kept apart; recording never raises."""
from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

import realtime.advanced_options_lane_funnel as funnel
import realtime.advanced_options_native_adapters as adapters
from realtime.advanced_options_cycle import AdvancedOptionsNativeLaneResult, NativeLaneState
from realtime.advanced_options_lane_funnel import (
    LANE_FUNNEL_SETTING,
    LINE_BYTE_LIMIT,
    LaneFunnelMode,
    f0dte_funnel_document,
    lane_document,
    lane_funnel_executors,
    lane_funnel_mode,
    os_funnel_document,
    render_lane_funnel_line,
    unbalanced_stages,
)
from realtime.advanced_options_native_adapters import (
    AdvancedOptionsLaneInputs,
    build_advanced_o1_executor,
    build_advanced_os_executor,
)
from realtime.advanced_options_o1_gates import O1ZD_EXPIRES_TODAY
from realtime.preflight import DetectorFamily

import test_o1_gates as o1g
from test_o1_debit_vertical import CUTOFF as O1_CUTOFF, LONG_CALL, LONG_PUT, SESSION as O1_SESSION
from test_o1_liquidity_floor import _context as o1_context

FUNNEL = "LANE_FUNNEL_RECORD"
FAILED = "LANE_FUNNEL_RECORD_FAILED"


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    """A fresh window process: every switch the lanes read unset, policies not read yet, no funnel notes."""
    monkeypatch.delenv(LANE_FUNNEL_SETTING, raising=False)
    for key in (*o1g.SETTINGS, "REALTIME_V3_O1_EPISODES", "REALTIME_V3_O1_AGGRESSOR_POLICY", "REALTIME_V3_F0DTE",
                "REALTIME_V3_O3_REFILL"):
        monkeypatch.delenv(key, raising=False)
    caches = (o1g.o1_min_dte_policy, o1g.o1_aggressor_side_policy, o1g.o1_liquidity_floor_policy)
    for cached in caches:
        cached.cache_clear()
    funnel.reset_lane_funnel_notes()
    yield
    for cached in caches:
        cached.cache_clear()
    funnel.reset_lane_funnel_notes()


def _lines(err: str, event: str = FUNNEL) -> list[dict]:
    rows = []
    for line in err.strip().splitlines():
        name, _, body = line.partition(" ")
        if name == event:
            rows.append(json.loads(body))
    return rows


def _events(err: str) -> list[str]:
    return [line.partition(" ")[0] for line in err.strip().splitlines() if line.strip()]


def _stages(document) -> dict[str, dict]:
    return {stage["stage"]: stage for stage in document["stages"]}


def _counts(document) -> list[tuple[str, object]]:
    return [(stage["stage"], stage["count"]) for stage in document["stages"]]


# --- the switch ----------------------------------------------------------------------------------------------------------

def test_switch_values_and_invalid_value_raises():
    assert lane_funnel_mode({}) is LaneFunnelMode.OFF
    assert lane_funnel_mode({LANE_FUNNEL_SETTING: " "}) is LaneFunnelMode.OFF
    assert lane_funnel_mode({LANE_FUNNEL_SETTING: " off "}) is LaneFunnelMode.OFF
    assert lane_funnel_mode({LANE_FUNNEL_SETTING: "record"}) is LaneFunnelMode.RECORD
    for bad in ("ON", "1", "TRUE", "RECORDED", "enabled"):
        with pytest.raises(ValueError, match=LANE_FUNNEL_SETTING):
            lane_funnel_mode({LANE_FUNNEL_SETTING: bad})


def test_window_service_start_checks_the_switch(monkeypatch):
    source = (Path(funnel.__file__).parents[1] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    start = source.index("if kind is AdvancedOptionsProcessKind.WINDOW:")
    assert "lane_funnel_mode()" in source[start:source.index("provider = None", start)]
    monkeypatch.setenv(LANE_FUNNEL_SETTING, "ON")
    with pytest.raises(ValueError, match=LANE_FUNNEL_SETTING):
        lane_funnel_mode()


# --- O1 through the real executor ----------------------------------------------------------------------------------------

def _o1(monkeypatch, rows=o1g.ROWS, funnel_mode=None, episodes=None, **modes):
    lane, _identity, _cursor = o1g._load(monkeypatch, rows, **modes)
    if episodes is not None:
        lane = replace(lane, o1_episodes=episodes)
    if funnel_mode is None:
        monkeypatch.delenv(LANE_FUNNEL_SETTING, raising=False)
    else:
        monkeypatch.setenv(LANE_FUNNEL_SETTING, funnel_mode)
    return build_advanced_o1_executor(lane)(o1_context())


def test_o1_off_is_today_byte_for_byte_and_record_changes_nothing(monkeypatch, capsys):
    unset = _o1(monkeypatch)
    unset_err = capsys.readouterr().err
    # Since r189 the O1 debit vertical, liquidity floor and 0DTE gate are permanent ON: their own record lines appear
    # in every run; the funnel OFF adds none of its own.
    assert FUNNEL not in _events(unset_err)
    explicit = _o1(monkeypatch, funnel_mode="OFF")
    assert capsys.readouterr().err == unset_err and explicit == unset
    record = _o1(monkeypatch, funnel_mode="RECORD")
    err = capsys.readouterr().err
    assert record == unset  # identical evaluations, payloads, packages and lane state
    assert _events(err) == _events(unset_err) + [FUNNEL]
    (line,) = _lines(err)
    assert line["lane"] == "O1" and line["mode"] == "RECORD" and line["contract"] == "lane-funnel-record-v1"
    assert [stage["stage"] for stage in line["stages"]] == [
        "events", "assessed", "ratio_qualified", "liquidity_floor", "zero_dte", "aggressor", "packaged", "selected",
        "alerts", "published"]
    # Five events, all detected; the floor (ON since r189) takes the thin put and the 0DTE gate (ON since r189) the 0DTE
    # call; the aggressor gate is OFF (pass-through); three single-contract packages, all selected; the two LONG_CALL
    # events are one alert; the session's alerts were not read (episodes OFF): published unknown.
    assert _counts(line) == [("events", 5), ("assessed", 5), ("ratio_qualified", 5), ("liquidity_floor", 4),
                             ("zero_dte", 3), ("aggressor", 3), ("packaged", 3), ("selected", 3), ("alerts", 2),
                             ("published", None)]
    stages = _stages(line)
    assert all(stages[name]["applied"] is True and stages[name]["mode"] == "ON"
               for name in ("liquidity_floor", "zero_dte"))
    assert stages["aggressor"]["applied"] is False and stages["aggressor"]["mode"] == "OFF"
    assert stages["packaged"]["detail"]["single"] == 3
    assert stages["published"]["detail"]["stored_alerts"] == "O1_SESSION_ALERTS_NOT_READ"
    assert line["outcome"] == {"result": "UNAVAILABLE", "stage": "published", "class": "UNAVAILABLE"}
    assert "unbalanced" not in line


def test_o1_floor_and_0dte_on_aggressor_record_stage_ordering_and_reasons(monkeypatch, capsys):
    off = _o1(monkeypatch, floor="ON", zero_dte="ON", aggressor="RECORD")
    capsys.readouterr()
    record = _o1(monkeypatch, funnel_mode="RECORD", floor="ON", zero_dte="ON", aggressor="RECORD")
    err = capsys.readouterr().err
    assert record == off
    assert _events(err)[-1] == FUNNEL and _events(err).count(FUNNEL) == 1  # after the lane's own record lines
    (line,) = _lines(err)
    stages = _stages(line)
    assert _counts(line)[:7] == [("events", 5), ("assessed", 5), ("ratio_qualified", 5), ("liquidity_floor", 4),
                                 ("zero_dte", 3), ("aggressor", 2), ("packaged", 3)]
    # ON gates drop (applied); the RECORD aggressor gate would drop the SOLD early call but drops nothing.
    assert stages["liquidity_floor"]["dropped"] == {"REJECTED": {"O1LF_OPEN_INTEREST_BELOW_POLICY": 1}}
    assert stages["zero_dte"]["dropped"] == {"REJECTED": {O1ZD_EXPIRES_TODAY: 1}}
    assert stages["aggressor"]["applied"] is False and stages["aggressor"]["mode"] == "RECORD"
    assert stages["aggressor"]["would_drop"] == {"REJECTED": {"O1AG_SOLD": 1}}
    assert "dropped" not in stages["aggressor"]
    assert stages["aggressor"]["detail"]["by_class"] == {"BOUGHT": 2, "SOLD": 1}
    assert (stages["selected"]["count"], stages["alerts"]["count"]) == (3, 2)
    selected = {str(row.event_id) for row in record.evaluations if row.selection_status == "SELECTED"}
    assert len(selected) == stages["selected"]["count"]
    assert line["policies"]["liquidity_floor"]["mode"] == "ON" and line["policies"]["zero_dte"]["mode"] == "ON"
    assert line["policies"]["aggressor"]["mode"] == "RECORD" and line["policies"]["zero_dte"]["sha256"]
    assert "unbalanced" not in line


def test_o1_unavailable_rejected_and_zero_are_kept_apart(monkeypatch, capsys):
    rows = (
        o1g._row("no-oi", LONG_CALL, minute=6, open_interest=None, day_volume=900),
        o1g._row("thin", LONG_PUT, minute=5, open_interest=1000, day_volume=1000),
        o1g._row("hot", LONG_CALL, minute=3, open_interest=1000, day_volume=6000),
    )
    _o1(monkeypatch, rows=rows, funnel_mode="RECORD")
    (line,) = _lines(capsys.readouterr().err)
    stages = _stages(line)
    assert _counts(line)[:3] == [("events", 3), ("assessed", 2), ("ratio_qualified", 1)]
    assert stages["assessed"]["dropped"] == {"UNAVAILABLE": {"POSITIVE_OPEN_INTEREST_REQUIRED": 1}}
    assert stages["ratio_qualified"]["dropped"] == {"REJECTED": {"PARTICIPATION_BELOW_BASELINE": 1}}
    # Nothing to evaluate: ZERO, never confused with a rejection.
    _o1(monkeypatch, rows=(), funnel_mode="RECORD")
    (empty,) = _lines(capsys.readouterr().err)
    assert _counts(empty)[0] == ("events", 0) and empty["stages"][0]["zero"] == "O1_NO_FLOW_EVENTS_IN_LOOKBACK"
    assert empty["outcome"] == {"result": "STOPPED", "stage": "events", "class": "ZERO"}
    # All rejected by the ratio: STOPPED at ratio_qualified, class REJECTED.
    _o1(monkeypatch, rows=rows[1:2], funnel_mode="RECORD")
    (rejected,) = _lines(capsys.readouterr().err)
    assert rejected["outcome"] == {"result": "STOPPED", "stage": "ratio_qualified", "class": "REJECTED"}


def test_o1_published_splits_new_from_already_published_alerts(monkeypatch, capsys):
    from realtime.advanced_options_o1_episodes import O1EpisodeInputs, StoredO1Alert, _alert_identity

    today = _o1(monkeypatch)
    call = next(row for row in today.evaluations
                if row.selection_status == "SELECTED" and row.package.legs[0].contract_ticker == LONG_CALL.contract_ticker)
    alert_id, contract_id, variant = _alert_identity(call, O1_SESSION)
    stored = StoredO1Alert(alert_id=alert_id, underlyer="AAPL", direction=1, contract_id=contract_id, variant=variant,
                           contract_ticker=LONG_CALL.contract_ticker, triggered_at=O1_CUTOFF - timedelta(minutes=30),
                           first_cutoff=None, event_ids=())
    inputs = O1EpisodeInputs(session_date=O1_SESSION, cutoff=O1_CUTOFF, alerts=(stored,))
    capsys.readouterr()
    result = _o1(monkeypatch, funnel_mode="RECORD", episodes=inputs)
    assert result == today  # the episode switch is OFF: the inputs change nothing
    (line,) = _lines(capsys.readouterr().err)
    published = _stages(line)["published"]
    # Two alerts (the permanent floor and 0DTE gate take two of the five events); one was already published.
    assert (published["count"], published["dropped"]) == (1, {"ZERO": {"O1_ALERT_ALREADY_PUBLISHED": 1}})
    assert line["outcome"] == {"result": "PASSED", "stage": "published", "count": 1}
    failed = O1EpisodeInputs(session_date=O1_SESSION, cutoff=O1_CUTOFF, inputs_reason="O1EP_READ_FAILED")
    _o1(monkeypatch, funnel_mode="RECORD", episodes=failed)
    (line,) = _lines(capsys.readouterr().err)
    assert _stages(line)["published"]["count"] is None
    assert _stages(line)["published"]["detail"]["stored_alerts"] == "O1_SESSION_ALERTS_UNAVAILABLE:O1EP_READ_FAILED"


def test_o1_selection_disabled_is_a_rule_rejection(monkeypatch, capsys):
    monkeypatch.setattr(adapters, "O1_PACKAGE_SELECTION_ENABLED", False)
    _o1(monkeypatch, funnel_mode="RECORD")
    (line,) = _lines(capsys.readouterr().err)
    # three packages reach selection (the permanent floor and 0DTE gate take two of the five events)
    assert _stages(line)["selected"]["dropped"] == {"REJECTED": {"O1_PACKAGE_SELECTION_DISABLED": 3}}
    assert line["outcome"] == {"result": "STOPPED", "stage": "selected", "class": "REJECTED"}


def test_o1_record_never_raises_and_says_why(monkeypatch, capsys):
    today = _o1(monkeypatch)
    capsys.readouterr()

    def broken(*_args, **_kwargs):
        raise RuntimeError("funnel broke")

    original = funnel.o1_funnel_document
    monkeypatch.setattr(funnel, "o1_funnel_document", broken)
    assert _o1(monkeypatch, funnel_mode="RECORD") == today
    err = capsys.readouterr().err
    assert [event for event in _events(err) if event in (FUNNEL, FAILED)] == [FAILED]
    (line,) = _lines(err, FAILED)
    assert (line["lane"], line["status"], line["reason"]) == ("O1", "RECORD_FAILED", "RuntimeError: funnel broke")
    # An invalid value the service start would have refused: the window goes on, the line says so.
    monkeypatch.setattr(funnel, "o1_funnel_document", original)
    assert _o1(monkeypatch, funnel_mode="MAYBE") == today
    (line,) = _lines(capsys.readouterr().err, FAILED)
    assert line["reason"].startswith("ValueError") and LANE_FUNNEL_SETTING in line["reason"]


# --- the executors wrapper (O1 blocked, O3, OS1, OS2) --------------------------------------------------------------------

def _bundle(**lanes):
    empty = AdvancedOptionsLaneInputs()
    values = {name: lanes.get(name, empty) for name in ("o1", "o3", "os1", "os2")}
    executors = lanes.pop("executors")
    return SimpleNamespace(executors=lambda: dict(executors), **values)


def test_wrapper_off_is_the_same_mapping_and_errors_pass_through(monkeypatch, capsys):
    run = lambda context: AdvancedOptionsNativeLaneResult(NativeLaneState.COMPLETE, (), ())  # noqa: E731
    mapping = {DetectorFamily.O3: run}
    bundle = SimpleNamespace(executors=lambda: mapping, o1=None, o3=None, os1=None, os2=None)
    assert lane_funnel_executors(bundle) is mapping
    monkeypatch.setenv(LANE_FUNNEL_SETTING, "RECORD")

    def boom(context):
        raise KeyError("lane")

    wrapped = lane_funnel_executors(_bundle(executors={DetectorFamily.OS2: boom}))
    with pytest.raises(KeyError, match="lane"):
        wrapped[DetectorFamily.OS2](SimpleNamespace(cutoff=O1_CUTOFF))
    (line,) = _lines(capsys.readouterr().err)
    assert (line["lane"], line["lane_state"], line["outcome"]["result"]) == ("OS2", "FAILED", "FAILED")


def test_blocked_lanes_are_blocked_not_zero(monkeypatch, capsys):
    monkeypatch.setenv(LANE_FUNNEL_SETTING, "RECORD")
    blocked = AdvancedOptionsLaneInputs(blocked_reason_codes=("OS1_BAR_MEMBERSHIP_UNAVAILABLE",))
    o1_blocked = AdvancedOptionsLaneInputs(blocked_reason_codes=("EQUITY_CONTEXT_UNAVAILABLE",))
    bundle = _bundle(os1=blocked, o1=o1_blocked, executors={
        DetectorFamily.OS1: build_advanced_os_executor(DetectorFamily.OS1, blocked),
        DetectorFamily.O1: build_advanced_o1_executor(o1_blocked)})
    wrapped = lane_funnel_executors(bundle)
    from test_os_participation import _context as os_context

    os_result = wrapped[DetectorFamily.OS1](os_context(O1_CUTOFF))
    o1_result = wrapped[DetectorFamily.O1](o1_context())
    assert os_result.state is NativeLaneState.BLOCKED and o1_result.state is NativeLaneState.BLOCKED
    lines = {line["lane"]: line for line in _lines(capsys.readouterr().err)}
    assert set(lines) == {"OS1", "O1"}
    assert lines["OS1"]["lane_state"] == "BLOCKED" and lines["OS1"]["lane_reasons"] == ["OS1_BAR_MEMBERSHIP_UNAVAILABLE"]
    assert lines["O1"]["outcome"] == {"result": "BLOCKED", "class": "UNAVAILABLE"}


# --- OS1 / OS2 -----------------------------------------------------------------------------------------------------------

def test_os_record_v1_path_and_v2_shadow_through_the_real_executor(monkeypatch, capsys):
    from realtime.advanced_options_os_participation import OSParticipationMode
    from test_os_participation import _context as os_context, _os1_fixture, _record

    invocation = _os1_fixture()
    capsys.readouterr()
    cutoff = invocation.signal.received_at + timedelta(minutes=1)
    lane = AdvancedOptionsLaneInputs((invocation,), record=_record(invocation, OSParticipationMode.RECORD))
    plain = build_advanced_os_executor(DetectorFamily.OS1, lane)(os_context(cutoff))
    capsys.readouterr()
    monkeypatch.setenv(LANE_FUNNEL_SETTING, "RECORD")
    wrapped = lane_funnel_executors(_bundle(os1=lane, executors={
        DetectorFamily.OS1: build_advanced_os_executor(DetectorFamily.OS1, lane)}))
    assert wrapped[DetectorFamily.OS1](os_context(cutoff)) == plain
    err = capsys.readouterr().err
    assert _events(err) == ["OS_PARTICIPATION_RECORD", "OS_PARTICIPATION_WINDOW", FUNNEL]
    (line,) = _lines(err)
    # v1 (live): one signal, paired, CONFIRMED, but its pairing has no package (input missing: UNAVAILABLE).
    assert _counts(line) == [("signals", 1), ("paired", 1), ("confirmed", 1), ("packaged", 0), ("alerts", 0)]
    assert _stages(line)["packaged"]["dropped"] == {"UNAVAILABLE": {"OS_PACKAGE_UNAVAILABLE": 1}}
    assert line["outcome"] == {"result": "STOPPED", "stage": "packaged", "class": "UNAVAILABLE"}
    # v2 (record only): the signal has no watched print of its name and type within 30 minutes: ZERO, not REJECTED.
    shadow = line["shadow"]
    assert shadow["applied"] is False and shadow["path"] == "v2"
    assert [(stage["stage"], stage["count"]) for stage in shadow["stages"]] == [
        ("signals_live", 1), ("with_candidates", 0), ("confirmed", 0), ("packageable", 0)]
    assert shadow["stages"][1]["dropped"] == {"ZERO": {"OSP_NO_WATCHED_PRINT_WITHIN_30_MIN": 1}}
    assert line["policies"]["os_participation"]["mode"] == "RECORD"


def _outcome(name, *, candidates=1, confirmed=None, reasons=(), packageable=False, refill=None, first=True):
    signal = SimpleNamespace(signal_id=name, first_window=first)
    return SimpleNamespace(signal=signal, candidates=candidates, confirmed=confirmed is not None,
                           confirmed_contract=confirmed, reasons=reasons, packageable=packageable, refill=refill)


def _refill(status, contract, evidence_packageable):
    return {"evidence_packageable": evidence_packageable, "expression": {"status": status, "contract": contract}}


def test_os_v2_on_stages_and_refill_record(monkeypatch):
    from realtime.advanced_options_os_participation import OSParticipationMode, OSRefillMode

    outcomes = (
        _outcome("none", candidates=0, reasons=("OSP_NO_WATCHED_PRINT_WITHIN_30_MIN",)),
        _outcome("unrated", candidates=2, reasons=("OSP_NO_WATCHED_PRINT_WITHIN_30_MIN",)),
        _outcome("thin", reasons=("OSP_PARTICIPATION_BELOW_BASELINE",)),
        _outcome("floor", reasons=("OSP_CONFIRMING_CONTRACT_BELOW_LIQUIDITY_FLOOR",)),
        _outcome("ok", confirmed="O:NVDA261120C00180000", packageable=True, first=False),
        _outcome("unmarked", confirmed="O:NVDA261120C00185000", packageable=False),
    )
    record = SimpleNamespace(mode=OSParticipationMode.ON, status="OK", outcomes=outcomes,
                             refill_mode=OSRefillMode.OFF, policy=None)
    package = SimpleNamespace(legs=())
    invocations = tuple(SimpleNamespace(outcome=outcome, package=package if outcome.packageable else None)
                        for outcome in outcomes)
    evaluations = (SimpleNamespace(selection_status="SELECTED", payload={}),
                   SimpleNamespace(selection_status="OBSERVATION", payload={}))
    result = SimpleNamespace(state=NativeLaneState.COMPLETE, reason_codes=(), evaluations=evaluations)
    document = os_funnel_document("OS2", O1_CUTOFF, SimpleNamespace(record=record, invocations=invocations), result)
    assert "shadow" not in document
    assert _counts(document) == [("signals_live", 6), ("with_candidates", 5), ("confirmed", 2), ("packageable", 1),
                                 ("packages", 1), ("alerts", 1)]
    stages = _stages(document)
    assert stages["signals_live"]["detail"] == {"first_window": 5, "carried": 1}
    assert stages["with_candidates"]["dropped"] == {"ZERO": {"OSP_NO_WATCHED_PRINT_WITHIN_30_MIN": 1}}
    assert stages["confirmed"]["dropped"] == {
        "UNAVAILABLE": {"OSP_NO_WATCHED_PRINT_WITHIN_30_MIN": 1},
        "REJECTED": {"OSP_CONFIRMING_CONTRACT_BELOW_LIQUIDITY_FLOOR": 1, "OSP_PARTICIPATION_BELOW_BASELINE": 1}}
    assert stages["packageable"]["dropped"] == {"UNAVAILABLE": {"OS_CONTRACT_NOT_PACKAGEABLE": 1}}
    assert "unbalanced" not in document and document["outcome"]["result"] == "PASSED"
    # Refill RECORD: today's pick decides; a record-only stage says what the refill would express.
    recorded = tuple(replace_ns(outcome, refill=_refill("REFILLED", "O:NVDA261120C00190000", False))
                     if outcome.signal.signal_id == "unmarked" else
                     replace_ns(outcome, refill=_refill("TODAY", outcome.confirmed_contract, True))
                     if outcome.confirmed else outcome for outcome in outcomes)
    record = SimpleNamespace(mode=OSParticipationMode.RECORD, status="OK", outcomes=recorded,
                             refill_mode=OSRefillMode.RECORD, policy=None)
    document = os_funnel_document("OS2", O1_CUTOFF, SimpleNamespace(record=record, invocations=()), SimpleNamespace(
        state=NativeLaneState.COMPLETE, reason_codes=(), evaluations=()))
    shadow = {stage["stage"]: stage for stage in document["shadow"]["stages"]}
    assert shadow["packageable"]["count"] == 1 and shadow["packageable"]["mode"] == "RECORD"
    assert shadow["refill"]["applied"] is False and shadow["refill"]["count"] == 2
    assert shadow["refill"]["detail"] == {"would_recover": 1}
    assert unbalanced_stages(document["shadow"]["stages"]) == []


def replace_ns(namespace, **changes):
    return SimpleNamespace(**{**vars(namespace), **changes})


# --- O3: the producer's counts, then the lane ---------------------------------------------------------------------------

def _o3_line(monkeypatch, capsys, name, invocations=0, state=NativeLaneState.COMPLETE, reasons=()):
    import test_o3_refill_g106 as o3

    monkeypatch.setenv(LANE_FUNNEL_SETTING, "RECORD")
    build = o3.run(name)
    assert o3.digest(build) == o3.HEAD_DIGESTS[name]  # RECORD changes none of the producer's outputs
    lane = AdvancedOptionsLaneInputs(tuple(SimpleNamespace() for _ in range(invocations)))
    evaluations = tuple(SimpleNamespace(selection_status="SELECTED", payload={}) for _ in range(invocations))
    result = (AdvancedOptionsNativeLaneResult(state, reasons) if reasons else
              SimpleNamespace(state=state, reason_codes=(), evaluations=evaluations))
    wrapped = lane_funnel_executors(_bundle(o3=lane, executors={DetectorFamily.O3: lambda context: result}))
    assert wrapped[DetectorFamily.O3](SimpleNamespace(cutoff=o3.CUTOFF)) is result
    (line,) = _lines(capsys.readouterr().err)
    return line, build


@pytest.mark.parametrize("name", ["aapl_confirmed", "aapl_no_activity", "aapl_falling_trend",
                                  "aapl_inside_invalidation", "aapl_no_levels", "aapl_no_valuation", "spy_593"])
def test_o3_record_keeps_the_producer_byte_for_byte_and_balances(monkeypatch, capsys, name):
    line, build = _o3_line(monkeypatch, capsys, name, invocations=len(build_records(name)))
    assert line["lane"] == "O3" and "unbalanced" not in line
    assert [stage["stage"] for stage in line["stages"]] == [
        "watched_contracts", "pairs", "built", "kept", "data_eligible", "trend_confirmed", "structural_passed",
        "accepted", "selected"]
    stages = _stages(line)
    assert stages["kept"]["count"] == build.candidates_considered
    assert stages["structural_passed"]["count"] == len(build.records)


def build_records(name):
    import test_o3_refill_g106 as o3

    return o3.run(name).records


def test_o3_stage_reasons_keep_unavailable_and_rejected_apart(monkeypatch, capsys):
    import test_o3_refill_g106 as o3

    line, _build = _o3_line(monkeypatch, capsys, "spy_593")
    stages = _stages(line)
    # Five SPY puts: four adjacent pairs, all built, the best two kept (bound: REJECTED), both inside the invalidation.
    assert [(name, stages[name]["count"]) for name in ("pairs", "built", "kept", "structural_passed")] == [
        ("pairs", 4), ("built", 4), ("kept", 2), ("structural_passed", 0)]
    assert stages["kept"]["dropped"] == {"REJECTED": {"O3_CANDIDATE_BOUND": 2}}
    assert stages["structural_passed"]["dropped"] == {"REJECTED": {o3.STRUCTURAL: 2}}
    line, _build = _o3_line(monkeypatch, capsys, "aapl_no_valuation")
    assert _stages(line)["data_eligible"]["dropped"] == {"UNAVAILABLE": {"O3_VALUATION_INPUT_UNAVAILABLE": 1}}
    line, _build = _o3_line(monkeypatch, capsys, "aapl_no_levels")
    assert _stages(line)["structural_passed"]["dropped"] == {"UNAVAILABLE": {"O3_STRUCTURAL_LEVELS_UNAVAILABLE": 1}}
    line, _build = _o3_line(monkeypatch, capsys, "aapl_falling_trend")
    dropped = _stages(line)["trend_confirmed"]["dropped"]
    assert set(dropped) == {"REJECTED"} and all(key.startswith("O3_DECISION") for key in dropped["REJECTED"])
    line, _build = _o3_line(monkeypatch, capsys, "aapl_confirmed", invocations=1)
    assert line["outcome"] == {"result": "PASSED", "stage": "selected", "count": 1}
    # The record exists but a leg is unmarked at the window: the lane has no invocation (UNAVAILABLE).
    line, _build = _o3_line(monkeypatch, capsys, "aapl_confirmed", invocations=0)
    assert _stages(line)["accepted"]["dropped"] == {"UNAVAILABLE": {"O3_LEG_UNMARKED_AT_WINDOW": 1}}


def test_o3_blocked_or_without_the_producer_is_unavailable(monkeypatch, capsys):
    line, _build = _o3_line(monkeypatch, capsys, "aapl_confirmed", state=NativeLaneState.BLOCKED,
                            reasons=("CANONICAL_MARKS_UNAVAILABLE",))
    assert line["lane_state"] == "BLOCKED" and line["outcome"]["result"] == "BLOCKED"
    assert "accepted" not in _stages(line) and _stages(line)["structural_passed"]["count"] == 1
    result = SimpleNamespace(state=NativeLaneState.COMPLETE, reason_codes=(), evaluations=())
    wrapped = lane_funnel_executors(_bundle(executors={DetectorFamily.O3: lambda context: result}))
    wrapped[DetectorFamily.O3](SimpleNamespace(cutoff=O1_CUTOFF))
    (line,) = _lines(capsys.readouterr().err)
    assert line["stages"][0]["count"] is None and line["stages"][0]["detail"] == {"why": "O3_PRODUCER_NOT_NOTED"}
    assert line["outcome"]["result"] == "UNAVAILABLE"


def test_o3_off_notes_nothing(monkeypatch):
    import test_o3_refill_g106 as o3

    for name in o3.SCENARIOS:
        assert o3.digest(o3.run(name)) == o3.HEAD_DIGESTS[name]
    assert funnel._O3_BUILDS == {}


# --- F0DTE ---------------------------------------------------------------------------------------------------------------

def test_f0dte_record_line_attributes_each_contract_once(monkeypatch, capsys):
    import test_f0dte as f

    off, _calls = f._window("RECORD")
    off_err = capsys.readouterr().err
    assert _lines(off_err) == []
    monkeypatch.setenv(LANE_FUNNEL_SETTING, "RECORD")
    f.f0dte._OUTPUTS.clear()
    record, _calls = f._window("RECORD")
    err = capsys.readouterr().err
    assert record == off
    assert [line for line in err.splitlines() if not line.startswith(FUNNEL)] == off_err.strip().splitlines()
    (line,) = _lines(err)
    stages = _stages(line)
    assert _counts(line) == [("contracts", 3), ("in_scope", 3), ("with_prints", 2), ("triggered", 1),
                             ("expression_ok", 1), ("packageable", 1), ("alerts", 1), ("delivered", 1)]
    assert stages["with_prints"]["dropped"] == {"UNAVAILABLE": {"F0DTE_PRINTS_UNAVAILABLE": 1}}
    # The put fails two rules; it is counted once, under its stage's first reason.
    assert stages["triggered"]["dropped"] == {"REJECTED": {"F0DTE_PREMIUM_BELOW_THRESHOLD": 1}}
    assert stages["delivered"]["applied"] is True and stages["delivered"]["mode"] == "ON"  # F0DTE permanent ON
    assert line["outcome"] == {"result": "PASSED", "stage": "delivered", "count": 1}  # ON: the alert is delivered
    assert line["policies"]["f0dte"]["sha256"] == f.F0DTE_POLICY.sha256 and "unbalanced" not in line


def test_f0dte_outside_entry_time_is_zero_and_a_failed_run_is_failed(monkeypatch, capsys):
    import test_f0dte as f

    early = f.OPEN + timedelta(minutes=5)
    window = f._evaluate((f.CALL, f.PUT), {f.CALL.contract_ticker: f._tally(90_000, 30_000)},
                         f._quotes((f.CALL, "1.00", "1.04")), cutoff=early)
    document = f0dte_funnel_document(window, mode="ON")
    assert _stages(document)["in_scope"]["dropped"] == {"ZERO": {"F0DTE_OUTSIDE_ENTRY_TIME": 2}}
    assert document["outcome"] == {"result": "STOPPED", "stage": "in_scope", "class": "ZERO"}
    monkeypatch.setenv(LANE_FUNNEL_SETTING, "RECORD")

    class Broken(f._Calls):
        def db_reads(self, provider, **kwargs):
            raise RuntimeError("db down")

    output, _calls = f._window("RECORD", Broken())
    assert output is None
    err = capsys.readouterr().err
    assert _events(err)[:1] == ["F0DTE_RECORD"] and FUNNEL in _events(err)
    (line,) = _lines(err)
    assert (line["lane"], line["lane_state"], line["outcome"]["result"]) == ("F0DTE", "FAILED", "FAILED")


# --- the line ------------------------------------------------------------------------------------------------------------

def test_line_is_compact_sorted_and_bounded():
    stages = [funnel._stage("events", "event", 6000),
              funnel._stage("assessed", "event", 0, dropped={("REJECTED", f"REASON_{index:05d}_" + "X" * 60): 1
                                                             for index in range(6000)})]
    document = lane_document("O1", O1_CUTOFF, stages)
    line = render_lane_funnel_line(document)
    assert len(line.encode()) < LINE_BYTE_LIMIT
    body = json.loads(line.split(" ", 1)[1])
    assert body["stages"][1]["dropped"]["REJECTED"]["_OTHER"] == 6000 - 12
    small = lane_document("O1", O1_CUTOFF, stages[:1])
    text = render_lane_funnel_line(small)
    assert text == "LANE_FUNNEL_RECORD " + json.dumps(small, sort_keys=True, separators=(",", ":"))
    # Over the limit even after the details go: the stage counts only.
    huge = lane_document("O1", O1_CUTOFF, [funnel._stage(f"s{index:04d}_" + "Y" * 40, "event", index)
                                           for index in range(400)])
    line = render_lane_funnel_line(huge)
    assert len(line.encode()) < LINE_BYTE_LIMIT
    body = json.loads(line.split(" ", 1)[1])
    assert body["truncated"] == "STAGES_ONLY" and body["stages_left_out"] > 0 and body["lane"] == "O1"


def test_unbalanced_stages_and_outcome_rules():
    good = [funnel._stage("a", "event", 3), funnel._stage("b", "event", 1, dropped={("REJECTED", "R"): 2}),
            funnel._stage("c", "event", 1, applied=False, would_drop={("REJECTED", "W"): 1}),
            funnel._stage("d", "alert", 1)]
    assert unbalanced_stages(good) == []
    bad = [funnel._stage("a", "event", 3), funnel._stage("b", "event", 1, dropped={("REJECTED", "R"): 1})]
    assert unbalanced_stages(bad) == ["b"]
    assert lane_document("O1", O1_CUTOFF, bad)["unbalanced"] == ["b"]
    tie = [funnel._stage("a", "event", 2),
           funnel._stage("b", "event", 0, dropped={("REJECTED", "R"): 1, ("UNAVAILABLE", "U"): 1})]
    assert funnel.funnel_outcome(tie) == {"result": "STOPPED", "stage": "b", "class": "UNAVAILABLE"}
    assert funnel.reason_class("O3_LEG_MARK_STALE") == "UNAVAILABLE"
    assert funnel.reason_class("O3_DECISION:STOCK_DIRECTION_NOT_ALIGNED") == "REJECTED"
    assert funnel.reason_class("O3_DECISION:ACTIVITY_NOT_AVAILABLE_AT_DECISION") == "UNAVAILABLE"


def test_os_v1_without_the_record_cannot_count_signals():
    payload = {"contract": "advanced-options-stock-first-evaluation-v1", "signal": {"signal_id": "s1"},
               "decision": {"disposition": "NOT_CONFIRMED", "reasons": ["STOCK_SIGNAL_NOT_CONFIRMED_BY_OPTIONS"]}}
    evaluations = (SimpleNamespace(selection_status="NOT_SELECTED", payload=payload),)
    document = os_funnel_document("OS1", O1_CUTOFF, SimpleNamespace(record=None, invocations=()), SimpleNamespace(
        state=NativeLaneState.COMPLETE, reason_codes=(), evaluations=evaluations))
    assert _counts(document)[:3] == [("signals", None), ("paired", 1), ("confirmed", 0)]
    assert _stages(document)["confirmed"]["dropped"] == {
        "REJECTED": {"STOCK_SIGNAL_NOT_CONFIRMED_BY_OPTIONS": 1}}
    assert document["outcome"]["result"] == "UNAVAILABLE" and "shadow" not in document


def test_o1_notes_are_bounded_and_off_notes_nothing(monkeypatch):
    finding = SimpleNamespace(disposition="DETECTED", reasons=())
    funnel.note_o1_finding(O1_CUTOFF, "e", finding)
    assert funnel._O1_FINDINGS == {}
    monkeypatch.setenv(LANE_FUNNEL_SETTING, "RECORD")
    for minute in range(10):
        funnel.note_o1_finding(O1_CUTOFF + timedelta(minutes=minute), "e", finding)
    assert len(funnel._O1_FINDINGS) == 4
    funnel.note_o1_finding(O1_CUTOFF, "e", object())  # no disposition: never raises
