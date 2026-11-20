"""G106 r146 (Nov 19): OS v2 package evidence and the window's per-item safety net.

E:15:05 Nov 19 FAILED: the first OS v2 ON package (AMZN O:AMZN261120C00275000) names its own event
(`os_participation_event_id`), not a stored flow event. `build_flow_package_evidence` raised "selected package does not
bind a flow event", the unmarked fallback raised the same, OPTIONS_CYCLE raised and every lane of the cutoff was lost.

r146:
(1) an OS v2 package binds its own evaluation: the evaluation's event and one bought leg on the confirming contract
    (`decision.contract`). Its evidence carries the confirming contract's stored prints, else one stored print (the
    underlyer's newest, else the window's newest), as F0DTE does.
(2) an evaluation whose evidence cannot be built even unmarked is dropped from the cycle with one ITEM_REJECTED fault
    (EVALUATION_DROPPED); the cycle is rebuilt from the same lane results (no detector runs twice). A second failure
    fails the window as before.
"""
import json
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_native_loader as loader
import realtime.advanced_options_p8_window as window
import test_advanced_options_package_evidence as fixtures
from realtime.advanced_options_cycle import AdvancedOptionsDetectorEvaluation
from realtime.advanced_options_package_evidence import (
    PackageEvidenceRejected,
    build_flow_package_evidence,
    is_os_participation_evaluation,
    os_participation_confirming_contract,
)
from realtime.preflight import DetectorFamily

CONFIRMING = "O:SPY261120C00500000"  # the fixtures' contract (instrument 1, contract 101): OI, volume, valuation, HV
UNSTORED = "O:SPY261120C00510000"  # a contract with no stored print and no reference rows


def _os_package(event_id, *, cohort_id=fixtures.COHORT, ticker=CONFIRMING, monkeypatch=None):
    """The live builder (`os_participation_package`) on the fixtures' contract at a cutoff mark."""
    policy = fixtures._policy()
    if monkeypatch is not None:
        monkeypatch.setattr(loader, "session_valuation_policy_sha256", lambda: policy.policy_sha256)
    contract = SimpleNamespace(multiplier=100, contract_id=101, catalog_version_id=201, instrument_id=1,
                               contract_ticker=ticker, strike=Decimal("500"), expiration=date(2026, 11, 20),
                               call_put="C")
    mark = SimpleNamespace(mark=Decimal("5.20"), market_time=fixtures.NOW,
                           evidence_id=uuid5(NAMESPACE_URL, f"os-v2-mark:{event_id}"))
    return loader.os_participation_package(contract, mark, event_id=event_id, cohort_id=cohort_id,
                                           matrix_id=fixtures.MATRIX, session_date=fixtures.SESSION)


def _cutoff_mark():
    """One cutoff mark row of instrument 1 (what the window's `marks` carry)."""
    return SimpleNamespace(instrument_id=1, journal_generation=fixtures.GENERATION, stream_session_id=fixtures.STREAM,
                           market_time=fixtures.NOW, observed_time=fixtures.NOW, bid=Decimal("5.10"),
                           ask=Decimal("5.30"), bid_size=10, ask_size=11, source_offset=1,
                           payload_sha256=f"{1:064x}")


def _payload(contract, detector="OS1"):
    return {"contract": "advanced-options-stock-first-evaluation-v2", "detector_id": detector,
            "decision": {"disposition": "CONFIRMED" if contract else "UNMATCHED", "contract": contract,
                         "direction": 1, "reasons": []},
            "source_event_id": None}


def _evaluation(name, *, package=None, contract=CONFIRMING, status="SELECTED", detector=DetectorFamily.OS1,
                event_id=None, payload=None):
    event_id = event_id or (package.event_id if package is not None else uuid5(NAMESPACE_URL, f"os-v2-event:{name}"))
    return AdvancedOptionsDetectorEvaluation(
        uuid5(NAMESPACE_URL, f"os-v2-evaluation:{name}"), fixtures.DATASET, event_id, detector, "SPY", status,
        fixtures.NOW, "f" * 64, _payload(contract, detector.value) if payload is None else payload, package)


def _builder(monkeypatch, *, marks=(), observations=None, cutoff=None):
    reference, rolling, event, flow, _cluster = fixtures._inputs()
    rows = (flow,) if observations is None else observations
    monkeypatch.setattr(window, "_flow_evidence", lambda *_args: ({event.event_id: event}, rows))
    control = SimpleNamespace(cohort_id=fixtures.COHORT, pins=SimpleNamespace(
        model_bundle_sha256="1" * 64, valuation_policy_sha256="2" * 64))
    build = window._evidence_builder(object(), reference, rolling, marks, fixtures._policy(),
                                     cutoff or fixtures.NOW + timedelta(milliseconds=20), control)
    return build, flow


def _cycle(*evaluations):
    return SimpleNamespace(dataset_id=fixtures.DATASET, cycle_sha256="9" * 64, evaluations=tuple(evaluations))


def _faults(capsys):
    return [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().err.splitlines()
            if line.startswith("FAULT ")]


# --- (1) the OS v2 binding -----------------------------------------------------------------------------------------

def test_an_os_v2_package_binds_its_own_event_and_confirming_contract(monkeypatch):
    event_id = uuid5(NAMESPACE_URL, "os-v2:AMZN-like")
    package = _os_package(event_id, monkeypatch=monkeypatch)
    evaluation = _evaluation("bind", package=package)
    assert is_os_participation_evaluation(evaluation)
    assert os_participation_confirming_contract(evaluation) == CONFIRMING
    reference, rolling, _event, flow, _cluster = fixtures._inputs()
    assert flow.event_id != event_id  # what failed live: the package names no stored flow event
    evidence = build_flow_package_evidence(
        evaluation, flow_observations=(flow,), cluster_observations=(), threshold_evidence=fixtures._thresholds(),
        reference_state=reference, rolling_state=rolling, degraded_reason_codes=("PACKAGE_MARK_UNAVAILABLE",))
    assert evidence.selection_status == "SELECTED" and evidence.package == package

    # Another contract than the confirming one, or another event than the evaluation's: refused.
    other_contract = replace(evaluation, payload=_payload(UNSTORED))
    with pytest.raises(ValueError, match="does not bind its evaluation's confirming contract"):
        build_flow_package_evidence(
            other_contract, flow_observations=(flow,), cluster_observations=(),
            threshold_evidence=fixtures._thresholds(), reference_state=reference, rolling_state=rolling,
            degraded_reason_codes=("PACKAGE_MARK_UNAVAILABLE",))
    other_event = replace(evaluation, event_id=uuid5(NAMESPACE_URL, "os-v2:other"))
    with pytest.raises(ValueError, match="does not bind its evaluation's confirming contract"):
        build_flow_package_evidence(
            other_event, flow_observations=(flow,), cluster_observations=(),
            threshold_evidence=fixtures._thresholds(), reference_state=reference, rolling_state=rolling,
            degraded_reason_codes=("PACKAGE_MARK_UNAVAILABLE",))
    # Any other payload (O1, OS v1) still needs a stored flow event.
    for payload in ({"native": "O1"}, {"contract": "advanced-options-stock-first-evaluation-v1"}):
        with pytest.raises(ValueError, match="selected package does not bind a flow event"):
            build_flow_package_evidence(
                replace(evaluation, payload=payload), flow_observations=(flow,), cluster_observations=(),
                threshold_evidence=fixtures._thresholds(), reference_state=reference, rolling_state=rolling,
                degraded_reason_codes=("PACKAGE_MARK_UNAVAILABLE",))


def test_the_window_marks_an_os_v2_package_and_carries_the_confirming_prints(monkeypatch, capsys):
    """The case that failed live, now: marked at the cutoff, SELECTED with its leg evidence, no fault."""
    package = _os_package(uuid5(NAMESPACE_URL, "os-v2:marked"), monkeypatch=monkeypatch)
    evaluation = _evaluation("marked", package=package)
    build, flow = _builder(monkeypatch, marks=(_cutoff_mark(),))
    (evidence,) = build(_cycle(evaluation)).evidences
    assert evidence.selection_status == "SELECTED" and evidence.package_mark is not None
    assert [row.contract_ticker for row in evidence.package_leg_evidence] == [CONFIRMING]
    assert "PACKAGE_MARK_UNAVAILABLE" not in evidence.degraded_reason_codes
    assert evidence.flow_observations == (flow,) and flow.contract_ticker == CONFIRMING
    assert _faults(capsys) == []


def test_os_v2_observations_fall_back_to_one_stored_print(monkeypatch):
    """No stored print on the confirming contract: the underlyer's newest print (one), else the window's newest."""
    from realtime.advanced_options_package_evidence import build_flow_observation

    reference, rolling, event, flow, _cluster = fixtures._inputs()
    second = replace(event, event_id=uuid5(NAMESPACE_URL, "second-flow-event"), source_seq=11)
    other = build_flow_observation(second, reference_state=reference, rolling_state=rolling)  # later in the window
    package = _os_package(uuid5(NAMESPACE_URL, "os-v2:fallback"), ticker=UNSTORED, monkeypatch=monkeypatch)
    selected = _evaluation("fallback", package=package, contract=UNSTORED)
    unmatched = _evaluation("unmatched", contract=None, status="NOT_SELECTED")
    build, _ = _builder(monkeypatch, observations=(flow, other))
    batch = build(_cycle(selected, unmatched))
    by_status = {row.selection_status: row for row in batch.evidences}
    assert by_status["SELECTED"].flow_observations == (other,)
    assert "PACKAGE_MARK_UNAVAILABLE" in by_status["SELECTED"].degraded_reason_codes
    assert by_status["NOT_SELECTED"].flow_observations == (other,)  # never the underlyer's whole session (R35)


def test_under_os_refill_on_the_evidence_also_carries_the_confirming_contracts_prints(monkeypatch):
    """REALTIME_V3_OS_REFILL=ON: the package is on the refill's expression contract (`decision.contract`, the binding);
    the evidence also carries the stored prints of the contract that confirmed the signal (`refill.evidence_contract`),
    in the evidence's own order."""
    from realtime.advanced_options_package_evidence import build_flow_observation

    reference, rolling, event, flow, _cluster = fixtures._inputs()
    second = replace(event, event_id=uuid5(NAMESPACE_URL, "second-flow-event"), source_seq=11)
    other = build_flow_observation(second, reference_state=reference, rolling_state=rolling)
    package = _os_package(uuid5(NAMESPACE_URL, "os-v2:refill"), ticker=UNSTORED, monkeypatch=monkeypatch)
    payload = _payload(UNSTORED)
    payload["decision"]["refill"] = {"applied": True, "evidence_contract": CONFIRMING, "mode": "ON"}
    evaluation = _evaluation("refill", package=package, contract=UNSTORED, payload=payload)
    build, _ = _builder(monkeypatch, observations=(other, flow))
    (evidence,) = build(_cycle(evaluation)).evidences
    assert set(evidence.flow_observations) == {flow, other} and evidence.package == package
    assert evidence.selection_status == "SELECTED"


def test_an_os_v2_package_whose_leg_evidence_is_incomplete_is_recorded_unmarked(monkeypatch, capsys):
    """Marked, but its contract has no reference rows: recorded unmarked (Nov 10 path), the window goes on."""
    package = _os_package(uuid5(NAMESPACE_URL, "os-v2:no-reference"), ticker=UNSTORED, monkeypatch=monkeypatch)
    evaluation = _evaluation("no-reference", package=package, contract=UNSTORED)
    build, _ = _builder(monkeypatch, marks=(_cutoff_mark(),))
    (evidence,) = build(_cycle(evaluation)).evidences
    assert evidence.selection_status == "SELECTED" and evidence.package_mark is None
    assert {"PACKAGE_MARK_UNAVAILABLE", "PACKAGE_EVIDENCE_INCOMPLETE"} <= set(evidence.degraded_reason_codes)
    (fault,) = _faults(capsys)
    assert (fault["kind"], fault["action"]) == ("ITEM_REJECTED", "RECORDED_UNMARKED")


# --- (2) the per-item safety net -------------------------------------------------------------------------------------

def test_an_evaluation_without_buildable_evidence_is_rejected_and_reported_once(monkeypatch, capsys):
    """An O1 package that names no stored flow event (the r145 failure shape) fails marked and unmarked: the builder
    names it in PackageEvidenceRejected with one ITEM_REJECTED fault; the other evaluation's evidence is built."""
    good = _os_package(uuid5(NAMESPACE_URL, "os-v2:good"), monkeypatch=monkeypatch)
    bad = _os_package(uuid5(NAMESPACE_URL, "o1:not-a-flow-event"), monkeypatch=monkeypatch)
    bad_evaluation = _evaluation("bad", package=bad, detector=DetectorFamily.O1, payload={"native": "O1"})
    good_evaluation = _evaluation("good", package=good)
    build, _ = _builder(monkeypatch, marks=(_cutoff_mark(),))
    with pytest.raises(PackageEvidenceRejected) as caught:
        build(_cycle(good_evaluation, bad_evaluation))
    assert caught.value.keys == (("O1", str(bad.event_id)),)
    (fault,) = _faults(capsys)  # never RECORDED_UNMARKED first: it was not recorded
    assert (fault["schema"], fault["kind"], fault["action"], fault["severity"], fault["service"], fault["recoverable"]) == (
        "realtime-fault-v1", "ITEM_REJECTED", "EVALUATION_DROPPED", "DEGRADED", "options-window", True)
    assert fault["context"] == {"cutoff": (fixtures.NOW + timedelta(milliseconds=20)).isoformat(),
                                "event_id": str(bad.event_id), "candidate_id": str(bad.candidate_id)}
    assert fault["message"].startswith(f"O1 SPY evaluation {bad_evaluation.evaluation_id} (SELECTED) dropped: ValueError: ")
    # The cycle step builds again without it: the kept evaluation's evidence, no repeated fault.
    (evidence,) = build(_cycle(good_evaluation)).evidences
    assert evidence.evaluation_id == good_evaluation.evaluation_id and evidence.package_mark is not None
    assert _faults(capsys) == []


def test_an_evaluation_without_a_package_whose_evidence_fails_is_rejected_too(monkeypatch, capsys):
    """No stored print at all in the window (r145: the window failed)."""
    evaluation = _evaluation("empty", contract=None, status="NOT_SELECTED")
    build, _ = _builder(monkeypatch, observations=())
    with pytest.raises(PackageEvidenceRejected) as caught:
        build(_cycle(evaluation))
    assert caught.value.keys == (("OS1", str(evaluation.event_id)),)
    (fault,) = _faults(capsys)
    assert fault["action"] == "EVALUATION_DROPPED"


# --- the runtime: drop and rebuild -----------------------------------------------------------------------------------

def _runtime(tmp_path, executors, evidence_builder):
    import test_advanced_options_runtime as harness
    from realtime.advanced_options_runtime import AdvancedOptionsCycleStageData

    binding, control, state = harness._binding(tmp_path)
    original = binding.cycle_loader

    def cycle_loader(context):
        data = original(context)
        return replace(data, executors={**data.executors, **executors}, evidence_builder=evidence_builder)

    binding = replace(binding, cycle_loader=cycle_loader)
    assert isinstance(original(harness._Context(control)), AdvancedOptionsCycleStageData)
    return binding, control, state, harness


def _native(name, package=None, status="NOT_SELECTED"):
    from realtime.advanced_options_cycle import AdvancedOptionsNativeEvaluation
    from test_advanced_options_cycle import NOW

    return AdvancedOptionsNativeEvaluation(uuid5(NAMESPACE_URL, f"native:{name}"), "SPY", status, NOW,
                                           {"native": name}, package)


def test_the_cycle_step_drops_the_rejected_evaluation_and_runs_no_detector_twice(tmp_path):
    from realtime.runner_environment import RunnerEnvironment
    from realtime.stage_runners_options import options_cycle_runner, options_input_gate_runner
    from test_advanced_options_cycle import _complete

    calls = []
    kept, dropped = _native("kept"), _native("dropped")

    def o1(_context):
        calls.append("O1")
        return _complete(kept, dropped)

    seen = []

    def evidence_builder(cycle):
        seen.append(tuple(row.event_id for row in cycle.evaluations))
        if len(seen) == 1:
            raise PackageEvidenceRejected((("O1", str(dropped.event_id)),))
        return SimpleNamespace(cycle_sha256=cycle.cycle_sha256)

    binding, control, state, harness = _runtime(tmp_path, {DetectorFamily.O1: o1}, evidence_builder)
    environment = binding.bind(RunnerEnvironment(None))
    context = harness._Context(control)
    assert options_input_gate_runner(environment)(context).state == "COMPLETE"
    assert options_cycle_runner(environment)(context).state == "COMPLETE"
    assert calls == ["O1"]
    assert seen == [(kept.event_id, dropped.event_id), (kept.event_id,)]
    assert [row.event_id for row in state["cycle"].evaluations] == [kept.event_id]


def test_a_second_rejection_fails_the_cycle_as_before(tmp_path):
    from realtime.runner_environment import RunnerEnvironment
    from realtime.stage_runners_options import options_cycle_runner, options_input_gate_runner
    from test_advanced_options_cycle import _complete

    dropped = _native("dropped")

    def evidence_builder(_cycle):
        raise PackageEvidenceRejected((("O1", str(dropped.event_id)),))

    binding, control, state, harness = _runtime(
        tmp_path, {DetectorFamily.O1: lambda _context: _complete(dropped)}, evidence_builder)
    environment = binding.bind(RunnerEnvironment(None))
    context = harness._Context(control)
    assert options_input_gate_runner(environment)(context).state == "COMPLETE"
    with pytest.raises(PackageEvidenceRejected):  # the stage raises: OPTIONS_CYCLE FAILED, as r145 for any failure
        options_cycle_runner(environment)(context)
    assert "cycle" not in state


def test_without_a_rejection_the_cycle_step_is_unchanged(tmp_path):
    from realtime.runner_environment import RunnerEnvironment
    from realtime.stage_runners_options import options_cycle_runner, options_input_gate_runner
    from test_advanced_options_cycle import _complete

    calls = []
    kept = _native("kept")

    def o1(_context):
        calls.append("O1")
        return _complete(kept)

    seen = []

    def evidence_builder(cycle):
        seen.append(cycle)
        return SimpleNamespace(cycle_sha256=cycle.cycle_sha256)

    binding, control, state, harness = _runtime(tmp_path, {DetectorFamily.O1: o1}, evidence_builder)
    environment = binding.bind(RunnerEnvironment(None))
    context = harness._Context(control)
    assert options_input_gate_runner(environment)(context).state == "COMPLETE"
    assert options_cycle_runner(environment)(context).state == "COMPLETE"
    assert calls == ["O1"] and len(seen) == 1 and state["cycle"] is seen[0]


# --- (3) end to end: OS v2 ON confirmed signal -> executor -> cycle -> window evidence -> batch -----------------------

def test_an_os_v2_on_confirmed_signal_reaches_a_marked_evidence_batch(monkeypatch, capsys):
    """The live path of E:15:05 with the fixtures' contract: OS v2 ON outcome CONFIRMED, the live package builder, the
    OS executor (payload v2), the real cycle (scope checks, evaluation ids), the window's evidence builder with the
    cutoff mark, the batch. r145 raised "selected package does not bind a flow event" here."""
    from realtime.advanced_options_cycle import CycleLaneState, run_advanced_options_cycle
    from realtime.advanced_options_native_adapters import (
        AdvancedOSParticipationInvocation,
        AdvancedOptionsLaneInputs,
        build_advanced_os_executor,
    )
    from realtime.advanced_options_os_participation import (
        OSParticipationLaneRecord,
        OSParticipationMode,
        OSParticipationPrint,
        OSSignalView,
        contract_participation,
        evaluate_os_participation,
        os_participation_event_id,
        os_participation_policy,
    )
    from test_advanced_options_control_plane import _plan as _control_plane
    from test_advanced_options_cycle import _complete, _gate_and_receipt, _reference_repository
    from test_os_participation import _os1_fixture

    os_participation_policy.cache_clear()
    control = _control_plane()
    gate, receipt = _gate_and_receipt()
    invocation = _os1_fixture()
    capsys.readouterr()
    signal = invocation.signal.model_copy(update={"underlyer": "SPY"})  # the cycle fixtures' universe is SPY
    assert "SPY" in control.universe.option_underlyings
    cutoff = signal.received_at + timedelta(minutes=1)
    view = OSSignalView("OS1", str(signal.signal_id), signal.underlyer, 1, signal.market_time, signal.valid_until,
                        False)
    prints = [OSParticipationPrint(CONFIRMING, "SPY", "C", cutoff - timedelta(minutes=20), 10, Decimal("1000"),
                                   "AT_OR_ABOVE_ASK", False, 1500, 300)]
    outcome = evaluate_os_participation(view, contract_participation(prints, cutoff), cutoff=cutoff,
                                        policy=os_participation_policy(), packageable=lambda ticker: True)
    assert outcome.confirmed_contract == CONFIRMING
    event_id = os_participation_event_id("OS1", str(signal.signal_id), CONFIRMING)
    package = _os_package(event_id, cohort_id=control.cohort_id, monkeypatch=monkeypatch)
    unconfirmed = replace(outcome, confirmed_contract=None, reasons=("OSP_PARTICIPATION_BELOW_BASELINE",))
    lane = AdvancedOptionsLaneInputs((
        AdvancedOSParticipationInvocation(event_id, signal, outcome, package, os_participation_policy().policy_sha256),
        AdvancedOSParticipationInvocation(os_participation_event_id("OS1", str(signal.signal_id), None), signal,
                                          unconfirmed, None, os_participation_policy().policy_sha256),
    ), record=OSParticipationLaneRecord("OS1", OSParticipationMode.ON, os_participation_policy(), cutoff,
                                        outcomes=(outcome,)))
    executors = {detector: (lambda _context: _complete()) for detector in control.manifest_policy.required_detectors
                 if detector is not DetectorFamily.O2}
    executors[DetectorFamily.OS1] = build_advanced_os_executor(DetectorFamily.OS1, lane)
    cycle = run_advanced_options_cycle(
        control_plane=control, input_gate=gate, input_receipt=receipt, executors=executors, cutoff=cutoff,
        reference_generation=7, reference_repository=_reference_repository(), build_id="p4-build")
    outcomes = {row.detector: row for row in cycle.outcomes}
    assert outcomes[DetectorFamily.OS1].state is CycleLaneState.COMPLETE_SELECTED
    selected = next(row for row in cycle.evaluations if row.selection_status == "SELECTED")
    assert selected.package == package and selected.event_id == event_id
    assert selected.payload["contract"] == "advanced-options-stock-first-evaluation-v2"

    reference, rolling, event, flow, _cluster = fixtures._inputs(cohort_id=control.cohort_id)
    monkeypatch.setattr(window, "_flow_evidence", lambda *_args: ({event.event_id: event}, (flow,)))
    pins = SimpleNamespace(cohort_id=control.cohort_id, pins=SimpleNamespace(
        model_bundle_sha256="1" * 64, valuation_policy_sha256="2" * 64))
    build = window._evidence_builder(object(), reference, rolling, (_cutoff_mark(),), fixtures._policy(),
                                     fixtures.NOW + timedelta(milliseconds=20), pins)
    capsys.readouterr()
    batch = build(cycle)
    assert batch.cycle_sha256 == cycle.cycle_sha256
    evidences = {row.selection_status: row for row in batch.evidences}
    assert set(evidences) == {"SELECTED", "NOT_SELECTED"}
    marked = evidences["SELECTED"]
    assert marked.package == package and marked.package_mark is not None
    assert [row.contract_ticker for row in marked.package_leg_evidence] == [CONFIRMING]
    assert marked.flow_observations == (flow,)
    assert _faults(capsys) == []

    # What the page and rt.alert_current show for it (projection): detector OS1, stock-first, one bought contract,
    # grouped as a v1 single-contract session alert (one row per detector and contract).
    from realtime.advanced_options_projection import _alert_evaluation_row, _candidate_detail, _session_alert_key

    row = _alert_evaluation_row(selected, cutoff)
    assert (row["detector_id"], row["origin"], row["category"], row["strategy_name"]) == (
        "OS1", "STOCK_FIRST", "OS1", "OS1")
    assert (row["direction"], row["selection_status"], row["observation"]) == (1, "SELECTED", None)
    assert row["entry_limit"] == str(package.entry_net_premium) and row["candidate_id"] == str(package.candidate_id)
    detail = _candidate_detail(selected, "c" * 64)["candidate"]
    assert (detail["strategy_name"], detail["display_name"], detail["structure_type"]) == (
        "OS1", "OS1 SPY", "ADVANCED_CANONICAL_PACKAGE")
    assert detail["primary_evidence"]["decision"]["contract"] == CONFIRMING
    assert _session_alert_key(selected) == (101, "")
    (leg,) = package.legs
    assert (leg.contract_ticker, leg.side.value, leg.ratio) == (CONFIRMING, "BUY", 1)
    os_participation_policy.cache_clear()
