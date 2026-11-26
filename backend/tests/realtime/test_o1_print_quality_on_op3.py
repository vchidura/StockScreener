"""G106 OP3 ON (Nov 21, image r158): REALTIME_V3_O1_PRINT_QUALITY=ON on the Options window.

A multi-leg print cannot be the triggering event of an O1 detection: after the liquidity floor and the 0DTE gate, an
event DETECTED there whose stored print is multi-leg (`rt.option_flow_events.is_multi_leg`, the RECORD read) becomes
NOT_DETECTED with O1PQ_MULTI_LEG_TRIGGER (the v3 finding names `o1_print_quality_gate_v1` in its gate policy), before
the aggressor side. The window's alert per contract and variant is then its earliest SELECTED event that is not a
multi-leg print (the RECORD line's "instead" event). Nov 20 RECORD (70 windows): 29 multi-leg-triggered alert hits, 9
would drop (all bullish calls that lost), 20 would come from a later event.

OFF and RECORD keep today's v3 policies and payloads byte for byte (the new keys are left out of the JSON)."""
from __future__ import annotations

import json
from dataclasses import replace

import pytest

import realtime.advanced_options_lane_funnel as funnel
import realtime.advanced_options_o1_print_quality as pq
from options.dual_origin import ACTIVITY_LIQUIDITY_FLOOR_POLICY, ACTIVITY_POLICY
from realtime.advanced_options_native_adapters import build_advanced_o1_executor
from realtime.advanced_options_o1_gates import (
    MIN_DTE_POLICY,
    O1ZD_EXPIRES_TODAY,
    PRINT_QUALITY_GATE_POLICY,
    ActivityGatePolicy,
    GatedActivityFinding,
    apply_o1_gates,
    o1_aggressor_side_policy,
    o1_min_dte_policy,
)
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_o1_print_quality import (
    MULTI_LEG,
    NOT_READ,
    O1PQ_MULTI_LEG_TRIGGER,
    O1_PRINT_QUALITY_RECORD_EVENT,
    O1_PRINT_QUALITY_SETTING,
    SINGLE_LEG,
    O1PrintQualityInputs,
    O1PrintQualityMode,
    attach_o1_print_quality_inputs,
    o1_print_quality_identity,
    o1_print_quality_mode,
)
from test_o1_debit_vertical import _plan
from test_o1_gates import CALL_EARLY, CALL_LATE, PUT, ROWS, ZDTE_C, ZDTE_P
from test_o1_gates import SETTINGS as GATE_SETTINGS
from test_o1_gates import _load as _gate_load
from test_o1_gates import _v1
from test_o1_liquidity_floor import _context
from test_o1_print_quality_op3 import FlagCursor

# Pinned on the base tree (r157 + r155b + OP5, Nov 21): today's v3 gate policies, unchanged by the new field.
FLOOR_DTE_GATE_SHA256 = "822032a60e71ebaf165ade8416d3b7d2b0de9216c7a83fe1162bbb5c319633f5"
V1_DTE_GATE_SHA256 = "7fb29037c04629878ce95fe8e8e322b92b23514008b8230d76ee44ac1da5cd67"
FUNNEL_SETTING = "REALTIME_V3_LANE_FUNNEL"


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    for key in (*GATE_SETTINGS, O1_PRINT_QUALITY_SETTING, FUNNEL_SETTING, "REALTIME_V3_O1_IDENTITY",
                "REALTIME_V3_O1_EPISODES", "REALTIME_V3_O1_DIRECTION_GATE"):
        monkeypatch.delenv(key, raising=False)
    for cached in (o1_min_dte_policy, o1_aggressor_side_policy, o1_liquidity_floor_policy):
        cached.cache_clear()
    yield
    for cached in (o1_min_dte_policy, o1_aggressor_side_policy, o1_liquidity_floor_policy):
        cached.cache_clear()


def _mode(monkeypatch, mode):
    if mode is None:
        monkeypatch.delenv(O1_PRINT_QUALITY_SETTING, raising=False)
    else:
        monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, mode)


def _window(monkeypatch, mode, *, multi=(CALL_EARLY, PUT, ZDTE_C), stored=None, fail=False, floor="ON",
            zero_dte="ON", aggressor="RECORD"):
    """Nov 19-20's window (floor ON, 0DTE gate ON, aggressor RECORD), the flags read under `mode`, then the executor."""
    lane, _identity, _cursor = _gate_load(monkeypatch, floor=floor, zero_dte=zero_dte, aggressor=aggressor)
    _mode(monkeypatch, mode)
    cursor = FlagCursor(multi=multi, stored=stored, fail=fail)
    lane = attach_o1_print_quality_inputs(cursor, _plan(), lane)
    return lane, build_advanced_o1_executor(lane)(_context())


def _by_event(result):
    return {row.event_id: row for row in result.evaluations}


def _status(result):
    return {key: row.selection_status for key, row in _by_event(result).items()}


def _alerts(result):
    """The window's alert per contract (single contracts here): its earliest SELECTED event."""
    alerts = {}
    for row in sorted((row for row in result.evaluations if row.selection_status == "SELECTED"),
                      key=lambda row: (row.observed_at, str(row.event_id))):
        alerts.setdefault(row.package.legs[0].contract_ticker, row.event_id)
    return alerts


def _pq_lines(err):
    return [json.loads(line.split(" ", 1)[1]) for line in err.strip().splitlines()
            if line.split(" ", 1)[0] == O1_PRINT_QUALITY_RECORD_EVENT]


# --- the switch ---------------------------------------------------------------------------------------------------------


def test_on_is_a_value_and_the_window_service_starts_with_it(monkeypatch):
    assert o1_print_quality_mode({O1_PRINT_QUALITY_SETTING: "on"}) is O1PrintQualityMode.ON
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, "ON")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", AdvancedOptionsProcessKind.WINDOW.value, "--continuous"])


def test_the_gate_policy_and_its_hash():
    document = json.loads(PRINT_QUALITY_GATE_POLICY.canonical_json())
    assert document["version"] == "o1_print_quality_gate_v1" and document["execution_permission"] is False
    assert document["position"] == "AFTER_LIQUIDITY_FLOOR_AND_MINIMUM_DTE_BEFORE_AGGRESSOR_SIDE"
    assert document["unread_flag"] == "NOT_MULTI_LEG_THE_DETECTION_STAYS"
    assert document["unchanged"] == "MULTI_LEG_VOLUME_STAYS_IN_THE_VOLUME_OI_RATIO"
    # Today's gate policies keep their hashes (the field is left out of the JSON when unset).
    for base, expected in ((ACTIVITY_LIQUIDITY_FLOOR_POLICY, FLOOR_DTE_GATE_SHA256),
                           (ACTIVITY_POLICY, V1_DTE_GATE_SHA256)):
        policy = ActivityGatePolicy(base_policy_sha256=base.sha256, minimum_dte=MIN_DTE_POLICY)
        assert policy.sha256 == expected and "print_quality" not in policy.canonical_json()
        with_gate = ActivityGatePolicy(base_policy_sha256=base.sha256, minimum_dte=MIN_DTE_POLICY,
                                       print_quality=PRINT_QUALITY_GATE_POLICY)
        assert with_gate.sha256 != expected and "o1_print_quality_gate_v1" in with_gate.canonical_json()
    assert ActivityGatePolicy(base_policy_sha256=ACTIVITY_POLICY.sha256,
                              print_quality=PRINT_QUALITY_GATE_POLICY).print_quality is not None  # a gate alone


# --- OFF and RECORD: today's v3 payloads, byte for byte ------------------------------------------------------------------


@pytest.mark.parametrize("mode", (None, "OFF", "RECORD"))
def test_off_and_record_keep_todays_v3_payloads(monkeypatch, capsys, mode):
    _lane, result = _window(monkeypatch, mode)
    for row in result.evaluations:
        assert row.payload["schema_version"] == "option_participation_finding_v3"
        assert "gate_print_quality" not in row.payload and "print_leg" not in row.payload
        assert row.payload["detector_policy_sha256"] == FLOOR_DTE_GATE_SHA256
    assert _status(result) == {CALL_EARLY: "SELECTED", PUT: "SELECTED", ZDTE_C: "NOT_SELECTED",
                               ZDTE_P: "NOT_SELECTED", CALL_LATE: "SELECTED"}
    lines = _pq_lines(capsys.readouterr().err)
    assert [line["contract"] for line in lines] == (["o1-print-quality-record-v1"] if mode == "RECORD" else [])


# --- ON -------------------------------------------------------------------------------------------------------------------


def test_on_drops_multi_leg_triggers_and_the_later_event_becomes_the_alert(monkeypatch, capsys):
    """call-early (multi-leg) was the call's alert; call-late (single-leg, 6 minutes later) is now. The put's only event
    is multi-leg: no put alert from this window. The 0DTE call is the 0DTE gate's (judged first)."""
    _lane, off = _window(monkeypatch, "RECORD")
    capsys.readouterr()
    _lane, on = _window(monkeypatch, "ON")
    err = capsys.readouterr().err

    assert _status(on) == {CALL_EARLY: "NOT_SELECTED", PUT: "NOT_SELECTED", ZDTE_C: "NOT_SELECTED",
                           ZDTE_P: "NOT_SELECTED", CALL_LATE: "SELECTED"}
    rows, before = _by_event(on), _by_event(off)
    assert _alerts(off) == {before[CALL_EARLY].package.legs[0].contract_ticker: CALL_EARLY,
                            before[PUT].package.legs[0].contract_ticker: PUT}
    assert _alerts(on) == {before[CALL_EARLY].package.legs[0].contract_ticker: CALL_LATE}
    assert rows[CALL_LATE].package == before[CALL_LATE].package
    assert rows[CALL_EARLY].package is None and rows[PUT].package is None
    policy = ActivityGatePolicy(base_policy_sha256=ACTIVITY_LIQUIDITY_FLOOR_POLICY.sha256,
                                minimum_dte=MIN_DTE_POLICY, print_quality=PRINT_QUALITY_GATE_POLICY)
    for key, row in rows.items():
        payload = row.payload
        assert payload["detector_policy_sha256"] == policy.sha256
        assert payload["gate_print_quality"]["version"] == "o1_print_quality_gate_v1"
        assert payload["base_finding"] == before[key].payload["base_finding"]  # the floor's finding, unchanged
    assert [rows[key].payload["print_leg"] for key in (CALL_EARLY, PUT, ZDTE_C, ZDTE_P, CALL_LATE)] == [
        MULTI_LEG, MULTI_LEG, MULTI_LEG, SINGLE_LEG, SINGLE_LEG]
    for key in (CALL_EARLY, PUT):
        assert (rows[key].payload["disposition"], rows[key].payload["reasons"]) == ("NOT_DETECTED",
                                                                                    [O1PQ_MULTI_LEG_TRIGGER])
        assert rows[key].payload["gate_reasons"] == [O1PQ_MULTI_LEG_TRIGGER]
    assert rows[ZDTE_C].payload["reasons"] == [O1ZD_EXPIRES_TODAY]  # the 0DTE gate first
    (line,) = _pq_lines(err)  # the gates' applied line only (no RECORD-contract line under ON)
    assert (line["contract"], line["mode"], line["applied"], line["status"]) == (
        "o1-print-quality-gate-v1", "ON", True, "OK")
    assert line["policy_sha256"] == PRINT_QUALITY_GATE_POLICY.sha256
    counts = line["counts"]
    assert (counts["judged"], counts["dropped"], counts["not_read"]) == (3, 2, 0)
    assert (counts["alerts_without_gate"], counts["alerts_with_gate"]) == (2, 1)
    assert (counts["alerts_dropped"], counts["alerts_from_later_event"]) == (1, 1)
    by_alert = {row["alert_event_id"]: row for row in line["alerts"]}
    assert by_alert[str(CALL_EARLY)]["instead_event_id"] == str(CALL_LATE)
    assert by_alert[str(CALL_EARLY)]["delay_seconds"] == 360.0
    assert by_alert[str(PUT)]["instead_event_id"] is None
    assert {row["event_id"] for row in line["events"]} == {str(CALL_EARLY), str(PUT)}


def test_on_counts_match_what_record_said(monkeypatch, capsys):
    """The RECORD line's verdict on the same window is what ON applies."""
    _window(monkeypatch, "RECORD")
    (record,) = _pq_lines(capsys.readouterr().err)
    _window(monkeypatch, "ON")
    (on,) = _pq_lines(capsys.readouterr().err)
    assert record["counts"]["alerts_dropped"] == on["counts"]["alerts_dropped"]
    assert record["counts"]["alerts_from_later_event"] == on["counts"]["alerts_from_later_event"]
    assert [(row["alert_event_id"], row["instead_event_id"]) for row in record["alerts"]] == [
        (row["alert_event_id"], row["instead_event_id"]) for row in on["alerts"]]


def test_on_an_unread_flag_keeps_the_detection(monkeypatch, capsys):
    _lane, result = _window(monkeypatch, "ON", multi=(CALL_EARLY, PUT), stored=(CALL_LATE, PUT))
    rows = _by_event(result)
    assert rows[CALL_EARLY].selection_status == "SELECTED" and rows[CALL_EARLY].payload["print_leg"] == NOT_READ
    assert rows[PUT].selection_status == "NOT_SELECTED"
    (line,) = _pq_lines(capsys.readouterr().err)
    assert line["counts"]["not_read"] == 1 and line["missing_event_ids"] == [str(CALL_EARLY)]


def test_on_a_failed_read_keeps_todays_selection(monkeypatch, capsys):
    _lane, off = _window(monkeypatch, "RECORD")
    capsys.readouterr()
    _lane, on = _window(monkeypatch, "ON", fail=True)
    assert _status(on) == _status(off)
    assert {row.payload["print_leg"] for row in on.evaluations} == {NOT_READ}
    (line,) = _pq_lines(capsys.readouterr().err)
    assert line["status"] == "INPUTS_UNAVAILABLE:RuntimeError" and line["counts"]["dropped"] == 0


def test_on_alone_without_the_floor_or_the_other_gates(monkeypatch):
    """Until r189: print quality with the floor and the 0DTE gate unset. Both are permanent since r189, so with their
    old keys unset or OFF the gate still runs after them: the 0DTE call is the 0DTE gate's, the thin 0DTE put the
    floor's, and print quality judges the rest."""
    _lane, result = _window(monkeypatch, "ON", floor=None, zero_dte=None, aggressor=None)
    _lane, old_off = _window(monkeypatch, "ON", floor="OFF", zero_dte="OFF", aggressor=None)
    assert old_off == result
    rows = _by_event(result)
    assert {key: rows[key].selection_status for key in (CALL_EARLY, PUT, ZDTE_C, ZDTE_P, CALL_LATE)} == {
        CALL_EARLY: "NOT_SELECTED", PUT: "NOT_SELECTED", ZDTE_C: "NOT_SELECTED", ZDTE_P: "NOT_SELECTED",
        CALL_LATE: "SELECTED"}
    policy = ActivityGatePolicy(base_policy_sha256=ACTIVITY_LIQUIDITY_FLOOR_POLICY.sha256,
                                minimum_dte=MIN_DTE_POLICY, print_quality=PRINT_QUALITY_GATE_POLICY)
    assert {row.payload["detector_policy_sha256"] for row in rows.values()} == {policy.sha256}
    assert rows[ZDTE_C].payload["reasons"] == [O1ZD_EXPIRES_TODAY]
    assert rows[ZDTE_P].payload["reasons"] == ["O1LF_OPEN_INTEREST_BELOW_POLICY"]
    for key in (CALL_EARLY, PUT):
        assert rows[key].payload["reasons"] == [O1PQ_MULTI_LEG_TRIGGER]


def test_on_the_aggressor_side_judges_only_what_the_gate_kept(monkeypatch, capsys):
    _lane, result = _window(monkeypatch, "ON", aggressor="ON")
    rows = _by_event(result)
    assert rows[CALL_EARLY].payload["aggressor"] is None and rows[PUT].payload["aggressor"] is None
    assert rows[CALL_LATE].payload["aggressor"]["aggressor_class"] == "BOUGHT"
    assert rows[CALL_LATE].selection_status == "SELECTED"
    err = capsys.readouterr().err
    window = [json.loads(line.split(" ", 1)[1]) for line in err.splitlines()
              if line.startswith("O1_AGGRESSOR_WINDOW ")][0]
    assert window["detected"] == 1  # call-late only: call-early and the put were dropped before the aggressor side


def test_on_identity_joins_the_flags_and_off_record_keep_it(monkeypatch):
    lane, _identity, _cursor = _gate_load(monkeypatch, floor="ON", zero_dte="ON", aggressor="RECORD")
    identity = (("x",),)
    for mode in (None, "OFF", "RECORD"):
        _mode(monkeypatch, mode)
        assert o1_print_quality_identity(lane, identity) is identity
    _mode(monkeypatch, "ON")
    attached = attach_o1_print_quality_inputs(FlagCursor(multi=(CALL_EARLY,)), _plan(), lane)
    joined = o1_print_quality_identity(attached, identity)
    assert joined[:-1] == identity
    name, policy_sha256, legs = joined[-1]
    assert (name, policy_sha256) == ("O1_PRINT_QUALITY", PRINT_QUALITY_GATE_POLICY.sha256)
    assert dict(legs)[str(CALL_EARLY)] == MULTI_LEG and dict(legs)[str(CALL_LATE)] == SINGLE_LEG
    assert len(legs) == len(ROWS)
    assert o1_print_quality_identity(lane, identity)[-1] == ("O1_PRINT_QUALITY", PRINT_QUALITY_GATE_POLICY.sha256,
                                                             ("NOT_LOADED",))
    failed = replace(lane, o1_print_quality=O1PrintQualityInputs(requested=5, inputs_reason="RuntimeError"))
    assert o1_print_quality_identity(failed, identity)[-1][2] == ("UNAVAILABLE", "RuntimeError")


def test_the_v3_finding_refuses_a_gate_it_does_not_follow(monkeypatch):
    lane, _identity, _cursor = _gate_load(monkeypatch)
    invocation = next(row for row in lane.invocations if row.event_id == CALL_EARLY)
    finding = _v1(invocation.source)
    with pytest.raises(ValueError, match="triggering print"):
        apply_o1_gates(invocation.source, finding, minimum_dte=None, aggressor_side=None,
                       print_quality=PRINT_QUALITY_GATE_POLICY)
    gated = apply_o1_gates(invocation.source, finding, minimum_dte=None, aggressor_side=None,
                           print_quality=PRINT_QUALITY_GATE_POLICY, print_leg=MULTI_LEG)
    assert (gated.disposition, gated.reasons) == ("NOT_DETECTED", (O1PQ_MULTI_LEG_TRIGGER,))
    document = json.loads(gated.canonical_json())
    for tampered in ({"disposition": "DETECTED", "reasons": list(finding.reasons)}, {"print_leg": None},
                     {"gate_print_quality": None}, {"gate_reasons": []}):
        with pytest.raises(ValueError):
            GatedActivityFinding.model_validate({**document, **tampered})
    assert GatedActivityFinding.model_validate(document) == gated  # the stored payload reads back


def test_on_adds_a_print_quality_stage_to_the_lane_funnel(monkeypatch, capsys):
    monkeypatch.setenv(FUNNEL_SETTING, "RECORD")
    _window(monkeypatch, "RECORD")
    record = [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().err.splitlines()
              if line.startswith(funnel.LANE_FUNNEL_RECORD_EVENT + " ")]
    _window(monkeypatch, "ON")
    on = [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().err.splitlines()
          if line.startswith(funnel.LANE_FUNNEL_RECORD_EVENT + " ")]
    stages_record = [stage["stage"] for stage in record[0]["stages"]]
    stages_on = [stage["stage"] for stage in on[0]["stages"]]
    assert "print_quality" not in stages_record and "print_quality" not in record[0]["policies"]
    assert stages_on == stages_record[:stages_record.index("zero_dte") + 1] + ["print_quality"] + stages_record[
        stages_record.index("zero_dte") + 1:]
    stage = next(stage for stage in on[0]["stages"] if stage["stage"] == "print_quality")
    assert stage["dropped"] == {"REJECTED": {O1PQ_MULTI_LEG_TRIGGER: 2}}
    assert on[0]["policies"]["print_quality"] == {"mode": "ON", "sha256": PRINT_QUALITY_GATE_POLICY.sha256}


def test_the_record_hook_is_quiet_under_on(monkeypatch, capsys):
    _mode(monkeypatch, "ON")
    pq.record_o1_print_quality(None, [], None)
    assert capsys.readouterr().err == ""
