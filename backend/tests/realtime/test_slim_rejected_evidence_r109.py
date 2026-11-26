"""G102 R109 (Nov 21): REALTIME_V3_SLIM_REJECTED_EVIDENCE on the Options window.

Most O1 evaluations are NOT_SELECTED without a package (E:14:50 Nov 20: 1,486 of 1,500), yet each stored the full
evidence document (every print of its contract the window read). OFF (unset, the default) leaves every evidence as
today. ON stores a slim document for a NOT_SELECTED evaluation without a package: its identity, thresholds and reasons,
its own event's print, and the count and digest of the prints the full document would carry. Everything else (SELECTED,
OBSERVATION, packages) keeps the full document byte for byte; the slim one verifies as the cycle loader checks.
"""
import json
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

import realtime.advanced_options_p8_window as window
import realtime.advanced_options_slim_evidence as slim
import test_advanced_options_package_evidence as fixtures
import test_os_v2_evidence_r146 as os_fixtures
from realtime.advanced_options_cycle import AdvancedOptionsDetectorEvaluation
from realtime.advanced_options_package_evidence import (
    FLOW_PACKAGE_EVIDENCE_VERSION,
    AdvancedOptionsFlowPackageEvidence,
    PackageEvidenceRejected,
    build_flow_observation,
    build_flow_package_evidence_batch,
    persist_flow_package_evidence_cursor,
)
from realtime.contracts import canonical_json, canonical_sha256
from realtime.preflight import DetectorFamily

SETTING = "REALTIME_V3_SLIM_REJECTED_EVIDENCE"
CAP = "REALTIME_V3_EVIDENCE_OBSERVATION_CAP"  # ignored since r189: the window keeps the newest 50 prints (+ own event)


# --- the switch ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("environ, expected", [
    ({}, False),
    ({SETTING: ""}, False),
    ({SETTING: " off "}, False),
    ({SETTING: "OFF"}, False),
    ({SETTING: "ON"}, True),
    ({SETTING: " on "}, True),
])
def test_the_switch_reads_off_by_default(environ, expected):
    assert slim.slim_rejected_evidence_enabled(environ) is expected


@pytest.mark.parametrize("value", ["RECORD", "1", "true", "SLIM"])
def test_an_invalid_value_raises(value):
    with pytest.raises(ValueError, match=SETTING):
        slim.slim_rejected_evidence_enabled({SETTING: value})


def test_the_window_service_checks_the_switch_at_start():
    import pathlib

    source = pathlib.Path(window.__file__).parents[1].joinpath(
        "scripts", "run_advanced_options_v3_production.py").read_text(encoding="utf-8")
    assert "slim_rejected_evidence_enabled()" in source


# --- inputs --------------------------------------------------------------------------------------------------------

def _session_rows(flow, extra=120):
    """The fixture print (the package's event, the oldest) and `extra` later prints of the same contract."""
    reference, rolling, event, _flow, _cluster = fixtures._inputs()
    rows = [flow]
    for index in range(extra):
        later = replace(event, event_id=uuid5(NAMESPACE_URL, f"r109-event:{index}"),
                        event_time=event.event_time + timedelta(microseconds=100 * (index + 1)))
        rows.append(build_flow_observation(later, reference_state=reference, rolling_state=rolling))
    return tuple(rows)


def _evaluation(name, event_id, status="NOT_SELECTED", package=None, underlyer="SPY", payload=None,
                detector=DetectorFamily.O1):
    return AdvancedOptionsDetectorEvaluation(
        uuid5(NAMESPACE_URL, f"r109-evaluation:{name}"), fixtures.DATASET, event_id, detector, underlyer, status,
        fixtures.NOW, canonical_sha256(payload or {"native": "O1", "name": name}),
        payload or {"native": "O1", "name": name}, package)


def _build(monkeypatch, environ, rows, *evaluations, marks=()):
    for name in (SETTING, CAP, f"{CAP}_COUNT"):
        monkeypatch.delenv(name, raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    build, _flow = os_fixtures._builder(monkeypatch, observations=rows, marks=marks)
    batch = build(os_fixtures._cycle(*evaluations))
    return batch, {row.evaluation_id: row for row in batch.evidences}


def _rows():
    _reference, _rolling, _event, flow, _cluster = fixtures._inputs()
    return _session_rows(flow)


def _all_paths(rows, monkeypatch):
    """One evaluation of each evidence path."""
    package, _mark, _policy = fixtures._package_and_mark()
    f0dte_event = uuid5(NAMESPACE_URL, "r109-f0dte")
    os_package = os_fixtures._os_package(uuid5(NAMESPACE_URL, "r109-os-event"), monkeypatch=monkeypatch)
    return (
        _evaluation("rejected-newest", rows[-1].event_id),
        _evaluation("rejected-oldest", rows[0].event_id),
        _evaluation("rejected-unstored", uuid5(NAMESPACE_URL, "r109-unstored-event")),
        _evaluation("observation", rows[-1].event_id, "OBSERVATION"),
        _evaluation("selected", rows[-1].event_id, "SELECTED", package=package),
        _evaluation("f0dte", f0dte_event, "SELECTED", replace(package, event_id=f0dte_event),
                    payload={"contract": "f0dte-evaluation-v1", "detector_id": "F0DTE"}),
        os_fixtures._evaluation("r109-os-v2", package=os_package),
        os_fixtures._evaluation("r109-os-v2-rejected", contract=None, status="NOT_SELECTED"),
    )


# --- OFF: today ----------------------------------------------------------------------------------------------------

def test_off_and_unset_build_the_full_documents(monkeypatch):
    rows = _rows()
    evaluations = _all_paths(rows, monkeypatch)
    marks = (os_fixtures._cutoff_mark(),)
    unset, unset_rows = _build(monkeypatch, {}, rows, *evaluations, marks=marks)
    off, off_rows = _build(monkeypatch, {SETTING: "OFF"}, rows, *evaluations, marks=marks)
    assert off.batch_sha256 == unset.batch_sha256
    assert all(type(row) is AdvancedOptionsFlowPackageEvidence for row in off.evidences)
    assert [row.evidence_sha256 for row in off.evidences] == [row.evidence_sha256 for row in unset.evidences]
    assert unset_rows[evaluations[0].evaluation_id].flow_observations == rows[-50:]  # the r110 cap, permanent


# --- ON ------------------------------------------------------------------------------------------------------------

def test_on_keeps_every_other_document_byte_for_byte(monkeypatch):
    rows = _rows()
    evaluations = _all_paths(rows, monkeypatch)
    marks = (os_fixtures._cutoff_mark(),)
    _off, off_rows = _build(monkeypatch, {}, rows, *evaluations, marks=marks)
    _on, on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, *evaluations, marks=marks)
    kept = [row for row in evaluations if row.selection_status != "NOT_SELECTED"]
    assert len(kept) == 4
    for evaluation in kept:
        full, same = off_rows[evaluation.evaluation_id], on_rows[evaluation.evaluation_id]
        assert type(same) is AdvancedOptionsFlowPackageEvidence
        assert canonical_json(same.identity) == canonical_json(full.identity)
        assert (same.evidence_id, same.evidence_sha256) == (full.evidence_id, full.evidence_sha256)
    for evaluation in evaluations:
        if evaluation.selection_status == "NOT_SELECTED":
            assert type(on_rows[evaluation.evaluation_id]) is slim.AdvancedOptionsSlimFlowPackageEvidence


def test_on_stores_the_own_print_and_the_count_and_digest_of_the_rest(monkeypatch):
    rows = _rows()
    newest = _evaluation("rejected-newest", rows[-1].event_id)
    oldest = _evaluation("rejected-oldest", rows[0].event_id)
    _off, off_rows = _build(monkeypatch, {}, rows, newest, oldest)
    _on, on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, newest, oldest)
    # the full document carries the r110-capped prints: the newest 50, plus the own event when it is older (51)
    for evaluation, own, carried in ((newest, rows[-1], 50), (oldest, rows[0], 51)):
        full, light = off_rows[evaluation.evaluation_id], on_rows[evaluation.evaluation_id]
        assert light.flow_observations == (own,)
        assert light.flow_observation_count == len(full.flow_observations) == carried
        assert light.flow_observations_sha256 == slim.flow_observations_digest(
            row.observation_sha256 for row in full.flow_observations)
        assert light.selection_status == "NOT_SELECTED" and light.package is None and light.package_mark is None
        for name in ("dataset_id", "evaluation_id", "detector", "underlyer", "threshold_evidence",
                     "degraded_reason_codes", "reference_state_id", "reference_state_sha256", "rolling_state_id",
                     "rolling_state_sha256", "version"):
            assert getattr(light, name) == getattr(full, name), name
        assert light.event_id == evaluation.event_id
        assert light.evaluation_payload_sha256 == evaluation.payload_sha256
        assert light.evidence_sha256 != full.evidence_sha256
        # the full document carries the r110-capped 50 prints (121 before r189 made the cap permanent): ~19x larger
        assert len(canonical_json(light.identity)) * 15 < len(canonical_json(full.identity))


def test_on_with_the_r110_cap_counts_the_capped_prints(monkeypatch):
    rows = _rows()
    oldest = _evaluation("rejected-oldest", rows[0].event_id)
    _capped, capped_rows = _build(monkeypatch, {CAP: "ON"}, rows, oldest)
    _both, both_rows = _build(monkeypatch, {CAP: "ON", SETTING: "ON"}, rows, oldest)
    full, light = capped_rows[oldest.evaluation_id], both_rows[oldest.evaluation_id]
    assert len(full.flow_observations) == 51
    assert light.flow_observations == (rows[0],) and light.flow_observation_count == 51
    assert light.flow_observations_sha256 == slim.flow_observations_digest(
        row.observation_sha256 for row in full.flow_observations)


def test_an_event_that_is_not_a_stored_print_carries_no_print(monkeypatch):
    rows = _rows()
    evaluation = _evaluation("rejected-unstored", uuid5(NAMESPACE_URL, "r109-unstored-event"))
    _off, off_rows = _build(monkeypatch, {}, rows, evaluation)
    _on, on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, evaluation)
    assert len(off_rows[evaluation.evaluation_id].flow_observations) == 50  # the underlyer's newest 50 (r110 cap)
    light = on_rows[evaluation.evaluation_id]
    assert light.flow_observations == () and light.flow_observation_count == 50


def test_os_v2_rejected_evaluation_counts_its_one_fallback_print(monkeypatch):
    rows = _rows()
    evaluation = os_fixtures._evaluation("r109-os-v2-rejected", contract=None, status="NOT_SELECTED")
    _off, off_rows = _build(monkeypatch, {}, rows, evaluation)
    _on, on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, evaluation)
    full, light = off_rows[evaluation.evaluation_id], on_rows[evaluation.evaluation_id]
    assert len(full.flow_observations) == 1 and light.flow_observations == ()
    assert light.flow_observation_count == 1 and light.detector == "OS1"


def test_on_refuses_and_drops_the_same_evaluations_as_off(monkeypatch, capsys):
    """No print at all for the evaluation: OFF and ON both drop it, with the same keys and fault message."""
    keys, messages = {}, {}
    evaluation = os_fixtures._evaluation("r109-empty", contract=None, status="NOT_SELECTED")
    for mode in ("OFF", "ON"):
        with pytest.raises(PackageEvidenceRejected) as caught:
            _build(monkeypatch, {SETTING: mode}, (), evaluation)
        keys[mode] = caught.value.keys
        (fault,) = os_fixtures._faults(capsys)
        messages[mode] = (fault["action"], fault["message"], fault["context"])
    assert keys["OFF"] == keys["ON"] == (("OS1", str(evaluation.event_id)),)
    assert messages["OFF"] == messages["ON"]
    assert "flow-package evidence scope or authority is invalid" in messages["ON"][1]


def test_a_print_from_another_state_is_refused_as_off(monkeypatch):
    rows = _rows()
    reference, rolling, _event, _flow, _cluster = fixtures._inputs()
    evaluation = _evaluation("rejected-newest", rows[-1].event_id)
    other = SimpleNamespace(state_id=uuid5(NAMESPACE_URL, "r109-other-rolling"), state_sha256=rolling.state_sha256)
    with pytest.raises(ValueError, match="flow-package evidence scope or authority is invalid"):
        slim.build_slim_flow_package_evidence(
            evaluation, flow_observations=rows, threshold_evidence=fixtures._thresholds(),
            reference_state=reference, rolling_state=other)
    with pytest.raises(ValueError, match="evidence reason codes cannot be blank"):
        slim.build_slim_flow_package_evidence(
            evaluation, flow_observations=rows, threshold_evidence=fixtures._thresholds(),
            reference_state=reference, rolling_state=rolling, degraded_reason_codes=(" ",))


def test_only_not_selected_evaluations_without_a_package_take_the_slim_document():
    package, _mark, _policy = fixtures._package_and_mark()
    assert slim.takes_slim_evidence(_evaluation("a", fixtures.EVENT))
    for status in ("SELECTED", "OBSERVATION", "REPEAT"):
        assert not slim.takes_slim_evidence(_evaluation("b", fixtures.EVENT, status))
    assert not slim.takes_slim_evidence(_evaluation("c", fixtures.EVENT, "NOT_SELECTED", package=package))
    reference, rolling, _event, flow, _cluster = fixtures._inputs()
    with pytest.raises(ValueError, match="NOT_SELECTED evaluation without a package"):
        slim.build_slim_flow_package_evidence(
            _evaluation("d", flow.event_id, "OBSERVATION"), flow_observations=(flow,),
            threshold_evidence=fixtures._thresholds(), reference_state=reference, rolling_state=rolling)


# --- integrity: the document, the batch, the writer and the loader's checks ----------------------------------------

def test_the_slim_document_is_self_consistent_and_tamper_evident(monkeypatch):
    rows = _rows()
    evaluation = _evaluation("rejected-newest", rows[-1].event_id)
    _on, on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, evaluation)
    light = on_rows[evaluation.evaluation_id]
    document = json.loads(canonical_json(light.identity))
    assert document["contract"] == slim.SLIM_EVIDENCE_CONTRACT and light.version == FLOW_PACKAGE_EVIDENCE_VERSION
    assert canonical_sha256(document) == light.evidence_sha256
    assert light.evidence_id == uuid5(NAMESPACE_URL, f"stockscreener:advanced-options-flow-package:{light.evidence_sha256}")
    assert document["dataset_id"] == str(fixtures.DATASET) and document["evaluation_id"] == str(evaluation.evaluation_id)
    assert document["package_mark"] is None and document["underlyer"] == "SPY"
    fields = {name: getattr(light, name) for name in light.__slots__}
    for change in ({"flow_observation_count": 120}, {"flow_observations": ()}, {"underlyer": "QQQ"}):
        with pytest.raises(ValueError, match="ID or SHA changed"):
            slim.AdvancedOptionsSlimFlowPackageEvidence(**{**fields, **change})
    package, _mark, _policy = fixtures._package_and_mark()
    for change in ({"package": package}, {"selection_status": "OBSERVATION"}, {"publication_authorized": True},
                   {"flow_observations": (rows[0],)}, {"version": "v2"}):
        with pytest.raises(ValueError, match="slim flow-package evidence scope or authority is invalid"):
            slim.AdvancedOptionsSlimFlowPackageEvidence(**{**fields, **change})


def test_a_mixed_batch_covers_every_evaluation_and_its_slim_hashes(monkeypatch):
    rows = _rows()
    evaluations = _all_paths(rows, monkeypatch)
    batch, on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, *evaluations, marks=(os_fixtures._cutoff_mark(),))
    cycle = os_fixtures._cycle(*evaluations)
    assert build_flow_package_evidence_batch(cycle, tuple(on_rows.values())).batch_sha256 == batch.batch_sha256
    assert {row.evaluation_id for row in batch.evidences} == {row.evaluation_id for row in evaluations}


class _Cursor:
    """INSERT ... ON CONFLICT DO NOTHING and the read-back by evaluation, as jsonb hands a document back."""

    def __init__(self):
        self.rows, self.inserted, self._last = {}, [], None

    def execute(self, sql, params):
        if sql.startswith("INSERT INTO rt.advanced_options_flow_package_evidence"):
            self.inserted.append(params)
            document = json.loads(json.dumps(params[9].adapted))  # psycopg2 Json -> jsonb -> dict
            self.rows.setdefault(params[4], (params[0], params[1], document))
        else:
            self._last = self.rows.get(params[0])

    def fetchone(self):
        return self._last


def test_the_cycle_writer_stores_it_and_the_loader_checks_pass(monkeypatch):
    rows = _rows()
    evaluations = _all_paths(rows, monkeypatch)
    batch, _on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, *evaluations, marks=(os_fixtures._cutoff_mark(),))
    cursor = _Cursor()
    for evidence in batch.evidences:
        persist_flow_package_evidence_cursor(cursor, evidence)  # raises on any read-back difference
    by_evaluation = {UUID(params[4]): params for params in cursor.inserted}
    for evaluation in evaluations:
        params = by_evaluation[evaluation.evaluation_id]
        evidence_id, evidence_sha256, document = cursor.rows[params[4]]
        # The table's CHECK: version v1, a candidate exactly for SELECTED, a JSON object.
        assert params[2] == FLOW_PACKAGE_EVIDENCE_VERSION
        assert (params[6] == "SELECTED") == (params[5] is not None)
        # load_advanced_options_cycle_cursor's evidence checks.
        assert canonical_sha256(document) == evidence_sha256
        assert document.get("dataset_id") == str(fixtures.DATASET)
        assert document.get("evaluation_id") == str(evaluation.evaluation_id)
        assert params[6] == evaluation.selection_status
    assert len({params[1] for params in cursor.inserted}) == len(evaluations)  # evidence_sha256 is UNIQUE


def test_a_slim_document_built_from_a_stored_full_one_is_the_same(monkeypatch):
    """The R109 gate builds slim documents from stored full ones (plain JSON) with `slim_evidence_identity`."""
    rows = _rows()
    evaluation = _evaluation("rejected-oldest", rows[0].event_id)
    _off, off_rows = _build(monkeypatch, {}, rows, evaluation)
    _on, on_rows = _build(monkeypatch, {SETTING: "ON"}, rows, evaluation)
    stored = json.loads(canonical_json(off_rows[evaluation.evaluation_id].identity))
    from_stored = slim.slim_evidence_identity(
        dataset_id=stored["dataset_id"], evaluation_id=stored["evaluation_id"], event_id=str(evaluation.event_id),
        evaluation_payload_sha256=evaluation.payload_sha256, selection_status=stored["selection_status"],
        detector=stored["detector"], underlyer=stored["underlyer"],
        flow_observations=[row for row in stored["flow_observations"] if row["event_id"] == str(evaluation.event_id)],
        flow_observation_count=len(stored["flow_observations"]),
        flow_observations_sha256=slim.flow_observations_digest(
            row["observation_sha256"] for row in stored["flow_observations"]),
        threshold_evidence=stored["threshold_evidence"], reference_state_id=stored["reference_state_id"],
        reference_state_sha256=stored["reference_state_sha256"], rolling_state_id=stored["rolling_state_id"],
        rolling_state_sha256=stored["rolling_state_sha256"], degraded_reason_codes=stored["degraded_reason_codes"])
    assert canonical_json(from_stored) == canonical_json(on_rows[evaluation.evaluation_id].identity)
