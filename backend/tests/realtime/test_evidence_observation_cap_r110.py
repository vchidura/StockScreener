"""G102 R110 (Nov 20): REALTIME_V3_EVIDENCE_OBSERVATION_CAP on the Options window.

Since R35 an evaluation's evidence carries every stored flow print of its own event's contract that the window read.
Busy contracts gain prints all session, so the stored evidence per evaluation grew 9.7 KB -> 36 KB on Nov 20 at a flat
O1 count and the window's evidence build + write grew with it. OFF (unset, the default) leaves every evidence as in
r151. ON keeps the newest N prints (default 50) plus the own event's and the package event's print, in r151's order.
"""
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_p8_window as window
import test_advanced_options_package_evidence as fixtures
import test_os_v2_evidence_r146 as os_fixtures
from realtime.advanced_options_cycle import AdvancedOptionsDetectorEvaluation
from realtime.advanced_options_package_evidence import build_flow_observation
from realtime.preflight import DetectorFamily

SETTING = "REALTIME_V3_EVIDENCE_OBSERVATION_CAP"
COUNT = "REALTIME_V3_EVIDENCE_OBSERVATION_CAP_COUNT"


# --- the switch ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("environ, expected", [
    ({}, None),
    ({SETTING: ""}, None),
    ({SETTING: " off "}, None),
    ({SETTING: "OFF", COUNT: "20"}, None),
    ({SETTING: "ON"}, 50),
    ({SETTING: "on", COUNT: " 20 "}, 20),
    ({SETTING: "ON", COUNT: ""}, 50),
])
def test_the_switch_reads_off_by_default_and_on_with_a_count(environ, expected):
    assert window.evidence_observation_cap(environ) == expected


@pytest.mark.parametrize("environ", [
    {SETTING: "RECORD"},
    {SETTING: "1"},
    {SETTING: "ON", COUNT: "0"},
    {SETTING: "ON", COUNT: "-5"},
    {SETTING: "ON", COUNT: "5.5"},
    {SETTING: "OFF", COUNT: "many"},
])
def test_an_invalid_value_raises(environ):
    with pytest.raises(ValueError, match="REALTIME_V3_EVIDENCE_OBSERVATION_CAP"):
        window.evidence_observation_cap(environ)


def test_the_window_service_checks_the_switch_at_start():
    import pathlib

    source = pathlib.Path(window.__file__).parents[1].joinpath(
        "scripts", "run_advanced_options_v3_production.py").read_text(encoding="utf-8")
    assert "evidence_observation_cap()" in source


# --- the cap itself ------------------------------------------------------------------------------------------------

def _row(name, seconds):
    return SimpleNamespace(event_id=uuid5(NAMESPACE_URL, f"r110-row:{name}"),
                           event_time=fixtures.NOW + timedelta(seconds=seconds))


def test_the_cap_keeps_the_newest_rows_and_the_named_events_in_the_given_order():
    rows = [_row(i, i) for i in range(10)]
    shuffled = [rows[3], rows[0], rows[9], rows[5], rows[7], rows[1], rows[8], rows[2], rows[6], rows[4]]
    kept = window._cap_observations(shuffled, 3, {rows[0].event_id})
    assert kept == (rows[0], rows[9], rows[7], rows[8])  # newest 3 (7, 8, 9) and the named row 0, as given


def test_rows_within_the_cap_are_returned_unchanged():
    rows = [_row(i, -i) for i in range(5)]
    assert window._cap_observations(rows, 5, set()) == tuple(rows)
    assert window._cap_observations(rows, 50, set()) == tuple(rows)


# --- the window's evidence builder ---------------------------------------------------------------------------------

def _session_rows(flow, extra=120):
    """The fixture print (its event is the package's, the oldest) and `extra` later prints of the same contract,
    each built from its own flow event as the window builds them."""
    reference, rolling, event, _flow, _cluster = fixtures._inputs()
    rows = [flow]
    for index in range(extra):
        later = replace(event, event_id=uuid5(NAMESPACE_URL, f"r110-event:{index}"),
                        event_time=event.event_time + timedelta(microseconds=100 * (index + 1)))
        rows.append(build_flow_observation(later, reference_state=reference, rolling_state=rolling))
    return tuple(rows)


def _observation(name, event_id):
    return AdvancedOptionsDetectorEvaluation(
        uuid5(NAMESPACE_URL, f"r110-evaluation:{name}"), fixtures.DATASET, event_id, DetectorFamily.O1, "SPY",
        "OBSERVATION", fixtures.NOW, "f" * 64, {"native": "O1"}, None)


def _build(monkeypatch, environ, rows, *evaluations):
    for name in (SETTING, COUNT):
        monkeypatch.delenv(name, raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    build, _flow = os_fixtures._builder(monkeypatch, observations=rows)
    return {row.evaluation_id: row for row in build(os_fixtures._cycle(*evaluations)).evidences}


def test_off_carries_every_print_of_the_contract_as_r151(monkeypatch):
    _reference, _rolling, _event, flow, _cluster = fixtures._inputs()
    rows = _session_rows(flow)
    newest = _observation("newest", rows[-1].event_id)
    unset = _build(monkeypatch, {}, rows, newest)[newest.evaluation_id]
    off = _build(monkeypatch, {SETTING: "OFF", COUNT: "5"}, rows, newest)[newest.evaluation_id]
    assert unset.flow_observations == rows and len(rows) == 121
    assert off.evidence_sha256 == unset.evidence_sha256 and off.evidence_id == unset.evidence_id


def test_on_keeps_the_newest_prints_and_the_own_event(monkeypatch):
    _reference, _rolling, _event, flow, _cluster = fixtures._inputs()
    rows = _session_rows(flow)
    newest = _observation("newest", rows[-1].event_id)
    oldest = _observation("oldest", rows[0].event_id)
    built = _build(monkeypatch, {SETTING: "ON"}, rows, newest, oldest)
    assert built[newest.evaluation_id].flow_observations == rows[-50:]
    assert built[oldest.evaluation_id].flow_observations == (rows[0], *rows[-50:])
    counted = _build(monkeypatch, {SETTING: "ON", COUNT: "10"}, rows, newest)[newest.evaluation_id]
    assert counted.flow_observations == rows[-10:]
    unset = _build(monkeypatch, {}, rows, newest)[newest.evaluation_id]
    on = built[newest.evaluation_id]
    assert on.evidence_sha256 != unset.evidence_sha256
    for name in ("selection_status", "package", "package_mark", "threshold_evidence", "degraded_reason_codes",
                 "reference_state_sha256", "rolling_state_sha256"):
        assert getattr(on, name) == getattr(unset, name), name


def test_on_keeps_an_old_package_event_and_the_package(monkeypatch):
    _reference, _rolling, _event, flow, _cluster = fixtures._inputs()
    rows = _session_rows(flow)
    package, _mark, _policy = fixtures._package_and_mark()
    assert package.event_id == rows[0].event_id  # the package's event is the session's oldest print
    selected = AdvancedOptionsDetectorEvaluation(
        uuid5(NAMESPACE_URL, "r110-evaluation:selected"), fixtures.DATASET, rows[-1].event_id, DetectorFamily.O1,
        "SPY", "SELECTED", fixtures.NOW, "f" * 64, {"native": "O1"}, package)
    on = _build(monkeypatch, {SETTING: "ON"}, rows, selected)[selected.evaluation_id]
    unset = _build(monkeypatch, {}, rows, selected)[selected.evaluation_id]
    assert on.flow_observations == (rows[0], *rows[-50:])
    assert unset.flow_observations == rows
    assert on.package == unset.package == package and on.selection_status == unset.selection_status == "SELECTED"
    assert on.package_mark == unset.package_mark and on.degraded_reason_codes == unset.degraded_reason_codes
