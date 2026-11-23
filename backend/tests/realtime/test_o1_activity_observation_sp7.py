"""G106 SP7 / O1 review F1 (Nov 21): REALTIME_V3_O1_ACTIVITY_OBSERVATION on the Options window (OFF / RECORD / ON).

O1 is an activity observation: under ON every SELECTED O1 event becomes an OBSERVATION without a package (payload
unchanged), nothing reaches the session alerts, and the package it would have carried is written once per session,
contract and variant to the record line in the shape the outcome tool reads. OFF changes and logs nothing; RECORD changes
no evaluation."""

import json
from datetime import timedelta
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_o1_activity_observation as observation
from realtime.advanced_options_native_adapters import build_advanced_o1_executor
from realtime.advanced_options_o1_activity_observation import (
    LINE_BYTE_LIMIT,
    O1_ACTIVITY_OBSERVATION_POLICY_SHA256,
    O1_ACTIVITY_OBSERVATION_RECORD_EVENT,
    O1_ACTIVITY_OBSERVATION_RECORD_FAILED_EVENT,
    O1_ACTIVITY_OBSERVATION_SETTING,
    O1ActivityObservationMode,
    O1ActivityObservationRun,
    o1_activity_observation_identity,
    o1_activity_observation_mode,
    shadow_rows_from_log_lines,
)
from realtime.options_alert_outcomes import alerts_from_rows
from realtime.preflight import DetectorFamily
from test_o1_debit_vertical import CUTOFF, LONG_CALL, LONG_PUT, SESSION
from test_o1_gates import CALL_EARLY, CALL_LATE, PUT, ZDTE_C, ZDTE_P
from test_o1_gates import _load as _gate_load
from test_o1_gates import _process_start  # noqa: F401  (autouse fixture: a fresh window process)
from test_o1_liquidity_floor import COHORT, _context

EVENT = O1_ACTIVITY_OBSERVATION_RECORD_EVENT


@pytest.fixture(autouse=True)
def _switch_unset(monkeypatch):
    monkeypatch.delenv(O1_ACTIVITY_OBSERVATION_SETTING, raising=False)
    observation.reset_logged_shadows()
    yield
    observation.reset_logged_shadows()


def _lane(monkeypatch):
    lane, _identity, _cursor = _gate_load(monkeypatch, floor="ON", zero_dte="ON", aggressor="RECORD")
    return lane


def _execute(monkeypatch, lane, mode=None):
    if mode is None:
        monkeypatch.delenv(O1_ACTIVITY_OBSERVATION_SETTING, raising=False)
    else:
        monkeypatch.setenv(O1_ACTIVITY_OBSERVATION_SETTING, mode)
    return build_advanced_o1_executor(lane)(_context())


def _lines(text, event=EVENT):
    return [json.loads(line.split(" ", 1)[1]) for line in text.strip().splitlines() if line.split(" ", 1)[0] == event]


def _status(result):
    return {row.event_id: (row.selection_status, row.package is not None) for row in result.evaluations}


# --- switch, start, policy -------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert o1_activity_observation_mode({}) is O1ActivityObservationMode.OFF
    assert o1_activity_observation_mode({O1_ACTIVITY_OBSERVATION_SETTING: " "}) is O1ActivityObservationMode.OFF
    assert o1_activity_observation_mode({O1_ACTIVITY_OBSERVATION_SETTING: "record"}) is O1ActivityObservationMode.RECORD
    assert o1_activity_observation_mode({O1_ACTIVITY_OBSERVATION_SETTING: " On "}) is O1ActivityObservationMode.ON
    for bad in ("YES", "1", "TRUE", "ENABLED", "OBSERVATION"):
        with pytest.raises(ValueError, match=O1_ACTIVITY_OBSERVATION_SETTING):
            o1_activity_observation_mode({O1_ACTIVITY_OBSERVATION_SETTING: bad})


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(O1_ACTIVITY_OBSERVATION_SETTING, "YES")
    with pytest.raises(ValueError, match=O1_ACTIVITY_OBSERVATION_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    for value in ("RECORD", "ON"):
        monkeypatch.setenv(O1_ACTIVITY_OBSERVATION_SETTING, value)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_policy_says_observation_without_direction():
    document = observation.O1_ACTIVITY_OBSERVATION_POLICY_DOCUMENT
    assert document["family"] == "VOLUME_OI_ANOMALY" and document["execution_permission"] is False
    assert document["direction"] == "NONE_ACTIVITY_IS_NOT_AGGRESSOR_DIRECTION"
    assert len(O1_ACTIVITY_OBSERVATION_POLICY_SHA256) == 64


def test_identity_changes_only_under_on(monkeypatch):
    base = (("event", 1),)
    for value in (None, "OFF", "RECORD"):
        if value is None:
            monkeypatch.delenv(O1_ACTIVITY_OBSERVATION_SETTING, raising=False)
        else:
            monkeypatch.setenv(O1_ACTIVITY_OBSERVATION_SETTING, value)
        assert o1_activity_observation_identity(base) is base
    monkeypatch.setenv(O1_ACTIVITY_OBSERVATION_SETTING, "ON")
    assert o1_activity_observation_identity(base) == (
        *base, ("O1_ACTIVITY_OBSERVATION", O1_ACTIVITY_OBSERVATION_POLICY_SHA256))


# --- OFF / RECORD ------------------------------------------------------------------------------------------------------------

def test_off_is_todays_o1_and_logs_nothing(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    unset = _execute(monkeypatch, lane)
    err = capsys.readouterr().err
    assert _execute(monkeypatch, lane, "OFF") == unset and capsys.readouterr().err == err and _lines(err) == []
    statuses = _status(unset)
    assert statuses[CALL_EARLY] == statuses[CALL_LATE] == statuses[PUT] == ("SELECTED", True)


def test_record_changes_no_evaluation_and_logs_the_shadow_rows(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    off_err = capsys.readouterr().err
    record = _execute(monkeypatch, lane, "RECORD")
    err = capsys.readouterr().err
    assert record == off
    assert [line for line in err.splitlines() if not line.startswith(EVENT + " ")] == off_err.splitlines()
    (line,) = _lines(err)
    assert (line["mode"], line["applied"], line["status"], line["part"], line["parts"]) == ("RECORD", False, "OK", 1, 1)
    assert line["policy_sha256"] == O1_ACTIVITY_OBSERVATION_POLICY_SHA256 and line["direction"] is None
    counts = line["counts"]
    assert (counts["events"], counts["selected_before"], counts["to_observation"]) == (5, 3, 0)
    assert (counts["shadow_contracts"], counts["shadow_new"]) == (2, 2)
    assert counts["by_type"] == {"CALL": 2, "PUT": 1}


# --- ON ----------------------------------------------------------------------------------------------------------------------

def test_on_makes_every_selected_o1_event_an_observation_and_keeps_the_payload(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    off_err = capsys.readouterr().err
    result = _execute(monkeypatch, lane, "ON")
    err = capsys.readouterr().err
    assert result.state.value == "COMPLETE"
    statuses = _status(result)
    assert statuses[CALL_EARLY] == statuses[CALL_LATE] == statuses[PUT] == ("OBSERVATION", False)
    assert statuses[ZDTE_C] == statuses[ZDTE_P] == ("NOT_SELECTED", False)  # what the gates took out stays out
    before = {row.event_id: row for row in off.evaluations}
    for row in result.evaluations:  # only the status and the package change: the stored observation is the finding
        assert row.payload == before[row.event_id].payload and row.observed_at == before[row.event_id].observed_at
        assert row.payload["direction"] is None
    # Every other record line of the window is the one OFF writes (they run before this step).
    assert [line for line in err.splitlines() if not line.startswith(EVENT + " ")] == off_err.splitlines()
    (line,) = _lines(err)
    assert line["applied"] is True and line["counts"]["to_observation"] == 3


def test_on_writes_no_session_alert(monkeypatch):
    from realtime.advanced_options_projection import (
        _alert_run_row,
        _one_alert_per_contract,
        persist_options_session_alerts_cursor,
    )
    from test_options_session_alerts import AlertTable

    lane = _lane(monkeypatch)

    def alerts(result):  # every evaluation goes through, as in the window (no SELECTED pre-filter)
        evaluations = [
            SimpleNamespace(evaluation_id=uuid5(NAMESPACE_URL, f"evaluation:{row.event_id}"), event_id=row.event_id,
                            detector=DetectorFamily.O1, underlyer=row.underlyer, selection_status=row.selection_status,
                            observed_at=row.observed_at, payload=row.payload, package=row.package, dataset_id="d")
            for row in result.evaluations
        ]
        pairs = [(item, _alert_run_row(item, CUTOFF, {})) for item in evaluations]
        rows = _one_alert_per_contract([(e, r) for e, r in pairs if r is not None])
        table = AlertTable()
        persist_options_session_alerts_cursor(table, cohort_id=COHORT, session_date=str(SESSION), alert_rows=rows,
                                              evaluations=evaluations)
        return rows, table.rows

    off_rows, off_table = alerts(_execute(monkeypatch, lane))
    assert len(off_rows) == 2 and len(off_table) == 2  # today: the call and the put are trade alerts
    on_rows, on_table = alerts(_execute(monkeypatch, lane, "ON"))
    assert on_rows == [] and on_table == {}


def test_the_shadow_row_is_what_the_outcome_tool_reads(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = {row.event_id: row for row in _execute(monkeypatch, lane).evaluations}
    capsys.readouterr()
    _execute(monkeypatch, lane, "ON")
    err = capsys.readouterr().err
    rows, counts = shadow_rows_from_log_lines(f"2026-11-23T15:00:00.000000000Z {line}" for line in err.splitlines())
    assert counts["lines"] == 1 and counts["alerts"] == 2
    by_contract = {row["projection"]["original_package"]["legs"][0]["contract_ticker"]: row for row in rows}
    call, put = by_contract[LONG_CALL.contract_ticker], by_contract[LONG_PUT.contract_ticker]
    assert call["event_id"] == str(CALL_EARLY)  # the earliest detection on the contract, as one alert per contract
    assert call["lifecycle"] == "SHADOW_NOT_PUBLISHED" and call["projection"]["observation"]["direction"] is None
    assert (call["projection"]["direction"], put["projection"]["direction"]) == (1, -1)
    package = off[CALL_EARLY].package
    assert call["projection"]["candidate_id"] == str(package.candidate_id)
    assert call["projection"]["original_package"]["legs"][0]["model_mark"] == str(package.legs[0].entry_mark)
    alerts = alerts_from_rows(rows, detectors=("O1",), signal_ids=True)
    assert [alert.detector for alert in alerts] == ["O1", "O1"]
    assert {alert.legs[0].contract_ticker for alert in alerts} == set(by_contract)
    assert all(alert.legs[0].entry_mark and alert.legs[0].side == "BUY" for alert in alerts)
    assert all(alert.signal["kind"] == "O1_ACTIVITY_EPISODE" for alert in alerts)
    assert shadow_rows_from_log_lines(err.splitlines(), session_date=SESSION - timedelta(days=1))[0] == []


def test_a_contract_is_logged_once_per_session_and_a_restart_adds_no_second_alert(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    _execute(monkeypatch, lane, "ON")
    first = capsys.readouterr().err
    _execute(monkeypatch, lane, "ON")  # the next window sees the same events again (10-minute look-back)
    second = capsys.readouterr().err
    assert _lines(second)[0]["counts"]["shadow_new"] == 0 and _lines(second)[0]["shadows"] == []
    observation.reset_logged_shadows()  # a restarted window process logs them again
    _execute(monkeypatch, lane, "ON")
    third = capsys.readouterr().err
    assert _lines(third)[0]["counts"]["shadow_new"] == 2
    rows, counts = shadow_rows_from_log_lines((first + second + third).splitlines())
    assert counts["shadow_rows"] == 4 and len(rows) == 2


def test_f0dte_rows_are_never_touched():
    f0dte = SimpleNamespace(event_id="f", underlyer="SPY", selection_status="SELECTED", observed_at=CUTOFF,
                            payload={"contract": "f0dte-evaluation-v1"}, package=object())
    out = O1ActivityObservationRun(O1ActivityObservationMode.ON).apply([f0dte], CUTOFF)
    assert out == [f0dte] and out[0].selection_status == "SELECTED"


def test_on_fails_closed_when_the_record_fails(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    monkeypatch.setattr(observation, "observation_documents",
                        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    capsys.readouterr()
    result = _execute(monkeypatch, lane, "ON")
    (failure,) = _lines(capsys.readouterr().err, O1_ACTIVITY_OBSERVATION_RECORD_FAILED_EVENT)
    assert failure["applied"] is True and "boom" in failure["reason"]
    assert all(row.selection_status != "SELECTED" for row in result.evaluations)
    record = _execute(monkeypatch, lane, "RECORD")
    (failure,) = _lines(capsys.readouterr().err, O1_ACTIVITY_OBSERVATION_RECORD_FAILED_EVENT)
    assert failure["applied"] is False and _status(record)[PUT] == ("SELECTED", True)


def test_a_busy_window_splits_into_lines_under_the_docker_limit_and_loses_no_shadow(monkeypatch):
    lane = _lane(monkeypatch)
    template = next(row for row in _execute(monkeypatch, lane).evaluations if row.selection_status == "SELECTED")
    evaluations = []
    for n in range(120):
        leg = SimpleNamespace(**{name: getattr(template.package.legs[0], name) for name in (
            "leg_index", "contract_id", "side", "ratio", "multiplier", "expiration_date", "strike", "contract_type",
            "entry_mark")}, contract_ticker=f"O:BUSY261127C{n:08d}")
        package = SimpleNamespace(legs=(leg,), candidate_id=uuid5(NAMESPACE_URL, f"busy:{n}"),
                                  entry_net_premium=template.package.entry_net_premium,
                                  capital_at_risk=template.package.capital_at_risk,
                                  entry_market_time=template.package.entry_market_time,
                                  exit_deadline=template.package.exit_deadline)
        evaluations.append(SimpleNamespace(event_id=uuid5(NAMESPACE_URL, f"busy-event:{n}"), underlyer="BUSY",
                                           selection_status="SELECTED", observed_at=CUTOFF - timedelta(seconds=n),
                                           payload=template.payload, package=package))
    documents = observation.observation_documents(evaluations, CUTOFF, mode=O1ActivityObservationMode.ON)
    assert len(documents) > 1 and [d["part"] for d in documents] == list(range(1, len(documents) + 1))
    assert all(len(json.dumps(d, sort_keys=True, default=str)) <= LINE_BYTE_LIMIT for d in documents)
    assert sum(len(d["shadows"]) for d in documents) == 120 == documents[0]["counts"]["shadow_new"]
