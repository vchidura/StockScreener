"""G106 design 13.7 item 2 (Nov 20): REALTIME_V3_O1_DIRECTION_GATE on the Options window (OFF / RECORD / ON).

A SELECTED O1 event stays a tradable alert only when the stock thesis (QR6 O1_STOCK_CONFIRMED) confirms its package's
direction; otherwise (CONFLICT, UNKNOWN, or confirmed against the package) it is an OBSERVATION without a package under ON
and named in the RECORD line. OFF reads, changes and logs nothing; RECORD changes no evaluation."""

import json
from types import SimpleNamespace

import pytest

import realtime.advanced_options_o1_direction_gate as gate
from realtime.advanced_options_native_adapters import build_advanced_o1_executor
from realtime.advanced_options_o1_direction_gate import (
    KEEP,
    O1_DIRECTION_GATE_POLICY_SHA256,
    O1_DIRECTION_GATE_RECORD_EVENT,
    O1_DIRECTION_GATE_RECORD_FAILED_EVENT,
    O1_DIRECTION_GATE_SETTING,
    O1DG_CONFIRMED_AGAINST_PACKAGE,
    O1DG_STOCK_CONFLICT,
    O1DG_STOCK_UNKNOWN,
    OBSERVE,
    O1DirectionGateMode,
    attach_o1_direction_gate_inputs,
    direction_decision,
    o1_direction_gate_identity,
    o1_direction_gate_mode,
)
from realtime.advanced_options_o1_identity import (
    BEARISH,
    BULLISH,
    CONFLICT,
    O1_IDENTITY_POLICY_SHA256,
    O1_IDENTITY_SETTING,
    UNKNOWN,
    attach_o1_identity_inputs,
)
from test_g106_o1_identity import FALLING, RISING, IdentityCursor, _bar_read, _bars, _lane
from test_g106_o1_identity import _process_start as _identity_process_start  # noqa: F401  (autouse fixture)
from test_o1_debit_vertical import CUTOFF, _plan
from test_o1_gates import CALL_EARLY, CALL_LATE, PUT, ZDTE_C, ZDTE_P
from test_o1_liquidity_floor import _context

# Pinned Nov 20: the gate policy (v1: the stock thesis confirms) and so the hash every line and ON identity names.
POLICY_SHA256 = "4c12749daf896ad0f2b823d73889e1a35a5a087e92b5dab09b1f812f90a2496f"


@pytest.fixture(autouse=True)
def _gate_unset(monkeypatch):
    monkeypatch.delenv(O1_DIRECTION_GATE_SETTING, raising=False)
    monkeypatch.delenv(O1_IDENTITY_SETTING, raising=False)


def _lines(text, event=O1_DIRECTION_GATE_RECORD_EVENT):
    return [json.loads(line.split(" ", 1)[1]) for line in text.strip().splitlines() if line.split(" ", 1)[0] == event]


def _execute(monkeypatch, lane, mode=None):
    if mode is None:
        monkeypatch.delenv(O1_DIRECTION_GATE_SETTING, raising=False)
    else:
        monkeypatch.setenv(O1_DIRECTION_GATE_SETTING, mode)
    return build_advanced_o1_executor(lane)(_context())


def _attached(monkeypatch, lane, closes, mode="RECORD", cursor=None):
    monkeypatch.setenv(O1_DIRECTION_GATE_SETTING, mode)
    _bar_read(monkeypatch, _bars(closes, prior_close=345))
    return attach_o1_direction_gate_inputs(cursor or IdentityCursor(), _plan(), lane)


def _status(result):
    return {row.event_id: (row.selection_status, row.package is not None) for row in result.evaluations}


# --- switch, start, policy -------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert o1_direction_gate_mode({}) is O1DirectionGateMode.OFF
    assert o1_direction_gate_mode({O1_DIRECTION_GATE_SETTING: " "}) is O1DirectionGateMode.OFF
    assert o1_direction_gate_mode({O1_DIRECTION_GATE_SETTING: "record"}) is O1DirectionGateMode.RECORD
    assert o1_direction_gate_mode({O1_DIRECTION_GATE_SETTING: " On "}) is O1DirectionGateMode.ON
    for bad in ("YES", "1", "TRUE", "ENABLED"):
        with pytest.raises(ValueError, match=O1_DIRECTION_GATE_SETTING):
            o1_direction_gate_mode({O1_DIRECTION_GATE_SETTING: bad})


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(O1_DIRECTION_GATE_SETTING, "YES")
    with pytest.raises(ValueError, match=O1_DIRECTION_GATE_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    for value in ("RECORD", "ON"):
        monkeypatch.setenv(O1_DIRECTION_GATE_SETTING, value)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_policy_names_its_source_and_its_hash_is_pinned():
    document = gate.O1_DIRECTION_GATE_POLICY_DOCUMENT
    assert document["version"] == "o1_direction_gate_v1" and document["confirming_sources"] == ["O1_STOCK_CONFIRMED"]
    assert document["identity_policy_sha256"] == O1_IDENTITY_POLICY_SHA256 and document["execution_permission"] is False
    assert O1_DIRECTION_GATE_POLICY_SHA256 == POLICY_SHA256


# --- the rule ---------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("stock, package, expected", [
    ({"state": BULLISH, "direction": 1, "reasons": []}, 1, (KEEP, ())),
    ({"state": BEARISH, "direction": -1, "reasons": []}, -1, (KEEP, ())),
    ({"state": BEARISH, "direction": -1, "reasons": []}, 1, (OBSERVE, (O1DG_CONFIRMED_AGAINST_PACKAGE,))),
    ({"state": CONFLICT, "direction": None, "reasons": ["O1ID_STOCK_AGAINST_CONTRACT_TYPE"]}, 1,
     (OBSERVE, (O1DG_STOCK_CONFLICT, "O1ID_STOCK_AGAINST_CONTRACT_TYPE"))),
    ({"state": UNKNOWN, "direction": None, "reasons": ["O1ID_STOCK_NO_THESIS", "O1ID_STOCK_FLAT"]}, -1,
     (OBSERVE, (O1DG_STOCK_UNKNOWN, "O1ID_STOCK_NO_THESIS", "O1ID_STOCK_FLAT"))),
])
def test_only_a_confirmed_package_direction_is_kept(stock, package, expected):
    assert direction_decision(stock, package) == expected


# --- OFF ---------------------------------------------------------------------------------------------------------------------

def test_off_reads_attaches_and_logs_nothing_and_the_identity_is_the_same(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    calls = _bar_read(monkeypatch, _bars(FALLING, prior_close=345))
    cursor = IdentityCursor()
    identity = (("event", 1),)
    for value in (None, "OFF", " off "):
        if value is None:
            monkeypatch.delenv(O1_DIRECTION_GATE_SETTING, raising=False)
        else:
            monkeypatch.setenv(O1_DIRECTION_GATE_SETTING, value)
        assert attach_o1_direction_gate_inputs(cursor, _plan(), lane) is lane
        assert o1_direction_gate_identity(lane, identity) is identity
    assert cursor.statements == [] and calls == []
    capsys.readouterr()
    unset = _execute(monkeypatch, lane)
    err = capsys.readouterr().err
    assert _execute(monkeypatch, lane, "OFF") == unset and capsys.readouterr().err == err and _lines(err) == []


# --- RECORD ------------------------------------------------------------------------------------------------------------------

def test_record_loads_the_stock_inputs_itself_and_changes_no_evaluation(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    off_err = capsys.readouterr().err
    cursor = IdentityCursor()
    attached = _attached(monkeypatch, lane, FALLING, cursor=cursor)
    assert attached is not lane and attached == lane and attached.o1_identity is not None
    assert cursor.statements[0] == "SAVEPOINT o1_identity_inputs"  # the QR6 read, identity switch OFF
    assert o1_direction_gate_identity(attached, (("event", 1),)) == (("event", 1),)  # RECORD: identity unchanged
    record = _execute(monkeypatch, attached, "RECORD")
    err = capsys.readouterr().err
    assert record == off
    assert [line for line in err.splitlines() if not line.startswith(O1_DIRECTION_GATE_RECORD_EVENT + " ")] == \
        off_err.splitlines()  # no O1_IDENTITY_RECORD either: that switch is OFF
    assert len(_lines(err)) == 1


def test_identity_record_already_loaded_means_no_second_read(monkeypatch):
    lane = _lane(monkeypatch)
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    _bar_read(monkeypatch, _bars(FALLING, prior_close=345))
    loaded = attach_o1_identity_inputs(IdentityCursor(), _plan(), lane)
    cursor = IdentityCursor()
    monkeypatch.setenv(O1_DIRECTION_GATE_SETTING, "RECORD")
    assert attach_o1_direction_gate_inputs(cursor, _plan(), loaded) is loaded and cursor.statements == []


def test_record_line_on_the_nov19_shape_falling_stock(monkeypatch, capsys):
    """Falling stock: call-early (flow sold, stock bearish) is confirmed AGAINST its call; call-late (flow bought) is a
    CONFLICT; the put (bought, stock bearish) is kept. Both LONG_CALL events are unconfirmed: that alert is dropped."""
    lane = _lane(monkeypatch)
    attached = _attached(monkeypatch, lane, FALLING)
    capsys.readouterr()
    result = _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert (line["contract"], line["mode"], line["applied"], line["status"]) == (
        "o1-direction-gate-record-v1", "RECORD", False, "OK")
    assert line["policy_sha256"] == O1_DIRECTION_GATE_POLICY_SHA256
    assert line["identity_policy_sha256"] == O1_IDENTITY_POLICY_SHA256
    counts = line["counts"]
    assert (counts["selected"], counts["kept"], counts["unconfirmed"]) == (3, 1, 2)
    assert counts["by_stock_state"] == {BULLISH: 0, BEARISH: 2, CONFLICT: 1, UNKNOWN: 0}
    assert counts["by_type"] == {"CALL": {"selected": 2, "kept": 0}, "PUT": {"selected": 1, "kept": 1}}
    assert counts["reasons"] == {O1DG_CONFIRMED_AGAINST_PACKAGE: 1, O1DG_STOCK_CONFLICT: 1}
    assert (counts["alerts"], counts["alerts_unconfirmed"], counts["alerts_dropped"],
            counts["alerts_from_later_event"]) == (2, 1, 1, 0)
    (alert,) = line["alerts"]
    assert alert["alert_event_id"] == str(CALL_EARLY) and alert["instead_event_id"] is None
    events = {e["event_id"]: e for e in line["events"]}
    assert events[str(CALL_EARLY)]["decision"] == OBSERVE and events[str(CALL_EARLY)]["basis"] == "FLOW"
    assert events[str(CALL_LATE)]["reasons"][0] == O1DG_STOCK_CONFLICT
    assert events[str(PUT)]["decision"] == KEEP
    assert line["stock"]["AAPL"]["state"] == BEARISH
    statuses = _status(result)  # RECORD: today's selection
    assert statuses[CALL_EARLY] == statuses[CALL_LATE] == statuses[PUT] == ("SELECTED", True)


def test_rising_stock_keeps_the_bought_call_and_drops_the_rest(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    attached = _attached(monkeypatch, lane, RISING)
    capsys.readouterr()
    _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    events = {e["event_id"]: e for e in line["events"]}
    assert events[str(CALL_LATE)]["decision"] == KEEP and events[str(CALL_LATE)]["stock_state"] == BULLISH
    assert events[str(CALL_EARLY)]["decision"] == OBSERVE and events[str(PUT)]["decision"] == OBSERVE
    # The LONG_CALL alert (call-early) would come from call-late, 6 minutes later.
    (alert,) = [a for a in line["alerts"] if a["alert_event_id"] == str(CALL_EARLY)]
    assert alert["instead_event_id"] == str(CALL_LATE) and alert["delay_seconds"] == 360.0
    assert line["counts"]["alerts_from_later_event"] == 1 and line["counts"]["alerts_dropped"] == 1


# --- ON ----------------------------------------------------------------------------------------------------------------------

def test_on_makes_unconfirmed_alerts_observations_and_keeps_the_payload(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    attached = _attached(monkeypatch, lane, FALLING, mode="ON")
    result = _execute(monkeypatch, attached, "ON")
    (line,) = _lines(capsys.readouterr().err)
    assert line["applied"] is True and line["mode"] == "ON"
    statuses = _status(result)
    assert statuses[CALL_EARLY] == statuses[CALL_LATE] == ("OBSERVATION", False)
    assert statuses[PUT] == ("SELECTED", True)
    assert statuses[ZDTE_C] == statuses[ZDTE_P] == ("NOT_SELECTED", False)
    before = {row.event_id: row for row in off.evaluations}
    for row in result.evaluations:  # only the status and the package change
        assert row.payload == before[row.event_id].payload and row.observed_at == before[row.event_id].observed_at


def test_on_identity_names_the_policy_and_its_inputs(monkeypatch):
    lane = _lane(monkeypatch)
    falling = _attached(monkeypatch, lane, FALLING, mode="ON")
    base = (("event", 1),)
    identity = o1_direction_gate_identity(falling, base)
    assert identity[:1] == base and identity[1][0] == "O1_DIRECTION_GATE" and identity[1][1] == POLICY_SHA256
    rising = _attached(monkeypatch, lane, RISING, mode="ON")
    assert o1_direction_gate_identity(rising, base) != identity  # other bars, other identity
    assert o1_direction_gate_identity(falling, base) == identity  # stable


def test_on_fails_closed_without_stock_inputs_and_on_an_error(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    failed = _attached(monkeypatch, lane, FALLING, mode="ON", cursor=IdentityCursor(fail=True))
    assert failed.o1_identity.inputs_reason is not None
    capsys.readouterr()
    result = _execute(monkeypatch, failed, "ON")
    (line,) = _lines(capsys.readouterr().err)
    assert line["status"].startswith("STOCK_INPUTS_UNAVAILABLE") and line["counts"]["kept"] == 0
    assert line["counts"]["by_stock_state"][UNKNOWN] == 3
    assert {s for s, _ in _status(result).values()} == {"OBSERVATION", "NOT_SELECTED"}
    # Any error in the gate: ON demotes every selected event; RECORD leaves today's evaluations.
    monkeypatch.setattr(gate, "judge", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    attached = _attached(monkeypatch, lane, FALLING, mode="ON")
    capsys.readouterr()
    result = _execute(monkeypatch, attached, "ON")
    (failure,) = _lines(capsys.readouterr().err, O1_DIRECTION_GATE_RECORD_FAILED_EVENT)
    assert failure["fail_closed"] is True and "boom" in failure["reason"]
    assert all(row.selection_status != "SELECTED" for row in result.evaluations)
    record = _execute(monkeypatch, attached, "RECORD")
    (failure,) = _lines(capsys.readouterr().err, O1_DIRECTION_GATE_RECORD_FAILED_EVENT)
    assert failure["fail_closed"] is False
    assert _status(record)[PUT] == ("SELECTED", True) and _status(record)[CALL_EARLY] == ("SELECTED", True)


def test_a_busy_window_line_stays_under_the_docker_limit(monkeypatch):
    from datetime import timedelta
    from uuid import NAMESPACE_URL, uuid5

    from realtime.advanced_options_o1_identity import O1IdentityInputs

    invocations, evaluations = [], []
    for n in range(300):
        event_id = uuid5(NAMESPACE_URL, f"busy:{n}")
        source = SimpleNamespace(underlyer=f"N{n % 40}", contract_ticker=f"O:N{n}C", contract_type="CALL")
        invocations.append(SimpleNamespace(event_id=event_id, source=source, aggressor=None))
        evaluations.append(SimpleNamespace(event_id=event_id, underlyer=source.underlyer, selection_status="SELECTED",
                                           observed_at=CUTOFF - timedelta(seconds=n),
                                           package=SimpleNamespace(legs=(object(),))))
    lane = SimpleNamespace(invocations=invocations, o1_identity=O1IdentityInputs(CUTOFF.date(), CUTOFF,
                                                                                inputs_reason="RuntimeError"))
    decisions, document = gate.judge(evaluations, lane, CUTOFF)
    assert len(json.dumps(document, sort_keys=True, default=str)) <= gate.LINE_BYTE_LIMIT
    assert document["counts"]["unconfirmed"] == 300 and document["lists_truncated"] is True
    assert {d for d, _ in decisions.values()} == {OBSERVE}
