"""G106 OP3 (Nov 20): REALTIME_V3_O1_PRINT_QUALITY on the Options window (OFF / RECORD; ON since Nov 21, r158: its
tests are in test_o1_print_quality_on_op3.py).

Nov 19 (review stockscreener-20, RESULTS 3): 5 of the 38 O1 alerts were triggered by a multi-leg print (Nov 18: 1 of 16).
RECORD reads the stored multi-leg flags of the window's O1 events (one guarded read) and logs what the rule "a multi-leg
print cannot trigger O1" would change: the detected events, the window alerts, and the event an alert would come from
instead. OFF reads nothing and logs nothing; RECORD changes no evaluation and no other line."""

import json
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_o1_print_quality as pq
from realtime.advanced_options_native_adapters import build_advanced_o1_executor
from realtime.advanced_options_o1_gates import o1_aggressor_side_policy, o1_min_dte_policy
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_o1_print_quality import (
    LINE_BYTE_LIMIT,
    O1_PRINT_QUALITY_POLICY_SHA256,
    O1_PRINT_QUALITY_RECORD_EVENT,
    O1_PRINT_QUALITY_RECORD_FAILED_EVENT,
    O1_PRINT_QUALITY_SETTING,
    O1PrintFlag,
    O1PrintQualityInputs,
    O1PrintQualityMode,
    attach_o1_print_quality_inputs,
    o1_print_quality_document,
    o1_print_quality_mode,
    record_o1_print_quality,
)
from test_o1_debit_vertical import CUTOFF, SESSION, _plan
from test_o1_gates import CALL_EARLY, CALL_LATE, PUT, ROWS, SETTINGS as GATE_SETTINGS, ZDTE_C, ZDTE_P, GateCursor
from test_o1_gates import _load as _gate_load
from test_o1_liquidity_floor import _context

# Pinned Nov 20: the record policy document's hash every RECORD line names.
POLICY_SHA256 = "637554ada6182f43885f3589a5b3192c0aeb7e978138cfd37c485244e99b20f1"


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    """Every test starts as a fresh window process: switches unset, policies not read yet."""
    for key in (*GATE_SETTINGS, O1_PRINT_QUALITY_SETTING, "REALTIME_V3_O1_IDENTITY", "REALTIME_V3_O1_EPISODES"):
        monkeypatch.delenv(key, raising=False)
    for cached in (o1_min_dte_policy, o1_aggressor_side_policy, o1_liquidity_floor_policy):
        cached.cache_clear()
    yield
    for cached in (o1_min_dte_policy, o1_aggressor_side_policy, o1_liquidity_floor_policy):
        cached.cache_clear()


def _lines(text, event=O1_PRINT_QUALITY_RECORD_EVENT):
    return [json.loads(line.split(" ", 1)[1]) for line in text.strip().splitlines() if line.split(" ", 1)[0] == event]


class FlagCursor(GateCursor):
    """The gate test cursor plus the OP3 flags read; `multi` = the event ids stored as multi-leg, `stored` = the event ids
    the table returns (default: all asked), `fail` makes the flags read raise."""

    def __init__(self, rows=ROWS, multi=(), stored=None, fail=False):
        super().__init__(list(rows))
        self.multi, self.stored, self.flag_fail, self.flag_params = {str(i) for i in multi}, stored, fail, []

    def execute(self, sql, params=None):
        if sql == pq._FLAGS_SQL:
            self.statements.append(sql)
            self.flag_params.append(params)
            if self.flag_fail:
                raise RuntimeError("read failed")
            asked = params[5]
            keep = asked if self.stored is None else [i for i in asked if i in {str(s) for s in self.stored}]
            self.result = [{"event_id": i, "is_multi_leg": i in self.multi, "size": 300,
                            "premium": Decimal("41250.00"), "side_class": "EXCLUDED_COMPLEX" if i in self.multi
                            else "AT_OR_ABOVE_ASK"} for i in keep]
            return
        return super().execute(sql, params)


def _lane(monkeypatch, *, aggressor="RECORD", floor="ON", zero_dte="ON"):
    """The O1 lane as Nov 19's window loaded it (floor ON, 0DTE gate ON, aggressor RECORD)."""
    lane, _identity, _cursor = _gate_load(monkeypatch, floor=floor, zero_dte=zero_dte, aggressor=aggressor)
    return lane


def _execute(monkeypatch, lane, mode=None):
    if mode is None:
        monkeypatch.delenv(O1_PRINT_QUALITY_SETTING, raising=False)
    else:
        monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, mode)
    return build_advanced_o1_executor(lane)(_context())


def _attached(monkeypatch, lane, cursor):
    monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, "RECORD")
    return attach_o1_print_quality_inputs(cursor, _plan(), lane)


# --- the switch ------------------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert o1_print_quality_mode({}) is O1PrintQualityMode.OFF
    assert o1_print_quality_mode({O1_PRINT_QUALITY_SETTING: "  "}) is O1PrintQualityMode.OFF
    assert o1_print_quality_mode({O1_PRINT_QUALITY_SETTING: "off"}) is O1PrintQualityMode.OFF
    assert o1_print_quality_mode({O1_PRINT_QUALITY_SETTING: " Record "}) is O1PrintQualityMode.RECORD
    assert o1_print_quality_mode({O1_PRINT_QUALITY_SETTING: " on "}) is O1PrintQualityMode.ON  # r158 (Nov 21)
    for bad in ("YES", "1", "TRUE", "RECORDED", "ENFORCE"):
        with pytest.raises(ValueError, match=O1_PRINT_QUALITY_SETTING):
            o1_print_quality_mode({O1_PRINT_QUALITY_SETTING: bad})


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, "YES")
    with pytest.raises(ValueError, match=O1_PRINT_QUALITY_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, "RECORD")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_policy_document_and_pinned_hash():
    document = pq.O1_PRINT_QUALITY_POLICY_DOCUMENT
    assert document["version"] == "o1_print_quality_record_v1" and document["applied"] is False
    assert document["unchanged"] == "MULTI_LEG_VOLUME_STAYS_IN_THE_VOLUME_OI_RATIO"
    assert O1_PRINT_QUALITY_POLICY_SHA256 == POLICY_SHA256


# --- OFF ---------------------------------------------------------------------------------------------------------------------

def test_off_reads_nothing_attaches_nothing_and_logs_nothing(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    cursor = FlagCursor(multi=(CALL_EARLY,))
    for value in (None, "OFF", " off "):
        if value is None:
            monkeypatch.delenv(O1_PRINT_QUALITY_SETTING, raising=False)
        else:
            monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, value)
        assert attach_o1_print_quality_inputs(cursor, _plan(), lane) is lane
        capsys.readouterr()
        record_o1_print_quality(CUTOFF, [], lane)
        assert capsys.readouterr().err == ""
    assert cursor.statements == [] and lane.o1_print_quality is None


def test_off_window_is_unchanged_and_the_o1_query_has_no_new_column(monkeypatch, capsys):
    lane, _identity, cursor = _gate_load(monkeypatch, floor="ON", zero_dte="ON", aggressor="RECORD")
    o1_sql = [sql for sql in cursor.statements if "FROM rt.option_flow_events" in sql and "array_agg" in sql]
    assert len(o1_sql) == 1 and "is_multi_leg" not in o1_sql[0]  # the row tuple is hashed into every O1 source
    capsys.readouterr()
    unset = _execute(monkeypatch, lane)
    unset_err = capsys.readouterr().err
    off = _execute(monkeypatch, lane, "OFF")
    assert off == unset and capsys.readouterr().err == unset_err
    assert _lines(unset_err) == []


# --- RECORD --------------------------------------------------------------------------------------------------------------------

def test_record_changes_no_evaluation_and_no_other_line(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    off_err = capsys.readouterr().err
    attached = _attached(monkeypatch, lane, FlagCursor(multi=(CALL_EARLY, PUT)))
    assert attached is not lane and attached == lane  # never compared (and never in an identity)
    assert attached.invocations is lane.invocations and attached.o1_print_quality is not None
    record = _execute(monkeypatch, attached, "RECORD")
    record_err = capsys.readouterr().err
    assert record == off
    others = [line for line in record_err.splitlines() if not line.startswith(O1_PRINT_QUALITY_RECORD_EVENT + " ")]
    assert others == off_err.splitlines()
    assert len(_lines(record_err)) == 1 and _lines(off_err) == []


def test_record_names_multi_leg_alerts_and_the_event_instead(monkeypatch, capsys):
    """call-early (multi-leg) is the LONG_CALL alert; call-late (single-leg) 6 minutes later would be the alert instead.
    The put's only event is multi-leg: its alert would not come from this window. The 0DTE call is gated (not detected)."""
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    selected = {row.event_id for row in off.evaluations if row.selection_status == "SELECTED"}
    assert {CALL_EARLY, CALL_LATE, PUT} <= selected and ZDTE_C not in selected
    cursor = FlagCursor(multi=(CALL_EARLY, PUT, ZDTE_C))
    attached = _attached(monkeypatch, lane, cursor)
    capsys.readouterr()
    _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert line["status"] == "OK" and line["applied"] is False and line["mode"] == "RECORD"
    assert line["policy_sha256"] == O1_PRINT_QUALITY_POLICY_SHA256
    assert line["read"]["requested"] == len(ROWS) and line["read"]["found"] == len(ROWS)
    counts = line["counts"]
    assert counts["events"] == len(ROWS) and counts["events_multi_leg"] == 3
    assert counts["detected_multi_leg"] == 2 and counts["selected_multi_leg"] == 2  # the gated 0DTE call is not detected
    assert counts["alerts_multi_leg_trigger"] == 2
    assert counts["alerts_dropped"] == 1 and counts["alerts_from_later_event"] == 1
    assert counts["detected_flag_missing"] == 0
    by_event = {row["alert_event_id"]: row for row in line["alerts"]}
    call, put = by_event[str(CALL_EARLY)], by_event[str(PUT)]
    assert call["instead_event_id"] == str(CALL_LATE) and call["delay_seconds"] == 360.0 and call["variant"] is None
    assert put["instead_event_id"] is None and put["delay_seconds"] is None
    events = {row["event_id"]: row for row in line["events"]}
    assert set(events) == {str(CALL_EARLY), str(PUT)}
    assert events[str(PUT)]["contract_type"] == "PUT" and events[str(PUT)]["side_class"] == "EXCLUDED_COMPLEX"
    assert events[str(PUT)]["premium"] == "41250.00" and events[str(PUT)]["size"] == 300
    # the read: one savepoint, the flags statement, the release; bounded by the events' own times; no journal
    flags_at = cursor.statements.index(pq._FLAGS_SQL)
    assert cursor.statements[flags_at - 1].startswith("SAVEPOINT") and cursor.statements[flags_at + 1].startswith(
        "RELEASE SAVEPOINT")
    (params,) = cursor.flag_params
    times = [row["event_time"] for row in ROWS]
    assert params[1] == _plan().control_plane.session_date and params[3] == min(times) and params[4] == max(times)
    assert params[5] == sorted(str(row["event_id"]) for row in ROWS)
    assert "rt.option_flow_events" in pq._FLAGS_SQL and "journal" not in pq._FLAGS_SQL.lower()


def test_no_multi_leg_event_is_a_quiet_line(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    attached = _attached(monkeypatch, lane, FlagCursor())
    capsys.readouterr()
    _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert line["counts"]["alerts_multi_leg_trigger"] == 0 and line["alerts"] == [] and line["events"] == []
    assert line["counts"]["alerts"] >= 2


def test_an_unread_flag_is_not_multi_leg_and_is_listed_missing(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    attached = _attached(monkeypatch, lane, FlagCursor(multi=(CALL_EARLY, PUT), stored=(CALL_LATE, PUT)))
    capsys.readouterr()
    _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert line["read"]["found"] == 2
    assert line["counts"]["detected_flag_missing"] >= 1 and str(CALL_EARLY) in line["missing_event_ids"]
    assert [row["alert_event_id"] for row in line["alerts"]] == [str(PUT)]  # call-early unread: no evidence


def test_a_failed_read_rolls_back_and_the_line_says_so(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    cursor = FlagCursor(multi=(CALL_EARLY,), fail=True)
    attached = _attached(monkeypatch, lane, cursor)
    assert attached.o1_print_quality.inputs_reason == "RuntimeError"
    assert any(sql.startswith("ROLLBACK TO SAVEPOINT o1_print_quality_inputs") for sql in cursor.statements)
    capsys.readouterr()
    assert _execute(monkeypatch, attached, "RECORD") == off
    (line,) = _lines(capsys.readouterr().err)
    assert line["status"] == "INPUTS_UNAVAILABLE:RuntimeError" and line["counts"]["alerts_multi_leg_trigger"] == 0


def test_no_event_or_a_blocked_lane_reads_nothing(monkeypatch):
    lane = _lane(monkeypatch, )
    cursor = FlagCursor()
    empty = type(lane)(())
    assert _attached(monkeypatch, empty, cursor).o1_print_quality == O1PrintQualityInputs()
    blocked = type(lane)((), ("O1_BLOCKED",))
    assert _attached(monkeypatch, blocked, cursor) is blocked
    assert cursor.statements == []


def test_record_never_raises(monkeypatch, capsys):
    monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, "RECORD")
    record_o1_print_quality(CUTOFF, [object()], SimpleNamespace(invocations=(), o1_print_quality=None))
    err = capsys.readouterr().err
    assert _lines(err, O1_PRINT_QUALITY_RECORD_FAILED_EVENT)[0]["status"] == "RECORD_FAILED"
    monkeypatch.setenv(O1_PRINT_QUALITY_SETTING, "YES")  # an invalid value at a window: one failed line, no raise
    record_o1_print_quality(CUTOFF, [], SimpleNamespace(invocations=()))
    assert "must be OFF, RECORD or ON" in _lines(capsys.readouterr().err,
                                                 O1_PRINT_QUALITY_RECORD_FAILED_EVENT)[0]["reason"]


def test_a_busy_window_line_stays_under_the_docker_limit():
    source = SimpleNamespace(contract_ticker="O:QQQ261120P00600000", contract_type="PUT",
                             expiration_date=SESSION, volume_session=SESSION)
    evaluations, invocations, flags = [], [], {}
    for n in range(400):
        event_id = uuid5(NAMESPACE_URL, f"busy:{n}")
        held = SimpleNamespace(**{**vars(source), "contract_ticker": f"O:QQQ261120P{600000 + n:08d}"})
        invocations.append(SimpleNamespace(event_id=event_id, source=held))
        evaluations.append(SimpleNamespace(event_id=event_id, underlyer="QQQ", selection_status="SELECTED",
                                           observed_at=CUTOFF - timedelta(seconds=n), package=None))
        flags[str(event_id)] = O1PrintFlag(True, 300, Decimal("41250.00"), "EXCLUDED_COMPLEX")
    document = o1_print_quality_document(cutoff=CUTOFF, evaluations=evaluations, invocations=invocations,
                                         inputs=O1PrintQualityInputs(flags=flags, requested=400, read_ms=1.0))
    assert len(json.dumps(document, sort_keys=True, default=str)) <= LINE_BYTE_LIMIT
    assert document["counts"]["alerts_multi_leg_trigger"] == 400 and document["counts"]["alerts_dropped"] == 400
    assert document["lists_truncated"] is True and document["alerts"]
