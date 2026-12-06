"""G106 RB5b (Nov 25): O1 participation and the O3 leg-activity gate read contract activity as a RECORD-only shadow
(REALTIME_V3_O1_O3_ACTIVITY_SHADOW OFF / RECORD; ON refused).

OFF reads nothing, keeps nothing and logs nothing. RECORD reads the window's activity rows once (RB5's stored
selection), re-runs O1's and O3's own rules with them, and logs one line; every lane, evidence row, identity and hash
of the native input assembly stays exactly as OFF."""
from __future__ import annotations

import ast
import json
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

import realtime.advanced_options_native_loader as loader
import realtime.advanced_options_o1_o3_activity_shadow as shadow
import realtime.advanced_options_o3_activity_policy as w2
import realtime.options_rest_cutoff_quotes as x5
from realtime import advanced_options_activity_input as rb5
from realtime.advanced_options_native_adapters import AdvancedOptionsLaneInputs
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_o3_inputs import LegQuote, O3InputPolicy
from test_o1_debit_vertical import (
    COHORT,
    CUTOFF,
    FLOW,
    LONG_CALL,
    LONG_PUT,
    MATRIX,
    NARROW_CALL,
    SESSION,
    SHORT_CALL,
    _Cursor as _FlowCursor,
    _contract,
    _flow_row,
)

SETTING = shadow.SETTING
NOT_PINNED = "NOT_PINNED"
O3_EXPIRY = date(2026, 12, 4)                      # 21 DTE on Nov 13
P340 = _contract(9301, "340", "P", expiration=O3_EXPIRY)
P335 = _contract(9302, "335", "P", expiration=O3_EXPIRY)
C345 = _contract(9303, "345", "C", expiration=O3_EXPIRY)
C350 = _contract(9304, "350", "C", expiration=O3_EXPIRY)
O3_CONTRACTS = (P340, P335, C345, C350)
BOUND = (LONG_CALL, NARROW_CALL, SHORT_CALL, LONG_PUT, *O3_CONTRACTS)
BROAD_CALL = "O:AAPL261120C00360000"              # outside the bound set, passes O1's rule
BROAD_THIN = "O:AAPL261120C00370000"              # outside the bound set, below the ratio
BROAD_PUT = "O:AAPL261204P00330000"               # outside the bound set: an O3 wing below P335
E1, E2, E3 = (uuid5(NAMESPACE_URL, f"rb5b:{name}") for name in ("e1", "e2", "e3"))


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    for key in (SETTING, rb5.OS_ACTIVITY_INPUT_SETTING, w2.REST_SETTING, x5.SETTING):
        monkeypatch.delenv(key, raising=False)
    o1_liquidity_floor_policy.cache_clear()
    shadow._STATE.update(key=None, key_cutoff=None, read=None, reads=0, assemblies=0, document=None)
    shadow._O3_NOTE.update(key=None, inputs=None)
    yield
    o1_liquidity_floor_policy.cache_clear()
    shadow._STATE.update(key=None, key_cutoff=None, read=None, reads=0, assemblies=0, document=None)
    shadow._O3_NOTE.update(key=None, inputs=None)


# ---- fixtures -------------------------------------------------------------------------------------------------------

def _event(event_id, contract, *, minutes, volume, oi=1000):
    row = _flow_row(event_id, contract)
    at = CUTOFF - timedelta(minutes=minutes)
    row.update(event_time=at, created_at=at + timedelta(seconds=1), quote_time=at - timedelta(seconds=1),
               cumulative_volume_after=volume, prior_open_interest=oi)
    return row


# E1: today ratio 2 (fails), the activity row (newer) says 5 -> gained. E2: today 5 (passes), the newer activity row
# says 2.5 -> lost. E3: the activity row is older than the event -> today's outcome.
FLOW_ROWS = (
    _event(E1, LONG_CALL, minutes=2, volume=2000),
    _event(E2, LONG_PUT, minutes=3, volume=5000),
    _event(E3, SHORT_CALL, minutes=1, volume=4000),
)


def _row(ticker, *, minutes, volume, oi, underlying="AAPL", state="SNAPSHOT"):
    kind = "put" if ticker[-9] == "P" else "call"
    return {"contract_ticker": ticker, "underlying": underlying, "contract_type": kind, "batch_sequence": 4,
            "coverage_state": "COMPLETE", "latest_trade_at": None if minutes is None else CUTOFF - timedelta(
                minutes=minutes), "window_30m_volume": 10, "window_30m_premium": Decimal("1000"),
            "day_volume": volume, "day_volume_state": state, "open_interest": oi, "sources": ["X"],
            "capabilities": ["CHAIN_SNAPSHOT"]}


ROWS = (
    _row(LONG_CALL.contract_ticker, minutes=1, volume=5000, oi=1000),
    _row(LONG_PUT.contract_ticker, minutes=1, volume=2500, oi=1000),
    _row(SHORT_CALL.contract_ticker, minutes=5, volume=9999, oi=1000),
    _row(NARROW_CALL.contract_ticker, minutes=4, volume=3000, oi=500),     # bound, no O1 event: NO_FLOW_EVENT
    _row(BROAD_CALL, minutes=3, volume=9000, oi=1000),                    # not bound: needs stream promotion
    _row(BROAD_THIN, minutes=3, volume=100, oi=1000),
    _row(P340.contract_ticker, minutes=2, volume=400, oi=800),             # O3 short leg: day volume 30 -> 400
    _row(C345.contract_ticker, minutes=90, volume=600, oi=1000),           # older than the stream's last print
    _row(BROAD_PUT, minutes=3, volume=500, oi=700),
)


class _Cursor:
    """Answers RB5's reader in order: SAVEPOINT, SHOW, set_config, the stored selection, the rows, set_config,
    RELEASE. `head` = (batches, newest sequence, newest fetch_to) or NOT_PINNED; `fail` breaks the selection read."""

    def __init__(self, head=(3, 4, CUTOFF - timedelta(minutes=1)), rows=ROWS, *, fail=False):
        self.head, self.rows, self.fail, self.statements, self.params, self.current = head, rows, fail, [], [], []

    def execute(self, sql, params=None):
        self.statements.append(sql)
        self.params.append(params)
        if self.fail and "option_activity_selections" in sql:
            raise RuntimeError('relation "rt.option_activity_selections" does not exist')
        if sql.startswith("SHOW"):
            self.current = [("30s",)]
        elif "FROM rt.option_activity_selections" in sql:
            self.current = [] if self.head == NOT_PINNED else [(
                [str(UUID(int=100 + index)) for index in range(self.head[0])], self.head[1], self.head[2],
                CUTOFF - timedelta(seconds=5), CUTOFF)]
        elif "DISTINCT ON" in sql:
            self.current = [tuple(row[name] for name in rb5._ROW_COLUMNS) for row in self.rows]
        else:
            self.current = [(None,)]

    def fetchone(self):
        return self.current[0] if self.current else None

    def fetchall(self):
        return self.current


def _volume(contract, cumulative, minutes):
    return SimpleNamespace(checkpoint=SimpleNamespace(
        contract_ticker=contract.contract_ticker, cumulative_volume=cumulative,
        last_event_time=None if minutes is None else CUTOFF - timedelta(minutes=minutes)))


def _plan(cutoff=CUTOFF):
    control = SimpleNamespace(cohort_id=COHORT, session_date=SESSION,
                              universe=SimpleNamespace(option_underlyings=("AAPL",)))
    selection = SimpleNamespace(contracts=tuple(
        SimpleNamespace(contract_ticker=row.contract_ticker, instrument_id=row.instrument_id) for row in BOUND))
    return SimpleNamespace(
        plan_id=UUID(int=1), control_plane=control,
        enrollment=SimpleNamespace(enrollment_sha256="1" * 64, activity_selection=selection),
        source_flow=SimpleNamespace(source_flow_id=FLOW, source_flow_sha256="a" * 64),
        rolling_state=SimpleNamespace(committed_offset=10, state_id=MATRIX, state_sha256="2" * 64,
                                      contract_volumes=(_volume(P340, 30, 60), _volume(C345, 600, 5))),
        reference_state=SimpleNamespace(known_at=CUTOFF - timedelta(hours=6), state_sha256="3" * 64),
        equity_input_receipt=SimpleNamespace(input_sha256="4" * 64, build_id="advanced-equity-build-v1"),
        loader_build_id="advanced-options-native-loader-v1", expected_input_sha256=None, cutoff=cutoff,
        unmarked_instrument_ids=(NARROW_CALL.instrument_id,),
    )


def _quote(contract, bid, ask, volume, oi):
    return LegQuote(contract.instrument_id, Decimal(bid), Decimal(ask), CUTOFF - timedelta(seconds=1), volume, oi)


O3_QUOTES = {
    P340.instrument_id: _quote(P340, "1.95", "2.05", 30, 800),     # below the 50 day-volume leg floor today
    P335.instrument_id: _quote(P335, "1.15", "1.25", 200, 900),
    C345.instrument_id: _quote(C345, "3.00", "3.10", 600, 1000),
    C350.instrument_id: _quote(C350, "1.50", "1.60", 600, 1000),
}


def _note(monkeypatch=None, cutoff=CUTOFF):
    """The O3 producer's call (`assemble_o3_inputs`); with `monkeypatch` the switch is RECORD first."""
    if monkeypatch is not None:
        monkeypatch.setenv(SETTING, "RECORD")
    shadow.note_o3_activity_shadow_inputs(cohort_id=COHORT, cutoff=cutoff, session_date=SESSION,
                                          contracts=O3_CONTRACTS, quotes=O3_QUOTES, spots={"AAPL": Decimal("340")},
                                          policy=O3InputPolicy())


def _o1_lane(plan=None):
    lane, identity = loader._load_o1(_FlowCursor(list(FLOW_ROWS)), plan or _plan(), [])
    return lane, identity


def _stub_assembly(monkeypatch):
    """The assembler with every lane loader stubbed except O1 (the real `_load_o1` on the fixture's flow rows)."""
    real_load_o1 = loader._load_o1

    def load_o1(cursor, plan, evidence, vertical_out=None, rest_marks=None):
        return real_load_o1(_FlowCursor(list(FLOW_ROWS)), plan, evidence, rest_marks=rest_marks)

    def load_o3(cursor, plan, evidence, rest_marks=None):
        reasons = ("O3_ACCEPTED_INPUT_EVIDENCE_ABSENT",)
        evidence.append(loader._evidence("O3", "ACCEPTED_INPUTS", (), reasons=reasons))
        return AdvancedOptionsLaneInputs(blocked_reason_codes=reasons), {"blocked_reason_codes": reasons}, True

    monkeypatch.setattr(loader, "_validate_plan", lambda plan: None)
    monkeypatch.setattr(loader, "_verify_scope", lambda cursor, plan, evidence: None)
    monkeypatch.setattr(loader, "_load_equity_context", lambda cursor, plan, evidence: ({}, ("equity",), ()))
    monkeypatch.setattr(loader, "_load_o1", load_o1)
    monkeypatch.setattr(loader, "_load_os", lambda cursor, plan, *, detector, **_kwargs: (
        AdvancedOptionsLaneInputs(), (detector.value,)))
    monkeypatch.setattr(loader, "_load_o3", load_o3)
    monkeypatch.setattr(loader, "os_participation_mode", lambda: loader.OSParticipationMode.OFF)


def _assemble(monkeypatch, mode, cursor=None, plan=None):
    if mode is None:
        monkeypatch.delenv(SETTING, raising=False)
    else:
        monkeypatch.setenv(SETTING, mode)
    cursor = cursor or _Cursor()
    return loader.assemble_advanced_options_native_inputs_cursor(cursor, plan or _plan()), cursor


def _record(**kwargs):
    lines = []
    result = shadow.record_o1_o3_activity_shadow(cutoff=CUTOFF, window_id="w-1",
                                                 emit=lambda event, document: lines.append((event, document)),
                                                 **kwargs)
    return result, lines


def _same(left, right):
    assert left.status is right.status and left.plan_id == right.plan_id
    assert left.preflight_sha256 == right.preflight_sha256 and left.input_sha256 == right.input_sha256
    assert left.executor_membership_sha256 == right.executor_membership_sha256
    assert left.evidence == right.evidence and left.bundle == right.bundle and left == right


# ---- the switch -----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), ("  ", "OFF"), ("off", "OFF"),
                                          ("record", "RECORD"), (" RECORD ", "RECORD")])
def test_the_switch(raw, expected):
    assert shadow.o1_o3_activity_shadow_mode({} if raw is None else {SETTING: raw}).value == expected


@pytest.mark.parametrize("raw", ["ON", " on ", "YES", "1", "RECORDED", "TRUE"])
def test_on_is_dependency_gated_and_invalid_values_are_refused(raw):
    if raw.strip().upper() == "ON":
        assert shadow.o1_o3_activity_shadow_mode({SETTING: raw}) is shadow.O1O3ActivityShadowMode.ON
        with pytest.raises(ValueError, match=w2.REST_SETTING):
            shadow.prepare_o1_o3_activity_shadow({SETTING: raw})
        assert shadow.prepare_o1_o3_activity_shadow({
            SETTING: raw,
            w2.REST_SETTING: "ON",
        }) is shadow.O1O3ActivityShadowMode.ON
        return
    with pytest.raises(ValueError, match=SETTING):
        shadow.o1_o3_activity_shadow_mode({SETTING: raw})
    with pytest.raises(ValueError, match=SETTING):
        shadow.prepare_o1_o3_activity_shadow({SETTING: raw})


def test_the_window_service_checks_the_switch_at_start_and_logs_record():
    source = (Path(loader.__file__).parents[1] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    start = source.index("if kind is AdvancedOptionsProcessKind.WINDOW:")
    window = source[start:source.index("provider = None", start)]
    assert "o1_o3_activity_shadow = prepare_o1_o3_activity_shadow()" in window
    assert "if service_mode:\n            log_o1_o3_activity_shadow_setting(o1_o3_activity_shadow)" in window
    lines = []
    shadow.log_o1_o3_activity_shadow_setting(shadow.O1O3ActivityShadowMode.OFF, emit=lambda *a: lines.append(a))
    assert lines == []
    shadow.log_o1_o3_activity_shadow_setting(shadow.O1O3ActivityShadowMode.RECORD, emit=lambda *a: lines.append(a))
    ((event, document),) = lines
    assert event == shadow.SETTING_EVENT and document["mode"] == "RECORD" and document["applied"] is False
    assert document["policy_sha256"] == shadow.POLICY_SHA256 == shadow.canonical_sha256(document["policy"])


def test_the_hooks_are_wired_where_the_design_maps_them():
    native = Path(loader.__file__).read_text(encoding="utf-8")
    tree = ast.parse(native)
    assemble = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "assemble_advanced_options_native_inputs_cursor"
    )
    calls = [
        node.func.id
        for node in ast.walk(assemble)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    ]
    assert calls.index("_load_o3") < calls.index("attach_o1_o3_activity_shadow") < calls.index(
        "apply_o1_rest_activity")
    producer = (Path(loader.__file__).parent / "advanced_options_o3_producer.py").read_text(encoding="utf-8")
    assert producer.index("def assemble_o3_inputs(") < producer.index("note_o3_activity_shadow_inputs(cohort_id=") \
        < producer.index("def oversample(underlying):")
    window = (Path(loader.__file__).parent / "advanced_options_p8_window.py").read_text(encoding="utf-8")
    assert window.index("record_os_activity_input(cutoff=cutoff") < window.index(
        "record_o1_o3_activity_shadow(cutoff=cutoff, window_id=str(binding.window_id))") < window.index(
        "if started.enabled != frozenset(runners):")


# ---- the rules (pure) -----------------------------------------------------------------------------------------------

def test_o1_merge_takes_the_newer_trade_and_snapshot_volume_and_keeps_the_dated_oi():
    lane, _identity = _o1_lane()
    source = lane.invocations[0].source
    assert source.contract_ticker == LONG_CALL.contract_ticker and source.day_volume == 2000
    merged, how = shadow.o1_merged_source(source, ROWS[0], CUTOFF)
    assert how == "ACTIVITY_NEWER" and merged.day_volume == 5000
    assert merged.market_time == CUTOFF - timedelta(minutes=1) == merged.received_at
    assert (merged.open_interest, merged.oi_settlement_session, merged.oi_observed_at) == (
        source.open_interest, source.oi_settlement_session, source.oi_observed_at)
    assert merged.contract_id == source.contract_id and merged.snapshot_id == source.snapshot_id
    policy = o1_liquidity_floor_policy()
    today, after = shadow.o1_participation(source, policy), shadow.o1_participation(merged, policy)
    assert (today["pass"], today["ratio"], today["reasons"]) == (False, 2.0, ["PARTICIPATION_BELOW_BASELINE"])
    assert (after["pass"], after["ratio"], after["v1"]) == (True, 5.0, "DETECTED")
    for row, why in ((None, "NO_ACTIVITY_ROW"),
                     (_row(LONG_CALL.contract_ticker, minutes=None, volume=1, oi=1), "NO_TRADE"),
                     (_row(LONG_CALL.contract_ticker, minutes=-1, volume=9000, oi=1), "TRADE_AFTER_CUTOFF"),
                     (_row(LONG_CALL.contract_ticker, minutes=1, volume=9000, oi=1, state="STALE_PRIOR_SESSION"),
                      "DAY_VOLUME_UNKNOWN"),
                     (_row(LONG_CALL.contract_ticker, minutes=3, volume=9000, oi=1), "STREAM_NEWER")):
        assert shadow.o1_merged_source(source, row, CUTOFF) == (None, why)


def test_o1_rule_on_a_row_without_an_event():
    policy = o1_liquidity_floor_policy()
    assert shadow.o1_row_rule(_row(BROAD_CALL, minutes=3, volume=9000, oi=1000), CUTOFF, policy) == (True, ())
    assert shadow.o1_row_rule(_row(BROAD_CALL, minutes=30, volume=9000, oi=1000), CUTOFF, policy) == (
        False, ("ACTIVITY_EXPIRED",))
    assert shadow.o1_row_rule(_row(BROAD_CALL, minutes=3, volume=9000, oi=0), CUTOFF, policy) == (
        False, ("POSITIVE_OPEN_INTEREST_REQUIRED",))
    assert shadow.o1_row_rule(_row(BROAD_CALL, minutes=3, volume=2999, oi=1000), CUTOFF, policy) == (
        False, ("PARTICIPATION_BELOW_BASELINE",))
    # The floor: ratio 4 on 50 contracts of open interest is O1's Nov 16 AAPL case.
    assert shadow.o1_row_rule(_row(BROAD_CALL, minutes=3, volume=200, oi=50), CUTOFF, policy) == (
        False, ("O1LF_OPEN_INTEREST_BELOW_POLICY", "O1LF_DAY_VOLUME_BELOW_POLICY"))


def test_o3_merge_replaces_day_volume_only_when_the_activity_is_newer():
    quote = O3_QUOTES[P340.instrument_id]
    merged, how = shadow.o3_merged_quote(quote, ROWS[6], CUTOFF - timedelta(minutes=60), CUTOFF)
    assert how == "ACTIVITY_NEWER" and (merged.day_volume, merged.open_interest) == (400, 800)
    assert (merged.bid, merged.ask, merged.market_time) == (quote.bid, quote.ask, quote.market_time)
    assert shadow.o3_merged_quote(quote, ROWS[6], CUTOFF - timedelta(minutes=1), CUTOFF) == (quote, "STREAM_NEWER")
    unseen = LegQuote(P340.instrument_id, quote.bid, quote.ask, quote.market_time, None, 800)
    assert shadow.o3_merged_quote(unseen, ROWS[6], None, CUTOFF)[1] == "ACTIVITY_ONLY"
    no_oi = {**ROWS[6], "open_interest": None}
    assert shadow.o3_merged_quote(quote, no_oi, None, CUTOFF)[0].open_interest == 800


# ---- OFF ------------------------------------------------------------------------------------------------------------

def test_off_reads_nothing_keeps_nothing_logs_nothing(monkeypatch, capsys):
    _stub_assembly(monkeypatch)
    _note()
    assert shadow._O3_NOTE["key"] is None
    result, cursor = _assemble(monkeypatch, None)
    assert cursor.statements == [] and shadow._STATE["key"] is None and shadow._STATE["document"] is None
    assert shadow.record_o1_o3_activity_shadow(cutoff=CUTOFF, emit=lambda *a: pytest.fail("OFF logged")) is None
    assert "O1_O3_ACTIVITY_SHADOW" not in capsys.readouterr().err
    # "OFF" and blank are OFF too; the assembly is the same object graph as unset.
    for value in ("OFF", " "):
        again, cursor = _assemble(monkeypatch, value)
        assert cursor.statements == []
        _same(result, again)


def test_off_assemble_o3_inputs_is_identical_and_notes_nothing(monkeypatch):
    import test_o3_producer_nov13 as o3

    from realtime.advanced_options_o3_producer import assemble_o3_inputs

    source = o3._source()
    stock_base, levels_base = o3._stock_factory(), o3._levels()
    stock_memo, levels_memo = {}, {}

    def build():
        return assemble_o3_inputs(
            contracts=o3.CONTRACTS, quotes=o3.QUOTES, marks=o3.MARKS, activity_sources=(source,),
            spot_by_underlying=o3.SPOTS, valuation_inputs=o3.VALUATION,
            stock_evidence=lambda u, w: stock_memo.setdefault((u, w), stock_base(u, w)),
            structural_levels=lambda u, s: levels_memo.setdefault(u, levels_base(u, s)),
            cohort_id=COHORT, matrix_id=MATRIX, session_date=o3.SESSION, cutoff=o3.CUTOFF, decision_at=o3.NOW,
            session_close=o3.NOW + timedelta(hours=4), batch_id=FLOW)

    off = build()
    assert len(off.records) == 1 and shadow._O3_NOTE["key"] is None
    monkeypatch.setenv(SETTING, "RECORD")
    recorded = build()
    assert recorded == off and recorded.records[0].document == off.records[0].document
    assert shadow._O3_NOTE["key"] == (str(COHORT), o3.CUTOFF.isoformat())
    assert shadow._O3_NOTE["inputs"]["contracts"] == o3.CONTRACTS
    assert shadow._O3_NOTE["inputs"]["spots"] == {"AAPL": Decimal("100")}


# ---- RECORD ---------------------------------------------------------------------------------------------------------

def test_record_leaves_every_lane_evidence_and_identity_as_off(monkeypatch):
    _stub_assembly(monkeypatch)
    off, _cursor = _assemble(monkeypatch, None)
    _note(monkeypatch)
    recorded, cursor = _assemble(monkeypatch, "RECORD")
    _same(off, recorded)
    assert recorded.status is loader.NativeInputPlanStatus.READY
    assert recorded.bundle.o1.invocations == off.bundle.o1.invocations and len(off.bundle.o1.invocations) == 3
    # The read ran on the assembly's cursor, in a savepoint under its own timeout, by RB5's stored batch ids.
    assert cursor.statements[0] == "SAVEPOINT os_activity_input" and cursor.statements[-1].startswith("RELEASE")
    selection_at = next(index for index, sql in enumerate(cursor.statements) if "option_activity_selections" in sql)
    assert cursor.params[selection_at][-1] == "OS_ACTIVITY_INPUT"
    assert not any(sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) for sql in cursor.statements)


def test_w2_on_merges_newer_rest_activity_before_o1_participation(monkeypatch):
    _stub_assembly(monkeypatch)
    monkeypatch.setenv(w2.REST_SETTING, "ON")
    monkeypatch.setenv(rb5.OS_ACTIVITY_INPUT_SETTING, "ON")
    monkeypatch.setenv(x5.SETTING, "RECORD")
    result, _cursor = _assemble(monkeypatch, "ON")
    sources = {
        invocation.event_id: invocation.source
        for invocation in result.bundle.o1.invocations
    }

    assert sources[E1].day_volume == 5000
    assert sources[E1].market_time == CUTOFF - timedelta(minutes=1)
    assert shadow.o1_participation(
        sources[E1],
        o1_liquidity_floor_policy(),
    )["pass"] is True
    assert sources[E1].snapshot_id == E1


def test_w2_on_binds_the_stored_selection_and_rows_into_o1_identity(monkeypatch):
    monkeypatch.setenv(SETTING, "ON")
    monkeypatch.setenv(w2.REST_SETTING, "ON")
    monkeypatch.setenv(rb5.OS_ACTIVITY_INPUT_SETTING, "ON")
    lane, identity = _o1_lane()
    shadow.attach_o1_o3_activity_shadow(_Cursor(), _plan(), lane)

    merged, applied_identity = shadow.apply_o1_rest_activity(lane, identity)
    bound = applied_identity[-1]
    assert merged.invocations[0].source.day_volume == 5000
    assert bound["contract"] == "o1-rest-activity-input-v1"
    assert bound["status"] == "OK"
    assert len(bound["selection"]["sha256"]) == 64
    assert {
        row[1] for row in bound["rows"]
    } == {
        invocation.source.contract_ticker
        for invocation in lane.invocations
    }
    assert all(len(row[2]) == 64 for row in bound["rows"])


def test_w2_on_keeps_event_precedence_when_rest_activity_is_not_newer(monkeypatch):
    _stub_assembly(monkeypatch)
    monkeypatch.setenv(w2.REST_SETTING, "ON")
    monkeypatch.setenv(rb5.OS_ACTIVITY_INPUT_SETTING, "ON")
    monkeypatch.setenv(x5.SETTING, "RECORD")
    stale = tuple(
        {**row, "latest_trade_at": CUTOFF - timedelta(minutes=3)}
        if row["contract_ticker"] == LONG_CALL.contract_ticker
        else row
        for row in ROWS
    )
    result, _cursor = _assemble(monkeypatch, "ON", cursor=_Cursor(rows=stale))
    source = next(
        invocation.source
        for invocation in result.bundle.o1.invocations
        if invocation.event_id == E1
    )

    assert source.day_volume == 2000
    assert source.market_time == CUTOFF - timedelta(minutes=2)


def test_record_counts_o1_and_o3_gains_bound_and_broad(monkeypatch):
    _stub_assembly(monkeypatch)
    _note(monkeypatch)
    _assemble(monkeypatch, "RECORD")
    result, ((event, line),) = _record()
    assert event == shadow.RECORD_EVENT
    assert result == {"status": "OK", "o1_gained": 1, "o1_lost": 1, "o1_needs_stream_promotion": 1,
                      "o3_gate_gained": 1, "o3_needs_stream_promotion": 1}
    assert (line["mode"], line["applied"], line["contract"], line["window_id"]) == (
        "RECORD", False, shadow.VERSION, "w-1")
    assert line["selection_consumer"] == "OS_ACTIVITY_INPUT" and line["manifest"]["batches"] == 3
    assert (line["activity_rows"], line["activity_rows_bound"], line["activity_rows_not_bound"]) == (9, 6, 3)
    assert isinstance(line["read_s"], float) and line["reads"] == 1 and line["assemblies"] == 1
    o1 = line["o1"]
    assert (o1["status"], o1["events"], o1["events_with_activity_row"], o1["events_failed"]) == ("OK", 3, 3, 0)
    assert o1["merge"] == {"ACTIVITY_NEWER": 2, "STREAM_NEWER": 1}
    assert o1["stream"] == {"v1_detected": 2, "pass": 2} and o1["merged"] == {"v1_detected": 2, "pass": 2}
    assert (o1["gained"], o1["lost"]) == (1, 1)
    assert o1["bound"] == {"gained": 1, "lost": 1} and o1["not_bound"] == {"gained": 0, "lost": 0}
    gained, lost = sorted(o1["examples"], key=lambda row: row["change"])
    assert (gained["change"], gained["event_id"], gained["contract"]) == ("GAINED", str(E1), LONG_CALL.contract_ticker)
    assert gained["stream"]["ratio"] == 2.0 and gained["merged"]["ratio"] == 5.0 and gained["merged"]["pass"]
    assert gained["how"] == "ACTIVITY_NEWER" and gained["activity_age_s"] == 60.0 and gained["marked"] is True
    assert (lost["change"], lost["contract"], lost["merged"]["ratio"]) == ("LOST", LONG_PUT.contract_ticker, 2.5)
    assert o1["rows_without_event"] == {"evaluated": 6, "pass_bound": 1, "pass_not_bound": 1}
    assert o1["rows_without_event_reasons"] == {"ACTIVITY_EXPIRED": 1, "PARTICIPATION_BELOW_BASELINE": 3}
    ((no_event,),) = (o1["no_flow_event"],)
    assert (no_event["contract"], no_event["ratio"], no_event["marked"], no_event["reason"]) == (
        NARROW_CALL.contract_ticker, 6.0, False, shadow.NO_FLOW_EVENT)
    ((missed,),) = (o1["needs_stream_promotion"],)
    assert (missed["contract"], missed["ratio"], missed["last_trade_age_s"], missed["reason"]) == (
        BROAD_CALL, 9.0, 180.0, shadow.NOT_BOUND)
    assert (o1["no_flow_event_count"], o1["needs_stream_promotion_count"]) == (1, 1)
    o3 = line["o3"]
    assert (o3["status"], o3["contracts"], o3["pairs"], o3["legs_with_activity_row"]) == ("OK", 4, 2, 2)
    assert o3["merge"] == {"ACTIVITY_NEWER": 1, "STREAM_NEWER": 1}
    assert o3["leg_gate"] == {"stream_pass": 1, "merged_pass": 2, "gained": 1, "lost": 0}
    assert o3["priced"] == {"stream": 1, "merged": 2, "gained": 1, "lost": 0}
    assert o3["priced_reasons_stream"] == {"O3_LEG_ACTIVITY_BELOW_POLICY": 1} and o3["priced_reasons_merged"] == {}
    assert o3["selected"] == {"stream": 1, "merged": 2, "gained": 1, "lost": 0}
    assert o3["bound"] == {"pairs": 2, "gate_gained": 1} and o3["broad"] == {"pairs": 1, "gate_pass": 1}
    ((example,),) = (o3["examples"],)
    assert (example["short"], example["long"]) == (P340.contract_ticker, P335.contract_ticker)
    assert example["priced"] == {"stream": "O3_LEG_ACTIVITY_BELOW_POLICY", "merged": "BUILT"}
    assert example["legs_stream"][P340.contract_ticker] == [30, 800]
    assert example["legs_merged"][P340.contract_ticker] == [400, 800]
    ((promotion,),) = (o3["needs_stream_promotion"],)
    assert (promotion["short"], promotion["long"], promotion["not_bound"], promotion["reason"]) == (
        P335.contract_ticker, BROAD_PUT, [BROAD_PUT], shadow.NOT_BOUND)
    # The window's state is cleared after its line; nothing carries to the next window.
    assert shadow._STATE["key"] is None and shadow._O3_NOTE["key"] is None
    assert len(json.dumps(line, default=str)) < shadow.LINE_BYTE_LIMIT


def test_three_assemblies_read_once_and_see_the_same_rows(monkeypatch):
    _stub_assembly(monkeypatch)
    _note(monkeypatch)
    cursor = _Cursor()
    first, _ = _assemble(monkeypatch, "RECORD", cursor=cursor)
    after_first = list(cursor.statements)
    read = shadow._STATE["read"]
    second, _ = _assemble(monkeypatch, "RECORD", cursor=cursor)
    third, _ = _assemble(monkeypatch, "RECORD", cursor=_Cursor(rows=()))   # another transaction, other rows visible
    assert cursor.statements == after_first and shadow._STATE["read"] is read
    _same(first, second)
    _same(second, third)
    result, ((_event, line),) = _record()
    assert (line["reads"], line["assemblies"], line["activity_rows"]) == (1, 3, 9)
    assert result["o1_gained"] == 1 and result["o3_gate_gained"] == 1
    # The next window (another cutoff) reads again.
    later = _plan(cutoff=CUTOFF + timedelta(minutes=5))
    cursor = _Cursor()
    _assemble(monkeypatch, "RECORD", cursor=cursor, plan=later)
    assert any("DISTINCT ON" in sql for sql in cursor.statements) and shadow._STATE["reads"] == 1


@pytest.mark.parametrize("cursor,status", [
    (lambda: _Cursor(fail=True), "READ_FAILED:RuntimeError"),
    (lambda: _Cursor(head=NOT_PINNED), "NOT_PINNED"),
    (lambda: _Cursor(head=(0, None, None)), "NO_BATCH"),
    (lambda: _Cursor(head=(3, 4, CUTOFF - timedelta(minutes=16))), "STALE"),
])
def test_an_unusable_read_is_a_status_with_no_effect(monkeypatch, cursor, status):
    _stub_assembly(monkeypatch)
    off, _ = _assemble(monkeypatch, None)
    _note(monkeypatch)
    given = cursor()
    recorded, _ = _assemble(monkeypatch, "RECORD", cursor=given)
    _same(off, recorded)
    result, ((_event, line),) = _record()
    assert line["status"] == status and line["activity_rows"] == 0
    assert (line["o1"]["events"], line["o1"]["gained"], line["o1"]["lost"]) == (3, 0, 0)
    assert line["o1"]["merge"] == {"NO_ACTIVITY_ROW": 3} and line["o1"]["needs_stream_promotion_count"] == 0
    assert line["o3"]["leg_gate"]["gained"] == 0 and line["o3"]["broad"] == {"pairs": 0, "gate_pass": 0}
    assert result["status"] == status
    if status.startswith("READ_FAILED"):
        assert "does not exist" in line["error"]
        assert given.statements[-2:] == ["ROLLBACK TO SAVEPOINT os_activity_input",
                                         "RELEASE SAVEPOINT os_activity_input"]
    if status == "NOT_PINNED":
        assert line["os_activity_input"] == "OFF"     # RB5 OFF stores no selection, and the shadow stores none


def test_a_broken_rule_or_plan_is_a_reason_never_an_error(monkeypatch):
    _stub_assembly(monkeypatch)
    off, _ = _assemble(monkeypatch, None)
    _note(monkeypatch)

    def broken(*_args, **_kwargs):
        raise RuntimeError("rule")

    monkeypatch.setattr(shadow, "o1_participation", broken)
    recorded, _ = _assemble(monkeypatch, "RECORD")
    _same(off, recorded)
    _result, ((_event, line),) = _record()
    assert line["status"] == "OK" and line["o1"]["status"] == "FAILED:RuntimeError" and line["o3"]["status"] == "OK"
    # Without O3 producer inputs for the cutoff (REALTIME_V3_O3_INPUTS not ON) the O3 part says so.
    monkeypatch.undo()
    _stub_assembly(monkeypatch)
    _assemble(monkeypatch, "RECORD")
    _result, ((_event, line),) = _record()
    assert line["o3"] == {"status": "NO_PRODUCER_INPUTS"} and line["o1"]["gained"] == 1
    # A plan the shadow cannot read at all: the hook still returns, and the line names the failure.
    monkeypatch.setenv(SETTING, "RECORD")
    shadow.attach_o1_o3_activity_shadow(_Cursor(), SimpleNamespace(cutoff=CUTOFF), AdvancedOptionsLaneInputs())
    _result, ((_event, line),) = _record()
    assert line["status"] == "FAILED:AttributeError"
    # No assembly kept for the cutoff: NO_ASSEMBLY.
    _result, ((_event, line),) = _record()
    assert line["status"] == "NO_ASSEMBLY" and (line["reads"], line["assemblies"]) == (0, 0)


def test_a_blocked_o1_lane_is_named_and_rows_are_still_measured(monkeypatch):
    monkeypatch.setenv(SETTING, "RECORD")
    blocked = AdvancedOptionsLaneInputs(blocked_reason_codes=("O1_X",))
    shadow.attach_o1_o3_activity_shadow(_Cursor(), _plan(), blocked)
    _result, ((_event, line),) = _record()
    o1 = line["o1"]
    assert (o1["status"], o1["lane_reasons"], o1["events"]) == ("LANE_BLOCKED", ["O1_X"], 0)
    # Without events every row is measured on its own: the three event contracts now count as rows too.
    assert o1["rows_without_event"]["evaluated"] == 9 and o1["needs_stream_promotion_count"] == 1


def test_a_heavy_window_stays_under_the_line_limit(monkeypatch, capsys):
    monkeypatch.setenv(SETTING, "RECORD")
    rows = tuple(_row(f"O:AAPL261120C00{400 + index:03d}000", minutes=2, volume=9000, oi=1000) for index in range(400))
    shadow.attach_o1_o3_activity_shadow(_Cursor(rows=rows), _plan(), _o1_lane()[0])
    capsys.readouterr()
    assert shadow.record_o1_o3_activity_shadow(cutoff=CUTOFF)["o1_needs_stream_promotion"] == 400
    (text,) = [line for line in capsys.readouterr().err.splitlines() if line.startswith(shadow.RECORD_EVENT)]
    assert len(text.encode("utf-8")) < shadow.LINE_BYTE_LIMIT
    line = json.loads(text.split(" ", 1)[1])
    assert line["o1"]["needs_stream_promotion_count"] == 400 and len(line["o1"]["needs_stream_promotion"]) == 10
    # Over the limit the example lists go first; the counts stay.
    monkeypatch.setattr(shadow, "LINE_BYTE_LIMIT", 2_000)
    shadow._emit(shadow.RECORD_EVENT, line)
    (text,) = capsys.readouterr().err.strip().splitlines()
    document = json.loads(text.split(" ", 1)[1])
    assert document["truncated"] is True and document["o1"]["needs_stream_promotion"] == []
    assert document["o1"]["needs_stream_promotion_count"] == 400 and len(text) < 2_000
