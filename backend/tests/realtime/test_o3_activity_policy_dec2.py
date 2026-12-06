"""G106 W2 / W5 (r204, Dec 2 2026): O1 / O3 on the REST activity rows and W1's REST cutoff marks, and the O3 entry-DTE
review, RECORD only (REALTIME_V3_O1_O3_REST_ACTIVITY, REALTIME_V3_O3_DTE_REVIEW), plus the shadow's ON for O3 (built,
refused at start).

The O3 cases reuse the R44 producer fixture (a 97/96 put credit vertical, 28 DTE, real trend evidence, real decision,
real `assess_o3_credit`). Nothing here calls a provider or a database: reads are fake cursors and fake pins."""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

import realtime.advanced_options_o1_o3_activity_shadow as shadow
import realtime.advanced_options_o3_activity_policy as policy_module
import realtime.options_rest_cutoff_quotes as x5
from realtime.advanced_options_o3_activity_policy import (
    REST_EVENT,
    REST_SETTING,
    REVIEW_EVENT,
    REVIEW_SETTING,
    ActivityPlan,
    RecordMode,
    ReviewRequest,
    WouldSelect,
    activity_plan,
    dte_review_mode,
    o1_rest_gains,
    only_dte,
    policy_from_document,
    prepare_o3_activity_policy,
    read_producer_activity_cursor,
    record_o3_activity_policy,
    rest_activity_mode,
    rest_activity_sources,
)
from realtime.advanced_options_o3_inputs import LegQuote, O3InputPolicy, WatchedContract
from realtime.advanced_options_o3_producer import LegMark, ValuationInput, _o3_activity_inputs, assemble_o3_inputs
from test_o3_producer_nov13 import (
    CONTRACTS,
    CUTOFF,
    EXPIRY,
    LONG,
    MARKS,
    NOW,
    QUOTES,
    SESSION,
    SHORT,
    SPOTS,
    VALUATION,
    _levels,
    _source,
    _stock_factory,
)

UTC = timezone.utc
SHADOW = shadow.SETTING
RB5 = "REALTIME_V3_OS_ACTIVITY_INPUT"
SECURITY = _source().security_id
COHORT, MATRIX, BATCH = uuid4(), uuid4(), uuid4()


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for key in (REST_SETTING, REVIEW_SETTING, SHADOW, RB5):
        monkeypatch.delenv(key, raising=False)
    policy_module._WINDOW.update(key=None, producer=None, pin=None, pin_status=None, pin_reads=0, shadow=None)
    yield
    policy_module._WINDOW.update(key=None, producer=None, pin=None, pin_status=None, pin_reads=0, shadow=None)


def _policy(**changes):
    document = dict(policy_module.load_policy().document)
    document.update(changes)
    return policy_from_document(document)


def _reference(contract_id=SHORT.contract_id, open_interest=200):
    return SimpleNamespace(contract_id=contract_id, open_interest=open_interest,
                           settlement_session=SESSION - timedelta(days=1), observed_at=NOW - timedelta(hours=6),
                           known_at=NOW - timedelta(hours=6))


def _activity_row(contract=SHORT, *, minutes=2, volume=600, state="SNAPSHOT", oi=150):
    return {"contract_ticker": contract.contract_ticker, "underlying": contract.underlying,
            "contract_type": "put" if contract.call_put == "P" else "call", "batch_sequence": 7,
            "coverage_state": "COMPLETE", "latest_trade_at": CUTOFF - timedelta(minutes=minutes),
            "window_30m_volume": 40, "window_30m_premium": Decimal("4000"), "day_volume": volume,
            "day_volume_state": state, "open_interest": oi, "sources": ["BROAD"], "capabilities": [],
            "day_volume_observed_at": CUTOFF - timedelta(minutes=1)}


def _rest_sources(rows=None, *, o1=(), reference=None, contracts=CONTRACTS):
    rows = {SHORT.contract_ticker: _activity_row()} if rows is None else rows
    return rest_activity_sources(
        rows, contracts=contracts, o1_sources=o1,
        reference_oi={SHORT.contract_id: _reference()} if reference is None else reference,
        securities={"AAPL": SimpleNamespace(security_id=SECURITY)}, session_date=SESSION, cutoff=CUTOFF,
        matrix_id=uuid4(), manifest_sha256="m" * 64, policy=policy_module.load_policy())


def _assemble(*, sources=(), review=None, contracts=CONTRACTS, quotes=QUOTES, marks=MARKS, valuation=VALUATION,
              levels=None):
    return assemble_o3_inputs(
        contracts=contracts, quotes=quotes, marks=marks, activity_sources=sources, spot_by_underlying=SPOTS,
        valuation_inputs=valuation, stock_evidence=_stock_factory(), structural_levels=levels or _levels(),
        cohort_id=COHORT, matrix_id=MATRIX, session_date=SESSION, cutoff=CUTOFF, decision_at=NOW,
        session_close=NOW + timedelta(hours=4), batch_id=BATCH, review=review,
    )


def _request(names, *, rest=(), policy=None, **changes):
    policy = policy or policy_module.load_policy()
    variants = tuple(variant for variant in policy.variants if variant.name in names)
    return ReviewRequest(variants=variants, policy=policy, rest_sources=tuple(rest), **changes)


def _records(build):
    return [(record.parts.candidate.identity_sha256, record.parts.event_id) for record in build.records]


# ---- switches and policy -------------------------------------------------------------------------------------------

@pytest.mark.parametrize("reader,setting", [(rest_activity_mode, REST_SETTING), (dte_review_mode, REVIEW_SETTING)])
def test_the_switches_parse_off_and_record_and_refuse_invalid_values(reader, setting):
    assert reader({}) is RecordMode.OFF and reader({setting: " "}) is RecordMode.OFF
    assert reader({setting: " record "}) is RecordMode.RECORD
    if setting == REST_SETTING:
        assert reader({setting: "ON"}) is RecordMode.ON
    else:
        with pytest.raises(ValueError, match="RECORD only"):
            reader({setting: "ON"})
    for raw in ("YES", "1", "RECORDED"):
        with pytest.raises(ValueError, match=setting):
            reader({setting: raw})


def test_the_start_check_needs_the_shadow_and_rb5_for_w2_and_nothing_for_w5():
    assert prepare_o3_activity_policy({}) == (RecordMode.OFF, RecordMode.OFF)
    assert prepare_o3_activity_policy({REVIEW_SETTING: "RECORD"}) == (RecordMode.OFF, RecordMode.RECORD)
    with pytest.raises(ValueError, match=SHADOW):
        prepare_o3_activity_policy({REST_SETTING: "RECORD", RB5: "ON"})
    with pytest.raises(ValueError, match=RB5):
        prepare_o3_activity_policy({REST_SETTING: "RECORD", SHADOW: "RECORD"})
    assert prepare_o3_activity_policy({REST_SETTING: "RECORD", SHADOW: "RECORD", RB5: "ON"})[0] is RecordMode.RECORD
    with pytest.raises(ValueError, match=SHADOW):
        prepare_o3_activity_policy({REST_SETTING: "ON", SHADOW: "RECORD", RB5: "ON", x5.SETTING: "RECORD"})
    with pytest.raises(ValueError, match=x5.SETTING):
        prepare_o3_activity_policy({REST_SETTING: "ON", SHADOW: "ON", RB5: "ON"})
    assert prepare_o3_activity_policy(
        {REST_SETTING: "ON", SHADOW: "ON", RB5: "ON", x5.SETTING: "RECORD"}
    )[0] is RecordMode.ON


def test_the_shadow_on_is_accepted_only_with_w2_on():
    assert shadow.o1_o3_activity_shadow_mode({SHADOW: "on"}) is shadow.O1O3ActivityShadowMode.ON
    assert shadow.o1_o3_activity_shadow_on({SHADOW: "ON"}) and not shadow.o1_o3_activity_shadow_on({SHADOW: "RECORD"})
    with pytest.raises(ValueError, match=REST_SETTING):
        shadow.prepare_o1_o3_activity_shadow({SHADOW: "ON"})
    assert shadow.prepare_o1_o3_activity_shadow(
        {SHADOW: "ON", REST_SETTING: "ON"}
    ) is shadow.O1O3ActivityShadowMode.ON


def test_the_window_service_runs_the_start_check_and_logs_the_setting():
    source = (Path(policy_module.__file__).parents[1] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    start = source.index("if kind is AdvancedOptionsProcessKind.WINDOW:")
    window = source[start:source.index("provider = None", start)]
    assert "o3_rest_activity, o3_dte_review = prepare_o3_activity_policy()" in window
    assert "log_o3_activity_policy_setting(o3_rest_activity, o3_dte_review)" in window
    lines = []
    policy_module.log_o3_activity_policy_setting(RecordMode.OFF, RecordMode.OFF, emit=lambda *a: lines.append(a))
    assert lines == []
    policy_module.log_o3_activity_policy_setting(RecordMode.OFF, RecordMode.RECORD, emit=lambda *a: lines.append(a))
    ((event, document),) = lines
    assert event == policy_module.SETTING_EVENT and document["dte_review"] == "RECORD" and document["applied"] is False
    lines.clear()
    policy_module.log_o3_activity_policy_setting(RecordMode.ON, RecordMode.OFF, emit=lambda *a: lines.append(a))
    assert lines[0][1]["rest_activity"] == "ON" and lines[0][1]["applied"] is True


def test_the_policy_is_record_only_and_validated():
    policy = policy_module.load_policy()
    assert policy.document["applied"] is False and policy.document["execution_permission"] is False
    assert [variant.name for variant in policy.variants if variant.switch == "REST"] == ["POLICY_O1_REST"]
    assert {variant.band for variant in policy.variants} == {(7, 30), (1, 6), (0, 0), (31, 45)}
    bad = dict(policy.document)
    for change in ({"applied": True}, {"variants": []},
                   {"variants": [{"name": "X", "minimum_dte": 7, "maximum_dte": 30, "sources": "O1", "switch": "REST"}]},
                   {"variants": [{"name": "X", "minimum_dte": 9, "maximum_dte": 3, "sources": "O1",
                                  "switch": "REVIEW"}]},
                   {"rest_source": {"precedence": "REST_FIRST", "maximum_trade_age_seconds": 1800}}):
        with pytest.raises(ValueError):
            policy_from_document({**bad, **change})


def test_the_producer_plan_is_none_when_everything_is_off():
    assert activity_plan({}) is None
    plan = activity_plan({REST_SETTING: "RECORD"})
    assert [variant.name for variant in plan.variants] == ["POLICY_O1_REST"] and plan.reads and not plan.on
    plan = activity_plan({REVIEW_SETTING: "RECORD"})
    assert "POLICY_O1_REST" not in [variant.name for variant in plan.variants] and plan.review_line
    plan = activity_plan({SHADOW: "ON"})
    assert plan.on and plan.variants == () and plan.reads


# ---- REST activity sources ------------------------------------------------------------------------------------------

def test_a_rest_source_carries_the_dated_prior_oi_and_passes_o1s_participation_rule():
    from options.dual_origin import detect_option_participation

    (source,), state = _rest_sources()
    assert state["built"] == 1 and state["detected"] == 1
    assert source.contract_id == SHORT.contract_id and source.contract_type == "PUT"
    assert source.open_interest == 200            # the reference state's, never the activity row's 150
    assert source.oi_settlement_session == SESSION - timedelta(days=1)
    assert source.day_volume == 600 and source.market_time == CUTOFF - timedelta(minutes=2)
    assert source.received_at <= CUTOFF
    assert detect_option_participation(source, market_cutoff=CUTOFF, decision_at=NOW).disposition == "DETECTED"


def test_rest_sources_leave_out_what_o1_or_the_row_rule_cannot_stand_behind():
    rows = {SHORT.contract_ticker: _activity_row(), LONG.contract_ticker: _activity_row(LONG)}
    built, state = _rest_sources(rows, o1=(_source(),))           # SHORT has an O1 event source: O1 first
    assert built == () and state["left_out"] == {"DATED_OPEN_INTEREST_UNAVAILABLE": 1, "O1_EVENT_SOURCE": 1}
    for row, reason in ((_activity_row(state="STALE_PRIOR_SESSION"), "DAY_VOLUME_UNKNOWN"),
                        (_activity_row(minutes=-1), "TRADE_AFTER_CUTOFF"),
                        (_activity_row(minutes=31), "TRADE_OLDER_THAN_POLICY"),
                        ({**_activity_row(), "latest_trade_at": None}, "NO_TRADE")):
        built, state = _rest_sources({SHORT.contract_ticker: row})
        assert built == () and state["left_out"][reason] == 1
    built, state = _rest_sources(reference={})
    assert built == () and state["left_out"]["DATED_OPEN_INTEREST_UNAVAILABLE"] == 1
    built, state = _rest_sources(rows={})
    assert built == () and state["left_out"] == {"NO_ACTIVITY_ROW": 2}


def test_a_rest_source_below_the_ratio_is_built_but_not_detected():
    _built, state = _rest_sources({SHORT.contract_ticker: _activity_row(volume=300)})
    assert state["built"] == 1 and state["detected"] == 0


# ---- W2: O3 at its own DTE with REST sources --------------------------------------------------------------------------

def test_off_is_today_and_record_changes_no_record_count_or_reason():
    today = _assemble(sources=(_source(),))
    assert today.review is None and len(today.records) == 1
    rest, _state = _rest_sources()
    recorded = _assemble(sources=(_source(),), review=_request({"POLICY_O1_REST", "D1_6_O1"}, rest=rest))
    assert _records(recorded) == _records(today)
    assert recorded.rejections == today.rejections and recorded.outcomes == today.outcomes
    assert recorded.candidates_considered == today.candidates_considered
    assert recorded.review["status"] == "RECORDED"


def test_a_rest_source_gives_o3_its_activity_source_and_a_would_select_candidate():
    rest, _state = _rest_sources()
    build = _assemble(sources=(), review=_request({"POLICY_O1_REST"}, rest=rest))
    assert build.records == ()                                   # today: no O1 source, nothing stored
    assert dict(build.rejections)["O3_DATED_ACTIVITY_SOURCE_UNAVAILABLE"] >= 1
    review = build.review
    (variant,) = review["variants"]
    assert variant["name"] == "POLICY_O1_REST" and variant["totals"]["would_select"] == 1
    assert variant["totals"]["source_REST"] == 1 and variant["totals"]["in_policy"] == 1
    assert variant["stages"].get("no_activity_source", 0) == 0
    (item,) = review["items"]
    assert item["source"] == "REST" and item["kind"] == "RECORD" and item["dte"] == 28
    assert item["activity"] == SHORT.contract_ticker and item["ratio"] == 3.0
    assert item["short_instrument"] == SHORT.instrument_id and item["long_instrument"] == LONG.instrument_id


def test_a_rest_source_below_the_ratio_does_not_confirm_the_direction():
    rest, _state = _rest_sources({SHORT.contract_ticker: _activity_row(volume=300)})
    build = _assemble(sources=(), review=_request({"POLICY_O1_REST"}, rest=rest))
    (variant,) = build.review["variants"]
    assert variant["totals"].get("would_select", 0) == 0 and variant["screen"] == {"PARTICIPATION_NOT_DETECTED": 1}


def test_o1_keeps_precedence_per_pair_so_no_today_decision_changes():
    # LONG's REST source has the higher ratio (10 vs 3): with an O1 event source on SHORT the pair still judges with it.
    rest, _state = _rest_sources({LONG.contract_ticker: _activity_row(LONG, volume=2000)},
                                 reference={LONG.contract_id: _reference(LONG.contract_id)})
    assert len(rest) == 1 and policy_module.is_rest_source(rest[0]) and not policy_module.is_rest_source(_source())
    today = _assemble(sources=(_source(),))
    build = _assemble(sources=(_source(),), review=_request({"POLICY_O1_REST"}, rest=rest))
    (item,) = build.review["items"]
    assert item["source"] == "O1" and item["activity"] == SHORT.contract_ticker
    on = _assemble(sources=(_source(), *rest))                   # the shadow ON: same record as today
    assert _records(on) == _records(today)
    assert [record.activity_contract_id for record in on.records] == [SHORT.contract_id]
    assert policy_module.prefer_o1(rest) == list(rest) and policy_module.prefer_o1([]) == []


# ---- W5: DTE bands ----------------------------------------------------------------------------------------------------

NEAR = SESSION + timedelta(days=3)


def _near(instrument_id, contract_id, strike):
    return WatchedContract(instrument_id=instrument_id, contract_id=contract_id, catalog_version_id=contract_id + 1000,
                           contract_ticker=f"O:AAPL260921P{int(Decimal(strike) * 1000):08d}", underlying="AAPL",
                           call_put="P", strike=Decimal(strike), expiration=NEAR, multiplier=100)


NEAR_SHORT, NEAR_LONG = _near(21, 201, "97"), _near(22, 202, "96")


def _near_inputs():
    def mark(contract, bid, ask):
        bid, ask = Decimal(bid), Decimal(ask)
        return LegMark(evidence_id=uuid4(), instrument_id=contract.instrument_id, bid=bid, ask=ask,
                       mark=(bid + ask) / 2, market_time=CUTOFF - timedelta(minutes=1),
                       observed_time=CUTOFF - timedelta(seconds=55), payload_sha256="d" * 64)

    marks = {**MARKS, NEAR_SHORT.instrument_id: mark(NEAR_SHORT, "0.60", "0.66"),
             NEAR_LONG.instrument_id: mark(NEAR_LONG, "0.30", "0.34")}
    quotes = {**QUOTES, **{row.instrument_id: LegQuote(row.instrument_id, marks[row.instrument_id].bid,
                                                       marks[row.instrument_id].ask,
                                                       marks[row.instrument_id].market_time, 900, 1000)
                           for row in (NEAR_SHORT, NEAR_LONG)}}
    valuation = {**VALUATION, ("AAPL", NEAR): ValuationInput(Decimal("0.04"), Decimal("0.005"), "bsm-v1")}
    source = _source(NEAR_SHORT, expiration_date=NEAR, expiration_cutoff=NOW + timedelta(days=3))
    return (*CONTRACTS, NEAR_SHORT, NEAR_LONG), quotes, marks, valuation, source


def test_a_pair_outside_o3s_dte_whose_only_failure_is_the_dte_check_is_would_select_for_its_band():
    contracts, quotes, marks, valuation, source = _near_inputs()
    build = _assemble(sources=(source,), contracts=contracts, quotes=quotes, marks=marks, valuation=valuation,
                      review=_request({"D1_6_O1", "D0_O1", "POLICY_O1_REST"}))
    assert build.records == ()                                   # O3 itself refuses a 3 DTE entry
    variants = {variant["name"]: variant for variant in build.review["variants"]}
    near = variants["D1_6_O1"]
    assert near["totals"]["would_select"] == 1 and near["totals"]["out_of_band"] == 1
    assert variants["D0_O1"]["totals"].get("would_select", 0) == 0
    assert variants["POLICY_O1_REST"]["totals"].get("would_select", 0) == 0   # no source on the 28 DTE legs
    (item,) = build.review["items"]
    assert item["kind"] == "OUT_OF_BAND_DTE" and item["dte"] == 3 and item["variant"] == "D1_6_O1"
    assert build.review["watched_dte"]["P"] == {"1-6": 2, "7-30": 2}


def test_only_the_dte_reason_makes_an_out_of_band_pass():
    assert only_dte(("O3_ASSESSMENT:O3 entry DTE is outside policy",))
    assert not only_dte(("O3_ASSESSMENT:O3 entry DTE is outside policy", "O3_LEG_MARK_STALE"))
    assert not only_dte(()) and not only_dte(WouldSelect(("x",)))


def test_a_spent_budget_is_said_and_never_raises():
    rest, _state = _rest_sources()
    ticks = iter(range(10_000))
    policy = _policy(budget_ms=1)
    build = assemble_o3_inputs(
        contracts=CONTRACTS, quotes=QUOTES, marks=MARKS, activity_sources=(), spot_by_underlying=SPOTS,
        valuation_inputs=VALUATION, stock_evidence=_stock_factory(), structural_levels=_levels(),
        cohort_id=uuid4(), matrix_id=uuid4(), session_date=SESSION, cutoff=CUTOFF, decision_at=NOW,
        session_close=NOW + timedelta(hours=4), batch_id=uuid4(), clock=lambda: float(next(ticks)),
        review=_request({"POLICY_O1_REST", "D1_6_O1"}, rest=rest, policy=policy))
    statuses = [variant["status"] for variant in build.review["variants"]]
    assert statuses[-1] == "BUDGET_SPENT_BEFORE_START"


def test_a_failing_review_is_its_documents_reason():
    def boom(*_a, **_k):
        raise RuntimeError("savepoint")

    build = _assemble(sources=(_source(),), review=_request({"D1_6_O1"}, guard=boom))
    assert build.review["status"] == "RECORD_FAILED" and len(build.records) == 1


# ---- the shadow ON: O3's own pass takes the REST sources ---------------------------------------------------------------

def test_on_puts_the_rest_sources_into_o3s_own_pass(monkeypatch):
    rest, _state = _rest_sources()
    stored = []

    def read(cursor, **kwargs):
        stored.append(kwargs["stored_only"])
        return policy_module.ProducerActivity("OK", policy_module.KIND_STORED,
                                              {SHORT.contract_ticker: _activity_row()}, {"sha256": "m" * 64})

    monkeypatch.setattr(policy_module, "read_producer_activity_cursor", read)
    plan = SimpleNamespace(control_plane=SimpleNamespace(session_date=SESSION, cohort_id=uuid4()), cutoff=CUTOFF,
                           rolling_state=SimpleNamespace(state_id=uuid4()),
                           reference_state=SimpleNamespace(open_interest=(_reference(),)))
    securities = {"AAPL": SimpleNamespace(security_id=SECURITY)}
    on = ActivityPlan(policy=policy_module.load_policy(), on=True)
    pass_sources, review = _o3_activity_inputs(None, plan, on, contracts=CONTRACTS, sources=(), securities=securities,
                                               underlyings=["AAPL"])
    assert review is None and stored == [True] and len(pass_sources) == 1
    assert len(_assemble(sources=pass_sources).records) == 1   # O3 stores the candidate under ON
    record = ActivityPlan(policy=policy_module.load_policy(), variants=_request({"POLICY_O1_REST"}).variants,
                          rest_line=True)
    pass_sources, review = _o3_activity_inputs(None, plan, record, contracts=CONTRACTS, sources=(),
                                               securities=securities, underlyings=["AAPL"])
    assert pass_sources == () and stored == [True, False] and len(review.rest_sources) == 1
    assert review.rest_state["pass_sources"] == "O1" and review.activity["kind"] == "STORED"


def test_a_failed_read_leaves_the_pass_on_todays_sources(monkeypatch):
    def broken(*_a, **_k):
        raise RuntimeError("boom")

    monkeypatch.setattr(policy_module, "read_producer_activity_cursor", broken)
    plan = SimpleNamespace(control_plane=SimpleNamespace(session_date=SESSION, cohort_id=uuid4()), cutoff=CUTOFF)
    sources = (_source(),)
    pass_sources, review = _o3_activity_inputs(None, plan, ActivityPlan(policy=policy_module.load_policy(), on=True),
                                               contracts=CONTRACTS, sources=sources, securities={},
                                               underlyings=["AAPL"])
    assert pass_sources == sources and review is None


# ---- the producer's read ----------------------------------------------------------------------------------------------

class _Cursor:
    def __init__(self, *, stored=None, batches=(), fetch_to=None, rows=(), fail_on=None):
        self.stored, self.batches, self.fetch_to, self.rows, self.fail_on = stored, batches, fetch_to, rows, fail_on
        self.statements, self._next = [], None

    def execute(self, sql, params=None):
        self.statements.append(sql)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("statement timeout")
        if sql.startswith("SHOW"):
            self._next = [{"statement_timeout": "0"}]
        elif "FROM rt.option_activity_selections" in sql:
            self._next = [] if self.stored is None else [self.stored]
        elif "FROM rt.option_rest_trade_batches" in sql:
            self._next = [{"batch_ids": list(self.batches), "newest_sequence": len(self.batches) or None,
                           "newest_fetch_to": self.fetch_to}]
        elif "DISTINCT ON" in sql:
            self._next = list(self.rows)
        else:
            self._next = [{"x": 1}]

    def fetchone(self):
        return self._next[0] if self._next else None

    def fetchall(self):
        return list(self._next or ())


def test_the_producer_reads_the_stored_selection_when_it_exists():
    stored = {"batch_ids": ["b1"], "newest_sequence": 1, "newest_fetch_to": CUTOFF - timedelta(minutes=2),
              "freeze_at": CUTOFF - timedelta(seconds=5), "selected_at": CUTOFF}
    cursor = _Cursor(stored=stored, rows=[_activity_row()])
    read = read_producer_activity_cursor(cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=["AAPL"],
                                         cohort_id=uuid4())
    assert read.kind == "STORED" and read.usable and list(read.rows) == [SHORT.contract_ticker]
    assert not any("option_rest_trade_batches" in sql for sql in cursor.statements)


def test_before_rb5_pins_the_producer_reads_the_same_rule_unpinned_and_hashes_it_like_rb5():
    from realtime.contracts import canonical_sha256

    cursor = _Cursor(batches=["b1", "b2"], fetch_to=CUTOFF - timedelta(minutes=3), rows=[_activity_row()])
    read = read_producer_activity_cursor(cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=["AAPL"],
                                         cohort_id=uuid4())
    assert read.kind == "PRODUCER_UNPINNED" and read.usable and read.manifest["batches"] == 2
    assert read.manifest["sha256"] == canonical_sha256({"session_date": SESSION, "batch_ids": ["b1", "b2"]})
    assert not any(sql.startswith("INSERT") for sql in cursor.statements)        # never pins
    stored_only = read_producer_activity_cursor(_Cursor(), session_date=SESSION, cutoff=CUTOFF, underlyings=["AAPL"],
                                                cohort_id=uuid4(), stored_only=True)
    assert stored_only.status == "NOT_PINNED" and stored_only.kind == "STORED"


def test_an_unpinned_read_that_fails_rolls_back_its_savepoint_and_says_so():
    cursor = _Cursor(fail_on="FROM rt.option_rest_trade_batches")
    read = read_producer_activity_cursor(cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=["AAPL"],
                                         cohort_id=uuid4())
    assert read.status == "READ_FAILED:RuntimeError" and not read.usable
    assert any(sql.startswith("ROLLBACK TO SAVEPOINT o3_activity_policy_read") for sql in cursor.statements)
    stale = read_producer_activity_cursor(_Cursor(batches=["b1"], fetch_to=CUTOFF - timedelta(minutes=20)),
                                          session_date=SESSION, cutoff=CUTOFF, underlyings=["AAPL"], cohort_id=uuid4())
    assert stale.status == "STALE" and stale.rows == {}


# ---- W2: non-bound gains with W1 REST marks, the window's line ---------------------------------------------------------

K_NS = x5.to_ns(CUTOFF)


def _quote(ticker, age, *, bid="2.00", ask="2.10"):
    return {"contract_ticker": ticker, "status": "OK", "sip_timestamp_ns": K_NS - int(round(age * 1e9)),
            "bid": Decimal(bid), "ask": Decimal(ask), "bid_size": 3, "ask_size": 4, "bid_exchange": 301,
            "ask_exchange": 302, "quote_id": str(uuid4()), "received_at": CUTOFF + timedelta(seconds=3)}


BROAD_HOT = "O:AAPL260918C00105000"     # not bound, passes O1's rule, REST-marked (0.4 s)
BROAD_STALE = "O:AAPL260918C00106000"   # not bound, passes, quoted 9 s before K: no mark
BROAD_NONE = "O:AAPL260918C00107000"    # not bound, passes, never quoted
BOUND_HOT = SHORT.contract_ticker


def _o1_row(ticker, *, volume=6000, oi=1000):
    return {"contract_ticker": ticker, "underlying": "AAPL", "contract_type": "call",
            "latest_trade_at": CUTOFF - timedelta(minutes=3), "day_volume": volume, "day_volume_state": "SNAPSHOT",
            "open_interest": oi}


def _pin(monkeypatch, quotes, status="OK"):
    calls = []

    def pinned(cursor, **kwargs):
        calls.append(kwargs)
        rows = {row["contract_ticker"]: row for row in quotes}
        return x5.PinnedCutoffQuotes(status=status, selection_sha256="c" * 64, policy_sha256="p",
                                     freeze_at=CUTOFF + timedelta(seconds=9), contracts=tuple(rows), quotes=rows)

    monkeypatch.setattr(x5, "read_pinned_cutoff_quotes_cursor", pinned)
    return calls


def _window_plan(cohort):
    return SimpleNamespace(control_plane=SimpleNamespace(cohort_id=cohort, session_date=SESSION), cutoff=CUTOFF,
                           unmarked_instrument_ids=(LONG.instrument_id,),
                           rolling_state=SimpleNamespace(contract_volumes=()))


def test_o1_gains_count_non_bound_rows_once_w1_marks_them():
    from realtime.options_rest_cutoff_mark import load_policy as mark_policy, rest_marks_from_rows

    rows = {name: _o1_row(name) for name in (BROAD_HOT, BROAD_STALE, BROAD_NONE, BOUND_HOT)}
    rows["O:AAPL260918C00108000"] = _o1_row("O:AAPL260918C00108000", volume=100)   # below the ratio
    rest = rest_marks_from_rows({BROAD_HOT: _quote(BROAD_HOT, 0.4), BROAD_STALE: _quote(BROAD_STALE, 9)},
                                cutoff=CUTOFF, policy=mark_policy())
    counts, items = o1_rest_gains(rows, bound=frozenset({BOUND_HOT}), rest=rest, cutoff=CUTOFF, listed=5)
    assert counts["needs_stream_promotion"] == 3 and counts["gained"] == 1
    assert counts["quoted_not_marked"] == 1 and counts["not_quoted"] == 1
    assert counts["not_marked_reasons"] == {"NOT_QUOTED": 1, "REST_QUOTE_STALE": 1}
    (item,) = items
    assert item["contract"] == BROAD_HOT and item["age_s"] == 0.4


def test_off_reads_no_pin_and_writes_no_line(monkeypatch):
    calls = _pin(monkeypatch, [])
    plan = _window_plan(uuid4())
    policy_module.attach_rest_marks(object(), plan, rows={}, bound=frozenset(), marked=frozenset(), inputs=None,
                                    manifest=None, environ={})
    lines = []
    assert record_o3_activity_policy(cutoff=CUTOFF, environ={}, emit=lambda *a: lines.append(a)) is None
    assert calls == [] and lines == [] and policy_module._WINDOW["key"] is None


def test_record_reads_the_pin_once_and_writes_one_line_with_the_gains(monkeypatch):
    environ = {REST_SETTING: "RECORD"}
    calls = _pin(monkeypatch, [_quote(BROAD_HOT, 0.4), _quote(LONG.contract_ticker, 1.2, bid="0.85", ask="0.95")])
    cohort = uuid4()
    plan = _window_plan(cohort)
    rows = {name: _o1_row(name) for name in (BROAD_HOT, BROAD_NONE)}
    # The producer's would-select candidate: SHORT is stream-marked, LONG (unmarked at K) has a REST mark.
    producer = {"status": "RECORDED", "activity": {"kind": "PRODUCER_UNPINNED", "sha256": "s" * 64},
                "rest_sources": {"built": 1}, "variants": [{"name": "POLICY_O1_REST", "totals": {"would_select": 1}}],
                "items": [{"variant": "POLICY_O1_REST", "short": SHORT.contract_ticker, "long": LONG.contract_ticker,
                           "short_instrument": SHORT.instrument_id, "long_instrument": LONG.instrument_id}]}
    policy_module.note_producer(cohort, CUTOFF, producer)
    inputs = {"session_date": SESSION, "contracts": CONTRACTS, "quotes": QUOTES, "spots": {"AAPL": Decimal("100")},
              "policy": O3InputPolicy()}
    for _assembly in range(3):
        policy_module.attach_rest_marks(object(), plan, rows=rows, bound=frozenset({SHORT.contract_ticker,
                                                                                    LONG.contract_ticker}),
                                        marked=frozenset({SHORT.contract_ticker}), inputs=inputs,
                                        manifest={"sha256": "s" * 64}, environ=environ)
    assert len(calls) == 1                                       # read once, the first usable pin is kept
    lines = []
    result = record_o3_activity_policy(cutoff=CUTOFF, window_id="w-1", environ=environ,
                                       emit=lambda *a: lines.append(a))
    ((event, document),) = lines
    assert event == REST_EVENT and document["window_id"] == "w-1" and document["applied"] is False
    assert document["pin"]["status"] == "OK" and document["pin"]["marked"] == 2
    assert document["selection"] == {"producer_kind": "PRODUCER_UNPINNED", "producer_sha256": "s" * 64,
                                     "stored_sha256": "s" * 64, "match": True}
    assert document["o1"]["needs_stream_promotion"] == 2 and document["o1"]["gained"] == 1
    assert document["o3_candidates"]["candidates"] == 1 and document["o3_candidates"]["w1_marked"] == 1
    assert document["o3_candidates"]["with_rest_leg"] == 1
    assert "short_instrument" not in document["items"][0]
    assert result["o1_gained"] == 1 and policy_module._WINDOW["key"] is None


def test_an_unusable_pin_is_read_again_at_most_three_times_and_said(monkeypatch):
    environ = {REST_SETTING: "RECORD"}
    calls = _pin(monkeypatch, [], status="NOT_PINNED")
    plan = _window_plan(uuid4())
    for _assembly in range(5):
        policy_module.attach_rest_marks(object(), plan, rows={}, bound=frozenset(), marked=frozenset(), inputs=None,
                                        manifest=None, environ=environ)
    assert len(calls) == 3
    lines = []
    record_o3_activity_policy(cutoff=CUTOFF, environ=environ, emit=lambda *a: lines.append(a))
    ((_event, document),) = lines
    assert document["pin"]["status"] == "NOT_PINNED" and document["o1"]["gained"] == 0
    assert document["producer"] == {"status": "NO_PRODUCER_DOCUMENT"}


def test_o3_broad_pairs_price_once_their_non_bound_leg_has_a_rest_mark():
    from realtime.options_rest_cutoff_mark import load_policy as mark_policy, rest_marks_from_rows

    wing = "O:AAPL261016P00095000"                               # one strike below LONG (96), not bound
    rows = {wing: {**_o1_row(wing, volume=800, oi=900), "contract_type": "put"}}
    inputs = {"session_date": SESSION, "contracts": CONTRACTS, "quotes": QUOTES, "spots": {"AAPL": Decimal("100")},
              "policy": O3InputPolicy()}
    bound = frozenset(row.contract_ticker for row in CONTRACTS)
    unmarked = rest_marks_from_rows({}, cutoff=CUTOFF, policy=mark_policy())
    counts, _items = policy_module.o3_rest_gains(inputs, rows, bound=bound, rest=unmarked, cutoff=CUTOFF,
                                                 last_print={}, listed=5)
    assert counts["gate_pass"] == 1 and counts["legs_not_marked"] == 1 and counts["gained"] == 0
    marked = rest_marks_from_rows({wing: _quote(wing, 0.8, bid="0.55", ask="0.60")}, cutoff=CUTOFF,
                                  policy=mark_policy())
    counts, items = policy_module.o3_rest_gains(inputs, rows, bound=bound, rest=marked, cutoff=CUTOFF, last_print={},
                                                listed=5)
    assert counts["legs_rest_marked"] == 1 and counts["gained"] == 1
    assert items[0]["rest_legs"] == [wing] and items[0]["short"] == LONG.contract_ticker


def test_the_shadow_record_hook_writes_the_w2_line_first_and_is_unchanged_when_off(monkeypatch):
    order = []
    monkeypatch.setattr(policy_module, "record_o3_activity_policy",
                        lambda **kwargs: order.append(("w2", kwargs["environ"])))
    shadow.record_o1_o3_activity_shadow(cutoff=CUTOFF, window_id="w", environ={SHADOW: "RECORD"},
                                        emit=lambda event, document: order.append(event))
    assert order[0][0] == "w2" and order[1] == shadow.RECORD_EVENT
    order.clear()
    assert shadow.record_o1_o3_activity_shadow(cutoff=CUTOFF, environ={}, emit=lambda *a: order.append(a)) is None
    assert [item[0] for item in order] == ["w2"]                 # its own switch decides (OFF returns at once)


def test_the_review_line_hides_instrument_ids_and_stays_under_the_docker_limit():
    lines = []
    items = [{"variant": "D1_6_O1", "short": "S", "long": "L", "short_instrument": 1, "long_instrument": 2,
              "pad": "x" * 2000} for _ in range(30)]
    policy_module.emit_review_line({"status": "RECORDED", "items": items}, listed=3,
                                   emit=lambda *a: lines.append(a))
    ((event, document),) = lines
    assert event == REVIEW_EVENT and len(document["items"]) == 3 and "short_instrument" not in document["items"][0]
    rendered = policy_module.render_line(REVIEW_EVENT, {"items": items, "variants": [{"failed_reasons": {"a": 1}}]})
    assert len(rendered.encode("utf-8")) <= policy_module.LINE_BYTE_LIMIT and '"truncated":true' in rendered


def test_under_on_the_o1_only_walks_still_judge_with_o1_sources_alone():
    rest, _state = _rest_sources()
    policy = policy_module.load_policy()
    variants = tuple(variant for variant in policy.variants if variant.name in ("POLICY_O1_REST",))
    o1_variant = replace(variants[0], name="POLICY_O1", sources="O1", switch="REVIEW")
    request = ReviewRequest(variants=(*variants, o1_variant), policy=policy, rest_sources=rest, o1_sources=())
    build = _assemble(sources=tuple(rest), review=request)      # the pass itself judges with the REST source (ON)
    assert len(build.records) == 1
    variants_out = {variant["name"]: variant for variant in build.review["variants"]}
    assert variants_out["POLICY_O1_REST"]["totals"]["would_select"] == 1
    assert variants_out["POLICY_O1"]["totals"].get("would_select", 0) == 0
    assert variants_out["POLICY_O1"]["stages"]["no_activity_source"] == 1


def test_rb5bs_non_bound_contracts_can_feed_w1_as_promotion_requests():
    cohort = uuid4()
    assert policy_module.activity_promotion_requests(cohort, CUTOFF) == ((), {"status": "NO_RB5B_DOCUMENT"})
    shadow._STATE.update(key=(str(cohort), CUTOFF.isoformat()), document={"status": "OK", "o1": {
        "needs_stream_promotion": [{"contract": BROAD_HOT, "ratio": 6.0}]}, "o3": {"needs_stream_promotion": [
            {"short": "S", "long": "L", "not_bound": ["O:AAPL261016P00095000"]}]}})
    try:
        requests, state = policy_module.activity_promotion_requests(cohort, CUTOFF)
        assert x5.w2_activity_promotion_requests(
            cohort, CUTOFF, environ={REST_SETTING: "RECORD"}
        ) == ((), {"status": "OFF"})
        wired, wired_state = x5.w2_activity_promotion_requests(
            cohort, CUTOFF, environ={REST_SETTING: "ON"}
        )
    finally:
        shadow._STATE.update(key=None, read=None, reads=0, assemblies=0, document=None)
    assert state == {"status": "OK", "requests": 2}
    assert wired == requests and wired_state == state
    assert [(request.source, request.legs, request.ratio) for request in requests] == [
        ("ACTIVITY_PROMOTION", (BROAD_HOT,), 6.0), ("ACTIVITY_PROMOTION", ("O:AAPL261016P00095000",), None)]
    promoted = x5.build_promotion_set(
        wired,
        bound=(),
        cap=3,
        priority=(*x5.SOURCES, "ACTIVITY_PROMOTION"),
    )
    assert promoted.contracts == (BROAD_HOT, "O:AAPL261016P00095000")
