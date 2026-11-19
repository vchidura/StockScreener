"""G106 review RV-A (Nov 19): the OS expression refill (REALTIME_V3_OS_REFILL OFF / RECORD / ON), the flow20 strict
sub-verdict and the AL7 coverage record (both record only). Review: docs/g106/G106_DETECTOR_QUALITY_REVIEW_20261118.md
sections 3 and 4 (the synthetic cases below are its reproducer's).

OFF must be HEAD (38c890f, live r143) byte for byte: `rv_a_parity_scenarios` runs fixed inputs through both trees and the
HEAD output's hash is pinned here (the keys RV-A adds stripped first)."""
import json
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_native_adapters as adapters
import realtime.advanced_options_native_loader as loader
from realtime.advanced_options_native_adapters import AdvancedOSParticipationInvocation
from realtime.advanced_options_o1_gates import (
    AGGRESSOR_CONTRADICTION_POLICY,
    AGGRESSOR_SIDE_POLICY,
    O1_AGGRESSOR_COVERAGE_POLICY_SHA256,
    O1AggressorPrints,
    O1AggressorTally,
    O1GateMode,
    aggressor_coverage_record,
    aggressor_side_evidence,
    classify_aggressor,
    coverage_verdict,
    o1_aggressor_documents,
    o1_aggressor_side_policy,
    o1_gate_entry,
    o1_min_dte_policy,
)
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_os_participation import (
    FLOW20_STRICT_SHA256,
    OS_PARTICIPATION_POLICY_VERSION,
    OS_REFILL_MAX_TRIES,
    OS_REFILL_POLICY_SHA256,
    OS_REFILL_SETTING,
    Flow20Tally,
    OSParticipationLaneRecord,
    OSParticipationMode,
    OSParticipationPrint,
    OSRefillMode,
    contract_participation,
    evaluate_os_participation,
    flow20_record,
    os_participation_documents,
    os_participation_event_id,
    os_participation_policy,
    os_participation_policy_from,
    os_refill_mode,
)
from realtime.preflight import DetectorFamily
import rv_a_parity_scenarios as scenarios
from rv_a_parity_scenarios import CUTOFF, FLOOR, LADDER, SCENARIOS, put, signal

# HEAD (38c890f) output of rv_a_parity_scenarios (RV-A keys stripped): computed on the unmodified tree, Nov 19.
HEAD_PARITY_SHA256 = "c1409f4f8183e3367120f225b6cef526033157869bd2feeee584b806628ab01f"
# Existing policy hashes (unchanged by RV-A) and RV-A's own.
OS_V2_POLICY_SHA256 = "00cd2392eba84adbefb9b1e9ef5a348ba1576c1582d9cef21544e305f1e51d4b"
FLOW20_SHA256 = "db25ec3e43fd6062170d9b2ace9c0701aeb6e3e71462bfaf4073af70261858d0"
AGGRESSOR_V1_SHA256 = "df625f648b7ec9d4761cf834d160a9a4367ddc6aeaca21f1074dd0459d866fbb"
AGGRESSOR_V2_SHA256 = "a1867d1061111e0ed2e93031b72d37c346d12291f3aa53fd9083e0963587dc39"
RV_A_REFILL_SHA256 = "6ba00e316f384278b1de558893df17ee220792aca8a54b6403754984dc712b8b"
RV_A_FLOW20_STRICT_SHA256 = "01b8ffb83cfb517aaa248fa80ec6edd0b0789b7cee4b717c296b4cad5b74bf6f"
RV_A_COVERAGE_SHA256 = "cfc51fcd1df6209100a797c8d6562a5af0eba71ae67ca337a8971eb6f67ee312"

SETTINGS = (
    "REALTIME_V3_OS_PARTICIPATION", OS_REFILL_SETTING, "REALTIME_V3_OS_PARTICIPATION_CONFIRMATION",
    "REALTIME_V3_OS_PARTICIPATION_ALT_MIN_ASK_PREMIUM", "REALTIME_V3_OS_PARTICIPATION_ALT_MIN_ASK_SHARE_PCT",
    "REALTIME_V3_OS_PARTICIPATION_ALT_MIN_CLASSIFIED_VOLUME", "REALTIME_V3_OS_PARTICIPATION_FLOW20_MIN_NET_PREMIUM",
    "REALTIME_V3_OS_PARTICIPATION_FLOW20_MIN_IMBALANCE_PCT", "REALTIME_V3_OS_PARTICIPATION_FLOW20_MIN_CLASSIFIED_PREMIUM",
    "REALTIME_V3_O1_ZERO_DTE", "REALTIME_V3_O1_MIN_DTE", "REALTIME_V3_O1_AGGRESSOR_SIDE",
    "REALTIME_V3_O1_AGGRESSOR_MIN_DOMINANCE_PCT", "REALTIME_V3_O1_AGGRESSOR_MIN_SIDE_PREMIUM",
    "REALTIME_V3_O1_AGGRESSOR_POLICY", "REALTIME_V3_O1_LIQUIDITY_FLOOR", "REALTIME_V3_O1_DEBIT_VERTICAL",
    "REALTIME_V3_O1_LIQUIDITY_FLOOR_MIN_OPEN_INTEREST", "REALTIME_V3_O1_LIQUIDITY_FLOOR_MIN_DAY_VOLUME",
)
CACHED = (os_participation_policy, o1_liquidity_floor_policy, o1_aggressor_side_policy, o1_min_dte_policy)


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    for key in SETTINGS:
        monkeypatch.delenv(key, raising=False)
    for cached in CACHED:
        cached.cache_clear()
    yield
    for cached in CACHED:
        cached.cache_clear()


def _policy(basis="RATIO"):
    return os_participation_policy_from({"REALTIME_V3_OS_PARTICIPATION_CONFIRMATION": basis}, FLOOR)


def _evaluate(name, refill=OSRefillMode.OFF, basis="RATIO", flow=None, calls=None):
    scenario = SCENARIOS[name]
    calls = [] if calls is None else calls

    def packageable(ticker):
        calls.append(ticker)
        return ticker in scenario["packageable"]

    return evaluate_os_participation(signal(), contract_participation(scenario["prints"], CUTOFF), cutoff=CUTOFF,
                                     policy=_policy(basis), packageable=packageable, flow20=flow, refill=refill)


HIGH, LOW = put("NVDA", 175), put("NVDA", 172)  # the review's ratio-10 unmarked and ratio-6 packageable puts
BEARISH = Flow20Tally(Decimal(20000), Decimal(400000), Decimal(600000), 12)


# --- switch, hashes ------------------------------------------------------------------------------------------------------

def test_refill_switch_values_and_loud_failure():
    assert os_refill_mode({}) is OSRefillMode.OFF
    assert os_refill_mode({OS_REFILL_SETTING: "  "}) is OSRefillMode.OFF
    assert os_refill_mode({OS_REFILL_SETTING: " record "}) is OSRefillMode.RECORD
    assert os_refill_mode({OS_REFILL_SETTING: "On"}) is OSRefillMode.ON
    for bad in ("YES", "1", "RECORDED", "SHADOW", "TRUE"):
        with pytest.raises(ValueError, match=OS_REFILL_SETTING):
            os_refill_mode({OS_REFILL_SETTING: bad})


def test_window_service_refuses_to_start_with_an_invalid_refill_value(monkeypatch):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(OS_REFILL_SETTING, "MAYBE")
    with pytest.raises(ValueError, match=OS_REFILL_SETTING):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
    monkeypatch.setenv(OS_REFILL_SETTING, "RECORD")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])


def test_existing_hashes_unchanged_and_rv_a_hashes_pinned():
    policy = os_participation_policy()
    assert (policy.policy_sha256, policy.flow20_sha256) == (OS_V2_POLICY_SHA256, FLOW20_SHA256)
    assert policy.document["version"] == OS_PARTICIPATION_POLICY_VERSION
    assert (AGGRESSOR_SIDE_POLICY.sha256, AGGRESSOR_CONTRADICTION_POLICY.sha256) == (
        AGGRESSOR_V1_SHA256, AGGRESSOR_V2_SHA256)
    assert (OS_REFILL_POLICY_SHA256, FLOW20_STRICT_SHA256, O1_AGGRESSOR_COVERAGE_POLICY_SHA256) == (
        RV_A_REFILL_SHA256, RV_A_FLOW20_STRICT_SHA256, RV_A_COVERAGE_SHA256)


# --- OFF parity -----------------------------------------------------------------------------------------------------------

def test_off_is_head_byte_for_byte():
    """The fixed scenarios (every OS case x flow x RATIO/FLOW20, plus the AL7 documents) give HEAD's output once the
    record-only keys RV-A adds are stripped; the packageable calls (in order) are part of it."""
    os_out, o1_out = scenarios.os_outputs(), scenarios.o1_outputs()
    assert scenarios.digest(scenarios.strip_new(os_out, o1_out)) == HEAD_PARITY_SHA256
    explicit = scenarios.os_outputs(refill=OSRefillMode.OFF)
    assert scenarios.canonical(explicit) == scenarios.canonical(os_out)
    for key, value in os_out.items():
        if key.endswith(":lines"):
            assert all("refill" not in line for line in value)
        elif key.endswith(":window"):
            assert "refill" not in value
        else:
            assert len(value["calls"]) <= 2  # today's checks only: the confirmed and the alternative contract


def test_record_keeps_todays_outcome_for_every_scenario():
    off = scenarios.os_outputs()
    record = scenarios.os_outputs(refill=OSRefillMode.RECORD)
    for key, value in off.items():
        if key.endswith((":lines", ":window")):
            continue
        assert record[key]["outcome"] == value["outcome"], key
        assert record[key]["calls"][:len(set(value["calls"]))] == list(dict.fromkeys(value["calls"])), key


# --- the review's synthetic case and the refill ---------------------------------------------------------------------------

def test_review_case_record_shows_the_ratio_6_expression_and_on_returns_it():
    off = _evaluate("review_ratio10_unmarked")
    assert (off.confirmed_contract, off.packageable, off.refill) == (HIGH, False, None)  # today: the usable put missed
    record = _evaluate("review_ratio10_unmarked", OSRefillMode.RECORD)
    assert (record.confirmed_contract, record.packageable, record.best) == (HIGH, False, off.best)
    refill = record.refill
    assert (refill["mode"], refill["applied"], refill["basis"], refill["policy_sha256"]) == (
        "RECORD", False, "RATIO", OS_REFILL_POLICY_SHA256)
    assert (refill["evidence_contract"], refill["evidence_packageable"]) == (HIGH, False)
    expression = refill["expression"]
    assert (expression["status"], expression["contract"], expression["rank"], expression["packageable"]) == (
        "REFILLED", LOW, 2, True)
    assert (expression["found_missed"], expression["tried"], expression["ordered"], expression["ratio"]) == (
        True, 2, 2, 6.0)
    assert expression["losers"] == [{"contract": HIGH, "rank": 1, "reason": "NOT_PACKAGEABLE", "ratio": 10.0,
                                     "ask_premium": "50000"}]
    on = _evaluate("review_ratio10_unmarked", OSRefillMode.ON)
    assert (on.confirmed_contract, on.packageable, on.reasons) == (LOW, True, ())
    assert on.best == off.best and on.best["contract"] == HIGH  # the evidence stays the strongest confirming contract
    assert on.refill["applied"] is True


def test_refill_tries_at_most_five_per_pick():
    calls = []
    outcome = _evaluate("sixth_packageable", OSRefillMode.RECORD, calls=calls)
    expression = outcome.refill["expression"]
    assert (expression["status"], expression["contract"], expression["tried"], expression["not_tried"]) == (
        "BUDGET_EXHAUSTED", None, OS_REFILL_MAX_TRIES, 1)
    assert [row["rank"] for row in expression["losers"]] == [1, 2, 3, 4, 5]
    assert calls == [row.contract_ticker for row in LADDER[:5]]  # each contract once, never the sixth
    assert outcome.refill["packageable_checks"] == 5
    on = _evaluate("sixth_packageable", OSRefillMode.ON)
    assert (on.confirmed_contract, on.packageable) == (LADDER[0].contract_ticker, False)  # nothing found: today's
    short = _evaluate("none_packageable_short", OSRefillMode.RECORD).refill["expression"]
    assert (short["status"], short["tried"], short["not_tried"]) == ("NONE_PACKAGEABLE", 3, 0)
    third = _evaluate("third_packageable", OSRefillMode.RECORD).refill["expression"]
    assert (third["status"], third["rank"], third["contract"]) == ("REFILLED", 3, LADDER[2].contract_ticker)
    today = _evaluate("all_packageable", OSRefillMode.RECORD).refill["expression"]
    assert (today["status"], today["rank"], today["found_missed"], today["losers"]) == ("TODAY", 1, False, [])


def test_refill_on_the_flow20_pick_and_the_recorded_alternative():
    flow = _evaluate("third_packageable", OSRefillMode.RECORD, basis="FLOW20", flow=BEARISH)
    assert (flow.confirmed_contract, flow.packageable) == (LADDER[0].contract_ticker, False)  # largest ask premium
    assert flow.refill["basis"] == "FLOW20"
    assert (flow.refill["expression"]["status"], flow.refill["expression"]["rank"]) == ("REFILLED", 3)
    assert _evaluate("third_packageable", OSRefillMode.ON, basis="FLOW20", flow=BEARISH).confirmed_contract == (
        LADDER[2].contract_ticker)
    unconfirmed = _evaluate("third_packageable", OSRefillMode.RECORD, basis="FLOW20", flow=None)
    assert unconfirmed.refill["expression"]["status"] == "NOT_CONFIRMED" and not unconfirmed.confirmed
    alternative = _evaluate("below_baseline_alternative", OSRefillMode.RECORD)
    assert not alternative.confirmed and alternative.alternative_contract == put("NVDA", 149)  # ask premium 90k
    alt = alternative.refill["alternative"]
    assert (alt["status"], alt["contract"], alt["rank"], alt["evidence_contract"]) == (
        "REFILLED", put("NVDA", 148), 2, put("NVDA", 149))
    assert alternative.refill["expression"]["status"] == "NOT_CONFIRMED"
    on = _evaluate("below_baseline_alternative", OSRefillMode.ON)
    assert (on.alternative_contract, on.alternative_packageable, on.confirmed_contract) == (
        put("NVDA", 148), True, None)


def test_record_lines_and_window_count_what_today_missed(capsys):
    names = ("review_ratio10_unmarked", "third_packageable", "all_packageable", "sixth_packageable",
             "below_baseline_alternative", "no_prints")
    outcomes = tuple(replace(_evaluate(name, OSRefillMode.RECORD), signal=replace(signal(), signal_id=name))
                     for name in names)
    record = OSParticipationLaneRecord("OS2", OSParticipationMode.RECORD, _policy(), CUTOFF, outcomes=outcomes,
                                       refill_mode=OSRefillMode.RECORD)
    lines, window = os_participation_documents(record, {})
    assert [line["refill"]["expression"]["status"] for line in lines] == [
        "REFILLED", "REFILLED", "TODAY", "BUDGET_EXHAUSTED", "NOT_CONFIRMED", "NOT_CONFIRMED"]
    assert [line["v2"]["contract"] for line in lines] == [o.confirmed_contract for o in outcomes]  # today's contract
    refill = window["refill"]
    assert (refill["mode"], refill["applied"], refill["policy_sha256"], refill["maximum_tries_per_pick"]) == (
        "RECORD", False, OS_REFILL_POLICY_SHA256, 5)
    assert (refill["found_missed"], refill["alternative_found_missed"]) == (2, 1)
    assert refill["statuses"] == {"BUDGET_EXHAUSTED": 1, "NOT_CONFIRMED": 2, "REFILLED": 2, "TODAY": 1}
    from realtime.advanced_options_os_participation import log_os_participation

    log_os_participation(record, ())
    printed = capsys.readouterr().err.strip().splitlines()
    assert [line.split(" ", 1)[0] for line in printed] == ["OS_PARTICIPATION_RECORD"] * 6 + ["OS_PARTICIPATION_WINDOW"]
    assert json.loads(printed[0].split(" ", 1)[1])["refill"]["expression"]["contract"] == LOW
    assert json.loads(printed[-1].split(" ", 1)[1])["refill"]["found_missed"] == 2


# --- the loader --------------------------------------------------------------------------------------------------------

def _loader_inputs(monkeypatch):
    from test_os_participation import _lanes, _plan

    invocation, lanes = _lanes()
    sig = invocation.signal
    plan = _plan()
    strong, usable = f"O:{sig.underlyer}261120C00180000", f"O:{sig.underlyer}261120C00185000"
    prints = (
        OSParticipationPrint(strong, sig.underlyer, "C", plan.cutoff - timedelta(minutes=5), 10, Decimal("1000"),
                             "AT_OR_ABOVE_ASK", False, 3000, 300),   # ratio 10, no usable mark
        OSParticipationPrint(usable, sig.underlyer, "C", plan.cutoff - timedelta(minutes=6), 10, Decimal("1000"),
                             "AT_OR_ABOVE_ASK", False, 1800, 300),   # ratio 6, marked
    )
    contracts = {
        ticker: SimpleNamespace(instrument_id=9000 + n, contract_id=100 + n, catalog_version_id=7, contract_ticker=ticker,
                                call_put="C", strike=Decimal(strike), expiration=date(2026, 11, 20), multiplier=100)
        for n, (ticker, strike) in enumerate(((strong, "180"), (usable, "185")))
    }
    mark = SimpleNamespace(instrument_id=9001, bid=Decimal("1.0"), ask=Decimal("1.2"), mark=Decimal("1.1"),
                           market_time=plan.cutoff - timedelta(milliseconds=300), evidence_id=uuid5(NAMESPACE_URL, "m"))
    vertical = SimpleNamespace(by_ticker=contracts, marks={9001: mark})

    def inputs(cursor, plan, captured):
        return {"OS1": [(sig, False)], "OS2": []}, prints, vertical

    monkeypatch.setattr(loader, "_os_participation_inputs", inputs)
    monkeypatch.setattr(loader, "_packages_for_events", lambda cursor, **kwargs: {})
    return sig, lanes, plan, strong, usable


def _applier(monkeypatch):
    """One set of loader inputs; each call re-reads REALTIME_V3_OS_REFILL (as each window does)."""
    from test_os_participation import _Cursor

    sig, lanes, plan, strong, usable = _loader_inputs(monkeypatch)

    def apply(mode, refill=None):
        if refill is None:
            monkeypatch.delenv(OS_REFILL_SETTING, raising=False)
        else:
            monkeypatch.setenv(OS_REFILL_SETTING, refill)
        return loader._apply_os_participation(_Cursor(), plan, mode, lanes, {})

    return apply, sig, lanes, strong, usable


def test_loader_record_keeps_lanes_and_identities_and_records_the_refill(monkeypatch):
    apply, _sig, lanes, strong, usable = _applier(monkeypatch)
    (os1_off, id_off), _ = apply(OSParticipationMode.RECORD)
    (os1, identity), (os2, _) = apply(OSParticipationMode.RECORD, "RECORD")
    assert os1 == lanes[DetectorFamily.OS1][0] == os1_off and identity == id_off == ("os1-identity",)
    assert os1.record.refill_mode is OSRefillMode.RECORD and os2.record.refill_mode is OSRefillMode.RECORD
    assert os1_off.record.refill_mode is OSRefillMode.OFF and os1_off.record.outcomes[0].refill is None
    (outcome,) = os1.record.outcomes
    assert (outcome.confirmed_contract, outcome.packageable) == (strong, False)  # today's outcome
    assert (outcome.refill["expression"]["contract"], outcome.refill["expression"]["rank"]) == (usable, 2)
    assert os1_off.record.outcomes[0].confirmed_contract == strong
    with pytest.raises(ValueError, match=OS_REFILL_SETTING):
        apply(OSParticipationMode.RECORD, "SOMETIMES")


def test_loader_on_packages_the_expression_and_names_the_refill_in_the_identity(monkeypatch):
    apply, sig, _lanes, strong, usable = _applier(monkeypatch)
    (os1_today, id_today), _ = apply(OSParticipationMode.ON)
    (today,) = os1_today.invocations
    assert today.outcome.confirmed_contract == strong and today.package is None  # today: confirmed, no package
    (os1_rec, id_rec), _ = apply(OSParticipationMode.ON, "RECORD")
    assert id_rec == id_today and os1_rec.invocations == os1_today.invocations
    (os1, identity), _ = apply(OSParticipationMode.ON, "ON")
    (v2,) = os1.invocations
    assert isinstance(v2, AdvancedOSParticipationInvocation)
    assert v2.event_id == os_participation_event_id("OS1", str(sig.signal_id), usable)
    assert v2.package.legs[0].contract_ticker == usable and v2.outcome.best["contract"] == strong
    assert identity[:-1][0][2] == usable and identity[-1] == ("OS_REFILL", OS_REFILL_POLICY_SHA256)
    evaluation = adapters._os_participation_evaluation(DetectorFamily.OS1, v2, CUTOFF)
    assert evaluation.selection_status == "SELECTED"
    assert evaluation.payload["decision"]["contract"] == usable
    assert evaluation.payload["decision"]["refill"]["expression"]["rank"] == 2
    plain = adapters._os_participation_evaluation(DetectorFamily.OS1, today, CUTOFF)
    assert "refill" not in plain.payload["decision"]


# --- flow20 strict --------------------------------------------------------------------------------------------------------

def test_flow20_strict_is_not_confirmed_by_a_one_dollar_difference():
    policy = os_participation_policy()
    review = flow20_record(Flow20Tally(Decimal(100001), Decimal(100000), Decimal(1000000), 30), 1, policy, CUTOFF)
    assert review["confirmed"] is True and review["imbalance"] == 0.0  # the default rule: unchanged
    assert review["strict"] == {
        "policy": "os_name_flow_confirmation_flow20_strict_seed_v1", "policy_sha256": FLOW20_STRICT_SHA256,
        "applied": False, "confirmed": False,
        "reasons": ["FLOW20S_NET_BELOW_SEED", "FLOW20S_IMBALANCE_BELOW_SEED", "FLOW20S_COVERAGE_BELOW_SEED"]}
    edge = flow20_record(Flow20Tally(Decimal(75000), Decimal(25000), Decimal(400000), 3), 1, policy, CUTOFF)
    assert edge["strict"]["confirmed"] is True  # net 50k, imbalance 50%, classified 100k, coverage 25%: all at seed
    for tally, reason in (
        (Flow20Tally(Decimal(75000), Decimal(25001), Decimal(400000), 3), "FLOW20S_NET_BELOW_SEED"),
        (Flow20Tally(Decimal(75000), Decimal(25000), Decimal(400001), 3), "FLOW20S_COVERAGE_BELOW_SEED"),
        (Flow20Tally(Decimal(60000), Decimal(10000), Decimal(70000), 3), "FLOW20S_CLASSIFIED_BELOW_SEED"),
        (Flow20Tally(Decimal(170000), Decimal(115000), Decimal(300000), 3), "FLOW20S_IMBALANCE_BELOW_SEED"),
    ):
        assert flow20_record(tally, 1, policy, CUTOFF)["strict"]["reasons"] == [reason], tally
    bearish = flow20_record(Flow20Tally(Decimal(0), Decimal(200000), Decimal(300000), 3), -1, policy, CUTOFF)
    assert bearish["strict"]["confirmed"] and not flow20_record(
        Flow20Tally(Decimal(0), Decimal(200000), Decimal(300000), 3), 1, policy, CUTOFF)["strict"]["confirmed"]
    assert flow20_record(None, 1, policy, CUTOFF)["strict"]["confirmed"] is False


def test_flow20_strict_in_the_window_line_and_never_a_decision():
    outcomes = tuple(
        replace(_evaluate("all_packageable", flow=flow), signal=replace(signal(), signal_id=str(n)))
        for n, flow in enumerate((BEARISH, Flow20Tally(Decimal(100000), Decimal(100001), Decimal(10 ** 6), 30))))
    assert [o.flow20["confirmed"] for o in outcomes] == [True, True]
    assert [o.flow20["strict"]["confirmed"] for o in outcomes] == [True, False]
    assert outcomes[0].confirmed_contract == outcomes[1].confirmed_contract  # RATIO confirmation: flow20 records only
    record = OSParticipationLaneRecord("OS2", OSParticipationMode.RECORD, _policy(), CUTOFF, outcomes=outcomes)
    _lines, window = os_participation_documents(record, {})
    assert window["flow20_confirmed"] == {"bull": 0, "bear": 2}
    assert window["flow20_strict_confirmed"] == {"bull": 0, "bear": 1}
    assert window["flow20_strict_sha256"] == FLOW20_STRICT_SHA256 and window["flow20_sha256"] == FLOW20_SHA256


# --- AL7 coverage ---------------------------------------------------------------------------------------------------------

def _entry(tally, kind="CALL", recent=None, name="e"):
    source = SimpleNamespace(underlyer="AAPL", contract_ticker="O:AAPL261127C00230000", contract_type=kind,
                             expiration_date=date(2026, 11, 27), volume_session=date(2026, 11, 18), open_interest=1000,
                             day_volume=5000)
    invocation = SimpleNamespace(event_id=uuid5(NAMESPACE_URL, name), source=source, package=None)
    finding = SimpleNamespace(disposition="DETECTED", decision_at=CUTOFF, volume_oi_ratio=Decimal(5))
    return o1_gate_entry(invocation, finding, below_floor=None, minimum_dte=None, zero_dte_applied=False,
                         aggressor=aggressor_side_evidence(tally, kind, AGGRESSOR_SIDE_POLICY), aggressor_recent=recent)


def test_one_percent_coverage_bought_reads_unclear_low_coverage():
    tally = O1AggressorTally(prints=101, ask_premium=Decimal("25000"), inside_premium=Decimal("2475000"))
    assert classify_aggressor(tally, AGGRESSOR_SIDE_POLICY) == ("BOUGHT", ())  # the rule: unchanged
    window, (event,) = o1_aggressor_documents(mode=O1GateMode.RECORD, cutoff=CUTOFF, entries=[_entry(tally)],
                                              policy=AGGRESSOR_SIDE_POLICY)
    assert (event["aggressor_class"], event["with_gate"], event["coverage_share"]) == ("BOUGHT", "OBSERVATION", "0.0100")
    assert event["coverage"] == {
        "policy": "o1_aggressor_coverage_record_v1", "policy_sha256": O1_AGGRESSOR_COVERAGE_POLICY_SHA256,
        "classified_share": "0.0100", "inside_share": "0.9900", "coverage_verdict": "UNCLEAR_LOW_COVERAGE",
        "recent": None}
    assert window["coverage"]["by_verdict"] == {"UNCLEAR_LOW_COVERAGE": 1}
    assert window["by_class"] == {"BOUGHT": 1}  # existing fields unchanged


def test_coverage_verdict_seed_edges():
    assert coverage_verdict("BOUGHT", Decimal(30), Decimal(100)) == "BOUGHT"
    assert coverage_verdict("SOLD", Decimal(30), Decimal(100)) == "SOLD"
    assert coverage_verdict("BOUGHT", Decimal("29.99"), Decimal(100)) == "UNCLEAR_LOW_COVERAGE"
    assert coverage_verdict("UNCLEAR", Decimal(100), Decimal(100)) == "UNCLEAR"
    assert coverage_verdict("BOUGHT", Decimal(0), Decimal(0)) == "UNCLEAR_LOW_COVERAGE"


def test_recent_window_comes_from_the_same_prints():
    """The morning sold the call, the last 30 minutes bought it: the session tally says SOLD, `recent` BOUGHT; the
    tally (and so the evidence, the ON identity and every decision) is the same with or without `recent`."""
    out = scenarios.o1_outputs()["option_participation_aggressor_side_v1"]
    events = {event["contract_ticker"]: event for event in out["events"]}
    call = events[scenarios.O1_CALL]
    assert call["aggressor_class"] == "SOLD" and call["coverage"]["coverage_verdict"] == "SOLD"
    recent = call["coverage"]["recent"]
    assert (recent["aggressor_class"], recent["coverage_verdict"], recent["prints"]) == ("BOUGHT", "BOUGHT", 3)
    assert (recent["ask_premium"], recent["bid_premium"], recent["classified_share"]) == ("100000", "0", "0.8333")
    assert recent["window_end"] == (CUTOFF - timedelta(minutes=2)).isoformat()
    assert recent["window_start"] == (CUTOFF - timedelta(minutes=32)).isoformat()
    put_event = events[scenarios.O1_PUT]  # the review's 1%: BOUGHT -> UNCLEAR_LOW_COVERAGE; recent: inside only
    assert (put_event["aggressor_class"], put_event["coverage"]["coverage_verdict"]) == ("BOUGHT", "UNCLEAR_LOW_COVERAGE")
    assert put_event["coverage"]["recent"]["aggressor_class"] == "UNCLEAR"
    assert put_event["coverage"]["recent"]["coverage_verdict"] == "UNCLEAR"
    assert out["window"]["coverage"]["recent_by_verdict"] == {"BOUGHT": 1, "UNCLEAR": 3}
    book = O1AggressorPrints(scenarios.O1_PRINTS)
    at = CUTOFF - timedelta(minutes=2)
    with_recent = book.tally(scenarios.O1_CALL, at)
    assert with_recent.recent is not None and with_recent == replace(with_recent, recent=None)
    assert set(with_recent.identity()) == {"prints", "ask", "bid", "low", "inside", "complex", "stale", "other",
                                           "inputs_reason"}
    assert aggressor_coverage_record(aggressor_side_evidence(with_recent, "CALL", AGGRESSOR_SIDE_POLICY), None,
                                     AGGRESSOR_SIDE_POLICY)["recent"] is None


def test_coverage_through_the_loader_and_executor_record_changes_nothing(monkeypatch, capsys):
    from test_o1_gates import CALL_LATE, _all_lines, _run

    off = _run(monkeypatch)
    capsys.readouterr()
    record = _run(monkeypatch, aggressor="RECORD")
    assert record == off
    lines = _all_lines(capsys)
    events = [json.loads(doc) for event, doc in lines if event == "O1_AGGRESSOR_RECORD"]
    assert len(events) == 5 and all(e["coverage"]["recent"] is not None for e in events)
    late = next(e for e in events if e["event_id"] == str(CALL_LATE))
    assert (late["aggressor_class"], late["coverage"]["coverage_verdict"]) == ("BOUGHT", "BOUGHT")
    assert late["coverage"]["recent"]["coverage_verdict"] == "BOUGHT"
    window = json.loads(next(doc for event, doc in lines if event == "O1_AGGRESSOR_WINDOW"))
    assert window["coverage"]["policy_sha256"] == O1_AGGRESSOR_COVERAGE_POLICY_SHA256
    assert sum(window["coverage"]["by_verdict"].values()) == window["detected"] == 5
