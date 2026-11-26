"""G106 FU3 (Nov 19): the OS1/OS2 stock-only arm. REALTIME_V3_OS_STOCK_ARM (OFF / RECORD) records, per live OS signal,
the contract the stock-only expression rule picks (watched, floor, DTE 1-45, |delta| 0.30-0.60, spread <= 10% of mid,
mid >= $0.25; rank |delta - 0.45|, spread, DTE vs 7-14; first packageable, at most 5 tries) next to today's v2 verdict
and flow20; REALTIME_V3_OS_PARTICIPATION_CONFIRMATION=STOCK_ONLY makes it the v2 confirmation (ON: one package per
signal through the existing v2 ON path). OFF must be today: RATIO unchanged, no line."""
import json
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_native_adapters as adapters
import realtime.advanced_options_native_loader as loader
from options.analytics.greeks import price_and_greeks
from options.domain import ContractType
from options.dual_origin import ActivityLiquidityFloorPolicy
from realtime.advanced_options_native_adapters import AdvancedOSParticipationInvocation, build_advanced_os_executor
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_o3_inputs import LegQuote, WatchedContract
from realtime.advanced_options_o3_producer import LegMark
from realtime.advanced_options_os_participation import (
    OS_REFILL_SETTING,
    OSParticipationLaneRecord,
    OSParticipationMode,
    OSParticipationPrint,
    OSRefillMode,
    OSSignalView,
    contract_participation,
    evaluate_os_participation,
    os_participation_event_id,
    os_participation_policy,
    os_participation_policy_from,
)
import realtime.advanced_options_os_stock_arm as arm
from realtime.advanced_options_os_stock_arm import (
    OS_STOCK_ARM_POLICY_SHA256,
    OS_STOCK_ARM_SETTING,
    STOCK_ARM_MAX_LINE_BYTES,
    STOCK_ONLY_EVENT_KEY,
    OSStockArmMode,
    StockArmContract,
    StockArmLane,
    StockArmWindow,
    bounded_stock_arm_document,
    log_os_stock_arm,
    os_stock_arm_mode,
    select_stock_expression,
    stock_arm_window,
)
from realtime.preflight import DetectorFamily

CONFIRMATION = "REALTIME_V3_OS_PARTICIPATION_CONFIRMATION"
# The v2 policies include the OS zero-DTE gate, permanent ON since r189 (gate-off hashes: RATIO 00cd2392...,
# FLOW20 42ceeea2..., STOCK_ONLY 71f76120...).
OS_V2_POLICY_SHA256 = "32a148310e109caac74d71163a87b8b58fcdaac36345e8044aae87a01d260b33"  # RATIO default
FLOW20_V2_POLICY_SHA256 = "b9e912e63b142805eb5c98a96db517fbd502e0c656c147329ca6dbf856d0a928"
STOCK_ARM_SHA256 = "3f9d92c682b576cada1a1c4e02d33cf59fe6a552287e4d4d598672a4f2deda42"  # os_stock_only_expression_v1
STOCK_ONLY_V2_POLICY_SHA256 = "7b7f0f96ffd252dea7cfe4a8740a5e3ccdbb835736b322af86876bb7373179f9"
FLOOR = ActivityLiquidityFloorPolicy(minimum_prior_open_interest=100, minimum_day_volume=500)
SETTINGS = ("REALTIME_V3_OS_PARTICIPATION", OS_STOCK_ARM_SETTING, CONFIRMATION, OS_REFILL_SETTING,
            "REALTIME_V3_O1_LIQUIDITY_FLOOR_MIN_OPEN_INTEREST", "REALTIME_V3_O1_LIQUIDITY_FLOOR_MIN_DAY_VOLUME")


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    for key in SETTINGS:
        monkeypatch.delenv(key, raising=False)
    os_participation_policy.cache_clear()
    o1_liquidity_floor_policy.cache_clear()
    yield
    os_participation_policy.cache_clear()
    o1_liquidity_floor_policy.cache_clear()


# --- switch, policy, start check --------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert os_stock_arm_mode({}) is OSStockArmMode.OFF
    assert os_stock_arm_mode({OS_STOCK_ARM_SETTING: " "}) is OSStockArmMode.OFF
    assert os_stock_arm_mode({OS_STOCK_ARM_SETTING: " record "}) is OSStockArmMode.RECORD
    for bad in ("ON", "YES", "1", "RECORDED"):
        with pytest.raises(ValueError, match=OS_STOCK_ARM_SETTING):
            os_stock_arm_mode({OS_STOCK_ARM_SETTING: bad})


def test_confirmation_values_policy_hashes_and_parity():
    ratio = os_participation_policy_from({})
    assert ratio.confirmation == "RATIO" and ratio.policy_sha256 == OS_V2_POLICY_SHA256  # unset = RATIO exactly
    assert os_participation_policy_from({CONFIRMATION: " ratio "}).policy_sha256 == OS_V2_POLICY_SHA256
    flow = os_participation_policy_from({CONFIRMATION: "FLOW20"})
    assert flow.document["confirmation"]["basis"] == "FLOW20" and "stock_arm_policy_sha256" not in flow.document[
        "confirmation"]
    stock = os_participation_policy_from({CONFIRMATION: "stock_only"})
    assert stock.confirmation == "STOCK_ONLY"
    assert stock.document["confirmation"]["basis"] == "STOCK_ONLY"
    assert stock.document["confirmation"]["stock_arm_policy_sha256"] == OS_STOCK_ARM_POLICY_SHA256
    assert os_participation_policy_from({CONFIRMATION: "FLOW20"}).policy_sha256 == FLOW20_V2_POLICY_SHA256
    assert stock.policy_sha256 == STOCK_ONLY_V2_POLICY_SHA256 and OS_STOCK_ARM_POLICY_SHA256 == STOCK_ARM_SHA256
    assert arm.OS_STOCK_ARM_POLICY_DOCUMENT["thresholds"] == "UNCALIBRATED_SEEDS"
    assert arm.OS_STOCK_ARM_POLICY_DOCUMENT["minimum_abs_delta"] == "0.30"
    with pytest.raises(ValueError, match="RATIO, FLOW20 or STOCK_ONLY"):
        os_participation_policy_from({CONFIRMATION: "STOCK"})


@pytest.mark.parametrize("key,bad,good", ((OS_STOCK_ARM_SETTING, "ON", "RECORD"), (CONFIRMATION, "BOTH", "STOCK_ONLY")))
def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch, key, bad, good):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(key, bad)
    with pytest.raises(ValueError, match=key):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
    monkeypatch.setenv(key, good)
    os_participation_policy.cache_clear()
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])


# --- the expression rule (pure) ---------------------------------------------------------------------------------------

def _row(ticker, *, cp="P", dte=10, bid="1.00", ask="1.04", oi=500, volume=800, strike="100"):
    return StockArmContract(contract_ticker=ticker, underlying="NVDA", call_put=cp, expiration=date(2026, 11, 26),
                            strike=Decimal(strike), dte=dte, bid=None if bid is None else Decimal(bid),
                            ask=None if ask is None else Decimal(ask), open_interest=oi, day_volume=volume)


def _select(rows, deltas, packageable=lambda ticker: True, direction=-1):
    asked = []

    def delta_of(row):
        asked.append(row.contract_ticker)
        return deltas.get(row.contract_ticker)

    return select_stock_expression(direction, rows, floor=FLOOR, delta_of=delta_of, packageable=packageable), asked


def test_filters_each_exclude_with_their_reason_and_delta_is_solved_only_for_survivors():
    rows = [
        _row("ok", strike="100"),
        _row("call", cp="C"),                          # other type: not a candidate
        _row("noquote", bid=None),                     # no cutoff quote
        _row("oi", oi=99), _row("vol", volume=499), _row("oi_none", oi=None),
        _row("dte0", dte=0), _row("dte46", dte=46),
        _row("cheap", bid="0.20", ask="0.21"),         # mid 0.205 < 0.25
        _row("wide", bid="1.00", ask="1.12"),          # spread 11.3% of mid
        _row("lowdelta"), _row("highdelta"), _row("nodelta"),
        _row("edge_lo", dte=1), _row("edge_hi", dte=45, bid="0.24", ask="0.26"),  # mid 0.25, spread 8%
    ]
    deltas = {"ok": -0.45, "lowdelta": -0.29, "highdelta": -0.61, "edge_lo": -0.30, "edge_hi": -0.60}
    result, asked = _select(rows, deltas)
    assert set(asked) == {"ok", "lowdelta", "highdelta", "nodelta", "edge_lo", "edge_hi"}
    assert result["candidates"] == 14 and result["eligible"] == 3
    assert result["reasons"] == {
        "SA_BELOW_LIQUIDITY_FLOOR": 3, "SA_DELTA_OUTSIDE_BAND": 2, "SA_DELTA_UNAVAILABLE": 1, "SA_DTE_OUTSIDE_BAND": 2,
        "SA_MID_BELOW_MINIMUM": 1, "SA_NO_CUTOFF_QUOTE": 1, "SA_SPREAD_ABOVE_MAXIMUM": 1}
    assert result["status"] == "TOP" and result["contract"] == "ok"
    assert result["chosen"]["delta"] == -0.45 and result["chosen"]["rank"] == 1
    floor_250 = ActivityLiquidityFloorPolicy(minimum_prior_open_interest=600, minimum_day_volume=500)
    strict = select_stock_expression(-1, [_row("ok")], floor=floor_250, delta_of=lambda row: -0.45,
                                     packageable=lambda ticker: True)
    assert strict["status"] == "NONE_ELIGIBLE" and strict["reasons"] == {"SA_BELOW_LIQUIDITY_FLOOR": 1}
    assert _select([_row("c", cp="C")], {"c": 0.45})[0]["status"] == "NO_CANDIDATES"
    bullish = _select([_row("c", cp="C"), _row("p")], {"c": 0.5, "p": -0.5}, direction=1)[0]
    assert bullish["contract"] == "c" and bullish["candidates"] == 1


def test_ranking_delta_distance_then_spread_then_dte_band_then_ticker():
    rows = [
        _row("far", dte=10),                                   # |0.55 - 0.45| = 0.10
        _row("near_wide", dte=10, bid="1.00", ask="1.08"),     # 0.02 off, spread 7.7%
        _row("near_tight_long", dte=30),                       # 0.02 off, spread 3.9%, DTE 16 off the band
        _row("near_tight_band_b", dte=12),                     # 0.02 off, spread 3.9%, in band
        _row("near_tight_band_a", dte=7),                      # same as b, ticker first
    ]
    deltas = {"far": -0.55, "near_wide": -0.43, "near_tight_long": -0.47, "near_tight_band_b": -0.43,
              "near_tight_band_a": -0.47}
    result, _ = _select(rows, deltas)
    assert [item["contract"] for item in result["ranked"]] == ["near_tight_band_a", "near_tight_band_b",
                                                              "near_tight_long"]
    assert result["contract"] == "near_tight_band_a"


def test_first_packageable_wins_with_at_most_five_tries():
    rows = [_row(f"p{n}", dte=10) for n in range(7)]
    deltas = {f"p{n}": -(0.45 + n / 100) for n in range(7)}  # ranked p0..p6
    calls = []

    def only(allowed):
        def packageable(ticker):
            calls.append(ticker)
            return ticker in allowed
        return packageable

    result, _ = _select(rows, deltas, only({"p2", "p6"}))
    assert (result["status"], result["contract"], result["tried"]) == ("NEXT", "p2", 3)
    assert [item["contract"] for item in result["losers"]] == ["p0", "p1"] and calls == ["p0", "p1", "p2"]
    calls.clear()
    result, _ = _select(rows, deltas, only({"p6"}))  # beyond the budget
    assert (result["status"], result["contract"], result["tried"]) == ("BUDGET_EXHAUSTED", None, 5)
    assert calls == ["p0", "p1", "p2", "p3", "p4"]
    result, _ = _select(rows[:3], deltas, only(set()))
    assert (result["status"], result["tried"]) == ("NONE_PACKAGEABLE", 3)


# --- the window: real contracts, marks and the O3 solver --------------------------------------------------------------

def _chain(underlyer, call_put, spot, strikes, *, expiration, cutoff, vol=0.35, oi=500, volume=800, base=9100):
    """Watched contracts priced by Black-Scholes (so the solver finds `vol` back), marks 2% wide around the price."""
    contracts, quotes, marks = [], {}, {}
    years = (expiration - cutoff.date()).days / 365.0
    for n, strike in enumerate(strikes):
        kind = ContractType.CALL if call_put == "C" else ContractType.PUT
        price = Decimal(str(round(price_and_greeks(kind, spot=float(spot), strike=float(strike), maturity=years,
                                                   rate=0.0, dividend=0.0, volatility=vol)[0], 2)))
        bid, ask = price - Decimal("0.01") * max(price, 1), price + Decimal("0.01") * max(price, 1)
        ticker = f"O:{underlyer}{expiration:%y%m%d}{call_put}{int(strike * 1000):08d}"
        contract = WatchedContract(instrument_id=base + n, contract_id=500 + n, catalog_version_id=7,
                                   contract_ticker=ticker, underlying=underlyer, call_put=call_put,
                                   strike=Decimal(strike), expiration=expiration, multiplier=100)
        contracts.append(contract)
        at = cutoff - timedelta(milliseconds=400)
        marks[contract.instrument_id] = LegMark(uuid5(NAMESPACE_URL, ticker), contract.instrument_id, bid, ask,
                                                (bid + ask) / 2, at, at, "0" * 64)
        quotes[contract.instrument_id] = LegQuote(contract.instrument_id, bid, ask, at, volume, oi)
    return contracts, quotes, marks


def _vertical(sig, cutoff, *, spot=Decimal("100"), strikes=(90, 95, 100, 105, 110)):
    cp = "C" if int(sig.direction) == 1 else "P"
    contracts, quotes, marks = _chain(sig.underlyer, cp, spot, strikes, expiration=date(2026, 11, 27), cutoff=cutoff)
    return SimpleNamespace(contracts=tuple(contracts), by_ticker={row.contract_ticker: row for row in contracts},
                           marks=marks, quotes=quotes, spots={sig.underlyer: spot}), cp


def _ticker(sig, cp, strike):
    return f"O:{sig.underlyer}261127{cp}{strike * 1000:08d}"


def cp_of(sig):
    return "C" if int(sig.direction) == 1 else "P"


# 11 DTE, 35% vol: at spot 100 only the 100 strike lies in |delta| 0.30-0.60 (call ~0.51, put ~-0.49); at 104 the 105
# put (~-0.55), at 96 the 95 call (~0.58).


def _loader(monkeypatch, *, vertical=None, prints=()):
    """One window's v2 inputs (mocked read) and a loader call; `apply.state` holds the vertical and the stored / held
    packages the mocked package read returns (a later window of the same signal changes them)."""
    from test_os_participation import _Cursor, _lanes, _plan

    invocation, lanes = _lanes()
    sig = invocation.signal
    plan = _plan()
    state = {"vertical": vertical or _vertical(sig, plan.cutoff)[0], "stored": {}, "held": {}}

    def inputs(cursor, plan, captured):
        return {"OS1": [(sig, True)], "OS2": []}, prints, state["vertical"]

    def packages(cursor, **kwargs):
        if kwargs.get("filtered_out") is not None:
            kwargs["filtered_out"].update(state["held"])
        return dict(state["stored"])

    monkeypatch.setattr(loader, "_os_participation_inputs", inputs)
    monkeypatch.setattr(loader, "_packages_for_events", packages)

    def apply(mode, *, stock_arm=None, confirmation=None):
        for key, value in ((OS_STOCK_ARM_SETTING, stock_arm), (CONFIRMATION, confirmation)):
            if value is None:
                monkeypatch.delenv(key, raising=False)
            else:
                monkeypatch.setenv(key, value)
        os_participation_policy.cache_clear()
        return loader._apply_os_participation(_Cursor(), plan, mode, lanes, {})

    apply.state = state
    return apply, sig, lanes, plan


def test_window_picks_the_nearest_045_delta_watched_contract_with_the_real_solver(monkeypatch):
    from test_os_participation import _plan

    plan = _plan()
    sig = SimpleNamespace(underlyer="NVDA", direction=-1)
    vertical, cp = _vertical(sig, plan.cutoff)
    stock = stock_arm_window(plan, vertical, lambda ticker: True, os_participation_policy(), OSStockArmMode.RECORD)
    view = OSSignalView("OS2", "s1", "NVDA", -1, plan.cutoff, plan.cutoff + timedelta(minutes=25), True)
    expression = stock.expression(view)
    assert expression["status"] == "TOP" and expression["contract"] == _ticker(sig, "P", 100)
    assert -0.52 < expression["chosen"]["delta"] < -0.45 and expression["chosen"]["dte"] == 11
    assert expression["spot"] == "100" and expression["reasons"]["SA_DELTA_OUTSIDE_BAND"] >= 1
    assert expression["eligible"] == 1 and expression["candidates"] == 5
    assert expression["chosen"]["delta_basis"] == "ZERO_RATE" and expression["spot_source"] == "UNDERLYING_TICK"
    no_spot = SimpleNamespace(**{**vars(vertical), "spots": {}})
    blind = stock_arm_window(plan, no_spot, lambda ticker: True, os_participation_policy(), OSStockArmMode.RECORD)
    blind_expression = blind.expression(view)  # no spot and no signal bar: no delta, nothing eligible
    assert blind_expression["status"] == "NONE_ELIGIBLE" and blind_expression["reasons"]["SA_DELTA_UNAVAILABLE"] >= 1
    moved = SimpleNamespace(**{**vars(vertical), "spots": {"NVDA": Decimal("104")}})
    later = stock_arm_window(plan, moved, lambda ticker: True, os_participation_policy(), OSStockArmMode.RECORD)
    assert later.expression(view)["contract"] == _ticker(sig, "P", 105)
    assert stock_arm_window(plan, vertical, lambda ticker: True, os_participation_policy(), OSStockArmMode.OFF) is None


# --- loader + executor: OFF parity, RECORD, ON ------------------------------------------------------------------------

def test_off_is_today_no_arm_no_line(monkeypatch, capsys):
    apply, sig, lanes, plan = _loader(monkeypatch)

    def boom(*args, **kwargs):
        raise AssertionError("the arm ran with the switch OFF")

    monkeypatch.setattr(arm, "StockArmWindow", boom)
    (os1, identity), (os2, _) = apply(OSParticipationMode.RECORD)
    assert os1 == lanes[DetectorFamily.OS1][0] and identity == ("os1-identity",)
    assert os1.record.stock_arm is None and os2.record.stock_arm is None
    assert os1.record.policy.policy_sha256 == OS_V2_POLICY_SHA256
    build_advanced_os_executor(DetectorFamily.OS1, os1)(_context(plan.cutoff))
    err = capsys.readouterr().err
    assert "OS_PARTICIPATION_RECORD" in err and "OS_STOCK_ARM_RECORD" not in err
    (on, on_identity), _ = apply(OSParticipationMode.ON)  # RATIO ON unchanged: no prints, nothing confirmed
    (v2,) = on.invocations
    assert v2.outcome.confirmed_contract is None and v2.package is None
    assert v2.event_id == os_participation_event_id("OS1", str(sig.signal_id), None)
    assert on_identity[0][4] == OS_V2_POLICY_SHA256


def _context(cutoff, detector=DetectorFamily.OS1):
    from realtime.advanced_options_cycle import AdvancedOptionsDetectorContext
    from test_advanced_options_cycle import _gate_and_receipt

    gate, receipt = _gate_and_receipt()
    return AdvancedOptionsDetectorContext(gate, receipt, detector, cutoff)


def test_record_changes_nothing_and_logs_one_line_per_lane(monkeypatch, capsys):
    apply, sig, lanes, plan = _loader(monkeypatch)
    (off, off_identity), _ = apply(OSParticipationMode.RECORD)
    (os1, identity), (os2, _) = apply(OSParticipationMode.RECORD, stock_arm="RECORD")
    assert os1 == off == lanes[DetectorFamily.OS1][0] and identity == off_identity == ("os1-identity",)
    assert os1.record.outcomes == off.record.outcomes  # v2's verdict untouched (RATIO, nothing confirmed)
    assert isinstance(os1.record.stock_arm, StockArmLane) and os2.record.stock_arm.entries == ()
    capsys.readouterr()
    today = build_advanced_os_executor(DetectorFamily.OS1, off)(_context(plan.cutoff))
    off_err = capsys.readouterr().err
    with_arm = build_advanced_os_executor(DetectorFamily.OS1, os1)(_context(plan.cutoff))
    err = capsys.readouterr().err.strip().splitlines()
    assert with_arm == today
    assert [line.split(" ", 1)[0] for line in err] == [
        "OS_PARTICIPATION_RECORD", "OS_PARTICIPATION_WINDOW", "OS_STOCK_ARM_RECORD"]
    assert "\n".join(err[:2]) == off_err.strip()  # the v2 lines are byte for byte today's
    document = json.loads(err[2].split(" ", 1)[1])
    assert len(err[2].encode()) < STOCK_ARM_MAX_LINE_BYTES
    assert (document["mode"], document["applied"], document["detector"], document["status"]) == (
        "RECORD", False, "OS1", "OK")
    assert document["policy_sha256"] == OS_STOCK_ARM_POLICY_SHA256 and document["chain"] == "NOT_READ_IN_WINDOW"
    assert document["counts"]["signals"] == 1 and document["counts"]["expressed"] == 1
    (entry,) = document["signals"]
    assert entry["expression"]["contract"] == _ticker(sig, cp_of(sig), 100)
    assert entry["v2"] == {"outcome": "UNMATCHED", "contract": None, "packageable": False,
                           "reasons": ["OSP_NO_WATCHED_PRINT_WITHIN_30_MIN"]}
    assert entry["flow20"]["confirmed"] is False and entry["first_window"] is True
    # OS2 lane: one line with no signals; a blocked lane still says why.
    build_advanced_os_executor(DetectorFamily.OS2, os2)(_context(plan.cutoff, DetectorFamily.OS2))
    lines = capsys.readouterr().err.strip().splitlines()
    blocked = json.loads(lines[-1].split(" ", 1)[1])
    assert lines[-1].startswith("OS_STOCK_ARM_RECORD ") and blocked["status"] == "LANE_BLOCKED"
    assert blocked["counts"]["signals"] == 0


def test_record_with_ratio_or_flow20_keeps_their_outcomes_the_same_objects(monkeypatch):
    apply, sig, lanes, plan = _loader(monkeypatch)
    for confirmation in (None, "FLOW20"):
        (off, _), _ = apply(OSParticipationMode.ON, confirmation=confirmation)
        (rec, rec_identity), _ = apply(OSParticipationMode.ON, stock_arm="RECORD", confirmation=confirmation)
        assert rec.invocations == off.invocations and rec.record.outcomes == off.record.outcomes
        assert rec.record.stock_arm.applied is False and rec.record.stock_arm.entries[0]["expression"]["contract"]


def test_stock_only_on_packages_the_expression_once_per_signal_and_changes_the_identity(monkeypatch, capsys):
    apply, sig, lanes, plan = _loader(monkeypatch)
    (ratio, ratio_identity), _ = apply(OSParticipationMode.ON)
    (os1, identity), _ = apply(OSParticipationMode.ON, confirmation="STOCK_ONLY")
    chosen = _ticker(sig, cp_of(sig), 100)
    (v2,) = os1.invocations
    assert isinstance(v2, AdvancedOSParticipationInvocation)
    assert v2.event_id == os_participation_event_id("OS1", str(sig.signal_id), STOCK_ONLY_EVENT_KEY)
    assert v2.outcome.confirmed_contract == chosen and v2.outcome.reasons == () and v2.outcome.refill is None
    assert v2.package.legs[0].contract_ticker == chosen and v2.package.legs[0].entry_mark > 0
    assert v2.package.candidate_id == loader.options_alert_v1_candidate_id(plan.control_plane.cohort_id, v2.event_id)
    stock_policy = STOCK_ONLY_V2_POLICY_SHA256
    assert v2.policy_sha256 == stock_policy and identity != ratio_identity
    assert identity[0][2] == chosen and identity[0][4] == stock_policy
    assert ratio.invocations[0].package is None  # RATIO ON: no participation, no alert
    evaluation = adapters._os_participation_evaluation(DetectorFamily.OS1, v2, plan.cutoff)
    assert evaluation.selection_status == "SELECTED" and evaluation.package == v2.package
    assert evaluation.payload["decision"]["policy_sha256"] == stock_policy
    assert evaluation.payload["decision"]["best"]["basis"] == "STOCK_ONLY"
    assert "refill" not in evaluation.payload["decision"]
    # The arm's RECORD line under ON shows today's v2 (RATIO) verdict next to the applied expression.
    (os1_rec, _), _ = apply(OSParticipationMode.ON, stock_arm="RECORD", confirmation="STOCK_ONLY")
    assert os1_rec.invocations == os1.invocations
    entry = os1_rec.record.stock_arm.entries[0]
    assert os1_rec.record.stock_arm.applied is True and entry["v2"]["outcome"] == "UNMATCHED"
    assert entry["expression"]["contract"] == chosen


def test_stock_only_reuses_a_stored_package_and_never_builds_a_second_one(monkeypatch):
    apply, sig, lanes, plan = _loader(monkeypatch)
    (first, _), _ = apply(OSParticipationMode.ON, confirmation="STOCK_ONLY")
    stored = first.invocations[0].package
    # A later window: spot moved, the rule now prefers another strike; the stored package keeps its contract.
    vertical, _ = _vertical(sig, plan.cutoff, spot=Decimal("104") if cp_of(sig) == "P" else Decimal("96"))
    apply.state.update(vertical=vertical, stored={first.invocations[0].event_id: stored})
    (later, identity), _ = apply(OSParticipationMode.ON, confirmation="STOCK_ONLY")
    (v2,) = later.invocations
    assert v2.package is stored and v2.outcome.confirmed_contract == stored.legs[0].contract_ticker
    assert v2.outcome.best["expression_now"] != stored.legs[0].contract_ticker
    assert later.record.outcomes[0].confirmed_contract == stored.legs[0].contract_ticker
    # Unmarked at this window: held back, no second package on another contract (AL2).
    unmarked = SimpleNamespace(**{**vars(vertical), "marks": {
        key: value for key, value in vertical.marks.items()
        if key != vertical.by_ticker[stored.legs[0].contract_ticker].instrument_id}})
    apply.state.update(vertical=unmarked, stored={}, held={first.invocations[0].event_id: stored})
    (held, _), _ = apply(OSParticipationMode.ON, confirmation="STOCK_ONLY")
    (v2,) = held.invocations
    assert v2.package is None and v2.outcome.confirmed_contract == stored.legs[0].contract_ticker
    assert adapters._os_participation_evaluation(DetectorFamily.OS1, v2, plan.cutoff).selection_status == "OBSERVATION"


def test_stock_only_without_an_expression_is_unconfirmed_with_its_reason(monkeypatch):
    from test_os_participation import _plan

    from test_os_participation import _lanes

    wide = _vertical(_lanes()[0].signal, _plan().cutoff, strikes=(60, 140))[0]  # deep ITM / far OTM: no delta band
    apply, sig, lanes, plan = _loader(monkeypatch, vertical=wide)
    (os1, _), _ = apply(OSParticipationMode.ON, confirmation="STOCK_ONLY")
    (v2,) = os1.invocations
    assert v2.outcome.confirmed_contract is None and v2.package is None
    assert v2.outcome.reasons == ("OSP_STOCK_ONLY_NO_EXPRESSION",) and v2.outcome.best["status"] == "NONE_ELIGIBLE"
    assert adapters._os_participation_evaluation(DetectorFamily.OS1, v2, plan.cutoff).selection_status == "NOT_SELECTED"


# --- size bound, never raise ------------------------------------------------------------------------------------------

def test_line_is_bounded_and_says_what_it_trimmed():
    entry = {"signal_id": "x" * 36, "first_window": True, "v2": {"outcome": "UNMATCHED"}, "flow20": None,
             "expression": {"status": "TOP", "contract": "O:NVDA261127P00098000",
                            "ranked": [{"contract": "O:NVDA261127P%08d" % n, "pad": "y" * 600} for n in range(3)],
                            "losers": [{"contract": "z" * 30}] * 5, "reasons": {f"SA_{n}": n for n in range(8)}}}
    document = {"contract": "os-stock-arm-record-v1", "signals": [dict(entry) for _ in range(12)]}
    bounded = bounded_stock_arm_document(document)
    assert len(json.dumps(bounded, sort_keys=True).encode()) <= STOCK_ARM_MAX_LINE_BYTES
    assert bounded["trimmed"] == ["RANKED_AND_LOSERS"] and len(bounded["signals"]) == 12
    assert "ranked" in document["signals"][0]["expression"]  # the input is not mutated
    huge = {"contract": "os-stock-arm-record-v1", "signals": [dict(entry, pad="q" * 2000) for _ in range(12)]}
    bounded = bounded_stock_arm_document(huge)
    assert len(json.dumps(bounded, sort_keys=True).encode()) <= STOCK_ARM_MAX_LINE_BYTES
    assert bounded["trimmed"][-1].startswith("SIGNALS_DROPPED:") and len(bounded["signals"]) < 12
    small = {"contract": "os-stock-arm-record-v1", "signals": [entry]}
    assert bounded_stock_arm_document(small) is small


def test_record_never_raises(monkeypatch, capsys):
    from test_os_participation import _plan

    plan = _plan()
    policy = os_participation_policy()
    # A broken contract row: no contracts, the reason on the line, the window goes on.
    broken = SimpleNamespace(contracts=(SimpleNamespace(instrument_id=1),), quotes={}, spots={})
    stock = stock_arm_window(plan, broken, lambda ticker: True, policy, OSStockArmMode.RECORD)
    assert stock.inputs_status == "STOCK_ARM_INPUTS_FAILED:AttributeError" and stock.by_underlying == {}
    # The solver raising on every contract: no delta, nothing eligible, the signal still has its entry.
    vertical, _ = _vertical(SimpleNamespace(underlyer="NVDA", direction=-1), plan.cutoff)
    import realtime.advanced_options_o3_producer as o3

    def solver_down(*args, **kwargs):
        raise ArithmeticError("solver")

    original = o3.value_leg
    monkeypatch.setattr(o3, "value_leg", solver_down)
    view0 = OSSignalView("OS2", "s0", "NVDA", -1, plan.cutoff, plan.cutoff + timedelta(minutes=25), True)
    down = stock_arm_window(plan, vertical, lambda ticker: True, policy, OSStockArmMode.RECORD).expression(view0)
    assert down["status"] == "NONE_ELIGIBLE" and down["reasons"]["SA_DELTA_UNAVAILABLE"] >= 1
    monkeypatch.setattr(o3, "value_leg", original)
    # The arm failing for a signal: its entry says ERROR, the outcome is the same object.
    stock = stock_arm_window(plan, vertical, lambda ticker: True, policy, OSStockArmMode.RECORD)
    monkeypatch.setattr(StockArmWindow, "delta", lambda self, row, spot: 1 / 0)
    view = OSSignalView("OS2", "s1", "NVDA", -1, plan.cutoff, plan.cutoff + timedelta(minutes=25), True)
    outcome = evaluate_os_participation(view, {}, cutoff=plan.cutoff, policy=policy)
    (same,) = stock.apply("OS2", (), (outcome,))
    assert same is outcome
    entry = stock.lanes["OS2"].entries[0]
    assert entry["expression"]["status"] == "ERROR" and "ZeroDivisionError" in entry["expression"]["error"]
    record = OSParticipationLaneRecord("OS2", OSParticipationMode.RECORD, policy, plan.cutoff, outcomes=(outcome,),
                                       stock_arm=stock.lanes["OS2"])
    capsys.readouterr()
    log_os_stock_arm(record)
    assert json.loads(capsys.readouterr().err.split(" ", 1)[1])["signals"][0]["expression"]["status"] == "ERROR"
    monkeypatch.setattr(arm, "os_stock_arm_document", lambda record: {}["missing"])
    log_os_stock_arm(record)
    line = capsys.readouterr().err.strip()
    assert line.startswith("OS_STOCK_ARM_RECORD ") and '"status": "RECORD_FAILED"' in line
    log_os_stock_arm(replace(record, stock_arm=None))
    assert capsys.readouterr().err == ""
