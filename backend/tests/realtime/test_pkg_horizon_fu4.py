"""G106 FU4 (Nov 19): every option package the Options window builds or records, evaluated at the setup's horizon, behind
REALTIME_V3_PKG_HORIZON (OFF / RECORD).

OFF notes nothing, keeps nothing and logs nothing; RECORD changes no evaluation, package or identity and writes one
PKG_HORIZON_RECORD line per window (sorted keys, < 15 kB). The model: conservative entry (bought asks - sold bids) next
to the midpoint entry, Black-Scholes repricing of each leg on its own IV at TARGET / STOP / TIME_EXIT with IV -2 / +2,
reward/risk at the horizon against reward/risk at expiry."""
import json
import math
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_pkg_horizon as ph
from realtime.advanced_options_pkg_horizon import (
    LINE_BYTE_LIMIT,
    PKG_HORIZON_RECORD_EVENT,
    PKG_HORIZON_RECORD_FAILED_EVENT,
    PKG_HORIZON_SETTING,
    HorizonLeg,
    HorizonPackage,
    PkgHorizonMode,
    SetupLevels,
    WindowInputs,
    atr_from_bars,
    bs_value,
    entry_prices,
    evaluate_package,
    expiry_extremes,
    pkg_horizon_mode,
    pkg_horizon_policy,
    prepare_pkg_horizon,
    record_pkg_horizon,
    render_line,
    solve_ivs,
    years_to_expiry,
)

UTC = timezone.utc
CUTOFF = datetime(2026, 11, 13, 15, 0, tzinfo=UTC)  # 10:00 New York, a Friday
EXPIRY = date(2026, 11, 20)  # 7 days later
BACKEND = Path(ph.__file__).parents[1]


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(PKG_HORIZON_SETTING, raising=False)
    pkg_horizon_policy.cache_clear()
    ph._NOTES.clear()
    ph._INPUTS.clear()
    yield
    ph._NOTES.clear()
    ph._INPUTS.clear()
    pkg_horizon_policy.cache_clear()


def _record_on(monkeypatch):
    monkeypatch.setenv(PKG_HORIZON_SETTING, "RECORD")


def _leg(ticker="O:XYZ261120C00100000", side=1, strike="100", bid="2.35", ask="2.45", call=True, at=None,
         expiration=EXPIRY, source="M", rate=0.0, dividend=0.0, mark=None):
    bid = None if bid is None else Decimal(bid)
    ask = None if ask is None else Decimal(ask)
    return HorizonLeg(
        ticker=ticker, side=side, ratio=1, call=call, strike=Decimal(strike), expiration=expiration, multiplier=100,
        bid=bid, ask=ask, mid=None if mark is None else Decimal(mark),
        quote_time=CUTOFF - timedelta(milliseconds=200) if at is None else at, quote_source=source,
        package_mark=None if bid is None else (bid + ask) / 2 if mark is None else Decimal(mark),
        rate=rate, dividend=dividend,
    )


def _package(legs, *, setup=SetupLevels(), lane="O1", role="PACKAGE", direction=1, spot="100",
             exit_deadline=None, statuses=None, event="00000000-0000-4000-8000-000000000001"):
    return HorizonPackage(
        lane=lane, role=role, underlyer="XYZ", direction=direction, legs=tuple(legs),
        spot=None if spot is None else Decimal(spot), cutoff=CUTOFF,
        exit_deadline=exit_deadline if exit_deadline is not None else CUTOFF + timedelta(hours=6),
        event_id=event, setup=setup, statuses=statuses or {"SELECTED": 1},
    )


def _review_spread():
    """The review's illustration: spot 100, buy the 100 call at 2.40, sell the 104 call at 0.90 (midpoints), 7 days."""
    return (_leg("O:XYZ261120C00100000", 1, "100", "2.35", "2.45"),
            _leg("O:XYZ261120C00104000", -1, "104", "0.85", "0.95"))


# --- switch, policy, start check ---------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert pkg_horizon_mode({}) is PkgHorizonMode.OFF
    assert pkg_horizon_mode({PKG_HORIZON_SETTING: "  "}) is PkgHorizonMode.OFF
    assert pkg_horizon_mode({PKG_HORIZON_SETTING: "off"}) is PkgHorizonMode.OFF
    assert pkg_horizon_mode({PKG_HORIZON_SETTING: " record "}) is PkgHorizonMode.RECORD
    for bad in ("ON", "YES", "1", "RECORDED"):
        with pytest.raises(ValueError, match=PKG_HORIZON_SETTING):
            pkg_horizon_mode({PKG_HORIZON_SETTING: bad})
        with pytest.raises(ValueError, match=PKG_HORIZON_SETTING):
            prepare_pkg_horizon({PKG_HORIZON_SETTING: bad})
    assert prepare_pkg_horizon({}) is PkgHorizonMode.OFF
    assert prepare_pkg_horizon({PKG_HORIZON_SETTING: "RECORD"}) is PkgHorizonMode.RECORD


def test_window_service_start_checks_the_switch():
    source = (BACKEND / "scripts" / "run_advanced_options_v3_production.py").read_text(encoding="utf-8")
    start = source.index("if kind is AdvancedOptionsProcessKind.WINDOW:")
    assert "prepare_pkg_horizon()" in source[start:source.index("provider = None", start)]


def test_policy_seeds_and_hash():
    from realtime.contracts import canonical_sha256

    document = json.loads(ph.PKG_HORIZON_POLICY_PATH.read_text(encoding="utf-8"))
    policy = pkg_horizon_policy()
    assert policy.version == "pkg-horizon-v1" and policy.policy_sha256 == canonical_sha256(document)
    assert policy.horizon_minutes == 60 and policy.iv_shift == pytest.approx(0.02)
    assert (policy.target_move_multiple, policy.stop_move_multiple) == (1.0, 1.0)
    assert (policy.maximum_leg_age_seconds, policy.maximum_cross_leg_skew_seconds) == (5, 1)
    assert document["execution_permission"] is False
    for key in ("horizon_minutes", "move_basis", "target_stop", "iv_shift", "maximum_leg_age",
                "maximum_cross_leg_skew", "fallback_rate"):
        assert document["seeds"][f"{key}_note"].startswith("SEED")  # every seed is documented
    with pytest.raises(ValueError):
        ph.PkgHorizonPolicy.from_document({**document, "execution_permission": True})


# --- OFF parity ----------------------------------------------------------------------------------------------------------

class _Exploding:
    def __getattr__(self, name):
        raise AssertionError(f"OFF read {name}")


def test_off_notes_nothing_keeps_nothing_logs_nothing():
    lines = []
    ph.note_pkg_horizon_inputs(_Exploding(), [{"event_id": "x"}], _Exploding())
    ph.note_pkg_horizon_bars(CUTOFF, _Exploding(), _Exploding())
    ph.note_pkg_horizon("O1", CUTOFF, (_Exploding(),), (_Exploding(),), _Exploding())
    assert ph._NOTES == [] and ph._INPUTS == {}
    assert record_pkg_horizon(cutoff=CUTOFF, window_id="w", emit=lambda *args: lines.append(args)) is None
    assert lines == []


def test_hooks_are_wired_where_the_window_runs():
    loader = (BACKEND / "realtime" / "advanced_options_native_loader.py").read_text(encoding="utf-8")
    adapters = (BACKEND / "realtime" / "advanced_options_native_adapters.py").read_text(encoding="utf-8")
    window = (BACKEND / "realtime" / "advanced_options_p8_window.py").read_text(encoding="utf-8")
    assert "note_pkg_horizon_inputs(plan, rows, vertical_inputs)" in loader
    assert "note_pkg_horizon_bars(plan.cutoff, intraday, vertical)" in loader
    for lane in ('"O1"', '"O3"', "detector.value"):
        assert f"_note_pkg_horizon({lane}, context" in adapters
    run = window.index("report = orchestrator.run_window(binding.window_id)")
    assert window.index("record_pkg_horizon(cutoff=cutoff", run) > run


def _o1_lane():
    """The O1 executor test's detection with a package (`test_advanced_options_native_adapters._o1_detection`), built
    once so OFF and RECORD run on the same inputs."""
    from realtime.advanced_options_cycle import AdvancedOptionsDetectorContext
    from realtime.advanced_options_native_adapters import (
        AdvancedO1Invocation,
        AdvancedOptionsLaneInputs,
        build_advanced_o1_executor,
    )
    from realtime.preflight import DetectorFamily
    from test_advanced_options_cycle import _gate_and_receipt
    from test_developer_cycle_compute import _confirmation_inputs
    from test_option_portal_adapter import _package, _policy

    gate, receipt = _gate_and_receipt()
    _, source = _confirmation_inputs()
    package = _package(_policy().policy_sha256)
    # The O1 liquidity floor (prior OI >= 100, day volume >= 500) and the 0DTE gate (DTE >= 1) are permanent since
    # r189: the detected contract carries enough open interest and expires a week after the cutoff.
    detected = source.model_copy(update={"open_interest": 1_000, "day_volume": 1_000_000,
                                         "expiration_date": source.expiration_date + timedelta(days=7)})
    inputs = AdvancedOptionsLaneInputs((AdvancedO1Invocation(source.snapshot_id, detected, package),))
    context = AdvancedOptionsDetectorContext(gate, receipt, DetectorFamily.O1, receipt.cutoff)
    return (lambda: build_advanced_o1_executor(inputs)(context)), package


def test_record_changes_no_o1_or_o3_or_os_lane_result(monkeypatch, capsys):
    run, package = _o1_lane()
    off = run()
    assert ph._NOTES == []
    monkeypatch.setenv(PKG_HORIZON_SETTING, "RECORD")
    recorded = run()
    assert recorded == off and recorded.evaluations[0].package == package
    assert [note[0] for note in ph._NOTES] == ["O1"]
    ph._NOTES.clear()

    from test_advanced_options_native_adapters import test_o3_adapter_maps_real_qualified_credit_to_selected_package

    monkeypatch.delenv(PKG_HORIZON_SETTING, raising=False)
    test_o3_adapter_maps_real_qualified_credit_to_selected_package()
    assert ph._NOTES == []
    monkeypatch.setenv(PKG_HORIZON_SETTING, "RECORD")
    test_o3_adapter_maps_real_qualified_credit_to_selected_package()  # asserts the same SELECTED package
    assert [note[0] for note in ph._NOTES] == ["O3"]
    ph._NOTES.clear()

    from realtime.advanced_options_native_adapters import AdvancedOptionsLaneInputs, build_advanced_os_executor
    from realtime.preflight import DetectorFamily
    from test_os_participation import _context, _os1_fixture

    monkeypatch.delenv(PKG_HORIZON_SETTING, raising=False)
    invocation = _os1_fixture()
    cutoff = invocation.signal.received_at + timedelta(minutes=1)
    assert ph._NOTES == []
    today = build_advanced_os_executor(DetectorFamily.OS1, AdvancedOptionsLaneInputs((invocation,)))(_context(cutoff))
    monkeypatch.setenv(PKG_HORIZON_SETTING, "RECORD")
    again = build_advanced_os_executor(DetectorFamily.OS1, AdvancedOptionsLaneInputs((invocation,)))(_context(cutoff))
    assert again == today and [note[0] for note in ph._NOTES] == ["OS1"]
    capsys.readouterr()


# --- pricing -------------------------------------------------------------------------------------------------------------

def test_conservative_and_midpoint_entry_for_debit_credit_and_single():
    debit = _review_spread()
    conservative, midpoint = entry_prices(debit)
    assert conservative == Decimal("-1.60")  # 2.45 ask paid - 0.85 bid received
    assert midpoint == Decimal("-1.50")
    credit = (_leg("O:XYZ261120P00095000", -1, "95", "1.10", "1.20", call=False),
              _leg("O:XYZ261120P00090000", 1, "90", "0.40", "0.50", call=False))
    conservative, midpoint = entry_prices(credit)
    assert conservative == Decimal("0.60")  # 1.10 bid received - 0.50 ask paid
    assert midpoint == Decimal("0.70")
    assert entry_prices((_leg(),)) == (Decimal("-2.45"), Decimal("-2.40"))
    assert entry_prices((_leg(bid=None, ask=None, mark="2.40"),)) == (None, Decimal("-2.40"))
    item = evaluate_package(_package(credit, direction=1), pkg_horizon_policy())
    assert item["kind"] == "CREDIT_VERTICAL" and item["cons"] == 0.6 and item["mid"] == 0.7
    assert item["cost"] == 0.1 and item["cost_usd"] == 10.0
    item = evaluate_package(_package(debit), pkg_horizon_policy())
    assert item["kind"] == "DEBIT_VERTICAL" and item["cost"] == 0.1 and item["cost_usd"] == 10.0
    single = evaluate_package(_package((_leg(bid=None, ask=None, mark="2.40", source="P"),)), pkg_horizon_policy())
    assert single["cons"] is None and single["mid"] == -2.4 and "NO_QUOTE_SIDES" in single["flags"]
    assert single["pl"] is not None  # P/L against the midpoint when the legs have no sides


def test_review_illustration_100_104_call_spread_at_a_60_minute_target():
    legs = _review_spread()
    _, midpoint = entry_prices(legs)
    maximum, maximum_loss = expiry_extremes(legs, float(midpoint))
    assert round(maximum * 100, 2) == 250.0 and round(maximum_loss * 100, 2) == 150.0  # expiry: $250 / $150
    setup = SetupLevels(target=Decimal("104"), stop=Decimal("98"), target_basis="TEST_TARGET", stop_basis="TEST_STOP")
    item = evaluate_package(_package(legs, setup=setup), pkg_horizon_policy())
    assert item["reason"] is None and item["h"]["min"] == 60.0 and item["h"]["b"] == "SEED_60M"
    assert item["lv"]["tb"] == "TEST_TARGET" and item["lv"]["t"] == 104.0
    reward_at_target = item["pl"]["T"][1]
    value_at_target = reward_at_target - item["cons"]  # the spread's value at 104 with 7 days left
    assert value_at_target < 3.0, value_at_target  # far below the $4 width
    assert 0 < reward_at_target * 100 < 150, reward_at_target  # well below the $250 expiry maximum (and $240 at cost)
    assert item["rr"]["xmax"] == pytest.approx((4 - 1.6) / 1.6, abs=1e-3)
    assert item["rr"]["x"] == pytest.approx((4 - 1.6) / 1.6, abs=1e-3)  # the 104 target reaches expiry's maximum
    # At the horizon both sides shrink: less reward at the target than expiry's, and a smaller loss at the stop.
    assert item["pl"]["T"][1] < 4 - 1.6 and -1.6 < item["pl"]["S"][1] < 0
    # IV -2 / +2: the long-vega spread is worth less with lower IV at the time exit.
    low, base, high = item["pl"]["X"]
    assert low < base < high
    # The time exit with the spot unchanged loses roughly the cost plus an hour of decay, not the whole debit.
    assert -0.2 < base < 0


# --- the valuation -------------------------------------------------------------------------------------------------------

def test_black_scholes_put_call_parity_and_monotonicity():
    spot, strike, years, rate, dividend, iv = 101.0, 100.0, 0.05, 0.04, 0.01, 0.3
    call = bs_value(True, spot, strike, years, rate, dividend, iv)
    put = bs_value(False, spot, strike, years, rate, dividend, iv)
    assert call - put == pytest.approx(spot * math.exp(-dividend * years) - strike * math.exp(-rate * years), abs=1e-9)
    spots = [90.0, 95.0, 100.0, 105.0, 110.0]
    calls = [bs_value(True, value, strike, years, rate, dividend, iv) for value in spots]
    puts = [bs_value(False, value, strike, years, rate, dividend, iv) for value in spots]
    assert calls == sorted(calls) and len(set(calls)) == 5
    assert puts == sorted(puts, reverse=True) and len(set(puts)) == 5
    for kind in (True, False):
        by_iv = [bs_value(kind, spot, strike, years, rate, dividend, value) for value in (0.1, 0.2, 0.4, 0.8)]
        assert by_iv == sorted(by_iv) and len(set(by_iv)) == 4
    assert bs_value(True, 105.0, 100.0, 0.0, rate, dividend, iv) == 5.0  # expired: intrinsic
    assert bs_value(False, 105.0, 100.0, -1.0, rate, dividend, iv) == 0.0


def test_solved_iv_reprices_the_midpoint_and_time_runs_to_the_expiry_close():
    legs = _review_spread()
    ((iv_long, _), (iv_short, _)) = solve_ivs(legs, spot=Decimal("100"), at=CUTOFF, rates=[(0.0, 0.0), (0.0, 0.0)])
    years = years_to_expiry(EXPIRY, CUTOFF)
    assert years == pytest.approx((7 * 86400 + 6 * 3600) / (365 * 86400))  # Nov 20 21:00 UTC close
    assert bs_value(True, 100.0, 100.0, years, 0.0, 0.0, iv_long) == pytest.approx(2.40, abs=1e-5)
    assert bs_value(True, 100.0, 104.0, years, 0.0, 0.0, iv_short) == pytest.approx(0.90, abs=1e-5)
    # Spot unchanged, the package's value one hour later is lower (decay), never higher.
    item = evaluate_package(_package(legs), pkg_horizon_policy())
    assert item["legs"][0]["iv"] == pytest.approx(iv_long, abs=1e-4)


def test_setup_levels_by_lane_and_the_seeded_move():
    policy = pkg_horizon_policy()
    single = (_leg(),)
    o1 = evaluate_package(_package(single, setup=ph._o1_setup(150, 1.0)), policy)
    assert o1["lv"]["sb"] == "O1EP_150BP" and o1["lv"]["s"] == pytest.approx(98.5)
    assert o1["lv"]["tb"] == "OA2_1SD_TO_EXIT" and o1["lv"]["t"] > 100 and o1["lv"]["mb"] is None
    put = (_leg("O:XYZ261120P00100000", 1, "100", "2.30", "2.40", call=False),)
    bearish = evaluate_package(_package(put, setup=ph._o1_setup(150, 1.0), direction=-1), policy)
    assert bearish["lv"]["s"] == pytest.approx(101.5) and bearish["lv"]["t"] < 100
    seeded = evaluate_package(_package(single), policy, atr5m=0.5)
    assert seeded["lv"]["mb"] == "ATR5M" and seeded["lv"]["move"] == pytest.approx(0.5 * math.sqrt(12), abs=1e-4)
    assert seeded["lv"]["t"] == pytest.approx(100 + 0.5 * math.sqrt(12), abs=1e-4)
    implied = evaluate_package(_package(single), policy)
    iv = implied["legs"][0]["iv"]
    assert implied["lv"]["mb"] == "IMPLIED_MOVE"
    assert implied["lv"]["move"] == pytest.approx(100 * iv * math.sqrt(3600 / (365 * 86400)), rel=1e-3)
    f0dte = evaluate_package(_package(single, lane="F0DTE", exit_deadline=CUTOFF + timedelta(minutes=45),
                                      setup=SetupLevels(horizon_at=CUTOFF + timedelta(minutes=45),
                                                        horizon_basis="F0DTE_TIME_EXIT")), policy)
    assert f0dte["h"]["b"] == "F0DTE_TIME_EXIT" and f0dte["h"]["min"] == 45.0 and f0dte["pl"]["E"] is None
    zero_dte = (_leg(expiration=CUTOFF.date()),)
    capped = evaluate_package(_package(zero_dte, exit_deadline=CUTOFF + timedelta(hours=8)), policy)
    assert capped["h"]["b"] == "SEED_60M"  # 10:00 + 60 min is before the 16:00 close
    late = replace(_package(zero_dte, exit_deadline=CUTOFF + timedelta(hours=8)),
                   cutoff=datetime(2026, 11, 13, 20, 30, tzinfo=UTC),
                   legs=(replace(zero_dte[0], quote_time=datetime(2026, 11, 13, 20, 29, 59, tzinfo=UTC)),))
    capped = evaluate_package(late, policy)
    assert capped["h"]["b"] == "CAP_EXPIRY_CLOSE" and capped["h"]["min"] == 30.0


def test_atr_from_bars():
    bars = [(Decimal(h), Decimal(l), Decimal(c)) for h, l, c in (
        ("101", "99", "100"), ("102", "100", "101.5"), ("101.6", "100.6", "101"), ("103", "100", "102"))]
    atr, count = atr_from_bars(bars, maximum_bars=9, minimum_true_ranges=3)
    assert count == 3 and atr == pytest.approx((2.0 + 1.0 + 3.0) / 3)
    assert atr_from_bars(bars[:3], maximum_bars=9, minimum_true_ranges=3) == (None, 2)
    assert atr_from_bars(bars, maximum_bars=3, minimum_true_ranges=2)[1] == 2


# --- flags ---------------------------------------------------------------------------------------------------------------

def test_leg_age_and_cross_leg_skew_flags():
    policy = pkg_horizon_policy()
    fresh = evaluate_package(_package(_review_spread()), policy)
    assert "LEG_AGE" not in fresh["flags"] and "LEG_SKEW" not in fresh["flags"] and fresh["skew_ms"] == 0
    old = (_leg(at=CUTOFF - timedelta(seconds=30)),
           _leg("O:XYZ261120C00104000", -1, "104", "0.85", "0.95", at=CUTOFF - timedelta(milliseconds=200)))
    item = evaluate_package(_package(old), policy)
    assert {"LEG_AGE", "LEG_SKEW"} <= set(item["flags"])
    assert item["legs"][0]["age_ms"] == 30000 and item["skew_ms"] == 29800
    skewed = (_leg(at=CUTOFF - timedelta(seconds=3)),
              _leg("O:XYZ261120C00104000", -1, "104", "0.85", "0.95", at=CUTOFF - timedelta(milliseconds=100)))
    item = evaluate_package(_package(skewed), policy)
    assert "LEG_SKEW" in item["flags"] and "LEG_AGE" not in item["flags"]
    stop_through = evaluate_package(_package((_leg(),), setup=SetupLevels(target=Decimal("105"), stop=Decimal("101"))),
                                    policy)
    assert "STOP_ALREADY_THROUGH" in stop_through["flags"]
    unpriced = evaluate_package(_package((_leg(),), spot=None), policy)
    assert unpriced["reason"] == "SPOT_UNAVAILABLE" and unpriced["cost"] == 0.05  # costs still recorded


# --- the window's record -------------------------------------------------------------------------------------------------

def _window(monkeypatch, count=1):
    """RECORD notes for an O1 single + its recorded debit vertical, an OS1 package, an O3 credit vertical and an F0DTE
    alert, with the window's inputs as the loader keeps them."""
    _record_on(monkeypatch)
    from options.domain import ContractType
    from options.strategies.domain import OptionSide

    from realtime.advanced_options_f0dte import F0DTE_EVALUATION_CONTRACT
    from realtime.advanced_options_o1_debit_vertical import O1DebitVerticalOutcome
    from realtime.option_portal_adapter import RealtimeOptionPackage, RealtimeOptionPackageLeg
    from realtime.preflight import ProviderTier
    from test_o1_debit_vertical import CUTOFF as DV_CUTOFF, INPUTS, LONG_CALL, _select

    cutoff = DV_CUTOFF

    def leg(index, contract, side, mark, at):
        return RealtimeOptionPackageLeg(
            leg_index=index, instrument_id=contract.instrument_id, contract_id=contract.contract_id,
            catalog_version_id=contract.catalog_version_id, contract_ticker=contract.contract_ticker, side=side,
            ratio=1, multiplier=100, strike=contract.strike, expiration_date=contract.expiration,
            contract_type=ContractType.CALL if contract.call_put == "C" else ContractType.PUT,
            entry_mark=Decimal(mark), entry_market_time=at, valuation_policy_sha256="a" * 64)

    def package(legs, event_id, exit_deadline=None):
        entry = max(row.entry_market_time for row in legs)
        return RealtimeOptionPackage(
            candidate_id=UUID(int=event_id.int + 7), event_id=event_id, matrix_id=UUID(int=1),
            candidate_identity_sha256="f" * 64, cohort_id=UUID(int=2), provider_tier=ProviderTier.MASSIVE_ADVANCED,
            entry_market_time=entry, entry_net_premium=Decimal("-100"), capital_at_risk=Decimal("100"),
            exit_deadline=exit_deadline or cutoff + timedelta(hours=4), legs=tuple(legs))

    vertical = _select()
    o1_invocations, o1_evaluations = [], []
    for number in range(count):
        event = UUID(int=1000 + number)
        event_at = cutoff - timedelta(minutes=3)
        o1_invocations.append(SimpleNamespace(
            event_id=event, source=SimpleNamespace(underlyer="AAPL", contract_type="CALL"),
            package=package((leg(0, LONG_CALL, OptionSide.BUY, "2.20", event_at),), event),
            debit_vertical=O1DebitVerticalOutcome(LONG_CALL.contract_ticker, vertical=vertical, used=False)))
        o1_evaluations.append(SimpleNamespace(event_id=event, selection_status="SELECTED" if number == 0 else
                                              "OBSERVATION", payload={}, package=None, underlyer="AAPL"))
    f0dte_event = UUID(int=3000)
    o1_evaluations.append(SimpleNamespace(
        event_id=f0dte_event, selection_status="SELECTED", underlyer="AAPL",
        payload={"contract": F0DTE_EVALUATION_CONTRACT, "underlyer": "AAPL", "direction": 1, "bid": "2.15",
                 "ask": "2.25", "spot": "340"},
        package=package((leg(0, LONG_CALL, OptionSide.BUY, "2.25", cutoff - timedelta(milliseconds=50)),), f0dte_event,
                        exit_deadline=cutoff + timedelta(minutes=45))))
    signal = SimpleNamespace(underlyer="AAPL", direction=1, target=Decimal("346"), stop=Decimal("336"),
                             signal_id="sig-1")
    os_event = UUID(int=4000)
    os_invocation = SimpleNamespace(event_id=os_event, signal=signal,
                                    package=o1_invocations[0].package, source=None)
    os_vertical = SimpleNamespace(outcomes=(SimpleNamespace(event_id=os_event, vertical=vertical, direction=1,
                                                            underlyer="AAPL"),))
    o3_event = UUID(int=5000)
    from test_o1_debit_vertical import LONG_PUT, SHORT_PUT

    o3_package = package((leg(0, LONG_PUT, OptionSide.SELL, "2.00", cutoff - timedelta(milliseconds=80)),
                          leg(1, SHORT_PUT, OptionSide.BUY, "0.70", cutoff - timedelta(milliseconds=90))), o3_event)
    snapshots = tuple(SimpleNamespace(contract_id=contract.contract_id, bid=Decimal(mark) - Decimal("0.05"),
                                      ask=Decimal(mark) + Decimal("0.05"), spot=Decimal("340"),
                                      mark_market_data_time=cutoff - timedelta(milliseconds=80))
                      for contract, mark in ((LONG_PUT, "2.00"), (SHORT_PUT, "0.70")))
    o3_invocation = SimpleNamespace(
        event_id=o3_event, package=o3_package, snapshots=snapshots, structural_invalidation=Decimal("336"),
        decision=SimpleNamespace(direction=1),
        candidate=SimpleNamespace(underlyer="AAPL", structure_type="PUT_CREDIT_VERTICAL", legs=tuple(
            SimpleNamespace(contract_id=contract.contract_id, risk_free_rate=0.04, dividend_yield=0.005)
            for contract in (LONG_PUT, SHORT_PUT))))
    plan = SimpleNamespace(
        cutoff=cutoff, rolling_state=SimpleNamespace(underlying_ticks=(
            SimpleNamespace(ticker="AAPL", evidence=SimpleNamespace(price=Decimal("340")), trade=None, quote=None),)),
        reference_state=SimpleNamespace(valuation_inputs=(SimpleNamespace(
            ticker="AAPL", expiration_date=LONG_CALL.expiration, risk_free_rate=Decimal("0.04"),
            dividend_yield=Decimal("0.005")),)))
    rows = [{"event_id": str(row.event_id), "quote_bid": "2.10", "quote_ask": "2.30",
             "quote_time": cutoff - timedelta(minutes=3)} for row in o1_invocations]
    ph.note_pkg_horizon_inputs(plan, rows, None)
    bar = lambda h, l, c: SimpleNamespace(high_price=Decimal(h), low_price=Decimal(l), close_price=Decimal(c),  # noqa
                                          bar_end=None)
    bars = [bar("341", "339", "340"), bar("341.5", "339.5", "341"), bar("341.2", "340", "340.5"),
            bar("341", "339.4", "340")]
    for index, row in enumerate(bars):
        row.bar_end = cutoff - timedelta(minutes=5 * (len(bars) - index))
    ph.note_pkg_horizon_bars(cutoff, {"AAPL": [(row, None) for row in bars]}, INPUTS)
    ph.note_pkg_horizon("O1", cutoff, o1_invocations, o1_evaluations)
    ph.note_pkg_horizon("OS1", cutoff, (os_invocation,),
                        (SimpleNamespace(event_id=os_event, selection_status="OBSERVATION"),), os_vertical)
    ph.note_pkg_horizon("O3", cutoff, (o3_invocation,), (SimpleNamespace(event_id=o3_event,
                                                                         selection_status="SELECTED"),))
    return cutoff


def _capture():
    lines = []

    def emit(event, document):
        lines.append(render_line(event, document))

    return lines, emit


def test_record_one_line_per_window_covering_every_lane(monkeypatch):
    cutoff = _window(monkeypatch)
    lines, emit = _capture()
    result = record_pkg_horizon(cutoff=cutoff, window_id="w-1", emit=emit)
    assert result["status"] == "OK" and len(lines) == 1
    event, body = lines[0].split(" ", 1)
    assert event == PKG_HORIZON_RECORD_EVENT and len(lines[0].encode()) < LINE_BYTE_LIMIT
    document = json.loads(body)
    assert body == json.dumps(document, sort_keys=True, separators=(",", ":"))  # sorted keys
    assert document["policy_sha256"] == pkg_horizon_policy().policy_sha256 and document["applied"] is False
    assert document["notes"] == {"O1": 1, "O3": 1, "OS1": 1} and document["stale_notes"] == 0
    roles = {(item["lane"], item["role"], item["kind"]) for item in document["items"]}
    assert roles == {("O1", "PACKAGE", "SINGLE"), ("O1", "O1DV_RECORD", "DEBIT_VERTICAL"),
                     ("F0DTE", "PACKAGE", "SINGLE"), ("OS1", "PACKAGE", "SINGLE"),
                     ("OS1", "OSDV_RECORD", "DEBIT_VERTICAL"), ("O3", "PACKAGE", "CREDIT_VERTICAL")}
    by = {(item["lane"], item["role"]): item for item in document["items"]}
    o1 = by[("O1", "PACKAGE")]
    # The cutoff mark (INPUTS) wins over the event's 3-minute-old quote.
    assert o1["legs"][0]["q"] == "M" and o1["cons"] == -2.25 and o1["mid"] == -2.2 and o1["pkg"] == -2.2
    assert o1["lv"]["tb"] == "OA2_1SD_TO_EXIT" and o1["lv"]["sb"] == "O1EP_150BP"
    assert by[("OS1", "PACKAGE")]["lv"] == {"t": 346.0, "s": 336.0, "tb": "OS_SIGNAL_TARGET", "sb": "OS_SIGNAL_STOP",
                                           "move": None, "mb": None}
    o3 = by[("O3", "PACKAGE")]
    assert o3["lv"]["sb"] == "O3_STRUCTURAL_INVALIDATION" and o3["lv"]["mb"] == "ATR5M" and o3["cons"] > 0
    assert by[("F0DTE", "PACKAGE")]["h"]["b"] == "F0DTE_TIME_EXIT"
    assert document["underlyings"]["AAPL"]["tr"] == 3
    assert document["items"][0]["n"] == {"SELECTED": 1}  # selected first
    for item in document["items"]:
        assert item["reason"] is None, item
        assert all(len(item["pl"][name]) == 3 for name in "TSX")
    assert ph._NOTES == [] and ph._INPUTS == {}  # drained


def test_events_on_one_package_are_one_item_and_the_line_is_deterministic(monkeypatch):
    cutoff = _window(monkeypatch, count=3)
    lines, emit = _capture()
    record_pkg_horizon(cutoff=cutoff, emit=emit)
    document = json.loads(lines[0].split(" ", 1)[1])
    o1 = next(item for item in document["items"] if (item["lane"], item["role"]) == ("O1", "PACKAGE"))
    assert o1["n"] == {"OBSERVATION": 2, "SELECTED": 1} and o1["ev"] == str(UUID(int=1000))
    again_lines, again = _capture()
    _window(monkeypatch, count=3)
    record_pkg_horizon(cutoff=cutoff, emit=again)
    strip = lambda line: {**json.loads(line.split(" ", 1)[1]), "seconds": 0}  # noqa: E731
    assert strip(again_lines[0]) == strip(lines[0])


def test_size_trimming_keeps_the_selected_first_and_the_counts_whole():
    policy = pkg_horizon_policy()
    items = []
    for number in range(150):
        status = {"SELECTED": 1} if number < 5 else {"NOT_SELECTED": 1}
        strike = 90 + number
        legs = (_leg(f"O:XYZ261120C{strike * 1000:08d}", 1, str(strike), "2.35", "2.45"),
                _leg(f"O:XYZ261120C{(strike + 5) * 1000:08d}", -1, str(strike + 5), "0.85", "0.95"))
        items.append(evaluate_package(_package(legs, statuses=status, event=f"e-{number:03d}"), policy))
    document = ph.pkg_horizon_document(
        cutoff=CUTOFF, window_id="w", policy=policy, items=items, notes={}, stale_notes=0,
        inputs=WindowInputs(CUTOFF), atr={}, failures=ph.Counter(), packages=150, seconds=0.0, o1_levels=None)
    line = render_line(PKG_HORIZON_RECORD_EVENT, document)
    assert len(line.encode()) <= LINE_BYTE_LIMIT
    assert document["items_total"] == 150 and 0 < document["listed"] < 150
    assert document["trimmed"] == 150 - document["listed"]
    assert [item["n"] for item in document["items"][:5]] == [{"SELECTED": 1}] * 5
    assert sum(document["summary"]["by_lane"].values()) == 150  # the summary counts every item
    twice = ph.pkg_horizon_document(
        cutoff=CUTOFF, window_id="w", policy=policy, items=list(reversed(items)), notes={}, stale_notes=0,
        inputs=WindowInputs(CUTOFF), atr={}, failures=ph.Counter(), packages=150, seconds=0.0, o1_levels=None)
    assert render_line(PKG_HORIZON_RECORD_EVENT, twice) == line  # deterministic, whatever the input order


# --- never raises --------------------------------------------------------------------------------------------------------

def test_never_raises(monkeypatch):
    _record_on(monkeypatch)
    lines, emit = _capture()
    # Broken notes: counted, the line still goes out.
    ph.note_pkg_horizon("O1", CUTOFF, (object(),), ())
    ph.note_pkg_horizon("O3", CUTOFF, (SimpleNamespace(event_id="x"),), ())
    ph.note_pkg_horizon("O1", CUTOFF - timedelta(minutes=5), (), ())  # an earlier window's note: dropped
    assert record_pkg_horizon(cutoff=CUTOFF, emit=emit)["status"] == "NO_PACKAGES"
    document = json.loads(lines[-1].split(" ", 1)[1])
    assert document["status"] == "NO_PACKAGES" and document["stale_notes"] == 1
    assert sum(document["adapter_failures"].values()) == 2
    # A broken input hook records its reason.
    ph.note_pkg_horizon_inputs(SimpleNamespace(cutoff=CUTOFF), [{"no": "event"}], None)
    record_pkg_horizon(cutoff=CUTOFF, emit=emit)
    assert json.loads(lines[-1].split(" ", 1)[1])["inputs"]["reasons"] == ["INPUTS:KeyError"]
    # A failure anywhere else: one RECORD_FAILED line.
    monkeypatch.setattr(ph, "pkg_horizon_policy", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    assert record_pkg_horizon(cutoff=CUTOFF, window_id="w", emit=emit) == {"status": "RECORD_FAILED"}
    assert lines[-1].startswith(PKG_HORIZON_RECORD_FAILED_EVENT + " ")
    assert json.loads(lines[-1].split(" ", 1)[1])["reason"] == "RuntimeError: boom"

    def broken_emit(*_args):
        raise OSError("stderr closed")

    assert record_pkg_horizon(cutoff=CUTOFF, emit=broken_emit) == {"status": "RECORD_FAILED"}
    # An invalid switch at window time (the service refuses to start with one): nothing, no raise.
    monkeypatch.setenv(PKG_HORIZON_SETTING, "ON")
    ph.note_pkg_horizon("O1", CUTOFF, (), ())
    assert ph._NOTES == [] and record_pkg_horizon(cutoff=CUTOFF, emit=emit) is None


def test_one_package_failing_does_not_stop_the_others(monkeypatch):
    cutoff = _window(monkeypatch)
    original = ph.evaluate_package

    def flaky(package, policy, **kwargs):
        if package.lane == "O3":
            raise ArithmeticError("bad")
        return original(package, policy, **kwargs)

    monkeypatch.setattr(ph, "evaluate_package", flaky)
    lines, emit = _capture()
    record_pkg_horizon(cutoff=cutoff, emit=emit)
    document = json.loads(lines[0].split(" ", 1)[1])
    assert document["adapter_failures"] == {"EVALUATE:ArithmeticError": 1}
    assert {item["lane"] for item in document["items"]} == {"O1", "F0DTE", "OS1"}
