"""G106 DQ1 (Nov 21 2026): OS setup revalidation at the current cutoff, REALTIME_V3_OS_SETUP_REVALIDATION OFF/RECORD/ON.

The rule (`realtime/advanced_options_os_setup_revalidation.py`): before any expression (RATIO, FLOW20, STOCK_ONLY) a live
OS1/OS2 signal is checked against the final 5m bars after its own bar (up to the window's Equity cutoff) and the spot at
the options cutoff: a touched stop, a reached target, or a spot through either level invalidates it; nothing observed
after the signal leaves it unverified (invalid). OFF changes nothing; RECORD adds a setup block to the lines; ON gives an
invalid setup no expression and leaves a valid one exactly as OFF.

DQ1b (Nov 21, policy v2): incomplete bars without a fresh spot are OSP_SETUP_INSUFFICIENT_HISTORY (v1's UNVERIFIED case is
one of them); the first breach of a signal id persists for the session (`test_os_setup_revalidation_dq1b.py`).
"""
import json
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_native_adapters as adapters
import realtime.advanced_options_native_loader as loader
from realtime.advanced_options_native_adapters import AdvancedOSParticipationInvocation
from realtime.advanced_options_os_participation import (
    OSParticipationLaneRecord,
    OSParticipationMode,
    OSParticipationPrint,
    contract_participation,
    evaluate_os_participation,
    os_participation_documents,
    os_participation_event_id,
    os_participation_policy,
    os_participation_policy_from,
    signal_view,
)
from realtime.advanced_options_os_setup_revalidation import (
    FIRST_INVALID_MEMO,
    FLAG_BARS_MISSING,
    FLAG_BARS_STALE,
    FLAG_SPOT_UNAVAILABLE,
    FLAG_STOP_CLOSED_THROUGH,
    OS_SETUP_IDENTITY_KEY,
    OS_SETUP_REVALIDATION_POLICY_DOCUMENT,
    OS_SETUP_REVALIDATION_POLICY_SHA256,
    OS_SETUP_REVALIDATION_SETTING,
    OS_SETUP_REVALIDATION_SETTING_EVENT,
    REASON_CHECK_FAILED,
    REASON_INSUFFICIENT_HISTORY,
    REASON_STOP_THROUGH_AT_CUTOFF,
    REASON_STOP_TOUCHED,
    REASON_TARGET_REACHED,
    REASON_TARGET_THROUGH_AT_CUTOFF,
    OSSetupRevalidationMode,
    check_signals,
    os_setup_revalidation_mode,
    revalidate_setup,
)
from realtime.preflight import DetectorFamily

UTC = timezone.utc
POLICY_SHA256 = "352560464ad7583e036c5808da4133f7c4bc070bc909446c7134aec9c03d1aec"  # v1 was 5e7f5711c5bd89aecc032aeb460392978d1628c2bb1b8b9d688cf12f6cace352
SESSION = date(2026, 11, 16)
T0 = datetime(2026, 11, 16, 14, 40, tzinfo=UTC)  # the signal bar's end
CONFIRMATION = "REALTIME_V3_OS_PARTICIPATION_CONFIRMATION"
STOCK_ARM = "REALTIME_V3_OS_STOCK_ARM"  # retired in switch batch 2: ignored


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    for key in (OS_SETUP_REVALIDATION_SETTING, CONFIRMATION, STOCK_ARM, "REALTIME_V3_OS_PARTICIPATION",
                "REALTIME_V3_OS_REFILL", "REALTIME_V3_OS_ZERO_DTE_GATE"):
        monkeypatch.delenv(key, raising=False)
    os_participation_policy.cache_clear()
    FIRST_INVALID_MEMO.clear()  # DQ1b: the per-process first-invalid memory never leaks between tests
    yield
    os_participation_policy.cache_clear()
    FIRST_INVALID_MEMO.clear()


def _signal(direction=1, *, stop="100", target="102.2", market_time=T0, sid="sig-a", underlyer="NVDA"):
    return SimpleNamespace(signal_id=sid, underlyer=underlyer, direction=direction, stop=Decimal(stop),
                           target=Decimal(target), market_time=market_time, session_date=SESSION)


def _bar(minutes_after, low, high, close, *, session=SESSION, interval="5m", base=T0):
    return SimpleNamespace(interval=interval, session_date=session, bar_end=base + timedelta(minutes=minutes_after),
                           low_price=Decimal(str(low)), high_price=Decimal(str(high)), close_price=Decimal(str(close)))


def _check(signal, bars, *, cutoff_minutes, spot=None, mode=OSSetupRevalidationMode.RECORD, spot_age=30):
    """A fresh spot by default (30 s before the cutoff); `spot_age=None` = a spot without a market time."""
    cutoff = T0 + timedelta(minutes=cutoff_minutes)
    return revalidate_setup(signal, [(bar, None) for bar in bars], equity_cutoff=cutoff, spot=spot, mode=mode,
                            spot_time=None if spot_age is None else cutoff - timedelta(seconds=spot_age),
                            options_cutoff=cutoff)


# --- switch, policy, start ------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert os_setup_revalidation_mode({}) is OSSetupRevalidationMode.OFF
    assert os_setup_revalidation_mode({OS_SETUP_REVALIDATION_SETTING: "  "}) is OSSetupRevalidationMode.OFF
    assert os_setup_revalidation_mode({OS_SETUP_REVALIDATION_SETTING: "off"}) is OSSetupRevalidationMode.OFF
    assert os_setup_revalidation_mode({OS_SETUP_REVALIDATION_SETTING: " record "}) is OSSetupRevalidationMode.RECORD
    assert os_setup_revalidation_mode({OS_SETUP_REVALIDATION_SETTING: "On"}) is OSSetupRevalidationMode.ON
    for bad in ("YES", "1", "TRUE", "SHADOW", "ONN"):
        with pytest.raises(ValueError, match=OS_SETUP_REVALIDATION_SETTING):
            os_setup_revalidation_mode({OS_SETUP_REVALIDATION_SETTING: bad})


def test_policy_is_pinned_and_names_every_rule():
    assert OS_SETUP_REVALIDATION_POLICY_SHA256 == POLICY_SHA256
    document = OS_SETUP_REVALIDATION_POLICY_DOCUMENT
    assert document["version"] == "os_setup_revalidation_v2"
    assert document["first_invalidation"]["memory"].startswith("PER_PROCESS")
    assert document["insufficient_history"]["valid"] is False
    assert document["stop"]["rule"] == "TOUCH" and document["stop"]["permanent"] is True
    assert document["applies_to"] == ["RATIO", "FLOW20", "STOCK_ONLY"] and document["re_entry"] == "a new signal_id only"


@pytest.mark.parametrize("value", ["YES", "RECORDED"])
def test_window_service_refuses_an_invalid_value_and_logs_the_setting(monkeypatch, capsys, value):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(OS_SETUP_REVALIDATION_SETTING, value)
    with pytest.raises(ValueError, match=OS_SETUP_REVALIDATION_SETTING):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
    for good in ("RECORD", "ON", "OFF"):
        monkeypatch.setenv(OS_SETUP_REVALIDATION_SETTING, good)
        capsys.readouterr()
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
        lines = [line for line in capsys.readouterr().err.splitlines()
                 if line.startswith(OS_SETUP_REVALIDATION_SETTING_EVENT + " ")]
        assert len(lines) == 1
        setting = json.loads(lines[0].split(" ", 1)[1])
        memo = setting.pop("memo")
        assert setting == {"mode": good, "policy": "os_setup_revalidation_v2", "policy_sha256": POLICY_SHA256,
                           "setting": OS_SETUP_REVALIDATION_SETTING}
        assert memo["scope"] == "PER_PROCESS" and memo["bound"] == 5000 and memo["process_started_at"]


# --- the rule ---------------------------------------------------------------------------------------------------------

def test_a_setup_between_stop_and_target_with_full_bars_and_spot_is_valid():
    check = _check(_signal(), [_bar(5, "100.4", "101.9", "101.5"), _bar(10, "100.8", "102.1", "101.7")],
                   cutoff_minutes=10, spot="101.6")
    assert check.valid and check.reasons == () and check.flags == ()
    assert check.document["later_bars"] == check.document["expected_bars"] == 2
    assert check.document["last_bar_end"] == (T0 + timedelta(minutes=10)).isoformat()
    assert check.document["policy_sha256"] == POLICY_SHA256 and check.document["valid"] is True


def test_bullish_stop_touch_invalidates_and_a_close_through_is_flagged_apart():
    touched = _check(_signal(), [_bar(5, "100.0", "101.5", "100.9")], cutoff_minutes=5, spot="101")
    assert not touched.valid and touched.reasons == (REASON_STOP_TOUCHED,)
    assert FLAG_STOP_CLOSED_THROUGH not in touched.flags  # touched, but it closed above
    assert touched.document["stop_touched_at"] == (T0 + timedelta(minutes=5)).isoformat()
    closed = _check(_signal(), [_bar(5, "98.5", "100.4", "99.0")], cutoff_minutes=5, spot="101")
    assert closed.reasons == (REASON_STOP_TOUCHED,) and FLAG_STOP_CLOSED_THROUGH in closed.flags
    assert closed.document["stop_closed_through_at"] == (T0 + timedelta(minutes=5)).isoformat()


def test_a_breach_followed_by_a_recovery_stays_invalid_at_every_later_cutoff():
    bars = [_bar(5, "99.8", "100.9", "100.6"), _bar(10, "100.7", "101.8", "101.6"), _bar(15, "101.0", "102.0", "101.9")]
    for minutes in (5, 10, 15):
        check = _check(_signal(), bars[: minutes // 5], cutoff_minutes=minutes, spot="101.8")
        assert not check.valid and check.reasons == (REASON_STOP_TOUCHED,), minutes
        assert check.document["stop_touched_at"] == (T0 + timedelta(minutes=5)).isoformat()


def test_bullish_target_reached_consumes_the_setup():
    check = _check(_signal(), [_bar(5, "101.0", "102.2", "102.0")], cutoff_minutes=5, spot="101.9")
    assert not check.valid and check.reasons == (REASON_TARGET_REACHED,)


def test_bearish_mirror_stop_above_target_below():
    bearish = _signal(-1, stop="100", target="97.8")
    assert _check(bearish, [_bar(5, "98.5", "99.6", "99.0")], cutoff_minutes=5, spot="98.9").valid
    stopped = _check(bearish, [_bar(5, "98.5", "100.0", "99.5")], cutoff_minutes=5, spot="99.4")
    assert stopped.reasons == (REASON_STOP_TOUCHED,) and FLAG_STOP_CLOSED_THROUGH not in stopped.flags
    closed = _check(bearish, [_bar(5, "99.5", "101.0", "100.6")], cutoff_minutes=5, spot="99.4")
    assert closed.reasons == (REASON_STOP_TOUCHED,) and FLAG_STOP_CLOSED_THROUGH in closed.flags
    reached = _check(bearish, [_bar(5, "97.8", "99.2", "98.0")], cutoff_minutes=5, spot="98.1")
    assert reached.reasons == (REASON_TARGET_REACHED,)
    # The bullish thresholds do not apply: a high above the target and a low above the stop are fine for a bear.
    assert _check(bearish, [_bar(5, "98.0", "99.9", "98.5")], cutoff_minutes=5, spot="98.6").valid


@pytest.mark.parametrize("direction,spot,reason", [
    (1, "100", REASON_STOP_THROUGH_AT_CUTOFF), (1, "99.9", REASON_STOP_THROUGH_AT_CUTOFF),
    (1, "102.2", REASON_TARGET_THROUGH_AT_CUTOFF), (1, "103", REASON_TARGET_THROUGH_AT_CUTOFF),
    (-1, "100", REASON_STOP_THROUGH_AT_CUTOFF), (-1, "97.8", REASON_TARGET_THROUGH_AT_CUTOFF),
])
def test_the_spot_at_the_options_cutoff_at_or_through_a_level_invalidates(direction, spot, reason):
    signal = _signal(direction, stop="100", target="102.2" if direction == 1 else "97.8")
    fine = "101" if direction == 1 else "99"
    assert _check(signal, [_bar(5, fine, fine, fine)], cutoff_minutes=5, spot=fine).valid
    check = _check(signal, [_bar(5, fine, fine, fine)], cutoff_minutes=5, spot=spot)
    assert not check.valid and check.reasons == (reason,)


def test_cutoff_boundary_no_lookahead_and_the_signal_bar_itself_does_not_count():
    signal = _signal()
    at_cutoff = _bar(10, "99.0", "101.0", "100.5")
    after_cutoff = _bar(15, "98.0", "101.0", "99.0")
    own_bar = _bar(0, "99.0", "101.1", "101.1")  # the signal bar: its low below the stop is how it broke out
    assert not _check(signal, [_bar(5, "100.5", "101", "100.8"), at_cutoff], cutoff_minutes=10, spot="101").valid
    clean = _check(signal, [own_bar, _bar(5, "100.5", "101", "100.8"), after_cutoff], cutoff_minutes=10, spot="101")
    assert clean.reasons == () and clean.document["later_bars"] == 1
    assert clean.flags == (FLAG_BARS_MISSING, FLAG_BARS_STALE)  # the 10-minute bar is not in yet


def test_missing_and_stale_bars_are_flags_unless_nothing_at_all_was_observed():
    signal = _signal()
    partial = _check(signal, [_bar(5, "100.5", "101", "100.8")], cutoff_minutes=15, spot="101")
    assert partial.valid and partial.flags == (FLAG_BARS_MISSING, FLAG_BARS_STALE)
    no_bars_spot_ok = _check(signal, [], cutoff_minutes=15, spot="101")
    assert no_bars_spot_ok.valid and no_bars_spot_ok.flags == (FLAG_BARS_MISSING, FLAG_BARS_STALE)
    nothing = _check(signal, [], cutoff_minutes=15, spot=None)
    assert not nothing.valid and nothing.reasons == (REASON_INSUFFICIENT_HISTORY,)  # v2 (v1: UNVERIFIED)
    assert nothing.flags == (FLAG_BARS_MISSING, FLAG_BARS_STALE, FLAG_SPOT_UNAVAILABLE)
    for bad_spot in ("0", "-1", "nan", "abc"):  # an unusable price is no observation
        assert _check(signal, [], cutoff_minutes=15, spot=bad_spot).reasons == (REASON_INSUFFICIENT_HISTORY,)
    # Found at the Equity cutoff itself: no later interval yet, nothing to verify, and a missing spot is only a flag.
    fresh = _check(signal, [], cutoff_minutes=0, spot=None)
    assert fresh.valid and fresh.flags == (FLAG_SPOT_UNAVAILABLE,) and fresh.document["expected_bars"] == 0
    # Bars of another session or interval never count.
    other = _check(signal, [_bar(5, "90", "90", "90", session=date(2026, 11, 13)), _bar(5, "90", "90", "90",
                                                                                         interval="15m")],
                   cutoff_minutes=5, spot=None)
    assert other.reasons == (REASON_INSUFFICIENT_HISTORY,)


def test_re_entry_needs_a_new_signal_identity():
    first = _signal(sid="sig-first")
    breach = _bar(5, "99.9", "100.8", "100.2")
    second = _signal(sid="sig-second", market_time=T0 + timedelta(minutes=10), target="103.0")  # a later breakout
    later = [breach, _bar(10, "100.3", "101.5", "101.4"), _bar(15, "101.0", "101.9", "101.8")]
    checks = check_signals([(first, False), (second, True)], {"NVDA": [(bar, None) for bar in later]},
                           equity_cutoff=T0 + timedelta(minutes=15), spots={"NVDA": "101.8"},
                           mode=OSSetupRevalidationMode.ON)
    assert not checks["sig-first"].valid and checks["sig-first"].reasons == (REASON_STOP_TOUCHED,)
    assert checks["sig-second"].valid and checks["sig-second"].document["later_bars"] == 1


def test_check_signals_is_off_by_default_and_never_raises():
    assert check_signals([(_signal(), True)], {}, equity_cutoff=T0, spots={}, mode=OSSetupRevalidationMode.OFF) == {}
    broken = SimpleNamespace(signal_id="sig-x", underlyer="NVDA", direction=1, stop=None, target=None,
                             market_time=T0, session_date=SESSION)
    checks = check_signals([(broken, True)], {}, equity_cutoff=T0, spots={}, mode=OSSetupRevalidationMode.ON)
    assert not checks["sig-x"].valid and checks["sig-x"].reasons == (REASON_CHECK_FAILED,)
    assert checks["sig-x"].document["applied"] is True and "error" in checks["sig-x"].document


def test_the_review_reproducer_is_now_caught_with_the_real_detector():
    """docs/g106/G106_DETECTOR_QUALITY_REPRO_20261121.py: closes 100, 101.1, 99; the bullish OS1 signal (stop 100)
    stayed live and a qualifying call confirmed it. The check sees the 99 close."""
    from test_os_participation import OPEN, _bars, _live

    cutoff = OPEN + timedelta(minutes=15)
    bars = _bars(100, 101.1, 99)
    signal, first = next((signal, first) for signal, first in _live(bars, cutoff, cutoff + timedelta(seconds=40))
                         if signal.detector_id == "OS1" and int(signal.direction) == 1)
    assert signal.stop == Decimal("100")
    check = revalidate_setup(signal, bars, equity_cutoff=cutoff, spot=None)
    assert not check.valid and check.reasons == (REASON_STOP_TOUCHED,)
    assert FLAG_STOP_CLOSED_THROUGH in check.flags and check.document["later_bars"] == 1
    # Today's v2 still confirms it (unchanged by this build); ON keeps it from any expression (loader tests below).
    ticker = "O:NVDA261127C00101000"
    prints = [OSParticipationPrint(contract_ticker=ticker, underlyer="NVDA", call_put="C", event_time=cutoff, size=100,
                                   premium=Decimal("10000"), side_class="AT_OR_ABOVE_ASK", multi_leg=False,
                                   day_volume=600, open_interest=100)]
    outcome = evaluate_os_participation(signal_view(signal, first), contract_participation(prints, cutoff),
                                        cutoff=cutoff, policy=os_participation_policy_from({}),
                                        packageable=lambda _: True)
    assert outcome.confirmed and outcome.setup is None


# --- the loader: OFF nothing, RECORD records, ON decides ---------------------------------------------------------------

FIX_CUTOFF = datetime(2026, 10, 16, 14, 38, tzinfo=UTC)  # the fixture signal's Equity cutoff (bar 14:28 + 2 bars)


def _fixture_bars(*, breach: bool):
    session = date(2026, 10, 16)
    base = datetime(2026, 10, 16, 14, 28, tzinfo=UTC)
    second = ("99.8", "101.0", "100.6") if breach else ("100.8", "101.9", "101.6")
    return {"AAPL": [(_bar(5, "100.5", "101.6", "101.3", session=session, base=base), None),
                     (_bar(10, *second, session=session, base=base), None)]}


def _setup_loader(monkeypatch, *, breach, spot=None, vertical=None, prints=None):
    """The OS1 fixture signal (AAPL bullish, stop 100, target 102.2, bar end 14:28) with two later 5m bars; the plan's
    Equity cutoff 14:38."""
    from test_os_participation import CUTOFF, _Cursor, _lanes, _plan

    invocation, lanes = _lanes()
    sig = invocation.signal
    plan = SimpleNamespace(**vars(_plan()), equity_input_receipt=SimpleNamespace(cutoff=FIX_CUTOFF))
    call = f"O:{sig.underlyer}261120C00180000"
    if prints is None:
        prints = (OSParticipationPrint(call, sig.underlyer, "C", CUTOFF - timedelta(minutes=5), 10, Decimal("1000"),
                                       "AT_OR_ABOVE_ASK", False, 1500, 300),)
    if vertical is None:
        contract = SimpleNamespace(instrument_id=9001, contract_id=101, catalog_version_id=7, contract_ticker=call,
                                   call_put="C", strike=Decimal("180"), expiration=date(2026, 11, 20), multiplier=100)
        mark = SimpleNamespace(instrument_id=9001, bid=Decimal("1.0"), ask=Decimal("1.2"), mark=Decimal("1.1"),
                               market_time=CUTOFF - timedelta(milliseconds=300), evidence_id=uuid5(NAMESPACE_URL, "m"))
        vertical = SimpleNamespace(by_ticker={call: contract}, marks={9001: mark},
                                   spots={} if spot is None else {sig.underlyer: Decimal(spot)})
    bars = _fixture_bars(breach=breach)

    def inputs(cursor, plan, captured):
        return {"OS1": [(sig, False)], "OS2": []}, prints, vertical, bars

    monkeypatch.setattr(loader, "_os_participation_inputs", inputs)
    monkeypatch.setattr(loader, "_packages_for_events", lambda cursor, **kwargs: {})

    def apply(mode, setup=None, **env):
        if setup is None:
            monkeypatch.delenv(OS_SETUP_REVALIDATION_SETTING, raising=False)
        else:
            monkeypatch.setenv(OS_SETUP_REVALIDATION_SETTING, setup)
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        os_participation_policy.cache_clear()
        return loader._apply_os_participation(_Cursor(), plan, mode, lanes, {})

    return apply, sig, plan, call


@pytest.mark.parametrize("breach", [False, True])
def test_off_and_unset_add_nothing_and_record_changes_no_decision(monkeypatch, breach):
    apply, sig, plan, call = _setup_loader(monkeypatch, breach=breach)
    for os_mode in (OSParticipationMode.RECORD, OSParticipationMode.ON):
        (unset, unset_id), _ = apply(os_mode)
        (off, off_id), _ = apply(os_mode, "OFF")
        (record, record_id), _ = apply(os_mode, "RECORD")
        assert unset == off == record and unset_id == off_id == record_id  # the record never enters the comparison
        assert unset.record.outcomes[0].setup is None and off.record.setup_mode == "OFF"
        lines, window = os_participation_documents(unset.record, {})
        assert "setup" not in lines[0] and "setup" not in window
        setup = record.record.outcomes[0].setup
        assert setup["valid"] is (not breach) and setup["applied"] is False and setup["mode"] == "RECORD"
        assert setup["confirmed_without_check"] is True and setup["packageable_without_check"] is True
        lines, window = os_participation_documents(record.record, {})
        assert lines[0]["setup"] == setup
        assert window["setup"]["checked"] == 1 and window["setup"]["invalid"] == int(breach)
        assert window["setup"]["invalid_confirmed"] == int(breach)
        if breach:
            assert window["setup"]["reasons"] == {REASON_STOP_TOUCHED: 1}


def test_on_gives_an_invalid_setup_no_expression_and_no_package(monkeypatch, capsys):
    apply, sig, plan, call = _setup_loader(monkeypatch, breach=True)
    (off, off_identity), _ = apply(OSParticipationMode.ON)
    assert off.invocations[0].outcome.confirmed_contract == call and off.invocations[0].package is not None
    (on, identity), _ = apply(OSParticipationMode.ON, "ON")
    (v2,) = on.invocations
    assert isinstance(v2, AdvancedOSParticipationInvocation)
    assert v2.outcome.confirmed_contract is None and v2.package is None and v2.outcome.candidates == 0
    assert v2.outcome.reasons == (REASON_STOP_TOUCHED,) and v2.outcome.best is None and v2.outcome.refill is None
    assert v2.outcome.setup["applied"] is True and v2.outcome.setup["confirmed_without_check"] is None
    assert v2.event_id == os_participation_event_id("OS1", str(sig.signal_id), None)
    assert identity[-1] == (OS_SETUP_IDENTITY_KEY, POLICY_SHA256) and identity != off_identity
    evaluation = adapters._os_participation_evaluation(DetectorFamily.OS1, v2, plan.cutoff)
    assert evaluation.selection_status == "NOT_SELECTED" and evaluation.package is None
    assert evaluation.payload["decision"]["reasons"] == [REASON_STOP_TOUCHED]
    assert evaluation.payload["decision"]["setup"]["valid"] is False
    lines, window = os_participation_documents(on.record, {})
    assert lines[0]["v2"]["outcome"] == "UNMATCHED" and lines[0]["setup"]["reasons"] == [REASON_STOP_TOUCHED]
    assert window["setup"]["applied"] is True and window["setup"]["invalid"] == 1
    assert window["setup"]["invalid_confirmed"] == 0  # ON never evaluated it


def test_on_equals_off_on_a_still_valid_setup(monkeypatch):
    apply, sig, plan, call = _setup_loader(monkeypatch, breach=False)
    (off, off_identity), _ = apply(OSParticipationMode.ON)
    (on, identity), _ = apply(OSParticipationMode.ON, "ON")
    assert on.invocations == off.invocations  # same event, outcome, package and policy
    assert on.invocations[0].package == off.invocations[0].package and on.invocations[0].package is not None
    assert identity == (*off_identity, (OS_SETUP_IDENTITY_KEY, POLICY_SHA256))
    evaluation = adapters._os_participation_evaluation(DetectorFamily.OS1, on.invocations[0], plan.cutoff)
    assert evaluation.selection_status == "SELECTED" and evaluation.payload["decision"]["setup"]["valid"] is True
    assert "setup" not in adapters._os_participation_evaluation(
        DetectorFamily.OS1, off.invocations[0], plan.cutoff).payload["decision"]


def test_on_flow20_confirmation_never_reaches_an_invalid_setup(monkeypatch):
    from test_os_participation import CUTOFF

    apply, sig, plan, call = _setup_loader(monkeypatch, breach=True, prints=tuple(
        OSParticipationPrint(contract_ticker="O:AAPL261120C00180000", underlyer="AAPL", call_put="C",
                             event_time=CUTOFF - timedelta(minutes=minutes), size=400, premium=Decimal("80000"),
                             side_class="AT_OR_ABOVE_ASK", multi_leg=False, day_volume=1500, open_interest=300,
                             side_confidence="HIGH") for minutes in (2, 4, 6)))
    env = {CONFIRMATION: "FLOW20"}
    (off, _), _ = apply(OSParticipationMode.ON, **env)
    (on, identity), _ = apply(OSParticipationMode.ON, "ON", **env)
    assert off.invocations[0].outcome.confirmed_contract == call  # FLOW20 confirms today
    assert on.invocations[0].outcome.confirmed_contract is None and on.invocations[0].package is None
    assert on.invocations[0].outcome.reasons == (REASON_STOP_TOUCHED,)
    assert on.invocations[0].outcome.flow20 is not None and on.invocations[0].outcome.flow20["confirmed"] is True


def test_on_stock_only_gives_an_invalid_setup_no_stock_expression_and_keeps_no_stored_package(monkeypatch):
    from test_os_stock_arm_fu3 import _vertical

    from test_os_participation import _lanes, _plan

    sig = _lanes()[0].signal
    vertical, cp = _vertical(sig, _plan().cutoff, spot=Decimal("101"))
    apply, sig, plan, _call = _setup_loader(monkeypatch, breach=True, vertical=vertical, prints=())
    (off, _), _ = apply(OSParticipationMode.ON, **{CONFIRMATION: "STOCK_ONLY"})
    assert off.invocations[0].outcome.confirmed_contract is not None and off.invocations[0].package is not None
    stored = off.invocations[0].package
    monkeypatch.setattr(loader, "_packages_for_events", lambda cursor, **kwargs: {off.invocations[0].event_id: stored})
    (on, identity), _ = apply(OSParticipationMode.ON, "ON", **{CONFIRMATION: "STOCK_ONLY"})
    (v2,) = on.invocations
    assert v2.outcome.confirmed_contract is None and v2.package is None  # no sticky re-confirmation either
    assert v2.outcome.reasons == (REASON_STOP_TOUCHED,) and v2.outcome.best is None
    # The retired stock arm RECORD lane's key (switch batch 2) changes nothing.
    (rec, rec_identity), _ = apply(OSParticipationMode.ON, "ON", **{CONFIRMATION: "STOCK_ONLY", STOCK_ARM: "RECORD"})
    assert rec.invocations == on.invocations and rec_identity == identity
    assert "stock_arm" not in vars(type(rec.record)).get("__dataclass_fields__", {})


def test_on_stock_only_valid_setup_is_unchanged(monkeypatch):
    from test_os_stock_arm_fu3 import _vertical

    from test_os_participation import _lanes, _plan

    sig = _lanes()[0].signal
    vertical, cp = _vertical(sig, _plan().cutoff, spot=Decimal("101"))
    apply, sig, plan, _call = _setup_loader(monkeypatch, breach=False, vertical=vertical, prints=())
    (off, off_identity), _ = apply(OSParticipationMode.ON, **{CONFIRMATION: "STOCK_ONLY"})
    (on, identity), _ = apply(OSParticipationMode.ON, "ON", **{CONFIRMATION: "STOCK_ONLY"})
    assert on.invocations == off.invocations and on.invocations[0].package is not None
    assert identity == (*off_identity, (OS_SETUP_IDENTITY_KEY, POLICY_SHA256))


def test_a_spot_through_the_stop_at_the_options_cutoff_invalidates_in_the_loader(monkeypatch):
    apply, sig, plan, call = _setup_loader(monkeypatch, breach=False, spot="99.95")
    (on, _), _ = apply(OSParticipationMode.ON, "ON")
    assert on.invocations[0].outcome.reasons == (REASON_STOP_THROUGH_AT_CUTOFF,)
    (rec, _), _ = apply(OSParticipationMode.ON, "RECORD")
    assert rec.invocations[0].package is not None and rec.record.outcomes[0].setup["spot"] == "99.95"


def test_lanes_blocked_or_without_inputs_record_the_mode_and_nothing_else(monkeypatch):
    from test_os_participation import _Cursor, _lanes, _plan

    invocation, lanes = _lanes()

    def broken(cursor, plan, captured):
        raise RuntimeError("read")

    monkeypatch.setattr(loader, "_os_participation_inputs", broken)
    monkeypatch.setenv(OS_SETUP_REVALIDATION_SETTING, "ON")
    (os1, _), (os2, _) = loader._apply_os_participation(_Cursor(), _plan(), OSParticipationMode.RECORD, lanes, {})
    assert os1.record.setup_mode == "ON" and os1.record.outcomes == ()
    assert os2.record.status == "LANE_BLOCKED" and os2.record.setup_mode == "ON"
    lines, window = os_participation_documents(os1.record, {})
    assert lines == [] and window["setup"]["checked"] == 0


def test_three_value_inputs_still_work_and_leave_the_setup_unverifiable(monkeypatch):
    """A caller (or test double) that returns no bars: RECORD checks with what it has (the spot)."""
    from test_os_participation import _Cursor, _lanes, _plan

    invocation, lanes = _lanes()
    sig = invocation.signal
    monkeypatch.setattr(loader, "_os_participation_inputs",
                        lambda cursor, plan, captured: ({"OS1": [(sig, True)], "OS2": []}, (), None))
    monkeypatch.setenv(OS_SETUP_REVALIDATION_SETTING, "RECORD")
    plan = SimpleNamespace(**vars(_plan()), equity_input_receipt=SimpleNamespace(cutoff=FIX_CUTOFF))
    (os1, _), _ = loader._apply_os_participation(_Cursor(), plan, OSParticipationMode.RECORD, lanes, {})
    setup = os1.record.outcomes[0].setup
    assert setup["reasons"] == [REASON_INSUFFICIENT_HISTORY] and setup["later_bars"] == 0
    assert setup["expected_bars"] == 2


@pytest.mark.parametrize("mode", ["OFF", "RECORD", "ON"])
def test_the_real_inputs_read_hands_the_session_bars_to_the_check_only_when_on_or_record(monkeypatch, mode):
    """`_os_participation_inputs` over a fake cursor (as test_os_participation): OFF returns exactly its three values;
    RECORD / ON add the 5m bars per underlying it already read (no extra read). The fixture's OS1 signal (14:40,
    trigger 101.1, stop 100, target 102.2) stays alive for 30 minutes, but the next bar's high 102.5 consumed its
    target: RECORD / ON see it."""
    from test_os_participation import OPEN, SECURITY, SESSION as FIXTURE_SESSION, _bars, _row

    bars = _bars(100, 101.1, 101.5, 101.6, 101.7, 101.8, 101.9)
    daily = {"NVDA": [item for item in bars if item[0].interval == "1d"]}
    five = [_row(item[0]) for item in bars if item[0].interval == "5m"]
    equity_cutoff = OPEN + timedelta(minutes=35)
    reads = []

    def known(cursor, **kwargs):
        reads.append(kwargs)
        return {77: [row for row in five if row["bar_end"] <= kwargs["end"]]}

    monkeypatch.setattr(loader, "load_known_bar_revisions_cursor", known)
    monkeypatch.setattr(loader, "load_o1_vertical_inputs_cursor", lambda cursor, plan: "VERTICAL")

    class Cursor:
        def execute(self, sql, params=None):
            self.result = ([{"instrument_id": 77, "security_id": str(SECURITY)}]
                           if sql.startswith("SELECT instrument_id,security_id") else [])

        def fetchall(self):
            return self.result

    from uuid import UUID

    plan = SimpleNamespace(
        cutoff=OPEN + timedelta(minutes=39, seconds=50),
        equity_input_receipt=SimpleNamespace(cutoff=equity_cutoff),
        enrollment=SimpleNamespace(equity_plan=SimpleNamespace(security_ids=(("NVDA", SECURITY),))),
        control_plane=SimpleNamespace(universe=SimpleNamespace(option_underlyings=("NVDA",)),
                                      cohort_id=UUID("b096f5b7-2371-5522-925d-cf4db3912b9c"),
                                      session_date=FIXTURE_SESSION),
        source_flow=SimpleNamespace(source_flow_id=UUID("22222222-2222-4222-8222-222222222222")),
        rolling_state=SimpleNamespace(committed_offset=10),
    )
    captured = {DetectorFamily.OS1: {"by_ticker": daily, "signals": (), "known_by": equity_cutoff}}
    monkeypatch.setenv(OS_SETUP_REVALIDATION_SETTING, mode)
    values = loader._os_participation_inputs(Cursor(), plan, captured)
    assert len(reads) == 1  # one bar read in every mode
    if mode == "OFF":
        assert len(values) == 3
        return
    signals, prints, vertical, intraday = values
    assert [bar.bar_end for bar, _created in intraday["NVDA"]] == [
        OPEN + timedelta(minutes=5 * index) for index in range(1, 8)]
    (os1,) = signals["OS1"]
    checks = check_signals([os1], intraday, equity_cutoff=equity_cutoff, spots={},
                           mode=OSSetupRevalidationMode(mode))
    check = checks[str(os1[0].signal_id)]
    assert not check.valid and check.reasons == (REASON_TARGET_REACHED,)
    assert check.document["target_reached_at"] == (OPEN + timedelta(minutes=15)).isoformat()
    assert check.document["later_bars"] == check.document["expected_bars"] == 5
