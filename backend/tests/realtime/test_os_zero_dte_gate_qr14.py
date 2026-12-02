"""G106 QR14 (Nov 19 EOD verdict): REALTIME_V3_OS_ZERO_DTE_GATE on OS v2 (OFF / RECORD / ON).

Nov 19: every v2 confirmation was O:QQQ261119P00672000, a 0DTE deep-ITM put with day volume / prior OI 158.7 (40,789 /
257). The gate drops candidates expiring on the cutoff's exchange date. OFF = v2 exactly; RECORD = v2 plus a record block;
ON = v2 without them, and the gate's document joins the v2 policy."""

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import NAMESPACE_URL, uuid5

import pytest

from realtime.advanced_options_lane_funnel import REJECTED, reason_class
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_os_participation import (
    OS_PARTICIPATION_CONFIRMATION_SETTING,
    OS_ZERO_DTE_GATE_SETTING,
    OS_ZERO_DTE_GATE_SHA256,
    REASON_ZERO_DTE_GATED,
    OSParticipationLaneRecord,
    OSParticipationMode,
    OSParticipationPrint,
    OSRefillMode,
    OSSignalView,
    OSZeroDteGateMode,
    contract_expiration,
    contract_participation,
    evaluate_os_participation,
    expires_by_cutoff_date,
    flow20_by_underlying,
    os_participation_documents,
    os_participation_policy,
    os_participation_policy_from,
    os_zero_dte_gate_mode,
)

UTC = timezone.utc
CUTOFF = datetime(2026, 11, 16, 18, 0, tzinfo=UTC)  # exchange date Nov 16
# The v2 policy with the gate (permanent ON since r189, was REALTIME_V3_OS_ZERO_DTE_GATE=ON; gate-off hash 00cd2392...).
POLICY_DEFAULT_SHA256 = "bd7f9d367f1be06ac311e8c7dd2d22731ce5ac770a26226811f56f2cdf1b8a73"
ZERO = "O:NVDA261116P00170000"  # expires on the cutoff's exchange date
ZERO_B = "O:NVDA261116P00165000"
PUT = "O:NVDA261127P00170000"  # DTE 4
PUT2 = "O:NVDA261127P00160000"


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    for key in (OS_ZERO_DTE_GATE_SETTING, OS_PARTICIPATION_CONFIRMATION_SETTING, "REALTIME_V3_OS_PARTICIPATION",
                "REALTIME_V3_OS_REFILL"):
        monkeypatch.delenv(key, raising=False)
    os_participation_policy.cache_clear()
    o1_liquidity_floor_policy.cache_clear()
    yield
    os_participation_policy.cache_clear()
    o1_liquidity_floor_policy.cache_clear()


def _print(ticker, minutes_before, *, oi, volume, size=10, premium="1000", side="AT_OR_ABOVE_ASK", underlyer="NVDA",
           cutoff=CUTOFF):
    return OSParticipationPrint(
        contract_ticker=ticker, underlyer=underlyer, call_put=ticker[-9], event_time=cutoff - timedelta(minutes=minutes_before),
        size=size, premium=Decimal(premium), side_class=side, multi_leg=False, day_volume=volume, open_interest=oi,
        side_confidence="HIGH")


def _signal(direction=-1, detector="OS1", underlyer="NVDA", cutoff=CUTOFF):
    return OSSignalView(detector=detector, signal_id=str(uuid5(NAMESPACE_URL, f"qr14:{underlyer}:{direction}:{detector}")),
                        underlyer=underlyer, direction=direction, market_time=cutoff - timedelta(minutes=5),
                        valid_until=cutoff + timedelta(minutes=25), first_window=True)


def _policy(gate=None, **extra):
    environ = dict(extra)
    if gate is not None:
        environ[OS_ZERO_DTE_GATE_SETTING] = gate
    return os_participation_policy_from(environ)


def _evaluate(prints, gate=None, *, refill=OSRefillMode.OFF, packageable=lambda ticker: True, signal=None,
              cutoff=CUTOFF, **extra):
    policy = _policy(gate, **extra)
    return evaluate_os_participation(signal or _signal(cutoff=cutoff), contract_participation(prints, cutoff),
                                     cutoff=cutoff, policy=policy, packageable=packageable, refill=refill,
                                     flow20=flow20_by_underlying(prints, cutoff).get("NVDA"))


# --- switch, policy, expiry ---------------------------------------------------------------------------------------------

def test_the_gate_is_permanently_on_whatever_the_old_key_says(monkeypatch):
    for value in (None, "", "OFF", " record ", "On", "SHADOW"):
        assert os_zero_dte_gate_mode({} if value is None else {OS_ZERO_DTE_GATE_SETTING: value}) is (
            OSZeroDteGateMode.ON)
        policy = _policy(value)
        assert policy.policy_sha256 == POLICY_DEFAULT_SHA256 and policy.zero_dte_gate == "ON"
        assert policy.document["zero_dte_gate"]["sha256"] == OS_ZERO_DTE_GATE_SHA256
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(OS_ZERO_DTE_GATE_SETTING, "MAYBE")  # never stops the window service any more
    os_participation_policy.cache_clear()
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])


def test_expiry_from_the_occ_ticker_and_the_exchange_date():
    assert contract_expiration("O:QQQ261119P00672000") == date(2026, 11, 19)
    assert contract_expiration("O:BRK.B261218C00500000") == date(2026, 12, 18)
    assert contract_expiration("QQQ261119P00672000") == date(2026, 11, 19)
    for odd in ("", "O:QQQ", "O:QQQ261340P00672000", "O:QQQ261119X00672000", None):
        assert contract_expiration(odd) is None
    assert expires_by_cutoff_date(ZERO, CUTOFF) and not expires_by_cutoff_date(PUT, CUTOFF)
    assert expires_by_cutoff_date("O:NVDA261113P00170000", CUTOFF)  # past expiry: dropped as well
    late = datetime(2026, 11, 17, 3, 0, tzinfo=UTC)  # 22:00 ET Nov 16: still the Nov 16 exchange date
    assert expires_by_cutoff_date(ZERO, late)
    assert not expires_by_cutoff_date("O:QQQ", CUTOFF)  # an unparsed ticker is kept


# --- the gate (always ON) ----------------------------------------------------------------------------------------------

ZERO_WINS = [_print(ZERO, 5, oi=200, volume=40_000), _print(PUT, 10, oi=200, volume=900)]  # ratios 200 and 4.5


def test_on_judges_the_remaining_candidates():
    outcome = _evaluate(ZERO_WINS, "ON")
    assert outcome.confirmed_contract == PUT and outcome.reasons == () and outcome.packageable
    assert outcome.best["contract"] == PUT and outcome.candidates == 2  # the full count is kept
    assert outcome.zero_dte_gate["applied"] is True and outcome.zero_dte_gate["changed"] is True


def test_on_names_the_gate_when_it_removed_the_confirmation():
    only_zero = [_print(ZERO, 5, oi=200, volume=40_000)]
    outcome = _evaluate(only_zero, "ON")
    assert not outcome.confirmed and outcome.reasons == (REASON_ZERO_DTE_GATED,) and outcome.candidates == 1
    assert outcome.zero_dte_gate["removed_confirmation"] is True and reason_class(outcome.reasons[0]) == REJECTED
    below = only_zero + [_print(PUT, 10, oi=1000, volume=900)]  # ratio 0.9
    outcome = _evaluate(below, "ON")
    assert outcome.reasons == (REASON_ZERO_DTE_GATED, "OSP_PARTICIPATION_BELOW_BASELINE") and outcome.candidates == 2
    # nothing to gate: v2's own reasons stand
    assert _evaluate([_print(PUT, 10, oi=1000, volume=900)], "ON").reasons == ("OSP_PARTICIPATION_BELOW_BASELINE",)
    assert _evaluate([], "ON").reasons == ("OSP_NO_WATCHED_PRINT_WITHIN_30_MIN",)


def test_on_with_the_refill_never_expresses_a_0dte_contract():
    prints = ZERO_WINS + [_print(PUT2, 8, oi=200, volume=800)]  # ratios 200, 4.5, 4.0
    marked = {ZERO, PUT2}  # the 0DTE contract would be packageable, PUT is not
    on = _evaluate(prints, refill=OSRefillMode.ON, packageable=lambda ticker: ticker in marked)
    assert on.refill["evidence_contract"] == PUT and on.refill["expression"]["status"] == "REFILLED"
    assert on.confirmed_contract == PUT2 and on.packageable
    assert all(not expires_by_cutoff_date(row["contract"], CUTOFF) for row in on.refill["expression"]["losers"])


def test_on_with_flow20_confirmation_picks_no_0dte_contract():
    prints = [_print(ZERO, 5, oi=200, volume=40_000, size=300, premium="600000"),
              _print(PUT, 10, oi=200, volume=900, size=20, premium="40000")]
    on = _evaluate(prints, **{OS_PARTICIPATION_CONFIRMATION_SETTING: "FLOW20"})
    assert on.confirmed_contract == PUT


def test_nov19_qqq_shape():
    """The Nov 19 18:44:47 OS1 signal: one candidate, the 0DTE put, ratio 158.7, a 300-lot at the ask."""
    cutoff = datetime(2026, 11, 19, 18, 44, 47, tzinfo=UTC)
    ticker = "O:QQQ261119P00672000"
    prints = [_print(ticker, 264.8 / 60, oi=257, volume=40_789, size=300, premium="616500", underlyer="QQQ",
                     cutoff=cutoff)]
    signal = _signal(underlyer="QQQ", cutoff=cutoff)

    def run(gate):
        return evaluate_os_participation(signal, contract_participation(prints, cutoff), cutoff=cutoff,
                                         policy=_policy(gate), packageable=lambda value: True, refill=OSRefillMode.ON)

    on = run(None)
    assert not on.confirmed and on.reasons == (REASON_ZERO_DTE_GATED,) and on.candidates == 1 and not on.packageable
    assert on.zero_dte_gate["removed_confirmation"] and run("OFF") == on  # the old key changes nothing


# --- record lines ------------------------------------------------------------------------------------------------------

def _documents(gate, outcomes_prints):
    policy = _policy(gate)
    outcomes = tuple(
        evaluate_os_participation(_signal(detector="OS1", underlyer="NVDA", direction=-1), contract_participation(p, CUTOFF),
                                  cutoff=CUTOFF, policy=policy, packageable=lambda ticker: True)
        for p in outcomes_prints)
    mode = OSParticipationMode.ON if gate == "ON" else OSParticipationMode.RECORD
    record = OSParticipationLaneRecord("OS1", mode, policy, CUTOFF, outcomes=outcomes)
    return os_participation_documents(record, {})


@pytest.mark.parametrize("gate", ("ON",))
def test_on_lines(gate):
    lines, window = _documents(gate, [ZERO_WINS, [_print(ZERO, 5, oi=200, volume=40_000)],
                                      [_print(PUT, 10, oi=200, volume=900)]])
    assert [line["zero_dte_gate"]["dropped"] for line in lines] == [1, 1, 0]
    block = window["zero_dte_gate"]
    assert block["mode"] == gate and block["applied"] is (gate == "ON") and block["policy_sha256"] == OS_ZERO_DTE_GATE_SHA256
    assert (block["signals_with_dropped"], block["dropped_contracts"], block["changed"], block["removed_confirmation"]) == (
        2, 2, 2, 1)
    json.dumps(lines, default=str)
    json.dumps(window, default=str)
    if gate == "ON":
        assert [line["v2"]["contract"] for line in lines] == [PUT, None, PUT]
        assert window["v2_confirmed"] == 2 and window["v2_reasons"] == {REASON_ZERO_DTE_GATED: 1}
    else:
        assert [line["v2"]["contract"] for line in lines] == [ZERO, ZERO, PUT] and window["v2_confirmed"] == 3
