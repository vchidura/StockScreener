"""G106 O1 tuning (Nov 18): aggressor policy v2, contradiction only (REALTIME_V3_O1_AGGRESSOR_POLICY).

STRICT (default, unset) is today's AL7 byte for byte. CONTRADICTION_ONLY keeps the same classification but drops only a
clear contradiction: BOUGHT keeps the alert (direction = type), UNCLEAR keeps it (direction = type, marked O1AG_UNCLEAR),
SOLD becomes an OBSERVATION without a package. Helpers and the fixture rows come from test_o1_gates.

Switch batch 2 (Nov 27 2026): the AL7 gate (REALTIME_V3_O1_AGGRESSOR_SIDE) is retired, so neither policy decides or logs
anything in the O1 executor any more; the policy (CONTRADICTION_ONLY live) is still read at the window's start for the
records that classify the AL7 tallies (O1 identity, direction gate, alert context). The v3 finding tests stay: its
schema is unchanged.

Since r189 the liquidity floor and the 0DTE gate are permanent and run first: in the fixture they take the thin 0DTE
put and the 0DTE call, so the executor tests judge the early call (sold), the put and the late call (bought). An
unclear event kept by v2 at the executor: test_v2_unreadable_prints_keep_todays_alerts.
"""
import json

import pytest

from realtime.advanced_options_o1_gates import (
    AGGRESSOR_CONTRADICTION_POLICY,
    AGGRESSOR_SIDE_POLICY,
    MIN_DTE_POLICY,
    O1AG_INPUTS_UNAVAILABLE,
    O1AG_NO_STORED_PRINTS,
    O1ZD_EXPIRES_TODAY,
    O1_AGGRESSOR_MIN_DOMINANCE_PCT_SETTING,
    O1_AGGRESSOR_MIN_SIDE_PREMIUM_SETTING,
    O1_AGGRESSOR_POLICY_SETTING,
    ActivityGatePolicy,
    AggressorContradictionPolicy,
    AggressorSidePolicy,
    GatedActivityFinding,
    apply_o1_gates,
    classify_aggressor,
    o1_aggressor_policy_name,
    o1_aggressor_side_policy,
    o1_aggressor_side_policy_from,
)
from test_o1_debit_vertical import LONG_CALL, LONG_PUT
from test_o1_gates import (  # noqa: F401 - the autouse fixture resets switches and policies
    AGGRESSOR_POLICY_SHA256,
    CALL_EARLY,
    CALL_LATE,
    PUT,
    ROWS,
    ZDTE_C,
    ZDTE_P,
    GateCursor,
    _all_lines,
    _by_event,
    _env,
    _lines,
    _load,
    _plan,
    _process_start,
    _run,
    _session_alerts,
    _source,
    _status,
    _tally,
    _v1,
)

# Pinned Nov 18: the built-in v2 policy (default thresholds).
CONTRADICTION_POLICY_SHA256 = "a1867d1061111e0ed2e93031b72d37c346d12291f3aa53fd9083e0963587dc39"


@pytest.fixture(autouse=True)
def _policy_unset(monkeypatch):
    monkeypatch.delenv(O1_AGGRESSOR_POLICY_SETTING, raising=False)
    yield


def _v2(monkeypatch):
    """A window process started with CONTRADICTION_ONLY (the policy is read once per process)."""
    monkeypatch.setenv(O1_AGGRESSOR_POLICY_SETTING, "CONTRADICTION_ONLY")
    o1_aggressor_side_policy.cache_clear()


# --- switch and policy -------------------------------------------------------------------------------------------------

def test_policy_switch_values_and_loud_failure():
    assert o1_aggressor_policy_name({}) == "STRICT"
    assert o1_aggressor_policy_name({O1_AGGRESSOR_POLICY_SETTING: "  "}) == "STRICT"
    assert o1_aggressor_policy_name({O1_AGGRESSOR_POLICY_SETTING: "strict"}) == "STRICT"
    assert o1_aggressor_policy_name({O1_AGGRESSOR_POLICY_SETTING: " contradiction_only "}) == "CONTRADICTION_ONLY"
    for bad in ("ON", "V2", "CONTRADICTION", "LOOSE", "1"):
        with pytest.raises(ValueError, match=O1_AGGRESSOR_POLICY_SETTING):
            o1_aggressor_policy_name({O1_AGGRESSOR_POLICY_SETTING: bad})


def test_strict_is_the_v1_policy_object_and_hash():
    assert o1_aggressor_side_policy_from({}) is AGGRESSOR_SIDE_POLICY
    assert o1_aggressor_side_policy_from({O1_AGGRESSOR_POLICY_SETTING: "STRICT"}) is AGGRESSOR_SIDE_POLICY
    assert AGGRESSOR_SIDE_POLICY.sha256 == AGGRESSOR_POLICY_SHA256
    assert AGGRESSOR_SIDE_POLICY.keeps("BOUGHT") and not AGGRESSOR_SIDE_POLICY.keeps("UNCLEAR")
    assert not AGGRESSOR_SIDE_POLICY.keeps("SOLD")


def test_contradiction_only_is_the_v2_policy_with_the_same_thresholds():
    policy = o1_aggressor_side_policy_from({O1_AGGRESSOR_POLICY_SETTING: "CONTRADICTION_ONLY"})
    assert policy is AGGRESSOR_CONTRADICTION_POLICY
    assert policy.version == "option_participation_aggressor_side_v2"
    assert policy.direction_basis == "BOUGHT_AND_UNCLEAR_KEEP_TYPE_SOLD_IS_OPPOSITE_OBSERVATION"
    assert (policy.minimum_dominance_pct, policy.minimum_side_premium) == (200, 25_000)
    assert policy.counted_confidence == AGGRESSOR_SIDE_POLICY.counted_confidence
    assert policy.sha256 != AGGRESSOR_POLICY_SHA256
    assert policy.sha256 == CONTRADICTION_POLICY_SHA256
    assert policy.keeps("BOUGHT") and policy.keeps("UNCLEAR") and not policy.keeps("SOLD")
    for tally in (_tally(60_000, 0), _tally(0, 60_000), _tally(prints=0), _tally(30_000, 30_000)):
        assert classify_aggressor(tally, policy) == classify_aggressor(tally, AGGRESSOR_SIDE_POLICY)


def test_contradiction_only_thresholds_are_stamped():
    policy = o1_aggressor_side_policy_from({O1_AGGRESSOR_POLICY_SETTING: "CONTRADICTION_ONLY",
                                            O1_AGGRESSOR_MIN_DOMINANCE_PCT_SETTING: "300",
                                            O1_AGGRESSOR_MIN_SIDE_PREMIUM_SETTING: "50000"})
    assert isinstance(policy, AggressorContradictionPolicy)
    assert (policy.minimum_dominance_pct, policy.minimum_side_premium) == (300, 50_000)
    assert policy.sha256 not in (CONTRADICTION_POLICY_SHA256, AGGRESSOR_POLICY_SHA256)


def test_the_service_start_check_reads_the_policy_switch(monkeypatch):
    """The window service calls o1_aggressor_side_policy() at start (test_o1_gates checks the call is there)."""
    monkeypatch.setenv(O1_AGGRESSOR_POLICY_SETTING, "MAYBE")
    with pytest.raises(ValueError, match=O1_AGGRESSOR_POLICY_SETTING):
        o1_aggressor_side_policy()
    o1_aggressor_side_policy.cache_clear()
    monkeypatch.setenv(O1_AGGRESSOR_POLICY_SETTING, "contradiction_only")
    assert o1_aggressor_side_policy() is AGGRESSOR_CONTRADICTION_POLICY


# --- the v3 finding under v2 -------------------------------------------------------------------------------------------

def test_v2_finding_bought_unclear_sold():
    source = _source(LONG_CALL)
    v2 = AGGRESSOR_CONTRADICTION_POLICY
    bought = apply_o1_gates(source, _v1(source), minimum_dte=None, aggressor_side=v2, tally=_tally(60_000, 0))
    assert (bought.disposition, bought.direction, bought.permits_package, bought.gate_reasons) == (
        "DETECTED", 1, True, ())
    unclear = apply_o1_gates(source, _v1(source), minimum_dte=None, aggressor_side=v2, tally=_tally(prints=0))
    assert (unclear.disposition, unclear.direction, unclear.permits_package, unclear.gate_reasons) == (
        "DETECTED", 1, True, ("O1AG_UNCLEAR", O1AG_NO_STORED_PRINTS))
    assert (unclear.aggressor.aggressor_class, unclear.aggressor.implied_direction) == ("UNCLEAR", None)
    sold = apply_o1_gates(source, _v1(source), minimum_dte=None, aggressor_side=v2, tally=_tally(0, 60_000))
    assert (sold.disposition, sold.direction, sold.permits_package, sold.gate_reasons) == (
        "DETECTED", None, False, ("O1AG_SOLD",))
    assert sold.aggressor.implied_direction == -1  # a sold call reads bearish: recorded, never published or flipped
    for finding in (bought, unclear, sold):
        assert GatedActivityFinding.model_validate_json(finding.canonical_json()) == finding  # round trip
        assert finding.detector_policy_sha256 == ActivityGatePolicy(
            base_policy_sha256=finding.base_finding.detector_policy_sha256, aggressor_side=v2).sha256
    # a different policy is a different episode (as each gate policy)
    strict = apply_o1_gates(source, _v1(source), minimum_dte=None, aggressor_side=AGGRESSOR_SIDE_POLICY,
                            tally=_tally(60_000, 0))
    assert strict.episode_id != bought.episode_id
    assert strict.detector_policy_sha256 != bought.detector_policy_sha256


def test_v2_finding_on_a_put_keeps_the_put_direction_when_unclear():
    source = _source(LONG_PUT)
    unclear = apply_o1_gates(source, _v1(source), minimum_dte=None, aggressor_side=AGGRESSOR_CONTRADICTION_POLICY,
                             tally=_tally(30_000, 30_000))
    assert (unclear.direction, unclear.permits_package) == (-1, True)
    sold = apply_o1_gates(source, _v1(source), minimum_dte=None, aggressor_side=AGGRESSOR_CONTRADICTION_POLICY,
                          tally=_tally(0, 30_000))
    assert (sold.direction, sold.permits_package, sold.aggressor.implied_direction) == (None, False, 1)


def test_v2_finding_refuses_tampering():
    source = _source(LONG_CALL)
    finding = apply_o1_gates(source, _v1(source), minimum_dte=MIN_DTE_POLICY,
                             aggressor_side=AGGRESSOR_CONTRADICTION_POLICY, tally=_tally(prints=0))
    document = json.loads(finding.canonical_json())
    assert document["gate_aggressor_side"]["version"] == "option_participation_aggressor_side_v2"
    for change in (
        {"direction": None},                                            # an unclear v2 event keeps its type
        {"direction": -1},
        {"gate_reasons": []},
        {"gate_aggressor_side": json.loads(AGGRESSOR_SIDE_POLICY.canonical_json())},  # policy swapped: hash differs
        {"aggressor": {**document["aggressor"], "aggressor_class": "SOLD", "implied_direction": -1}},
    ):
        with pytest.raises(ValueError):
            GatedActivityFinding.model_validate({**document, **change})


def test_strict_findings_still_validate_as_v1():
    source = _source(LONG_CALL)
    finding = apply_o1_gates(source, _v1(source), minimum_dte=None, aggressor_side=AGGRESSOR_SIDE_POLICY,
                             tally=_tally(prints=0))
    again = GatedActivityFinding.model_validate_json(finding.canonical_json())
    assert type(again.gate_aggressor_side) is AggressorSidePolicy
    assert (again.direction, again.permits_package) == (None, False)


# --- the executor (the AL7 gate is retired) --------------------------------------------------------------------------------

@pytest.mark.parametrize("old", ["RECORD", "ON"])
def test_neither_policy_changes_the_o1_lane_whatever_the_retired_key_says(monkeypatch, capsys, old):
    unset = _run(monkeypatch)
    unset_lines = _all_lines(capsys)
    for policy in ("STRICT", "CONTRADICTION_ONLY"):
        monkeypatch.setenv(O1_AGGRESSOR_POLICY_SETTING, policy)
        o1_aggressor_side_policy.cache_clear()
        assert _run(monkeypatch, aggressor=old) == unset and _all_lines(capsys) == unset_lines
    assert not any(event.startswith("O1_AGGRESSOR") for event, _ in unset_lines)


def test_v2_classifies_the_tallies_the_records_read(monkeypatch):
    """With a record that uses them on, the loader attaches the tallies; v2 classifies them as strict does (the class
    is the same; only `keeps` differs) and the input identity is unchanged."""
    _, identity_off, _ = _load(monkeypatch)
    _v2(monkeypatch)
    lane, identity, _ = _load(monkeypatch, aggressor="ON", identity="RECORD")
    assert identity == identity_off
    policy = o1_aggressor_side_policy()
    assert policy is AGGRESSOR_CONTRADICTION_POLICY
    classes = {row.event_id: classify_aggressor(row.aggressor, policy)[0] for row in lane.invocations
               if row.event_id in (CALL_EARLY, PUT, CALL_LATE)}
    assert classes == {CALL_EARLY: "SOLD", PUT: "BOUGHT", CALL_LATE: "BOUGHT"}
    assert [policy.keeps(classes[key]) for key in (CALL_EARLY, PUT, CALL_LATE)] == [False, True, True]
