"""r206 D7 (Dec 3 2026): the OS debit vertical's v2 legs (RECORD), the W1 v2 feed, the W4 shadow rows and the ON mode.

v2 = O1's `select_debit_vertical` unchanged, with the OS v2 policy's thresholds, on (a) more leg marks (the stream head
<= 5 s, W1's REST cutoff mark, the younger wins, each leg labelled) and (b) the window's chain contracts as short legs
when no watched short qualifies. Every v1 field of the line stays the v1 rule's; OFF reads and logs nothing; ON is
refused at the window start; O1's own vertical and policy are untouched."""
import gzip
import json
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

import realtime.advanced_options_native_loader as loader
import realtime.advanced_options_o1_debit_vertical as o1dv
import realtime.advanced_options_os_debit_vertical as osdv
import realtime.options_rest_cutoff_mark as w1
from realtime import options_alert_outcomes as oao
from realtime import options_alert_outcomes_daily as daily
from realtime.advanced_options_native_adapters import AdvancedOptionsLaneInputs
from realtime.advanced_options_o1dv_mark_tolerance import O1DVMarkToleranceMode, ToleranceMark
from realtime.advanced_options_o3_inputs import LegQuote
from realtime.advanced_options_os_debit_vertical import (
    MARK_REST,
    MARK_STREAM,
    MARK_STREAM_OLDER,
    ON_NOT_BUILT,
    OS_DEBIT_VERTICAL_SETTING,
    OS_DEBIT_VERTICAL_V2_SETTING,
    OSDebitVerticalLane,
    OSDebitVerticalMode,
    V2Inputs,
    attach_os_debit_verticals,
    os_debit_vertical_document,
    os_debit_vertical_outcomes,
    os_debit_vertical_v2_policy,
    os_debit_vertical_v2_policy_from,
    prepare_os_debit_vertical,
    stream_heads_mode,
    v2_vertical,
)
from realtime.advanced_options_os_expression_catalog import CatalogRow
from realtime.preflight import DetectorFamily
from test_o1_debit_vertical import (
    CONTRACTS,
    CUTOFF,
    EXPIRY,
    INPUTS,
    LONG_CALL,
    LONG_PUT,
    SHORT_CALL,
    SHORT_PUT,
    _contract,
    _plan,
)
from test_os_debit_vertical_d7 import _Cursor, _v1, _v2

O1_V1_POLICY_SHA = "3371465f199095d4466d70b2c920098de3a932fb77e2f9cc0242fcc527002a1e"  # live Nov 30 - Dec 2 lines
POLICY = os_debit_vertical_v2_policy()
NO_LEGS = V2Inputs(older={}, older_wide=frozenset(), rest={}, chain_rows=(), status={})


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    for key in (OS_DEBIT_VERTICAL_SETTING, OS_DEBIT_VERTICAL_V2_SETTING, w1.SETTING, o1dv.O1_DEBIT_VERTICAL_LEG_MIN_OPEN_INTEREST_SETTING,
                o1dv.O1_DEBIT_VERTICAL_LEG_MIN_DAY_VOLUME_SETTING):
        monkeypatch.delenv(key, raising=False)
    o1dv.o1_debit_vertical_policy.cache_clear()
    yield
    o1dv.o1_debit_vertical_policy.cache_clear()


def _older(contract, age_seconds, value="2.20"):
    value = Decimal(value)
    return osdv.OlderStreamMark(contract.instrument_id, value - Decimal("0.05"), value + Decimal("0.05"), value,
                                CUTOFF - timedelta(seconds=age_seconds), float(age_seconds))


def _rest(ticker, age_seconds, value="2.20"):
    value = Decimal(value)
    return w1.RestMark(contract_ticker=ticker, bid=value - Decimal("0.05"), ask=value + Decimal("0.05"), mark=value,
                       market_time=CUTOFF - timedelta(seconds=age_seconds), observed_time=CUTOFF + timedelta(seconds=1),
                       age_seconds=float(age_seconds), spread_fraction=0.05, bid_size=5, ask_size=5, quote_id="q",
                       selection_sha256="s" * 64, policy_sha256="p" * 64, evidence_id=uuid5(NAMESPACE_URL, ticker))


def _chain(strike, side="C", oi=1000, volume=500, observed=CUTOFF - timedelta(seconds=90)):
    ticker = f"O:AAPL{EXPIRY:%y%m%d}{side}{int(Decimal(strike) * 1000):08d}"
    return CatalogRow(contract_ticker=ticker, underlying="AAPL", call_put=side, expiration=EXPIRY, strike=float(strike),
                      bid=1.0, ask=1.1, quote_at=observed, observed_at=observed, open_interest=oi, day_volume=volume,
                      iv=0.3, delta=0.3, spot=340.0)


V2_ON = {OS_DEBIT_VERTICAL_SETTING: "RECORD", OS_DEBIT_VERTICAL_V2_SETTING: "RECORD"}


def _v2_on(monkeypatch):
    for key, value in V2_ON.items():
        monkeypatch.setenv(key, value)


def _inputs(contracts, marks_from=INPUTS):
    return replace(marks_from, contracts=tuple(contracts), by_ticker={row.contract_ticker: row for row in contracts})


# --- switch and start check ---------------------------------------------------------------------------------------

def test_on_is_a_value_and_the_start_check_refuses_it():
    assert prepare_os_debit_vertical({}) is OSDebitVerticalMode.OFF
    assert prepare_os_debit_vertical({OS_DEBIT_VERTICAL_SETTING: "record"}) is OSDebitVerticalMode.RECORD
    with pytest.raises(ValueError) as refused:
        prepare_os_debit_vertical({OS_DEBIT_VERTICAL_SETTING: "ON"})
    assert str(refused.value) == ON_NOT_BUILT and "not built" in ON_NOT_BUILT and "Use RECORD" in ON_NOT_BUILT
    with pytest.raises(ValueError, match="OFF, RECORD or ON"):
        prepare_os_debit_vertical({OS_DEBIT_VERTICAL_SETTING: "SHADOW"})
    # the v2 legs: their own switch, OFF / RECORD, RECORD only with the vertical at RECORD
    assert prepare_os_debit_vertical(V2_ON) is OSDebitVerticalMode.RECORD
    assert osdv.os_debit_vertical_v2_enabled(V2_ON) is True
    assert osdv.os_debit_vertical_v2_enabled({OS_DEBIT_VERTICAL_SETTING: "RECORD"}) is False
    with pytest.raises(ValueError, match="needs REALTIME_V3_OS_DEBIT_VERTICAL=RECORD"):
        prepare_os_debit_vertical({OS_DEBIT_VERTICAL_V2_SETTING: "RECORD"})
    with pytest.raises(ValueError, match=OS_DEBIT_VERTICAL_V2_SETTING):
        prepare_os_debit_vertical({OS_DEBIT_VERTICAL_SETTING: "RECORD", OS_DEBIT_VERTICAL_V2_SETTING: "ON"})
    assert osdv.os_debit_vertical_v2_enabled({**V2_ON, OS_DEBIT_VERTICAL_V2_SETTING: "bad"}) is False


def test_window_service_start_runs_the_check():
    source = (Path(loader.__file__).parents[1] / "scripts"
              / "run_advanced_options_v3_production.py").read_text(encoding="utf-8")
    start = source.index("if kind is AdvancedOptionsProcessKind.WINDOW:")
    assert "prepare_os_debit_vertical()" in source[start:source.index("provider = None", start)]


def test_v2_policy_is_its_own_version_with_o1s_thresholds_and_o1_is_untouched():
    o1 = o1dv.o1_debit_vertical_policy()
    assert o1.policy_sha256 == O1_V1_POLICY_SHA and o1.version == "o1-debit-vertical-v1"
    assert POLICY.version == "os-debit-vertical-v2" and POLICY.vertical.version == POLICY.version
    for name in ("minimum_dte", "maximum_dte", "minimum_width_fraction", "maximum_width_fraction",
                 "minimum_return_on_risk", "minimum_leg_open_interest", "minimum_leg_day_volume"):
        assert getattr(POLICY.vertical, name) == getattr(o1, name), name
    assert (POLICY.sources, POLICY.stream_older_maximum_age_seconds, POLICY.chain_short_leg) == (
        (MARK_STREAM, MARK_STREAM_OLDER, MARK_REST), 5, True)
    document = json.loads(osdv.OS_DEBIT_VERTICAL_V2_POLICY_PATH.read_text(encoding="utf-8"))
    for broken in ({**document, "applied": True}, {**document, "marks": {**document["marks"], "sources": ["REST_CUTOFF"]}},
                   {**document, "marks": {**document["marks"], "stream_older_maximum_age_seconds": 7}},
                   {**document, "chain_short_leg": {"enabled": "yes"}}):
        with pytest.raises(ValueError, match="v2 policy"):
            os_debit_vertical_v2_policy_from(broken)


def test_stream_heads_are_published_for_d7_only_when_the_window_read_them():
    off, record = O1DVMarkToleranceMode.OFF, O1DVMarkToleranceMode.RECORD
    read = object()
    assert stream_heads_mode(off, read, {}) is off  # D7 OFF: the O1 switch's mode, as before
    assert stream_heads_mode(off, read, {OS_DEBIT_VERTICAL_SETTING: "RECORD"}) is off  # v2 legs OFF: as before
    assert stream_heads_mode(off, None, V2_ON) is off  # no read made for D7
    assert stream_heads_mode(off, read, V2_ON) is record
    assert stream_heads_mode(record, None, {}) is record
    assert stream_heads_mode(off, read, {OS_DEBIT_VERTICAL_SETTING: "bad"}) is off
    source = (Path(loader.__file__).parent / "advanced_options_p8_window.py").read_text(encoding="utf-8")
    assert "mode=stream_heads_mode(o1dv_mark_tolerance_mode(), cutoff_read)" in source


# --- (a) leg marks ---------------------------------------------------------------------------------------------------

def test_fresh_stream_legs_give_the_v1_vertical():
    found = v2_vertical(LONG_CALL.contract_ticker, INPUTS, _plan(), NO_LEGS, POLICY)
    v1 = o1dv.select_debit_vertical(LONG_CALL, CONTRACTS, INPUTS.marks, INPUTS.quotes, unmarked=(),
                                    spot=INPUTS.spots["AAPL"], session_date=_plan().control_plane.session_date,
                                    cutoff=CUTOFF, policy=o1dv.o1_debit_vertical_policy())
    assert found.vertical.short == v1.short == SHORT_CALL and found.vertical.net_debit == v1.net_debit
    assert (osdv.leg_source(found.vertical.long_mark), osdv.leg_source(found.vertical.short_mark)) == (MARK_STREAM,) * 2
    assert found.reason is None and found.long_from == "WATCHED" and found.needs == ()


def test_an_unmarked_long_takes_the_stream_head_within_five_seconds():
    plan = _plan(unmarked=(LONG_CALL.instrument_id,))
    v1 = os_debit_vertical_outcomes((_v1(LONG_CALL, 1),), INPUTS, plan, policy=o1dv.o1_debit_vertical_policy())
    assert v1[0].reason == "O1DV_LONG_LEG_UNMARKED"
    legs = replace(NO_LEGS, older={LONG_CALL.instrument_id: _older(LONG_CALL, 3.2)})
    found = v2_vertical(LONG_CALL.contract_ticker, INPUTS, plan, legs, POLICY)
    assert found.vertical is not None and found.long_source == MARK_STREAM_OLDER
    record = osdv.v2_record(found.vertical, CUTOFF)
    assert record["legs"]["long"]["source"] == MARK_STREAM_OLDER and record["legs"]["long"]["age_s"] == 3.2
    assert record["legs"]["short"]["source"] == MARK_STREAM and record["legs"]["short"]["from"] == "WATCHED"


def test_the_younger_of_stream_head_and_rest_mark_wins_and_ties_go_to_the_stream():
    plan = _plan(unmarked=(LONG_CALL.instrument_id,))
    rest = {LONG_CALL.contract_ticker: _rest(LONG_CALL.contract_ticker, 0.4, "2.10")}
    legs = replace(NO_LEGS, older={LONG_CALL.instrument_id: _older(LONG_CALL, 3.0)}, rest=rest)
    assert v2_vertical(LONG_CALL.contract_ticker, INPUTS, plan, legs, POLICY).long_source == MARK_REST
    tie = replace(legs, rest={LONG_CALL.contract_ticker: _rest(LONG_CALL.contract_ticker, 3.0, "2.10")})
    assert v2_vertical(LONG_CALL.contract_ticker, INPUTS, plan, tie, POLICY).long_source == MARK_STREAM_OLDER
    only_rest = replace(NO_LEGS, rest=rest)
    found = v2_vertical(LONG_CALL.contract_ticker, INPUTS, plan, only_rest, POLICY)
    assert found.vertical.long_mark.mark == Decimal("2.10") and found.vertical.long_mark.instrument_id == 9001


def test_a_stream_mark_is_never_replaced():
    rest = {LONG_CALL.contract_ticker: _rest(LONG_CALL.contract_ticker, 0.1, "9.99")}
    legs = replace(NO_LEGS, older={LONG_CALL.instrument_id: _older(LONG_CALL, 0.5, "9.99")}, rest=rest)
    found = v2_vertical(LONG_CALL.contract_ticker, INPUTS, _plan(), legs, POLICY)
    assert found.vertical.long_mark.mark == Decimal("2.20") and found.long_source == MARK_STREAM


def test_still_unmarked_long_names_what_to_ask_x5_for():
    plan = _plan(unmarked=(LONG_CALL.instrument_id, SHORT_CALL.instrument_id))
    legs = replace(NO_LEGS, older_wide=frozenset({LONG_CALL.instrument_id}))
    found = v2_vertical(LONG_CALL.contract_ticker, INPUTS, plan, legs, POLICY)
    assert found.reason == "O1DV_LONG_LEG_UNMARKED" and found.wider_head is True
    # the long, then the first width- and liquidity-eligible short in the rule's order (NARROW is under the width)
    assert found.needs == (LONG_CALL.contract_ticker, SHORT_CALL.contract_ticker)
    marked_short = v2_vertical(LONG_CALL.contract_ticker, INPUTS, _plan(unmarked=(LONG_CALL.instrument_id,)),
                               NO_LEGS, POLICY)
    assert marked_short.needs == (LONG_CALL.contract_ticker,)  # the short has a mark: the rule tries it first


# --- (b) chain short legs ------------------------------------------------------------------------------------------

def test_no_watched_short_takes_a_rest_marked_chain_short():
    watched = _inputs((LONG_CALL,))
    v1 = os_debit_vertical_outcomes((_v1(LONG_CALL, 1),), watched, _plan(), policy=o1dv.o1_debit_vertical_policy())
    assert v1[0].reason == "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT"
    chain = _chain("350")
    legs = replace(NO_LEGS, chain_rows=(chain,), rest={chain.contract_ticker: _rest(chain.contract_ticker, 1.5, "0.80")})
    found = v2_vertical(LONG_CALL.contract_ticker, watched, _plan(), legs, POLICY)
    assert found.vertical is not None and found.watched_reason == "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT"
    assert found.vertical.short.contract_ticker == chain.contract_ticker and found.vertical.short.instrument_id < 0
    assert osdv.leg_source(found.vertical.short_mark) == MARK_REST and found.chain_shorts == 1
    assert found.vertical.net_debit == Decimal("1.40") and found.vertical.width == Decimal("5")
    assert osdv.v2_record(found.vertical, CUTOFF)["legs"]["short"]["from"] == "CHAIN"


def test_chain_short_reasons_and_needs():
    watched = _inputs((LONG_CALL,))
    chain = _chain("350")
    unpriced = v2_vertical(LONG_CALL.contract_ticker, watched, _plan(), replace(NO_LEGS, chain_rows=(chain,)), POLICY)
    assert unpriced.reason == "OSDV2_CHAIN_SHORT_LEG_NO_REST_MARK" and unpriced.needs == (chain.contract_ticker,)
    thin = _chain("350", oi=100)
    illiquid = v2_vertical(LONG_CALL.contract_ticker, watched, _plan(), replace(
        NO_LEGS, chain_rows=(thin,), rest={thin.contract_ticker: _rest(thin.contract_ticker, 1, "0.80")}), POLICY)
    assert illiquid.reason == "OSDV2_CHAIN_SHORT_LEG_LIQUIDITY_BELOW_POLICY" and illiquid.needs == ()
    later = _chain("350", observed=CUTOFF + timedelta(seconds=1))  # a later capture: never used at this cutoff
    none = v2_vertical(LONG_CALL.contract_ticker, watched, _plan(), replace(
        NO_LEGS, chain_rows=(later,), rest={later.contract_ticker: _rest(later.contract_ticker, 1, "0.80")}), POLICY)
    assert none.reason == "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT" and none.chain_shorts == 0
    wrong_side = v2_vertical(LONG_CALL.contract_ticker, watched, _plan(), replace(NO_LEGS, chain_rows=(_chain("340"),)),
                             POLICY)  # a lower call strike is not further out of the money
    assert wrong_side.reason == "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT"


def test_a_watched_short_with_a_rest_mark_beats_the_chain():
    plan = _plan(unmarked=(SHORT_CALL.instrument_id,))
    chain = _chain("355")
    legs = replace(NO_LEGS, chain_rows=(chain,), rest={
        SHORT_CALL.contract_ticker: _rest(SHORT_CALL.contract_ticker, 2, "0.80"),
        chain.contract_ticker: _rest(chain.contract_ticker, 1, "0.50")})
    found = v2_vertical(LONG_CALL.contract_ticker, INPUTS, plan, legs, POLICY)
    assert found.vertical.short == SHORT_CALL and osdv.leg_source(found.vertical.short_mark) == MARK_REST


def test_an_unwatched_long_from_the_chain():
    chain_long, chain_short = _chain("345", side="P"), _chain("330", side="P")
    rest = {row.contract_ticker: _rest(row.contract_ticker, 1, value)
            for row, value in ((chain_long, "2.00"), (chain_short, "0.70"))}
    found = v2_vertical(chain_long.contract_ticker, _inputs(()), _plan(),
                        replace(NO_LEGS, chain_rows=(chain_long, chain_short), rest=rest), POLICY)
    assert found.long_from == "CHAIN" and found.vertical.structure_type == "PUT_DEBIT_VERTICAL"
    assert v2_vertical("O:ZZZ261120C00001000", INPUTS, _plan(), NO_LEGS, POLICY).reason == "O1DV_LONG_LEG_NOT_WATCHED"


# --- RECORD: v1 fields unchanged, v2 added -----------------------------------------------------------------------------

def _lanes():
    return {DetectorFamily.OS1: AdvancedOptionsLaneInputs((_v1(LONG_CALL, 1), _v2(LONG_PUT, -1, confirmed=False),
                                                           _v1(LONG_PUT, -1, event_id=UUID(int=7)))),
            DetectorFamily.OS2: AdvancedOptionsLaneInputs(blocked_reason_codes=("OS2_X",))}


def _strip_v2(document):
    out = json.loads(json.dumps(document, sort_keys=True, default=str))
    out.pop("v2", None)
    for item in out["items"]:
        item.pop("v2", None)
    return out


def test_record_v1_fields_are_unchanged_and_v2_is_added(monkeypatch):
    plan = _plan(unmarked=(LONG_CALL.instrument_id,))
    monkeypatch.setattr(osdv, "_v2_wanted", lambda lanes: False)
    before = attach_os_debit_verticals(_Cursor(), plan, _lanes(), o1_vertical={"inputs": INPUTS})
    monkeypatch.undo()
    _v2_on(monkeypatch)
    monkeypatch.setattr(osdv, "load_v2_inputs", lambda cursor, plan, policy: replace(
        NO_LEGS, older={LONG_CALL.instrument_id: _older(LONG_CALL, 2.0)}, status={"stream_heads": "OK"}))
    after = attach_os_debit_verticals(_Cursor(), plan, _lanes(), o1_vertical={"inputs": INPUTS})
    statuses = [SimpleNamespace(selection_status=value) for value in ("OBSERVATION", "NOT_SELECTED", "SELECTED")]
    old = os_debit_vertical_document("OS1", CUTOFF, before[DetectorFamily.OS1].os_vertical, statuses)
    new = os_debit_vertical_document("OS1", CUTOFF, after[DetectorFamily.OS1].os_vertical, statuses)
    assert "v2" not in old and all("v2" not in item for item in old["items"])
    assert _strip_v2(new) == json.loads(json.dumps(old, sort_keys=True, default=str))
    by_long = {item["long"]: item for item in new["items"] if item["long"]}
    assert by_long[LONG_CALL.contract_ticker]["reason"] == "O1DV_LONG_LEG_UNMARKED"  # v1, as live
    assert by_long[LONG_CALL.contract_ticker]["v2"]["vertical"]["legs"]["long"]["source"] == MARK_STREAM_OLDER
    assert by_long[LONG_PUT.contract_ticker]["v2"]["vertical"]["short"] == SHORT_PUT.contract_ticker
    summary = new["v2"]
    assert summary["policy"] == "os-debit-vertical-v2" and summary["inputs"] == {"stream_heads": "OK"}
    assert (summary["evaluated"], summary["built"], summary["built_observation"], summary["built_selected"]) == (2, 2, 1, 1)
    assert summary["leg_sources"] == {"long:STREAM_NBBO": 1, "long:STREAM_NBBO_OLDER": 1, "short:STREAM_NBBO": 2}
    assert after[DetectorFamily.OS2].os_vertical.status == "LANE_BLOCKED"
    assert "v2" not in os_debit_vertical_document("OS2", CUTOFF, after[DetectorFamily.OS2].os_vertical)


def test_v2_switch_off_is_the_v1_record_exactly(monkeypatch):
    monkeypatch.setenv(OS_DEBIT_VERTICAL_SETTING, "RECORD")  # the live value; REALTIME_V3_OS_DEBIT_VERTICAL_V2 unset
    calls = []
    monkeypatch.setattr(osdv, "load_v2_inputs", lambda *args: calls.append(1) or NO_LEGS)
    attached = attach_os_debit_verticals(_Cursor(), _plan(), _lanes(), o1_vertical={"inputs": INPUTS})
    lane = attached[DetectorFamily.OS1].os_vertical
    assert calls == [] and lane.v2 is None and all(outcome.v2 is None for outcome in lane.outcomes)
    assert "v2" not in json.dumps(os_debit_vertical_document("OS1", CUTOFF, lane))
    assert w1.active_policy_path() == w1.POLICY_PATH


def test_a_window_without_a_contract_has_the_v1_line_exactly(monkeypatch):
    _v2_on(monkeypatch)
    calls = []
    monkeypatch.setattr(osdv, "load_v2_inputs", lambda *args: calls.append(1) or NO_LEGS)
    lanes = {DetectorFamily.OS1: AdvancedOptionsLaneInputs((_v2(LONG_CALL, 1, confirmed=False),))}
    attached = attach_os_debit_verticals(_Cursor(), _plan(), lanes, o1_vertical={"inputs": INPUTS})
    assert calls == [] and attached[DetectorFamily.OS1].os_vertical.v2 is None
    assert "v2" not in os_debit_vertical_document("OS1", CUTOFF, attached[DetectorFamily.OS1].os_vertical)


def test_a_failed_v2_never_touches_v1(monkeypatch):
    def broken(*args):
        raise RuntimeError("v2")

    _v2_on(monkeypatch)
    monkeypatch.setattr(osdv, "load_v2_inputs", broken)
    attached = attach_os_debit_verticals(_Cursor(), _plan(), _lanes(), o1_vertical={"inputs": INPUTS})
    lane = attached[DetectorFamily.OS1].os_vertical
    assert lane.status == "OK" and lane.v2 == {"status": "V2_FAILED:RuntimeError"}
    assert lane.outcomes[0].vertical is not None and lane.outcomes[0].v2 is None
    assert os_debit_vertical_document("OS1", CUTOFF, lane)["v2"]["status"] == "V2_FAILED:RuntimeError"


def test_v2_inputs_read_the_pin_only_under_w1_record(monkeypatch):
    from realtime import options_rest_cutoff_quotes as x5

    reads = []
    monkeypatch.setattr(x5, "read_pinned_cutoff_quotes_cursor",
                        lambda cursor, **kwargs: reads.append(kwargs) or x5.PinnedCutoffQuotes())
    off = osdv.load_v2_inputs(_Cursor(), _plan(), POLICY)
    assert reads == [] and off.status["rest"] == "W1_OFF" and off.status["stream_heads"] == "NOT_PUBLISHED"
    monkeypatch.setenv(w1.SETTING, "RECORD")
    found = osdv.load_v2_inputs(_Cursor(), _plan(), POLICY)
    assert len(reads) == 1 and found.status["rest"] == "NOT_PINNED" and found.rest == {}


def test_v2_inputs_take_the_published_heads_at_the_bound(monkeypatch):
    from realtime import advanced_options_o1dv_mark_tolerance as tolerance

    head = ToleranceMark(LONG_CALL.instrument_id, Decimal("2.1"), Decimal("2.3"), Decimal("2.2"),
                         CUTOFF - timedelta(seconds=4), 4000)
    wide = ToleranceMark(SHORT_CALL.instrument_id, Decimal("0.7"), Decimal("0.9"), Decimal("0.8"),
                         CUTOFF - timedelta(seconds=12), 12000)
    window = tolerance.O1DVToleranceWindow(cohort_id=str(_plan().control_plane.cohort_id), cutoff=CUTOFF, status="OK",
                                           unmarked_ids=frozenset(), marks={5: {head.instrument_id: head},
                                                                            15: {head.instrument_id: head,
                                                                                 wide.instrument_id: wide}})
    monkeypatch.setattr(tolerance, "_WINDOW", window)
    found = osdv.load_v2_inputs(_Cursor(), _plan(), POLICY)
    assert set(found.older) == {LONG_CALL.instrument_id} and found.older[LONG_CALL.instrument_id].age_seconds == 4.0
    assert found.older_wide == {LONG_CALL.instrument_id, SHORT_CALL.instrument_id}


def test_the_line_stays_under_the_split_size_by_trimming_v2_blocks_only(monkeypatch):
    monkeypatch.setattr(osdv, "_LINE_BYTE_LIMIT", 3_000)
    many = tuple(_v1(LONG_CALL, 1, event_id=UUID(int=index)) for index in range(1, 9))
    outcomes = os_debit_vertical_outcomes(many, INPUTS, _plan(), policy=o1dv.o1_debit_vertical_policy(),
                                          v2=(NO_LEGS, POLICY))
    lane = OSDebitVerticalLane(outcomes=outcomes, v2={"policy": POLICY.version})
    document = os_debit_vertical_document("OS1", CUTOFF, lane)
    assert document["v2"]["items_trimmed"] > 0 and len(document["items"]) == 8
    assert all("vertical" in item for item in document["items"])  # v1 fields intact


# --- W1 v2 feed ------------------------------------------------------------------------------------------------------

def test_w1_runs_v2_only_while_the_v2_legs_run():
    assert w1.active_policy_path({}) == w1.POLICY_PATH
    assert w1.active_policy_path({**V2_ON, OS_DEBIT_VERTICAL_SETTING: "bad"}) == w1.POLICY_PATH
    assert w1.active_policy_path({OS_DEBIT_VERTICAL_SETTING: "RECORD"}) == w1.POLICY_PATH
    assert w1.active_policy_path(V2_ON) == w1.POLICY_V2_PATH
    v1, v2 = w1.load_policy(w1.POLICY_PATH), w1.load_policy(w1.POLICY_V2_PATH)
    assert v1.os_vertical is None and v2.os_vertical == {"requests_maximum": 4}
    assert v1.sha256 != v2.sha256 and v2.version == "options-rest-cutoff-mark-v2"
    for name in ("maximum_age_seconds", "record_ages", "priority", "o1_requests_maximum", "route_strikes_per_expiry",
                 "max_unique_contracts"):
        assert getattr(v1, name) == getattr(v2, name), name
    broken = json.loads(w1.POLICY_V2_PATH.read_text(encoding="utf-8"))
    broken["feed"]["os_vertical"]["requests_maximum"] = 26
    with pytest.raises(ValueError, match="os_vertical.requests_maximum"):
        w1.policy_from_document(broken)


def test_w1_v2_feed_asks_for_d7_needs_bounded_and_deduplicated():
    needs = lambda *legs: SimpleNamespace(v2=osdv.V2Outcome(reason="X", needs=legs))  # noqa: E731
    outcomes = [needs("A", "B"), needs("A", "B"), needs("C"), needs("STREAMED"), needs("D"), needs("E"), needs("F"),
                needs("G")]
    outcomes = [replace_ns(item, signal_id=f"s{index}") for index, item in enumerate(outcomes)]
    bundle = SimpleNamespace(os1=SimpleNamespace(os_vertical=SimpleNamespace(outcomes=outcomes)), os2=None)
    context = SimpleNamespace(bundle=bundle, marked=frozenset({"STREAMED"}),
                              policy=w1.load_policy(w1.POLICY_V2_PATH))
    requests, counts = [], __import__("collections").Counter()
    w1.WindowMarkContext._feed_os_vertical(context, requests, counts)
    assert [request.legs for request in requests] == [("A", "B"), ("C",), ("D",), ("E",)]
    assert {request.source for request in requests} == {w1.SOURCE_OS_LEG}
    assert (counts["osdv_requests"], counts["osdv_legs"], counts["osdv_requests_not_offered"]) == (4, 5, 2)


def replace_ns(namespace, **values):
    return SimpleNamespace(**{**vars(namespace), **values})


# --- W4: spread and its long leg on one entry --------------------------------------------------------------------------

def _line(cutoff, status="SELECTED", signal="sig-1"):
    found = v2_vertical(LONG_CALL.contract_ticker, INPUTS, _plan(), NO_LEGS, POLICY)
    item = {"event_id": str(UUID(int=1)), "signal_id": signal, "underlyer": "AAPL", "direction": 1,
            "long": LONG_CALL.contract_ticker, "status": status, "v2": osdv._v2_item(found, CUTOFF)}
    document = {"contract": "os-debit-vertical-record-v1", "detector": "OS1", "cutoff": cutoff,
                "by_status": {status: 1}, "items": [item]}
    return f"2026-11-13T16:35:20.1Z OS_DEBIT_VERTICAL_RECORD {json.dumps(document)}"


def test_w4_shadow_rows_value_the_spread_next_to_its_long_leg(tmp_path):
    lines = [_line(CUTOFF.isoformat()), _line((CUTOFF + timedelta(minutes=5)).isoformat()), "noise",
             _line((CUTOFF + timedelta(minutes=10)).isoformat(), status="OBSERVATION", signal="sig-2")]
    rows = daily.os_vertical_shadow_rows(lines, date(2026, 11, 13))
    # the first window of each signal only; OBSERVATION invocations (no OS package) in their own lanes
    assert [row["projection"]["detector_id"] for row in rows] == ["OS1_DV", "OS1_DV_LONG", "OS1_DV_OBS",
                                                                  "OS1_DV_LONG_OBS"]
    spread, single = rows[0], rows[1]
    assert spread["lifecycle"] == single["lifecycle"] == "SHADOW_OS_DEBIT_VERTICAL"
    assert daily.lane_of({"detector": "OS1_DV"}, spread) == "OS1_DV_SHADOW"
    alert = oao.alert_from_projection(alert_id=spread["alert_id"], event_id=None, lifecycle=spread["lifecycle"],
                                      projection=spread["projection"])
    long_only = oao.alert_from_projection(alert_id=single["alert_id"], event_id=None, lifecycle=single["lifecycle"],
                                          projection=single["projection"])
    assert [(leg.side, leg.contract_ticker) for leg in alert.legs] == [
        ("BUY", LONG_CALL.contract_ticker), ("SELL", SHORT_CALL.contract_ticker)]
    assert alert.triggered_at == long_only.triggered_at == CUTOFF
    assert round(alert.entry_net, 6) == 1.4 and round(long_only.entry_net, 6) == 2.2  # W1-C: BUY +
    assert daily.mark_source_class(spread["projection"]) == ("OTHER", ["STREAM_NBBO"])  # REST legs: REST_CUTOFF
    assert daily.os_vertical_shadow_rows(lines, date(2026, 11, 14)) == []
    path = tmp_path / "window.log.gz"
    path.write_bytes(gzip.compress("\n".join(lines).encode()))
    read, digest = daily.read_os_vertical_lines([str(path)])
    assert daily.os_vertical_shadow_rows(read, date(2026, 11, 13)) == rows and len(digest) == 64
