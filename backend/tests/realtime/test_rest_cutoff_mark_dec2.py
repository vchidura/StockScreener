"""G106 W1 / RB10 (Dec 2 2026): the REST cutoff mark (REALTIME_V3_REST_CUTOFF_MARK) - unit tests, no database, never the
provider (the X5 fetch is replaced by a fake report; X5's own fetch is tested with fakes in
test_options_rest_cutoff_quotes_x5.py).

The switch and the start check; the policy; the mark (5 s bound, never after the cutoff, never after the pin's freeze,
the stream's mark wins); merged legs and the debit vertical on them (an unmarked long leg, a further-OTM chain strike);
the OS stock-only arm's limits; the W3 route on the window's chain rows; the X5 feed (extra sources after X5's own,
stale bound legs requested, X5's cap kept, OFF byte-identical) and the record line."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from realtime import advanced_options_os_chain_price as chain_price
from realtime import options_rest_cutoff_mark as mark
from realtime import options_rest_cutoff_quotes as x5
from realtime import options_signal_route as route
from realtime.advanced_options_o1_debit_vertical import o1_debit_vertical_policy_from
from realtime.advanced_options_o3_inputs import WatchedContract
from realtime.advanced_options_o3_producer import LegMark
from realtime.advanced_options_os_expression_catalog import CatalogRow

UTC = timezone.utc
SESSION = date(2026, 12, 1)
CUTOFF = datetime(2026, 12, 1, 16, 2, 30, 250000, tzinfo=UTC)
K_NS = x5.to_ns(CUTOFF)
EXPIRY = date(2026, 12, 18)
POLICY = mark.load_policy()
VERTICAL = o1_debit_vertical_policy_from({})
X5_RECORD = {x5.SETTING: "RECORD", "REALTIME_V3_OS_ACTIVITY_INPUT": "ON", "REALTIME_V3_OS_PARTICIPATION": "ON",
             "POLYGON_API_KEY": "secret-key"}


def _t(strike: int, kind: str = "C") -> str:
    return f"O:NVDA261218{kind}00{strike}000"


LONG, SHORT, FAR, CHAIN_SHORT = _t(175), _t(180), _t(185), _t(190)


def _watched(instrument_id: int, ticker: str, strike: int) -> WatchedContract:
    return WatchedContract(instrument_id=instrument_id, contract_id=1000 + instrument_id,
                           catalog_version_id=2000 + instrument_id, contract_ticker=ticker, underlying="NVDA",
                           call_put="C", strike=Decimal(strike), expiration=EXPIRY, multiplier=100)


def _leg_mark(instrument_id: int, bid: str, ask: str, age: float = 0.4) -> LegMark:
    bid_d, ask_d = Decimal(bid), Decimal(ask)
    return LegMark(evidence_id=uuid4(), instrument_id=instrument_id, bid=bid_d, ask=ask_d, mark=(bid_d + ask_d) / 2,
                   market_time=CUTOFF - timedelta(seconds=age), observed_time=CUTOFF, payload_sha256="0" * 64)


def _inputs(*, long_marked: bool = False):
    contracts = (_watched(1, LONG, 175), _watched(2, SHORT, 180), _watched(3, FAR, 185))
    marks = {2: _leg_mark(2, "4.50", "4.70"), 3: _leg_mark(3, "2.90", "3.10")}
    if long_marked:
        marks[1] = _leg_mark(1, "6.90", "7.10")
    liquid = SimpleNamespace(open_interest=1000, day_volume=500)
    return SimpleNamespace(contracts=contracts, by_ticker={row.contract_ticker: row for row in contracts}, marks=marks,
                           quotes={row.instrument_id: liquid for row in contracts}, spots={"NVDA": Decimal("180")})


def _row(ticker: str, age: float, *, bid="6.90", ask="7.10", status="OK", received=None, **values) -> dict:
    row = {"contract_ticker": ticker, "status": status, "sip_timestamp_ns": K_NS - int(round(age * 1e9)),
           "bid": Decimal(bid), "ask": Decimal(ask), "bid_size": 3, "ask_size": 4, "bid_exchange": 301,
           "ask_exchange": 302, "quote_id": str(uuid4()), "received_at": received or CUTOFF + timedelta(seconds=9)}
    row.update(values)
    return row


def _chain_row(ticker: str, strike: float, *, delta: float = 0.45, bid=2.0, ask=2.1, observed=None) -> CatalogRow:
    observed = observed or CUTOFF - timedelta(seconds=90)
    return CatalogRow(contract_ticker=ticker, underlying="NVDA", call_put="C", expiration=EXPIRY, strike=strike,
                      bid=bid, ask=ask, quote_at=observed - timedelta(seconds=30), observed_at=observed,
                      open_interest=900, day_volume=800, iv=0.4, delta=delta, spot=180.0)


# ---- the switch, the start check, the policy ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), (" record ", "RECORD"), ("On", "ON")])
def test_the_switch(raw, expected):
    assert mark.rest_cutoff_mark_mode({} if raw is None else {mark.SETTING: raw}).value == expected


@pytest.mark.parametrize("raw", ["1", "true", "SHADOW", "RECORDING"])
def test_any_other_value_is_refused(raw):
    with pytest.raises(ValueError, match=mark.SETTING):
        mark.prepare_rest_cutoff_mark({mark.SETTING: raw})


def test_off_reads_nothing_and_record_or_on_need_the_x5_quotes(monkeypatch):
    monkeypatch.setattr(mark, "load_policy", lambda *_a, **_k: pytest.fail("OFF read the policy"))
    assert mark.prepare_rest_cutoff_mark({}) is mark.RestCutoffMarkMode.OFF
    monkeypatch.undo()
    with pytest.raises(ValueError, match=x5.SETTING):
        mark.prepare_rest_cutoff_mark({mark.SETTING: "RECORD"})
    assert mark.prepare_rest_cutoff_mark({mark.SETTING: "RECORD", **X5_RECORD}) is mark.RestCutoffMarkMode.RECORD
    assert mark.prepare_rest_cutoff_mark({mark.SETTING: "ON", **X5_RECORD}) is mark.RestCutoffMarkMode.ON


def test_the_policy_file_is_a_separate_rest_mark_policy_with_a_five_second_seed():
    assert POLICY.maximum_age_seconds == 5 and POLICY.document["mark_source"] == mark.MARK_SOURCE == "REST_CUTOFF"
    assert POLICY.priority == (*x5.SOURCES, "OS_PACKAGE_LEG", "SIGNAL_ROUTE", "O1_PACKAGE_LEG")
    # X5's own policy (the stream's 1 s for its REST_AS_OF_CUTOFF building block, 20 contracts) is untouched; under
    # RECORD the window's unique-contract cap is 25, inside X5's 30-request window cap (77 x 25 < 2,400 a session).
    assert x5.load_policy().maximum_mark_age_seconds == 1 and x5.load_policy().max_unique_contracts == 20
    assert POLICY.max_unique_contracts == 25 <= x5.load_policy().max_requests_per_window
    assert 77 * POLICY.max_unique_contracts <= x5.load_policy().session_ceiling_default


@pytest.mark.parametrize("change", [
    {"applied": True}, {"mark_source": "STREAM"}, {"mark": {"maximum_age_seconds": 0}},
    {"mark": {"maximum_age_seconds": 30}}, {"record_ages_seconds": [1, 15]},
    {"feed": {"priority": ["CHAIN_ONLY"], "o1_requests_maximum": 10}},
    {"feed": {"max_unique_contracts": 31}}, {"feed": {"route_strikes_per_expiry": 0}},
])
def test_a_broken_policy_is_refused(change):
    document = json.loads(json.dumps(POLICY.document))
    for key, value in change.items():
        if isinstance(value, dict) and isinstance(document.get(key), dict):
            document[key].update(value)
        else:
            document[key] = value
    with pytest.raises(ValueError, match="REST cutoff mark policy"):
        mark.policy_from_document(document)


# ---- the mark --------------------------------------------------------------------------------------------------------

def test_a_rest_mark_within_the_bound_is_its_own_labelled_class_with_its_age_and_spread():
    found, reasons = mark.rest_mark(_row(LONG, 4.9), cutoff=CUTOFF, policy=POLICY, selection_sha256="a" * 64,
                                    freeze_at=CUTOFF + timedelta(seconds=10))
    assert reasons == () and found.mark_source == "REST_CUTOFF" and found.mark == Decimal("7.00")
    assert found.age_seconds == pytest.approx(4.9) and found.spread_fraction == pytest.approx(0.2 / 7.0)
    assert found.market_time <= CUTOFF and found.selection_sha256 == "a" * 64
    again, _ = mark.rest_mark(_row(LONG, 4.9, quote_id=found.quote_id), cutoff=CUTOFF, policy=POLICY,
                              selection_sha256="a" * 64)
    assert again.evidence_id == found.evidence_id  # the mark's identity names its quote and pin


@pytest.mark.parametrize("values,reason", [
    ({"age": 5.2}, "REST_QUOTE_STALE"),
    ({"age": -0.000001}, "REST_QUOTE_AFTER_CUTOFF"),
    ({"age": 1.0, "status": "REJECTED_AFTER_CUTOFF"}, "REST_QUOTE_REJECTED_AFTER_CUTOFF"),
    ({"age": 1.0, "status": "EMPTY"}, "REST_QUOTE_EMPTY"),
    ({"age": 1.0, "bid": "7.20", "ask": "7.10"}, "REST_QUOTE_CROSSED_OR_NONPOSITIVE"),
    ({"age": 1.0, "bid_size": None}, "REST_QUOTE_ONE_SIDED_OR_INVALID"),
    ({"age": 1.0, "received": CUTOFF + timedelta(seconds=30)}, "REST_QUOTE_RECEIVED_AFTER_FREEZE"),
])
def test_no_mark_when_stale_after_the_cutoff_after_the_freeze_or_invalid(values, reason):
    values = dict(values)
    age = values.pop("age")
    found, reasons = mark.rest_mark(_row(LONG, age, **values), cutoff=CUTOFF, policy=POLICY,
                                    freeze_at=CUTOFF + timedelta(seconds=10))
    assert found is None and reason in reasons


def test_only_a_consistent_pin_gives_marks_and_the_summary_counts_ages_spreads_and_after_cutoff_quotes():
    unusable = SimpleNamespace(usable=False, status="PIN_INCONSISTENT")
    assert mark.rest_marks_from_pin(unusable, cutoff=CUTOFF, policy=POLICY).marks == {}
    pinned = SimpleNamespace(usable=True, status="OK", selection_sha256="b" * 64, freeze_at=CUTOFF + timedelta(seconds=10),
                             quotes={LONG: _row(LONG, 0.5), SHORT: _row(SHORT, 3.0, bid="4.4", ask="4.8"),
                                     FAR: _row(FAR, 12.0), CHAIN_SHORT: _row(CHAIN_SHORT, -2.0,
                                                                             status="REJECTED_AFTER_CUTOFF")})
    rest = mark.rest_marks_from_pin(pinned, cutoff=CUTOFF, policy=POLICY)
    assert set(rest.marks) == {LONG, SHORT} and rest.reasons[FAR] == ("REST_QUOTE_STALE",)
    summary = mark.mark_summary(rest, cutoff=CUTOFF, policy=POLICY)
    assert summary["marked"] == 2 and summary["valid_quotes"] == 3 and summary["quotes_after_cutoff"] == 1
    assert summary["marks_after_cutoff"] == 0
    assert summary["valid_within"] == {"1s": 1, "2s": 1, "5s": 2, "15s": 3}
    assert summary["mark_spread_buckets"]["<=10%"] == 2


def test_on_binds_only_originally_unmarked_selected_instruments_into_native_identity():
    plan = _plan(unmarked=(1,))
    pinned = SimpleNamespace(
        usable=True,
        status="OK",
        selection_sha256="a" * 64,
        freeze_at=CUTOFF + timedelta(seconds=10),
        quotes={LONG: _row(LONG, 0.5), SHORT: _row(SHORT, 0.5)},
    )
    native = mark.native_rest_marks(plan, pinned, policy=POLICY)
    assert native.status == "OK" and native.marked_instrument_ids == frozenset({1})
    assert native.marks[1].instrument_id == 1
    assert native.identity["mark_source"] == "REST_CUTOFF"
    assert native.identity["selection_sha256"] == "a" * 64
    assert native.identity["marks"][0][2] == native.marks[1].evidence_id


# ---- merged legs and the vertical ---------------------------------------------------------------------------------------

def _rest(*rows):
    return {row["contract_ticker"]: mark.rest_mark(row, cutoff=CUTOFF, policy=POLICY)[0] for row in rows}


def test_an_unmarked_long_leg_with_a_rest_mark_builds_the_vertical_and_says_which_leg_is_rest():
    inputs = _inputs()
    base = mark.leg_view(inputs, unmarked_ids=(1,))
    assert mark.vertical_with_rest(LONG, base, session_date=SESSION, cutoff=CUTOFF, policy=VERTICAL) == \
        "O1DV_LONG_LEG_UNMARKED"
    view = mark.leg_view(inputs, unmarked_ids=(1,), rest=_rest(_row(LONG, 2.0)))
    vertical = mark.vertical_with_rest(LONG, view, session_date=SESSION, cutoff=CUTOFF, policy=VERTICAL)
    assert vertical.short.contract_ticker == SHORT and vertical.net_debit == Decimal("2.40")
    brief = mark.vertical_brief(vertical, CUTOFF)
    assert brief["long_source"] == "REST_CUTOFF" and brief["short_source"] == "STREAM_NBBO"
    assert brief["long_age_s"] == 2.0 and view.rest_ids == {1} and 1 not in view.unmarked


def test_the_streams_mark_wins_over_a_rest_mark():
    view = mark.leg_view(_inputs(long_marked=True), unmarked_ids=(), rest=_rest(_row(SHORT, 0.2, bid="9", ask="9.2")))
    assert view.rest_ids == frozenset() and view.marks[2].mark == Decimal("4.60")


def test_a_rest_marked_chain_strike_completes_a_vertical_the_watched_set_cannot():
    inputs = _inputs()
    base = mark.leg_view(inputs, unmarked_ids=())
    assert mark.vertical_with_rest(FAR, base, session_date=SESSION, cutoff=CUTOFF, policy=VERTICAL) == \
        "O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT"
    rows = [_chain_row(CHAIN_SHORT, 190.0), _chain_row(FAR, 185.0)]   # FAR is watched: never a chain stand-in
    unpriced = mark.leg_view(inputs, unmarked_ids=(), chain_rows=rows)
    assert mark.vertical_with_rest(FAR, unpriced, session_date=SESSION, cutoff=CUTOFF, policy=VERTICAL) == \
        "O1DV_SHORT_LEG_UNMARKED"
    view = mark.leg_view(inputs, unmarked_ids=(), chain_rows=rows, rest=_rest(_row(CHAIN_SHORT, 1.5, bid="1.40",
                                                                                   ask="1.50")))
    vertical = mark.vertical_with_rest(FAR, view, session_date=SESSION, cutoff=CUTOFF, policy=VERTICAL)
    assert vertical.short.contract_ticker == CHAIN_SHORT and vertical.short.instrument_id < 0
    assert mark.vertical_brief(vertical, CUTOFF)["short_source"] == "REST_CUTOFF"
    assert [row.contract_ticker for row in view.contracts].count(FAR) == 1


def test_the_os_arm_limits_apply_to_the_rest_quote():
    assert mark.arm_reasons(mark.rest_mark(_row(LONG, 1.0, bid="2.00", ask="2.10"), cutoff=CUTOFF,
                                           policy=POLICY)[0]) == ()
    assert mark.arm_reasons(mark.rest_mark(_row(LONG, 1.0, bid="2.00", ask="2.40"), cutoff=CUTOFF,
                                           policy=POLICY)[0]) == ("ARM_SPREAD_WIDE",)
    assert "ARM_MID_LOW" in mark.arm_reasons(mark.rest_mark(_row(LONG, 1.0, bid="0.10", ask="0.12"), cutoff=CUTOFF,
                                                            policy=POLICY)[0])


# ---- the W3 route on the window's chain rows ----------------------------------------------------------------------------

def test_the_route_picks_of_kept_signals_use_the_rb9_choice_and_never_a_later_capture():
    rows = {"NVDA": [_chain_row(_t(180), 180.0, delta=0.50), _chain_row(_t(182), 182.0, delta=0.44),
                     _chain_row(_t(170), 170.0, delta=0.70),
                     _chain_row(_t(181), 181.0, delta=0.50, observed=CUTOFF + timedelta(seconds=1))]}
    picks = mark.route_picks([("NVDA", 1)], rows, session_date=SESSION, cutoff=CUTOFF)
    assert [pick.contract_ticker for pick in picks[("NVDA", 1)]] == [_t(180), _t(182)]
    assert mark.route_picks([("NVDA", -1)], rows, session_date=SESSION, cutoff=CUTOFF)[("NVDA", -1)] == []


def test_the_route_feed_takes_the_best_strike_of_each_expiry_and_ranks_round_robin():
    from datetime import date as day

    picks = [SimpleNamespace(contract_ticker=f"T{index}", expiration_date=day(2026, 12, 4 + 7 * (index // 2)))
             for index in range(6)]
    assert [(rank, pick.contract_ticker) for rank, pick in mark.route_feed(picks, 1)] == [
        (0, "T0"), (1, "T2"), (2, "T4")]
    assert len(mark.route_feed(picks, 2)) == 6


# ---- the window: the X5 feed and the record --------------------------------------------------------------------------

def _plan(unmarked=(1,)):
    budget = SimpleNamespace(authorization_reference="AUTH", provider_authorization_reference="AUTH",
                             authorized_until=CUTOFF + timedelta(hours=5))
    selected = tuple(SimpleNamespace(instrument_id=i, contract_ticker=t) for i, t in ((1, LONG), (2, SHORT), (3, FAR)))
    return SimpleNamespace(
        cutoff=CUTOFF, unmarked_instrument_ids=tuple(unmarked),
        control_plane=SimpleNamespace(session_date=SESSION, cohort_id=UUID(int=7), provider_budget=budget),
        enrollment=SimpleNamespace(activity_selection=SimpleNamespace(contracts=selected)))


def _preflight():
    o1 = SimpleNamespace(invocations=[
        SimpleNamespace(event_id=uuid4(), debit_vertical=SimpleNamespace(reason="O1DV_LONG_LEG_UNMARKED",
                                                                       contract_ticker=LONG))
        for _ in range(3)] + [SimpleNamespace(event_id=uuid4(), debit_vertical=None)])
    osdv = SimpleNamespace(outcomes=[SimpleNamespace(signal_id="sig-2", underlyer="NVDA", contract_ticker=FAR,
                                                     reason="O1DV_NO_FURTHER_OTM_WATCHED_CONTRACT")])
    return SimpleNamespace(bundle=SimpleNamespace(o1=o1, os1=SimpleNamespace(os_vertical=osdv),
                                                  os2=SimpleNamespace(os_vertical=None)))


ARM_LONG, ARM_SHORT = _t(183), _t(188)


def _context(plan=None):
    entries = {("OS1", "sig-1"): {"signal_id": "sig-1", "underlyer": "NVDA", "direction": 1,
                                  "case": "NO_STREAMED_EXPRESSION", "long": {"contract": ARM_LONG, "streamed": False},
                                  "short": {"contract": ARM_SHORT, "streamed": False}}}
    rows = {"NVDA": [_chain_row(ARM_LONG, 183.0, delta=0.48), _chain_row(ARM_SHORT, 188.0, delta=0.33),
                     _chain_row(CHAIN_SHORT, 190.0, delta=0.30)]}
    return mark.WindowMarkContext(plan or _plan(), _preflight(), policy=POLICY, mode=mark.RestCutoffMarkMode.RECORD,
                                  inputs=_inputs(), entries=entries, rows=rows, vertical_policy=VERTICAL)


def test_the_feed_asks_for_the_legs_that_block_packages_after_x5s_own_and_skips_only_fresh_marks():
    context = _context()
    requests, state = context.feed_requests()
    by_source = {}
    for request in requests:
        by_source.setdefault(request.source, []).append(request.legs)
    # The arm's chain pick and its short; the OS vertical on FAR asks for its first short strike out (a chain row).
    assert by_source["OS_PACKAGE_LEG"] == [(ARM_LONG, ARM_SHORT), (ARM_SHORT,)]
    assert by_source["O1_PACKAGE_LEG"] == [(LONG,)]               # bound but stale: X5 alone would skip it
    assert (ARM_LONG,) in by_source["SIGNAL_ROUTE"]
    assert state["counts"]["o1_events_unlockable"] == 3 and context.marked == {SHORT, FAR}
    chosen = x5.build_promotion_set(requests, bound=context.marked, cap=2, priority=POLICY.priority)
    # X5's cap holds: the OS arm's two legs fill it, the O1 leg waits (an OS lane alerts, O1 observes).
    assert chosen.contracts == (ARM_LONG, ARM_SHORT)
    assert {reason for _request, reason in chosen.dropped} == {"UNIQUE_CONTRACT_CAP"}


def test_the_record_counts_what_the_rest_marks_would_unlock():
    context = _context()
    context.feed_requests()
    rest = mark.rest_marks_from_rows({
        LONG: _row(LONG, 3.0), ARM_LONG: _row(ARM_LONG, 1.0, bid="2.00", ask="2.10"),
        ARM_SHORT: _row(ARM_SHORT, 2.0, bid="0.60", ask="0.66"), CHAIN_SHORT: _row(CHAIN_SHORT, 4.0, bid="1.40",
                                                                                   ask="1.50")},
        cutoff=CUTOFF, policy=POLICY)
    unlocked = context.unlocks(rest)
    counts = unlocked["counts"]
    assert counts["os_alerts_unlocked"] == 1 and counts["os_alert_verticals"] == 1
    assert counts["osdv_unlocked"] == 1 and counts["o1dv_unlocked_events"] == 3
    kinds = [item["kind"] for item in unlocked["items"]]
    assert kinds == ["OS_ALERT", "OSDV", "O1DV"]
    assert unlocked["items"][0]["leg"]["mark_source"] == "REST_CUTOFF"
    assert unlocked["route"]["contracts"] >= 1 and unlocked["route"]["rest_marked"] >= 1


class _Provider:
    def transaction(self, *_a, **_k):
        class _Unit:
            def __enter__(self):
                return SimpleNamespace(cursor=SimpleNamespace(execute=lambda *a, **k: None, fetchall=lambda: [],
                                                              fetchone=lambda: None))

            def __exit__(self, *_exc):
                return False

        return _Unit()


def _run(monkeypatch, environ, *, context=None):
    stored, lines = {}, []
    monkeypatch.setattr(x5, "tables_missing_cursor", lambda cursor: [])
    monkeypatch.setattr(x5, "read_selection_cursor", lambda cursor, **kwargs: None)
    monkeypatch.setattr(x5, "monitored_requests_cursor", lambda cursor, **kwargs: ())
    monkeypatch.setattr(x5, "chain_only_requests", lambda plan: ((), {"status": "OFF"}))

    def fetch(self, contracts, *, budget, deadline):  # a fake answer for every contract: never the provider
        outcomes = []
        prices = {LONG: ("6.90", "7.10"), ARM_SHORT: ("0.60", "0.66"), CHAIN_SHORT: ("1.40", "1.50")}
        for ticker in contracts:
            bid, ask = prices.get(ticker, ("2.00", "2.10"))
            outcome = x5.QuoteOutcome(ticker, x5.STATUS_OK, attempts=1, ledger_request_ids=[uuid4()], http_status=200,
                                      sip_timestamp_ns=K_NS - 2_000_000_000, bid=Decimal(bid), ask=Decimal(ask),
                                      bid_size=3, ask_size=4, bid_exchange=301, ask_exchange=302,
                                      requested_at=CUTOFF + timedelta(seconds=8),
                                      received_at=CUTOFF + timedelta(seconds=8, milliseconds=60))
            outcomes.append(outcome)
        return x5.FetchReport(outcomes, requests=len(outcomes))

    def store(self, promotion_set, report, **kwargs):
        stored.update(contracts=promotion_set.contracts, sources=dict(promotion_set.sources),
                      documents=kwargs["documents"], outcomes=report.outcomes)
        return {"status": "PINNED", "pin": {"quotes": len(report.outcomes), "selection_sha256": "c" * 64},
                "seconds": 0.0, "session_requests_reserved": len(report.outcomes)}

    monkeypatch.setattr(x5._WindowStep, "fetch", fetch)
    monkeypatch.setattr(x5._WindowStep, "store", store)
    monkeypatch.setattr(mark, "window_context", lambda provider, plan, preflight, **kwargs: context or _context(plan))

    def pinned(cursor, **kwargs):
        rows = {outcome.contract_ticker: {**outcome.as_row(), "quote_id": str(uuid4())}
                for outcome in stored.get("outcomes", ())}
        return x5.PinnedCutoffQuotes(status="OK", selection_sha256="c" * 64, policy_sha256="p",
                                     freeze_at=CUTOFF + timedelta(seconds=9), contracts=tuple(rows), quotes=rows)

    monkeypatch.setattr(x5, "read_pinned_cutoff_quotes_cursor", pinned)
    result = x5.run_window_rest_cutoff_quotes(
        _Provider(), _plan(), window_id=uuid4(), environ=environ, clock=lambda: CUTOFF + timedelta(seconds=8),
        transport_factory=lambda *_a, **_k: pytest.fail("the real transport"),
        emit=lambda event, document: lines.append((event, document)), preflight=_preflight())
    return result, stored, lines


def test_off_leaves_the_x5_step_exactly_as_before(monkeypatch):
    monkeypatch.setattr(mark, "window_context", lambda *_a, **_k: pytest.fail("OFF built a context"))
    result, stored, lines = _run(monkeypatch, X5_RECORD)
    assert result["status"] == "PINNED" and stored["contracts"] == ()
    assert set(stored["documents"]) == {"monitored", "rb5", "chain_only"}
    assert [event for event, _document in lines] == [x5.RECORD_EVENT]
    assert "rest_cutoff_mark" not in lines[0][1]["promotion"]["sources"]


def test_record_feeds_x5_within_its_cap_and_writes_one_mark_line_after_the_pin(monkeypatch):
    result, stored, lines = _run(monkeypatch, {**X5_RECORD, mark.SETTING: "RECORD"})
    assert result["status"] == "PINNED"
    assert 0 < len(stored["contracts"]) <= POLICY.max_unique_contracts
    assert stored["contracts"][:2] == (ARM_LONG, ARM_SHORT) and LONG in stored["contracts"]
    assert stored["sources"][LONG] == ("O1_PACKAGE_LEG",)
    assert "rest_cutoff_mark" in stored["documents"]
    events = [event for event, _document in lines]
    assert events == [x5.RECORD_EVENT, mark.RECORD_EVENT]
    line = lines[1][1]
    assert line["status"] == "OK" and line["x5"]["requests"] == len(stored["contracts"])
    assert line["marks"]["marked"] == len(stored["contracts"]) and line["marks"]["marks_after_cutoff"] == 0
    assert line["unlocked"]["counts"]["o1dv_unlocked_events"] == 3
    assert line["unlocked"]["counts"]["os_alerts_unlocked"] == 1
    assert "secret-key" not in json.dumps(lines, default=str)


def test_a_failing_mark_record_never_touches_the_x5_result(monkeypatch):
    context = _context()
    context.unlocks = lambda rest: (_ for _ in ()).throw(RuntimeError("boom"))
    result, _stored, lines = _run(monkeypatch, {**X5_RECORD, mark.SETTING: "RECORD"}, context=context)
    assert result["status"] == "PINNED"
    assert lines[1][0] == mark.RECORD_EVENT and lines[1][1]["status"] == "FAILED" and "boom" in lines[1][1]["error"]


def test_the_chain_price_record_keeps_each_signals_entry_for_the_mark_record(monkeypatch):
    from test_os_chain_price_record import CUTOFF as CHAIN_CUTOFF, _lane, _row as _mu_row

    from realtime import advanced_options_os_expression_record as catalog

    # The lane's window memory is process-wide: start clean and leave it clean for the chain-price tests.
    monkeypatch.setattr(chain_price, "_WINDOW", {"key": None, "requests": {}, "printed": set(), "entries": {}})
    monkeypatch.setattr(catalog, "_WINDOW", {"key": None, "rows": {}, "pairs": set(), "catalogs": {}, "ranks": {}})
    rows = [_mu_row(102, delta=0.44), _mu_row(104, delta=0.37)]
    plan, live, outcomes = _lane(monkeypatch, rows)
    vertical = SimpleNamespace(by_ticker={}, spots={"MU": Decimal("100")})
    chain_price.record_os_chain_price(None, plan, "OS1", live, outcomes, vertical,
                                      environ={chain_price.OS_CHAIN_PRICE_SETTING: "RECORD"})
    entries = mark.chain_price_entries("c1", CHAIN_CUTOFF)
    assert list(entries) == [("OS1", "s1")] and entries[("OS1", "s1")]["case"] == "NO_STREAMED_EXPRESSION"
    assert entries[("OS1", "s1")]["long"]["contract"] == rows[0].contract_ticker
    assert mark.chain_price_entries("c1", CHAIN_CUTOFF + timedelta(minutes=5)) == {}


def test_the_window_service_start_checks_the_mark_switch(monkeypatch):
    from scripts import run_advanced_options_v3_production as cli

    monkeypatch.setattr(cli, "_provider", lambda: (_ for _ in ()).throw(AssertionError("PROVIDER_REACHED")))
    for name, value in X5_RECORD.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv(mark.SETTING, "ON")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
    monkeypatch.setenv(mark.SETTING, "RECORD")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])


def test_on_package_evidence_names_rest_cutoff_and_keeps_publication_holds():
    from options.domain import MarkSource
    from realtime.advanced_options_p8_window import _package_mark, _rest_package_hold_reasons
    from test_advanced_options_package_evidence import NOW, _package_and_mark

    package, streamed, valuation_policy = _package_and_mark()
    stream_by_id = {row.instrument_id: row for row in streamed.mark_evidence}
    first = package.legs[0]
    original = stream_by_id[first.instrument_id]
    rest = mark.RestMark(
        contract_ticker=first.contract_ticker,
        bid=original.bid,
        ask=original.ask,
        mark=original.midpoint,
        market_time=original.market_time,
        observed_time=NOW + timedelta(milliseconds=30),
        age_seconds=0.01,
        spread_fraction=0.02,
        bid_size=10,
        ask_size=11,
        quote_id=str(uuid4()),
        selection_sha256="b" * 64,
        policy_sha256=POLICY.sha256,
        evidence_id=uuid4(),
        instrument_id=first.instrument_id,
    )
    second = stream_by_id[package.legs[1].instrument_id]
    second = SimpleNamespace(
        **{name: getattr(second, name) for name in (
            "evidence_id", "instrument_id", "contract_id", "catalog_version_id", "journal_generation",
            "stream_session_id", "source_offset", "market_time", "observed_time", "bid", "ask", "midpoint",
            "payload_sha256",
        )},
        mark=second.midpoint,
        mark_source=MarkSource.ADVANCED_NBBO_MIDPOINT,
        bid_size=10,
        ask_size=11,
    )
    result = _package_mark(
        package,
        (second,),
        valuation_policy,
        NOW + timedelta(milliseconds=20),
        (rest,),
    )
    assert result is not None
    assert [getattr(row.mark_source, "value", row.mark_source) for row in result.mark_evidence] == [
        MarkSource.REST_CUTOFF.value,
        MarkSource.ADVANCED_NBBO_MIDPOINT.value,
    ]
    assert result.retained_row()["legs"][0]["entry_mark_source"] == "REST_CUTOFF"
    assert x5.rest_mark_publication_hold(rest) == (x5.HOLD_FRESHNESS, x5.HOLD_MONITORING)
    assert _rest_package_hold_reasons(result) == (x5.HOLD_FRESHNESS, x5.HOLD_MONITORING)


@pytest.mark.parametrize("second", ["BLOCKED", "RAISES"])
def test_w1_on_second_preflight_problem_keeps_the_first_ready_preflight(second):
    """r209 W1 ON: a second assembly that is not READY (or raises) never blocks the Options window."""
    from realtime.advanced_options_native_loader import NativeInputPlanStatus
    from realtime.advanced_options_p8_window import _rest_mark_preflight_or_first

    first = SimpleNamespace(status=NativeInputPlanStatus.READY, rest_cutoff_marks=())

    class Loader:
        def __init__(self, _provider, _candidate):
            pass

        def preflight(self):
            if second == "RAISES":
                raise RuntimeError("pin read failed")
            return SimpleNamespace(status=NativeInputPlanStatus.BLOCKED, rest_cutoff_marks=("x",))

    kept = _rest_mark_preflight_or_first(None, None, first=first, window_id=uuid4(), loader=Loader)
    assert kept is first


def test_w1_on_ready_second_preflight_is_used():
    from realtime.advanced_options_native_loader import NativeInputPlanStatus
    from realtime.advanced_options_p8_window import _rest_mark_preflight_or_first

    first = SimpleNamespace(status=NativeInputPlanStatus.READY, rest_cutoff_marks=())
    ready = SimpleNamespace(status=NativeInputPlanStatus.READY, rest_cutoff_marks=("m",))

    class Loader:
        def __init__(self, _provider, _candidate):
            pass

        def preflight(self):
            return ready

    assert _rest_mark_preflight_or_first(None, None, first=first, window_id=uuid4(), loader=Loader) is ready
