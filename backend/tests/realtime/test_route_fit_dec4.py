"""r207 route item 2 (Dec 4 2026): the routes under crowding. No database, never the provider.

Window (W1 feed v2, REALTIME_V3_REST_CUTOFF_MARK_FEED): X5's admission order gains a tier before the source order
(OFF: every request tier 0, the order byte for byte as before); under RECORD every kept expression's first route
contract and the O1 legs of DETECTED events come right after X5's own and the OS legs, so at 15:23 Dec 3 the detected
MSTR leg is quoted and at the gap open every kept signal keeps its first contract; the line's feed_v2 measures it.

Scheduler (W3 kept fit, REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT_FIT): the kept route requested expiry first; the cut is
order-free and bounded by the route's cut plus the held-gap-only expressions' contracts (equal-or-below the route's
without held gaps); OFF byte-identical, RECORD a `fit` block beside the kept plan, ON the kept plan."""
from __future__ import annotations

import random
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from realtime import options_rest_cutoff_mark as mark
from realtime import options_rest_cutoff_quotes as x5
from realtime import options_signal_route as route
from realtime.advanced_options_o1_debit_vertical import o1_debit_vertical_policy_from
from realtime.advanced_options_os_expression_catalog import CatalogRow
from test_options_signal_route_rb9 import _obs
from test_rest_cutoff_mark_dec2 import CUTOFF, X5_RECORD, _inputs, _plan, _row

UTC = timezone.utc
POLICY = mark.load_policy()
VERTICAL = o1_debit_vertical_policy_from({})
ROUTE_POLICY = route.load_policy()
EXPIRIES = (date(2026, 12, 4), date(2026, 12, 11), date(2026, 12, 18))   # 3 / 8 / 13 sessions after Dec 1


# ---- X5's admission order: the tier ------------------------------------------------------------------------------------

def _old_build(requests, *, bound, cap, priority):
    """r206's build_promotion_set order (no tier), as a reference."""
    merged = {}
    for request in requests:
        legs = tuple(dict.fromkeys(x5._ticker(leg) for leg in request.legs if x5._ticker(leg)))
        key = (request.source, legs)
        known = merged.get(key)
        merged[key] = x5.PromotionRequest(request.source, request.key, legs, request.weight) if known is None else (
            x5.PromotionRequest(known.source, min(known.key, request.key), legs, known.weight + request.weight))
    rank = {source: index for index, source in enumerate(priority)}
    ordered = sorted(merged.values(), key=lambda item: (rank.get(item.source, len(rank)), -item.weight, 1.0,
                                                        item.legs, item.key))
    chosen = []
    for request in ordered:
        new = [leg for leg in request.legs if leg not in bound and leg not in chosen]
        if [leg for leg in request.legs if leg not in bound] and len(chosen) + len(new) <= cap:
            chosen.extend(new)
    return tuple(chosen)


def test_tier_zero_everywhere_is_the_order_before():
    rng = random.Random(4)
    sources = list(POLICY.priority)
    for _ in range(300):
        requests = [x5.PromotionRequest(rng.choice(sources), f"k{index}",
                                        tuple(f"L{rng.randrange(40)}" for _ in range(rng.choice((1, 1, 2)))),
                                        rng.randrange(1, 9)) for index in range(rng.randrange(1, 60))]
        bound = {f"L{rng.randrange(40)}" for _ in range(5)}
        cap = rng.randrange(1, 30)
        built = x5.build_promotion_set(requests, bound=bound, cap=cap, priority=POLICY.priority)
        assert built.contracts == _old_build(requests, bound=bound, cap=cap, priority=POLICY.priority)


def test_a_lower_tier_is_admitted_before_a_higher_priority_source():
    requests = [x5.PromotionRequest(mark.SOURCE_ROUTE, "ROUTE:A:C:1", ("R1",), 99, tier=2),
                x5.PromotionRequest(mark.SOURCE_O1_LEG, "O1DV:D", ("D",), 3, tier=1),
                x5.PromotionRequest(mark.SOURCE_ROUTE, "ROUTE:A:C:0", ("R0",), 100, tier=1),
                x5.PromotionRequest(mark.SOURCE_OS_LEG, "ARM:x", ("OS",), 2)]
    built = x5.build_promotion_set(requests, bound=(), cap=3, priority=POLICY.priority)
    assert built.contracts == ("OS", "R0", "D") and [r.key for r, _ in built.dropped] == ["ROUTE:A:C:1"]
    # Merged requests keep their lowest tier.
    merged = x5.build_promotion_set([x5.PromotionRequest("SIGNAL_ROUTE", "a", ("X",), tier=2),
                                     x5.PromotionRequest("SIGNAL_ROUTE", "b", ("X",), tier=1)],
                                    bound=(), cap=5, priority=POLICY.priority)
    assert merged.admitted[0].tier == 1 and merged.admitted[0].weight == 2


# ---- the window: the feed v2 switch -------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), (" record ", "RECORD"), ("on", "ON")])
def test_the_feed_switch(raw, expected):
    assert mark.feed_mode({} if raw is None else {mark.FEED_SETTING: raw}).value == expected


def test_the_feed_start_check_and_setting_line(monkeypatch):
    w1 = {**X5_RECORD, mark.SETTING: "RECORD"}
    assert mark.prepare_rest_cutoff_mark(w1) is mark.RestCutoffMarkMode.RECORD
    assert mark.prepare_rest_cutoff_mark({**w1, mark.FEED_SETTING: "RECORD"}) is mark.RestCutoffMarkMode.RECORD
    with pytest.raises(ValueError, match="evidence only"):
        mark.prepare_rest_cutoff_mark({**w1, mark.FEED_SETTING: "ON"})
    with pytest.raises(ValueError, match="needs REALTIME_V3_REST_CUTOFF_MARK=RECORD"):
        mark.prepare_rest_cutoff_mark({**X5_RECORD, mark.FEED_SETTING: "RECORD"})
    with pytest.raises(ValueError, match=mark.FEED_SETTING):
        mark.prepare_rest_cutoff_mark({**w1, mark.FEED_SETTING: "sometimes"})
    assert mark.prepare_rest_cutoff_mark({}) is mark.RestCutoffMarkMode.OFF
    lines = []
    monkeypatch.delenv(mark.FEED_SETTING, raising=False)
    mark.log_rest_cutoff_mark_setting(mark.RestCutoffMarkMode.RECORD, emit=lambda event, doc: lines.append(doc))
    monkeypatch.setenv(mark.FEED_SETTING, "RECORD")
    mark.log_rest_cutoff_mark_setting(mark.RestCutoffMarkMode.RECORD, emit=lambda event, doc: lines.append(doc))
    assert "feed" not in lines[0] and lines[1]["feed"]["mode"] == "RECORD"
    assert {key: value for key, value in lines[1].items() if key != "feed"} == lines[0]


def test_x5_hands_the_feed_mode_to_the_window_context_only_when_record(monkeypatch):
    seen = []
    monkeypatch.setattr(mark, "window_context", lambda provider, plan, preflight, **kwargs: seen.append(kwargs))
    clock = lambda: CUTOFF + timedelta(seconds=8)  # noqa: E731
    x5._rest_cutoff_mark_context(None, _plan(), None, {**X5_RECORD, mark.SETTING: "RECORD"}, clock)
    x5._rest_cutoff_mark_context(None, _plan(), None, {**X5_RECORD, mark.SETTING: "RECORD",
                                                       mark.FEED_SETTING: "RECORD"}, clock)
    assert seen[0] == {"mode": mark.RestCutoffMarkMode.RECORD}
    assert seen[1] == {"mode": mark.RestCutoffMarkMode.RECORD, "feed": mark.FeedMode.RECORD}


# ---- the window: detection ------------------------------------------------------------------------------------------------

def _event(ticker, *, verdict, minute=0):
    source = SimpleNamespace(verdict=verdict, market_time=CUTOFF - timedelta(minutes=30 - minute))
    return SimpleNamespace(event_id=uuid4(), source=source,
                           debit_vertical=SimpleNamespace(reason="O1DV_LONG_LEG_UNMARKED", contract_ticker=ticker))


def _verdict(source):
    if source.verdict == "RAISE":
        raise ValueError("unreadable")
    return source.verdict


def test_detection_judges_the_newest_event_first_and_stops_below_the_baseline():
    seen = []

    def detect(source):
        seen.append(source)
        return _verdict(source)

    bundle = SimpleNamespace(o1=SimpleNamespace(invocations=[
        _event("A", verdict="DETECTED", minute=1), _event("A", verdict="NOT_DETECTED", minute=9),   # newest NOT: stop
        _event("B", verdict="NOT_DETECTED", minute=1), _event("B", verdict="UNAVAILABLE", minute=9),
        _event("C", verdict="RAISE", minute=9), _event("C", verdict="DETECTED", minute=1),
        SimpleNamespace(event_id=uuid4(), source=None, debit_vertical=None)]))
    found, state = mark.o1_detected_longs(bundle, detect=detect)
    assert found == {"A": False, "B": False, "C": True}
    assert state["status"] == "OK" and state["detected"] == 1 and state["errors"] == 1 and state["evaluated"] == 5


def test_detection_stops_at_its_budget_and_says_so():
    ticks = iter([0.0, 0.0, 0.0, 0.3])   # start, before the calendar, A's first event, B's first event
    bundle = SimpleNamespace(o1=SimpleNamespace(invocations=[
        _event("A", verdict="DETECTED"), _event("A", verdict="DETECTED"), _event("B", verdict="DETECTED")]))
    found, state = mark.o1_detected_longs(bundle, detect=_verdict, clock=lambda: next(ticks, 9.0))
    assert found == {"A": True} and state["not_judged"] == 1 and state["status"] == "BUDGET"


def _activity_source(**changes):
    """tests/options/test_dual_origin.py's source: Fri Sep 18 2026, 15:00 UTC, prior OI dated the session before."""
    from options.dual_origin import ActivitySource

    now = datetime(2026, 9, 18, 15, 20, tzinfo=UTC)
    market = now - timedelta(minutes=20)
    values = dict(security_id=uuid4(), underlyer="AAPL", contract_id=123, contract_ticker="O:AAPL261016C00100000",
                  contract_type="CALL", expiration_date=date(2026, 10, 16), expiration_cutoff=now + timedelta(days=28),
                  snapshot_id=uuid4(), snapshot_payload_sha256="a" * 64, batch_id=uuid4(), matrix_id=uuid4(),
                  configuration_sha256="b" * 64, market_policy_sha256="c" * 64, volume_session=market.date(),
                  day_volume=600, open_interest=200, oi_settlement_session=date(2026, 9, 17),
                  oi_observed_at=now - timedelta(minutes=3), market_time=market,
                  observed_at=now - timedelta(minutes=3), recorded_at=now - timedelta(minutes=2),
                  received_at=now - timedelta(minutes=1))
    values.update(changes)
    return ActivitySource(**values)


def test_detection_is_the_lanes_own_rule_and_the_floor():
    activity_source = _activity_source
    calendar = None
    detected = activity_source(day_volume=600, open_interest=200)        # ratio 3, OI 200, volume 600: clears both
    below_floor = activity_source(day_volume=330, open_interest=110)     # ratio 3 but volume below the 500 floor
    below_baseline = activity_source(day_volume=500, open_interest=200)
    assert mark._o1_detection(detected, calendar) == "DETECTED"
    assert mark._o1_detection(below_floor, calendar) == "NOT_DETECTED"
    assert mark._o1_detection(below_baseline, calendar) == "NOT_DETECTED"
    assert mark._o1_detection(activity_source(open_interest=None), calendar) == "UNAVAILABLE"


def test_detection_applies_the_lanes_0dte_gate_first():
    """r207 cert finding (Dec 4): a contract expiring on its volume session (or under the O1 minimum DTE) can never be
    packaged by the lane (O1ZD_EXPIRES_TODAY), so the feed never spends a tier-1 slot on it; otherwise unchanged."""
    activity_source = _activity_source
    session = date(2026, 9, 18)
    expiring_today = activity_source(day_volume=600, open_interest=200, expiration_date=session,
                                     contract_ticker="O:AAPL260918C00100000")
    tomorrow = activity_source(day_volume=600, open_interest=200, expiration_date=session + timedelta(days=1),
                               contract_ticker="O:AAPL260919C00100000")
    assert expiring_today.volume_session == session
    assert mark._o1_detection(expiring_today, None) == "NOT_DETECTED"
    assert mark._o1_detection(tomorrow, None) == "DETECTED"


# ---- the window: the feed under crowding --------------------------------------------------------------------------------

def _route_rows(name: str, direction: int = 1):
    kind = "C" if direction == 1 else "P"
    rows = []
    for expiry in EXPIRIES:
        for strike, delta in ((100, 0.50), (105, 0.42)):
            rows.append(CatalogRow(
                contract_ticker=f"O:{name}{expiry:%y%m%d}{kind}00{strike}000", underlying=name, call_put=kind,
                expiration=expiry, strike=float(strike), bid=2.0, ask=2.1, quote_at=CUTOFF - timedelta(seconds=120),
                observed_at=CUTOFF - timedelta(seconds=90), open_interest=900, day_volume=800, iv=0.4,
                delta=delta * direction, spot=100.0))
    return rows


def _crowded_context(*, kept: int, os_arms: int, detected: Counter, undetected: Counter, feed=None):
    names = [f"N{index:02d}" for index in range(kept)]
    entries = {("OS1", f"s{index}"): {"signal_id": f"s{index}", "underlyer": name, "direction": 1, "case": "STREAMED"}
               for index, name in enumerate(names)}
    for index in range(os_arms):
        entries[("OS1", f"arm{index}")] = {"signal_id": f"arm{index}", "underlyer": f"ARM{index}", "direction": 1,
                                           "case": "NO_STREAMED_EXPRESSION",
                                           "long": {"contract": f"O:ARM{index}L", "streamed": False}}
    invocations = []
    for counts, verdict in ((detected, "DETECTED"), (undetected, "NOT_DETECTED")):
        for ticker, events in counts.items():
            invocations += [_event(ticker, verdict=verdict, minute=minute % 25) for minute in range(events)]
    preflight = SimpleNamespace(bundle=SimpleNamespace(o1=SimpleNamespace(invocations=invocations),
                                                       os1=SimpleNamespace(os_vertical=None),
                                                       os2=SimpleNamespace(os_vertical=None)))
    rows = {name: _route_rows(name) for name in names}
    return mark.WindowMarkContext(_plan(), preflight, policy=POLICY, mode=mark.RestCutoffMarkMode.RECORD,
                                  inputs=_inputs(), entries=entries, rows=rows, vertical_policy=VERTICAL,
                                  feed=feed, detect=_verdict)


def _admit(context):
    requests, state = context.feed_requests()
    built = x5.build_promotion_set(requests, bound=context.marked, cap=POLICY.max_unique_contracts,
                                   priority=POLICY.priority)
    return requests, state, built


DEC3_1523_DETECTED = Counter({"O:MSTR261211C00075000": 3})
DEC3_1523_UNDETECTED = Counter({f"O:U{index:02d}261218C00100000": 40 - index for index in range(30)})


def test_off_keeps_the_feed_byte_for_byte():
    off_requests, off_state, off_built = _admit(_crowded_context(
        kept=1, os_arms=0, detected=DEC3_1523_DETECTED, undetected=DEC3_1523_UNDETECTED))
    assert all(request.tier == 0 for request in off_requests) and "feed_v2" not in off_state
    # 15:23 Dec 3: the detected MSTR leg had 3 events; 30 undetected contracts had more, so the cap took them first.
    assert "O:MSTR261211C00075000" not in off_built.contracts


def test_record_quotes_the_detected_o1_leg_first_at_1523():
    requests, state, built = _admit(_crowded_context(
        kept=1, os_arms=0, detected=DEC3_1523_DETECTED, undetected=DEC3_1523_UNDETECTED, feed=mark.FeedMode.RECORD))
    assert "O:MSTR261211C00075000" in built.contracts
    assert state["feed_v2"]["detection"]["detected"] == 1 and state["feed_v2"]["o1_detected_requests"] == 1
    off = _admit(_crowded_context(kept=1, os_arms=0, detected=DEC3_1523_DETECTED, undetected=DEC3_1523_UNDETECTED))
    # The same requests are offered (tiers aside) and the same cap is filled: only the admission order moved.
    assert sorted((r.source, r.legs) for r in requests) == sorted((r.source, r.legs) for r in off[0])
    assert len(built.contracts) == len(off[2].contracts) == POLICY.max_unique_contracts


def test_record_keeps_every_kept_signals_first_contract_and_the_detected_legs_at_a_gap_open():
    """14:54 Dec 3: 14 kept expressions (3 route contracts each = 42), OS legs first, O1 legs; cap 25."""
    detected = Counter({"O:MU261204C00740000": 2, "O:MSTR261211C00080000": 1})
    undetected = Counter({f"O:U{index:02d}261218C00100000": 30 - index for index in range(40)})
    requests, state, built = _admit(_crowded_context(kept=14, os_arms=4, detected=detected, undetected=undetected,
                                                     feed=mark.FeedMode.RECORD))
    _off_requests, _off_state, off_built = _admit(_crowded_context(kept=14, os_arms=4, detected=detected,
                                                                   undetected=undetected))
    rank0 = [r.legs[0] for r in requests if r.key.startswith("ROUTE:") and r.key.endswith(":0")]
    assert len(rank0) == 14 and set(rank0) <= set(built.contracts)
    assert set(detected) <= set(built.contracts) and not set(detected) & set(off_built.contracts)
    assert sum(1 for leg in built.contracts if leg.startswith("O:ARM")) == 4          # the OS legs stay first
    assert len(built.contracts) == len(off_built.contracts) == 25
    assert state["feed_v2"]["tiers_offered"] == {"0": 4, "1": 16, "2": 28, "3": 30}


def test_the_record_measures_the_first_contracts_and_the_detected_legs():
    context = _crowded_context(kept=14, os_arms=4, detected=Counter({"O:MU261204C00740000": 2}),
                               undetected=Counter({"O:U00261218C00100000": 9}), feed=mark.FeedMode.RECORD)
    _requests, _state, built = _admit(context)
    rest = mark.rest_marks_from_rows({ticker: _row(ticker, 2.0) for ticker in built.contracts}, cutoff=CUTOFF,
                                     policy=POLICY)
    unlocked = context.unlocks(rest)
    feed = unlocked["feed_v2"]
    assert feed["route_rank0"]["expressions"] == 14 and feed["route_rank0"]["quoted_or_streamed"] == 1.0
    assert feed["route_rank0"]["coverage"] == 1.0 and feed["route_rank0"]["not_quoted"] == []
    assert feed["o1_detected"] == {"longs": 1, "legs": 1, "legs_quoted": 1, "legs_marked": 1,
                                   "verticals_unlocked": 0, "contracts": ["O:MU261204C00740000"]}
    # The route's own measure over all 42 contracts stays as it was (the cap cannot hold them).
    assert unlocked["route"]["contracts"] == 42 and unlocked["route"]["quoted_or_streamed"] < 0.9
    off = _crowded_context(kept=14, os_arms=4, detected=Counter(), undetected=Counter())
    off.feed_requests()
    assert "feed_v2" not in off.unlocks(rest)


def test_record_end_to_end_through_the_x5_step(monkeypatch):
    from test_rest_cutoff_mark_dec2 import _preflight, _run

    context = _crowded_context(kept=3, os_arms=1, detected=Counter({"O:MU261204C00740000": 2}),
                               undetected=Counter(), feed=mark.FeedMode.RECORD)
    result, stored, lines = _run(monkeypatch, {**X5_RECORD, mark.SETTING: "RECORD", mark.FEED_SETTING: "RECORD"},
                                 context=context)
    assert result["status"] == "PINNED" and "O:MU261204C00740000" in stored["contracts"]
    line = lines[1][1]
    assert line["feed"]["feed_v2"]["mode"] == "RECORD" and line["unlocked"]["feed_v2"]["route_rank0"]["expressions"] == 3
    assert _preflight  # the dec2 fixture module is the shared one


# ---- the scheduler: the kept route's fit -----------------------------------------------------------------------------------

SESSION_RB9 = date(2026, 11, 25)
EQUITY_CUTOFF = datetime(2026, 11, 25, 15, 10, tzinfo=UTC)
N27, D11, D18 = date(2026, 11, 27), date(2026, 12, 11), date(2026, 12, 18)   # 1, 11 and 16 sessions after Nov 25


def _signal(underlyer, direction=1, *, detector="OS1", first=False):
    return route.RouteSignal(detector, underlyer, direction, f"{detector}-{underlyer}-{direction}", EQUITY_CUTOFF,
                             EQUITY_CUTOFF + timedelta(minutes=30), first, Decimal("1"), Decimal("1"), Decimal("1"),
                             Decimal("1"), Decimal("1"), None)


def _changes(names):
    rows = []
    for name in names:
        for expiry, tag in ((N27, "N27"), (D11, "D11"), (D18, "D18")):
            for strike, delta in ((100, 0.50), (105, 0.42)):
                rows.append(_obs(f"O:{name}-{tag}-C{strike}", expiry, "call", delta=delta, underlying=name))
    return [SimpleNamespace(observation=row) for row in rows]


def test_expiry_first_takes_each_expirys_best_strike_before_any_second():
    plan = route.plan_window([_signal("NVDA")], [change.observation for change in _changes(["NVDA"])],
                             session_date=SESSION_RB9, policy=ROUTE_POLICY, dte_of=route.TradingDte())
    chosen = plan.expressions[0].expression.chosen
    assert [pick.pick for pick in chosen] == ["NEAREST", "NEAREST", "PREFERRED", "PREFERRED", "PREFERRED", "PREFERRED"]
    assert [pick.contract_ticker for pick in route.expiry_first(chosen)] == [
        "O:NVDA-N27-C100", "O:NVDA-D11-C100", "O:NVDA-D18-C100", "O:NVDA-N27-C105", "O:NVDA-D11-C105",
        "O:NVDA-D18-C105"]


def test_under_crowding_the_fit_spreads_the_cap_over_expiries_with_the_same_cut():
    names = [f"N{index:02d}" for index in range(12)]
    observations = [change.observation for change in _changes(names)]
    signals = [_signal(name) for name in names]
    kwargs = dict(session_date=SESSION_RB9, policy=ROUTE_POLICY, dte_of=route.TradingDte())
    chosen_order = route.plan_window(signals, observations, **kwargs)
    fitted = route.plan_window(signals, observations, fit=True, **kwargs)
    assert len(chosen_order.requested) == len(fitted.requested) == 24
    assert chosen_order.cut_by_window_cap == fitted.cut_by_window_cap == 72 - 24
    before, after = route.plan_coverage(chosen_order), route.plan_coverage(fitted)
    assert before == {"expressions": 12, "expressions_with_request": 12, "expiries_chosen": 36,
                      "expiries_with_request": 12, "expressions_with_preferred": 0}
    assert after == {"expressions": 12, "expressions_with_request": 12, "expiries_chosen": 36,
                     "expiries_with_request": 24, "expressions_with_preferred": 12}
    # Without crowding the fit requests exactly the same contracts.
    few = [_signal(name) for name in names[:3]]
    assert set(route.plan_window(few, observations, **kwargs).requested) == set(
        route.plan_window(few, observations, fit=True, **kwargs).requested)


def test_the_cut_bound_holds_for_any_kept_set_and_held_gaps_are_the_only_excess():
    rng = random.Random(7)
    names = [f"N{index:02d}" for index in range(16)]
    observations = [change.observation for change in _changes(names)]
    kwargs = dict(session_date=SESSION_RB9, policy=ROUTE_POLICY, dte_of=route.TradingDte())
    for _ in range(60):
        route_signals = [_signal(name, detector=rng.choice(("OS1", "OS2"))) for name in rng.sample(names, rng.randrange(0, 12))]
        os1 = [signal for signal in route_signals if signal.detector == "OS1"]
        kept = rng.sample(os1, rng.randrange(0, len(os1) + 1)) if os1 else []
        held = [_signal(name, first=True) for name in rng.sample(names, rng.randrange(0, 6))]
        streamed = {f"O:{name}-N27-C100" for name in rng.sample(names, 3)}
        route_plan = route.plan_window(route_signals, observations, bound_trade=streamed, **kwargs)
        for fit in (False, True):
            kept_plan = route.plan_window(held + kept, observations, bound_trade=streamed, fit=fit, **kwargs)
            bound = route.kept_cut_bound(route_plan, kept_plan, bound_trade=streamed)
            assert bound["holds"], bound
            no_held = route.plan_window(kept, observations, bound_trade=streamed, fit=fit, **kwargs)
            assert route.kept_cut_bound(route_plan, no_held, bound_trade=streamed)["kept_cut_within_route_cut"]


def test_the_dec3_opening_windows_from_their_logged_numbers():
    """14:35-14:55 Dec 3 (scheduler lines): the route's signals and the kept route's (11 held gaps + the kept OS1)."""
    names = [f"G{index:02d}" for index in range(14)]
    observations = [change.observation for change in _changes(names)]
    kwargs = dict(session_date=SESSION_RB9, policy=ROUTE_POLICY, dte_of=route.TradingDte())
    logged = {  # window: (route OS1 + OS2 signals as (name, detector), kept OS1 names, held-gap names)
        "14:35": ([], [], names[:11]),
        "14:45": ([(n, "OS1") for n in names[11:14]] + [(n, "OS2") for n in names[:5]], names[11:14], names[:11]),
    }
    for window, (route_list, kept_os1, held) in logged.items():
        route_plan = route.plan_window([_signal(n, detector=d) for n, d in route_list], observations, **kwargs)
        kept_signals = [_signal(n, first=True) for n in held] + [_signal(n) for n in kept_os1]
        chosen_order = route.plan_window(kept_signals, observations, **kwargs)
        fitted = route.plan_window(kept_signals, observations, fit=True, **kwargs)
        bound = route.kept_cut_bound(route_plan, chosen_order)
        assert bound["holds"] and chosen_order.cut_by_window_cap > route_plan.cut_by_window_cap, window
        # 24 slots: the fit gives every kept expression its nearest expiry, then as many as fit their preferred one;
        # the chosen order gives the nearest expiry's two strikes and a preferred expiry only to what is left over.
        expected = min(len(kept_signals), 24 - len(kept_signals))
        assert route.plan_coverage(fitted)["expressions_with_preferred"] == expected, window
        assert route.plan_coverage(chosen_order)["expressions_with_preferred"] == max(0, 24 - 2 * len(kept_signals))


# ---- the scheduler: the recorder --------------------------------------------------------------------------------------------

def _recorder(monkeypatch, *, kept_mode, fit, names_count=12):
    names = [f"N{index:02d}" for index in range(names_count)]
    route_signals = [_signal(names[0]), _signal(names[1], detector="OS2")]
    held = [_signal(name, first=True) for name in names[2:]]
    monkeypatch.setattr(route, "route_signals", lambda *_a, **_k: (list(route_signals), {}))
    monkeypatch.setattr(route, "kept_signals", lambda signals, setup_names, setup_plan=None: (
        [*held, route_signals[0]], {"OS2": 1, "OS1_NOT_A_SETUP": 0}, len(held)))
    lines = []

    def reader(provider, **kwargs):
        setup = {} if "setup" not in kwargs else {"setup_names": {name: {} for name in names}, "setup_missing": {},
                                                  "setup_error": None}
        return route.SignalBars({}, EQUITY_CUTOFF, {}, 0, 0, 0.0, 0, (), **setup)

    recorder = route.SignalRouteRecorder("RECORD", policy=ROUTE_POLICY, reader=reader, kept=kept_mode, fit=fit,
                                         emit=lambda event, document: lines.append((event, document)))
    context = {"security_ids": {name: UUID(int=index + 1) for index, name in enumerate(names)},
               "underlyings": tuple(names), "decision_at": EQUITY_CUTOFF + timedelta(seconds=150)}
    prepared = recorder.prepare(None, session_date=SESSION_RB9, equity_cutoff=EQUITY_CUTOFF, changes=_changes(names),
                                context=context)
    recorder.finish(prepared, selection=SimpleNamespace(candidates=()), window_id="w")
    return prepared, lines[-1][1]


def test_fit_off_leaves_the_kept_block_as_before(monkeypatch):
    _prepared, plain = _recorder(monkeypatch, kept_mode="RECORD", fit=None)
    _prepared, off = _recorder(monkeypatch, kept_mode="RECORD", fit="OFF")
    assert "fit" not in plain["kept_route"] and plain["kept_route"] == off["kept_route"]
    for document in (plain, off):
        document.pop("seconds"), document.pop("compute_seconds"), document["read"].pop("seconds")
    assert plain == off


def test_fit_record_adds_the_fit_beside_the_unchanged_kept_plan(monkeypatch):
    _prepared, off = _recorder(monkeypatch, kept_mode="RECORD", fit=None)
    prepared, record = _recorder(monkeypatch, kept_mode="RECORD", fit="RECORD")
    kept = record["kept_route"]
    assert {key: value for key, value in kept.items() if key != "fit"} == off["kept_route"]
    fit = kept["fit"]
    assert fit["mode"] == "RECORD" and fit["decides"] is False and fit["order"] == "EXPIRY_FIRST"
    # 11 kept expressions (10 held gaps + the route's OS1 N00), 6 chosen each: 66 - 24 = 42 cut either way.
    assert fit["requested"] == kept["requested"] == 24 and fit["cut_by_window_cap"] == kept["cut_by_window_cap"] == 42
    assert fit["coverage"]["expressions_with_preferred"] == 11 and fit["chosen_order_coverage"][
        "expressions_with_preferred"] == 2
    # 11 nearest-expiry best strikes in both; the fit trades 11 second strikes for 11 preferred-expiry ones (+2).
    assert len(fit["added"]) == len(fit["removed"]) == 11
    assert all("-D11-" in ticker or "-D18-" in ticker for ticker in fit["added"])
    bound = fit["bound"]
    # 10 held-gap-only expressions (6 contracts each) explain the kept cut beyond the route's.
    assert bound == {"route_cut": 0, "kept_cut": 42, "held_gap_only_expressions": 10, "held_gap_only_contracts": 60,
                     "bound": 60, "holds": True, "kept_cut_within_route_cut": False}
    assert record["requested"] == off["requested"] and prepared.stock_signal == frozenset()


def test_fit_on_makes_the_fitted_plan_the_kept_plan_and_with_kept_on_the_route(monkeypatch):
    _prepared, record = _recorder(monkeypatch, kept_mode="RECORD", fit="RECORD")
    _prepared, on = _recorder(monkeypatch, kept_mode="RECORD", fit="ON")
    fit = record["kept_route"]["fit"]
    fitted = [ticker for ticker in record["kept_route"]["requested_contracts"] if ticker not in fit["removed"]]
    assert sorted(on["kept_route"]["requested_contracts"]) == sorted(fitted + fit["added"])
    assert on["kept_route"]["fit"]["decides"] is True and on["kept_route"]["fit"]["bound"]["holds"]
    assert on["kept_route"]["fit"]["added"] == fit["added"] and on["kept_route"]["fit"]["removed"] == fit["removed"]
    prepared, both_on = _recorder(monkeypatch, kept_mode="ON", fit="ON")
    assert list(prepared.plan.requested) == on["kept_route"]["requested_contracts"] == both_on["requested"]


def test_the_scheduler_start_checks_and_reads_the_fit_switch(monkeypatch):
    with pytest.raises(ValueError, match="needs REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT"):
        route.prepare_signal_route({route.SIGNAL_ROUTE_SETTING: "RECORD", route.SIGNAL_ROUTE_KEPT_FIT_SETTING: "RECORD"})
    with pytest.raises(ValueError, match=route.SIGNAL_ROUTE_KEPT_FIT_SETTING):
        route.prepare_signal_route({route.SIGNAL_ROUTE_SETTING: "RECORD", route.SIGNAL_ROUTE_KEPT_SETTING: "RECORD",
                                    route.SIGNAL_ROUTE_KEPT_FIT_SETTING: "yes"})
    assert route.prepare_signal_route({route.SIGNAL_ROUTE_SETTING: "RECORD", route.SIGNAL_ROUTE_KEPT_SETTING: "RECORD",
                                       route.SIGNAL_ROUTE_KEPT_FIT_SETTING: "ON"}) is route.SignalRouteMode.RECORD
    assert route.prepare_signal_route({route.SIGNAL_ROUTE_KEPT_FIT_SETTING: "yes"}) is route.SignalRouteMode.OFF
    lines = []
    monkeypatch.setenv(route.SIGNAL_ROUTE_KEPT_SETTING, "RECORD")
    monkeypatch.setenv(route.SIGNAL_ROUTE_KEPT_FIT_SETTING, "RECORD")
    recorder = route.start_signal_route("RECORD", policy=ROUTE_POLICY, emit=lambda event, doc: lines.append(doc))
    assert recorder.fit_mode is route.SignalRouteMode.RECORD and lines[0]["kept_fit_mode"] == "RECORD"
    monkeypatch.delenv(route.SIGNAL_ROUTE_KEPT_FIT_SETTING)
    lines.clear()
    recorder = route.start_signal_route("RECORD", policy=ROUTE_POLICY, emit=lambda event, doc: lines.append(doc))
    assert recorder.fit_mode is route.SignalRouteMode.OFF and "kept_fit_mode" not in lines[0]
    # The kept route OFF: the fit is not read (as the kept switch is not read with the route OFF).
    monkeypatch.setenv(route.SIGNAL_ROUTE_KEPT_FIT_SETTING, "RECORD")
    monkeypatch.delenv(route.SIGNAL_ROUTE_KEPT_SETTING)
    assert route.start_signal_route("RECORD", policy=ROUTE_POLICY, emit=lambda *_a: None).fit_mode is (
        route.SignalRouteMode.OFF)
