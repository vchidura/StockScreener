"""r207 route v2 (Dec 3 2026, the integrator's review of route.patch): no database, never the provider.

1. REALTIME_V3_REST_CUTOFF_MARK_FEED=RECORD: the O1 detection stops at its budget per event (and before the calendar
   is built), at most FEED_EVENTS_PER_CONTRACT events a contract; its time never shortens X5's fetch (the deadline
   counts from the fetch's start under the feed v2; OFF: from the step's start, as r206).
2. REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT_FIT: a failing fit (plan, bound or block) never takes the route or the kept
   plan down, in any mode; it is the fit block's `error`.
3. REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL_SECONDS is read only while the tail is RECORD / ON."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from realtime import advanced_options_activity_input as activity
from realtime import options_rest_cutoff_mark as mark
from realtime import options_rest_cutoff_quotes as x5
from realtime import options_signal_route as route
from test_options_signal_route_rb9 import _obs

UTC = timezone.utc
RB5_ON = {activity.OS_ACTIVITY_INPUT_SETTING: "ON", "REALTIME_V3_OS_PARTICIPATION": "ON"}
RECORD = {x5.SETTING: "RECORD", **RB5_ON, "POLYGON_API_KEY": "secret-key"}
CUTOFF = datetime(2026, 12, 3, 15, 23, 33, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _process_start():
    activity._WINDOW.update(key=None, read=None, document=None)
    x5._PROCESS.update(unavailable_said=False, partitions=set())
    yield
    activity._WINDOW.update(key=None, read=None, document=None)


# ---- 3. the tail budget is read only while the tail runs ----------------------------------------------------------------

@pytest.mark.parametrize("seconds", ["abc", "9", "nan", ""])
def test_the_tail_budget_is_ignored_while_the_tail_is_unset_or_off(seconds):
    for tail in ({}, {x5.TAIL_SETTING: ""}, {x5.TAIL_SETTING: "OFF"}):
        environ = {**tail, x5.TAIL_SECONDS_ENV: seconds}
        assert x5.prepare_rest_cutoff_quotes(environ) is x5.RestCutoffQuotesMode.OFF
        assert x5.prepare_rest_cutoff_quotes({**RECORD, **environ}) is x5.RestCutoffQuotesMode.RECORD
        assert x5._tail_setting({**RECORD, **environ}) == (x5.TailMode.OFF, x5.TAIL_SECONDS_DEFAULT)
    lines = []
    x5.log_rest_cutoff_quotes_setting(x5.RestCutoffQuotesMode.RECORD, emit=lambda event, doc: lines.append(doc),
                                      environ={**RECORD, x5.TAIL_SECONDS_ENV: seconds})
    assert "tail" not in lines[0]


def test_the_tail_budget_is_still_checked_while_the_tail_runs():
    for tail in ("RECORD", "ON"):
        with pytest.raises(ValueError, match=x5.TAIL_SECONDS_ENV):
            x5.prepare_rest_cutoff_quotes({**RECORD, x5.TAIL_SETTING: tail, x5.TAIL_SECONDS_ENV: "abc"})
        assert x5._tail_setting({**RECORD, x5.TAIL_SETTING: tail, x5.TAIL_SECONDS_ENV: "0.8"}) == (
            x5.TailMode(tail), 0.8)


# ---- 1a. the detection's budget: per event, before the calendar, a few events a contract -----------------------------

def _event(ticker, verdict, minute):
    return SimpleNamespace(event_id=uuid4(), source=SimpleNamespace(verdict=verdict,
                                                                    market_time=CUTOFF - timedelta(minutes=60 - minute)),
                           debit_vertical=SimpleNamespace(reason="O1DV_LONG_LEG_UNMARKED", contract_ticker=ticker))


def _bundle(events):
    return SimpleNamespace(o1=SimpleNamespace(invocations=events))


class _Clock:
    """Each read advances `step` seconds (a slow judgement)."""

    def __init__(self, step):
        self.now, self.step, self.reads = 0.0, step, 0

    def __call__(self):
        value = self.now
        self.now += self.step
        self.reads += 1
        return value


def test_the_budget_is_checked_before_every_event_and_stops_inside_a_contract():
    calls = []

    def detect(source):
        calls.append(source)
        return source.verdict

    # A: 50 UNAVAILABLE events (each judged in full by the rule); B and C after it. 0.1 s per clock read.
    events = [_event("A", "UNAVAILABLE", minute) for minute in range(50)]
    events += [_event("B", "DETECTED", 1), _event("C", "DETECTED", 1)]
    found, state = mark.o1_detected_longs(_bundle(events), detect=detect, clock=_Clock(0.1), budget_seconds=0.25)
    # Reads: start 0.0, before the calendar 0.1, A's events at 0.2 (judged) and 0.3 (over: stop).
    assert len(calls) == 1 and found == {} and state["status"] == "BUDGET"
    assert state["not_judged"] == 3 and state["evaluated"] == 1          # A (in progress), B, C


def test_at_most_three_events_a_contract_are_judged():
    events = [_event("A", "UNAVAILABLE", minute) for minute in range(20)] + [_event("B", "DETECTED", 0)]
    found, state = mark.o1_detected_longs(_bundle(events), detect=lambda source: source.verdict,
                                          clock=_Clock(0.0))
    assert found == {"A": False, "B": True} and state["evaluated"] == 4 and state["events_capped"] == 1
    assert state["status"] == "OK"


def test_no_calendar_is_built_once_the_budget_is_spent(monkeypatch):
    import options.calendar as calendar

    monkeypatch.setattr(calendar, "OptionExchangeCalendar", lambda *a, **k: pytest.fail("calendar built"))
    found, state = mark.o1_detected_longs(_bundle([_event("A", "DETECTED", 1)]), clock=_Clock(0.3),
                                          budget_seconds=0.25)
    assert found == {} and state["status"] == "BUDGET" and state["not_judged"] == 1


# ---- 1b. the detection's time never shortens X5's fetch --------------------------------------------------------------------

class _Provider:
    def transaction(self, *_args, **_kwargs):
        class _Unit:
            def __enter__(self):
                return SimpleNamespace(cursor=SimpleNamespace(execute=lambda *a, **k: None, fetchall=lambda: [],
                                                              fetchone=lambda: None))

            def __exit__(self, *_exc):
                return False

        return _Unit()


def _step(monkeypatch, feed):
    now = [CUTOFF + timedelta(seconds=8)]
    seen = {}

    class _Context:
        marked = frozenset()
        policy = mark.load_policy()

        def __init__(self):
            self.feed = feed

        def feed_requests(self):
            now[0] += timedelta(seconds=1.5)                    # a slow feed (the detection's worst case and more)
            return (x5.PromotionRequest(mark.SOURCE_O1_LEG, "O1DV:A", ("O:A261218C00100000",), 3),), {"status": "OK"}

    monkeypatch.setattr(x5, "tables_missing_cursor", lambda cursor: [])
    monkeypatch.setattr(x5, "read_selection_cursor", lambda cursor, **kwargs: None)
    monkeypatch.setattr(x5, "monitored_requests_cursor", lambda cursor, **kwargs: ())
    monkeypatch.setattr(x5, "chain_only_requests", lambda plan: ((), {"status": "OFF"}))

    def fetch(self, contracts, *, budget, deadline):
        seen["deadline"] = deadline
        return x5.FetchReport([x5.QuoteOutcome(ticker, x5.NOT_FETCHED_DEADLINE) for ticker in contracts])

    monkeypatch.setattr(x5._WindowStep, "fetch", fetch)
    monkeypatch.setattr(x5._WindowStep, "store", lambda self, promotion_set, report, **kwargs: {
        "status": "PINNED", "pin": {}, "seconds": 0.0, "session_requests_reserved": None})
    budget = SimpleNamespace(authorization_reference="AUTH", provider_authorization_reference="AUTH",
                             authorized_until=CUTOFF + timedelta(hours=5))
    plan = SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(session_date=date(2026, 12, 3),
                                                                         cohort_id=UUID(int=5), provider_budget=budget),
                           enrollment=SimpleNamespace(activity_selection=SimpleNamespace(contracts=())))
    lines = []
    step = x5._WindowStep(_Provider(), plan, window_id=uuid4(), environ=RECORD, clock=lambda: now[0],
                          transport_factory=None, emit=lambda event, doc: lines.append(doc), fault=None,
                          policy=x5.load_policy(), mode=x5.RestCutoffQuotesMode.RECORD, mark_context=_Context())
    step.run()
    return seen["deadline"], lines[-1]["fetch"]


def test_under_the_feed_v2_the_fetch_keeps_its_whole_four_seconds(monkeypatch):
    deadline, fetch = _step(monkeypatch, mark.FeedMode.RECORD)
    fetch_start = CUTOFF + timedelta(seconds=9.5)
    assert deadline == fetch_start + timedelta(seconds=4)
    assert fetch["deadline_from"] == "FETCH_START" and fetch["fetch_started_after_cutoff_s"] == 9.5
    assert fetch["deadline_after_cutoff_s"] == 13.5


def test_without_the_feed_v2_the_deadline_counts_from_the_steps_start_as_before(monkeypatch):
    for feed in (mark.FeedMode.OFF, None):
        deadline, fetch = _step(monkeypatch, feed)
        assert deadline == CUTOFF + timedelta(seconds=12) and "deadline_from" not in fetch
        assert "fetch_started_after_cutoff_s" not in fetch


# ---- 2. a failing kept fit never takes the route down ------------------------------------------------------------------------

SESSION = date(2026, 11, 25)
EQUITY_CUTOFF = datetime(2026, 11, 25, 15, 10, tzinfo=UTC)
POLICY = route.load_policy()


def _signal(underlyer, *, detector="OS1"):
    return route.RouteSignal(detector, underlyer, 1, f"{detector}-{underlyer}", EQUITY_CUTOFF,
                             EQUITY_CUTOFF + timedelta(minutes=30), False, Decimal("1"), Decimal("1"), Decimal("1"),
                             Decimal("1"), Decimal("1"), None)


def _recorder(monkeypatch, *, mode, kept_mode, fit):
    names = [f"N{index:02d}" for index in range(6)]
    signals = [_signal(name) for name in names]
    monkeypatch.setattr(route, "route_signals", lambda *_a, **_k: (list(signals), {}))
    monkeypatch.setattr(route, "kept_signals", lambda found, setup_names, setup_plan=None: (
        list(found[:4]), {"OS2": 0, "OS1_NOT_A_SETUP": 2}, 0))
    changes = [SimpleNamespace(observation=_obs(f"O:{name}-{tag}-C{strike}", expiry, "call", delta=delta,
                                                underlying=name))
               for name in names
               for expiry, tag in ((date(2026, 11, 27), "N27"), (date(2026, 12, 11), "D11"))
               for strike, delta in ((100, 0.50), (105, 0.42))]
    lines = []

    def reader(provider, **kwargs):
        setup = {} if "setup" not in kwargs else {"setup_names": {name: {} for name in names}, "setup_missing": {},
                                                  "setup_error": None}
        return route.SignalBars({}, EQUITY_CUTOFF, {}, 0, 0, 0.0, 0, (), **setup)

    recorder = route.SignalRouteRecorder(mode, policy=POLICY, reader=reader, kept=kept_mode, fit=fit,
                                         emit=lambda event, document: lines.append((event, document)))
    context = {"security_ids": {name: UUID(int=index + 1) for index, name in enumerate(names)},
               "underlyings": tuple(names), "decision_at": EQUITY_CUTOFF + timedelta(seconds=150)}
    prepared = recorder.prepare(None, session_date=SESSION, equity_cutoff=EQUITY_CUTOFF, changes=changes,
                                context=context)
    recorder.finish(prepared, selection=SimpleNamespace(candidates=()), window_id="w")
    return prepared, lines[-1]


def _failing_fit(monkeypatch):
    original = route.plan_window

    def plan_window(*args, **kwargs):
        if kwargs.get("fit"):
            raise RuntimeError("fit broke")
        return original(*args, **kwargs)

    monkeypatch.setattr(route, "plan_window", plan_window)


@pytest.mark.parametrize("mode,kept_mode,fit", [("ON", "RECORD", "RECORD"), ("ON", "RECORD", "ON"),
                                                ("ON", "ON", "ON"), ("RECORD", "RECORD", "ON")])
def test_a_failing_fit_plan_leaves_the_route_and_the_kept_plan_as_without_the_fit(monkeypatch, mode, kept_mode, fit):
    baseline, baseline_line = _recorder(monkeypatch, mode=mode, kept_mode=kept_mode, fit=None)
    _failing_fit(monkeypatch)
    prepared, (event, line) = _recorder(monkeypatch, mode=mode, kept_mode=kept_mode, fit=fit)
    assert event == route.SIGNAL_ROUTE_RECORD_EVENT and prepared.status == route.STATUS_OK
    assert prepared.plan is not None and list(prepared.plan.requested) == list(baseline.plan.requested)
    assert prepared.stock_signal == baseline.stock_signal
    assert line["requested"] == baseline_line[1]["requested"]
    kept = line["kept_route"]
    assert kept["requested_contracts"] == baseline_line[1]["kept_route"]["requested_contracts"]
    assert kept["fit"]["error"] == "RuntimeError: fit broke" and kept["fit"]["decides"] is False


def test_a_failing_bound_or_fit_block_is_only_the_fit_blocks_error(monkeypatch):
    _baseline, (_event_name, baseline_line) = _recorder(monkeypatch, mode="ON", kept_mode="RECORD", fit=None)
    monkeypatch.setattr(route, "kept_cut_bound", lambda *_a, **_k: (_ for _ in ()).throw(ValueError("bound broke")))
    prepared, (_event_name, line) = _recorder(monkeypatch, mode="ON", kept_mode="RECORD", fit="RECORD")
    assert prepared.status == route.STATUS_OK and line["requested"] == baseline_line["requested"]
    assert line["kept_route"]["fit"]["bound"] == {"error": "ValueError: bound broke"}
    assert line["kept_route"]["fit"]["requested"] == line["kept_route"]["requested"]
    monkeypatch.setattr(route, "plan_coverage", lambda *_a, **_k: (_ for _ in ()).throw(KeyError("coverage")))
    prepared, (event, line) = _recorder(monkeypatch, mode="ON", kept_mode="RECORD", fit="RECORD")
    assert event == route.SIGNAL_ROUTE_RECORD_EVENT and line["requested"] == baseline_line["requested"]
    assert line["kept_route"]["fit"]["error"].startswith("KeyError") and "requested_contracts" in line["kept_route"]
