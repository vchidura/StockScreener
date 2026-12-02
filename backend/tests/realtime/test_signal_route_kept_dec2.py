"""G106 W3 (Dec 2 2026): the RB9 signal route aligned with r200 - REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT. No database,
no provider: fake readers and cursors.

OS2 dropped, OS1 kept only at a setup of os_setup_quality_v1 (the window's own rule and read), the kept route beside
the route (RECORD) or as the route (ON), OFF byte-identical (the reader is called as before, no key on the line)."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

from realtime import advanced_options_os_setup_quality as setup_quality
from realtime import options_signal_route as route
from test_options_signal_route_rb9 import _obs

UTC = timezone.utc
POLICY = route.load_policy()
SESSION = date(2026, 11, 25)
EQUITY_CUTOFF = datetime(2026, 11, 25, 15, 10, tzinfo=UTC)
D11 = date(2026, 12, 11)
OPEN = datetime(2026, 11, 25, 14, 30, tzinfo=UTC)


def _signal(underlyer, direction, *, detector="OS1", bar_end=EQUITY_CUTOFF, first=True):
    return route.RouteSignal(detector, underlyer, direction, f"{detector}-{underlyer}-{direction}-{bar_end:%H%M}",
                             bar_end, bar_end + timedelta(minutes=30), first, Decimal("1"), Decimal("1"),
                             Decimal("1"), Decimal("1"), Decimal("1"), None)


def _names():
    """NVDA: inside, inside, then a close above the band at the last bar (a setup, +1). AMD: above the band since the
    first bar (a gap setup at slot 0, none at the last bar). Band: prior close 100 +/- 1."""
    ends = [OPEN + timedelta(minutes=5 * (index + 1)) for index in range(8)]
    return {
        "NVDA": {"prior_close": Decimal("100"), "threshold": Decimal("1"), "slots": list(range(8)), "ends": ends,
                 "closes": [Decimal(value) for value in ("100", "100.2", "99.8", "100", "100.1", "100.3", "100.5",
                                                         "101.4")]},
        "AMD": {"prior_close": Decimal("100"), "threshold": Decimal("1"), "slots": list(range(8)), "ends": ends,
                "closes": [Decimal("102")] * 8},
    }


LAST_END = OPEN + timedelta(minutes=40)


def test_the_switch_and_its_start_check():
    assert route.signal_route_kept_mode({}) is route.SignalRouteMode.OFF
    assert route.signal_route_kept_mode({route.SIGNAL_ROUTE_KEPT_SETTING: " on "}) is route.SignalRouteMode.ON
    with pytest.raises(ValueError, match=route.SIGNAL_ROUTE_KEPT_SETTING):
        route.signal_route_kept_mode({route.SIGNAL_ROUTE_KEPT_SETTING: "yes"})
    with pytest.raises(ValueError, match=route.SIGNAL_ROUTE_KEPT_SETTING):
        route.prepare_signal_route({route.SIGNAL_ROUTE_SETTING: "RECORD", route.SIGNAL_ROUTE_KEPT_SETTING: "yes"})
    # The route OFF: nothing runs, so its kept switch is not read.
    assert route.prepare_signal_route({route.SIGNAL_ROUTE_KEPT_SETTING: "yes"}) is route.SignalRouteMode.OFF


def test_the_kept_signals_are_the_windows_os2_dropped_and_os1_only_at_a_setup():
    signals = [_signal("NVDA", 1, bar_end=LAST_END), _signal("NVDA", -1, bar_end=LAST_END),
               _signal("AMD", 1, bar_end=LAST_END), _signal("NVDA", 1, detector="OS2", bar_end=LAST_END),
               _signal("TSLA", 1, bar_end=LAST_END)]
    kept, dropped, held = route.kept_signals(signals, _names())
    assert [(signal.underlyer, signal.direction) for signal in kept] == [("NVDA", 1)]
    assert dropped == {"OS2": 1, "OS1_NOT_A_SETUP": 3} and held == 0
    # The same answer as the window's own rule on the same names.
    window = setup_quality.keep_setup_signals({"OS1": [(s, True) for s in signals if s.detector == "OS1"],
                                               "OS2": [(signals[3], True)]}, _names())
    assert [signal for signal, _ in window["OS1"]] == kept and window["OS2"] == []


def test_the_setup_read_is_the_windows_own_with_the_route_inputs(monkeypatch):
    calls = []

    def session_names(cursor, plan, usable):
        calls.append((cursor, plan, usable))
        return {"NVDA": {}}, {"AMD": "NO_5M_BARS_TODAY"}

    monkeypatch.setattr(setup_quality, "_session_names", session_names)
    daily = {"NVDA": ("bar",), "AMD": ()}
    names, missing = route.read_setup_names_cursor(
        "cursor", equity_cutoff=EQUITY_CUTOFF, known_by=EQUITY_CUTOFF + timedelta(seconds=20),
        security_ids={"NVDA": UUID(int=1), "AMD": UUID(int=2)}, underlyings=("AMD", "NVDA"), daily=daily)
    assert names == {"NVDA": {}} and missing == {"AMD": "NO_5M_BARS_TODAY"}
    ((cursor, plan, usable),) = calls
    assert cursor == "cursor" and plan.equity_input_receipt.cutoff == EQUITY_CUTOFF
    assert plan.control_plane.session_date == SESSION and plan.control_plane.universe.option_underlyings == ("AMD", "NVDA")
    assert plan.enrollment.equity_plan.security_ids == {"NVDA": UUID(int=1), "AMD": UUID(int=2)}
    assert usable == [{"known_by": EQUITY_CUTOFF + timedelta(seconds=20), "by_ticker": daily}]


def _changes():
    rows = [_obs(f"O:NVDA-C-{strike}", D11, "call", delta=delta, underlying="NVDA")
            for strike, delta in ((180, 0.52), (185, 0.45), (190, 0.36))]
    rows += [_obs(f"O:AMD-C-{strike}", D11, "call", delta=delta, underlying="AMD")
             for strike, delta in ((200, 0.50), (205, 0.41))]
    rows += [_obs("O:NVDA-P-170", D11, "put", delta=-0.5, underlying="NVDA")]
    return [SimpleNamespace(observation=row) for row in rows]


def _recorder(monkeypatch, kept, *, names=None, error=None, calls=None):
    signals = [_signal("NVDA", 1, bar_end=LAST_END), _signal("AMD", 1, bar_end=LAST_END),
               _signal("NVDA", -1, detector="OS2", bar_end=LAST_END)]
    monkeypatch.setattr(route, "route_signals", lambda *_a, **_k: (list(signals), {}))
    lines = []

    def reader(provider, **kwargs):
        if calls is not None:
            calls.append(sorted(kwargs))
        setup = {} if "setup" not in kwargs else {"setup_names": names if names is not None else _names(),
                                                  "setup_missing": {}, "setup_error": error}
        return route.SignalBars({}, EQUITY_CUTOFF, {}, 0, 0, 0.0, 0, (), **setup)

    recorder = route.SignalRouteRecorder("RECORD", policy=POLICY, reader=reader,
                                         emit=lambda event, document: lines.append((event, document)), kept=kept)
    context = {"security_ids": {"NVDA": UUID(int=1), "AMD": UUID(int=2)}, "underlyings": ("AMD", "NVDA"),
               "decision_at": EQUITY_CUTOFF + timedelta(seconds=150)}
    prepared = recorder.prepare(None, session_date=SESSION, equity_cutoff=EQUITY_CUTOFF, changes=_changes(),
                                context=context)
    recorder.finish(prepared, selection=SimpleNamespace(candidates=()), window_id="w")
    return prepared, lines[-1][1]


def test_off_reads_and_writes_exactly_as_before(monkeypatch):
    calls = []
    prepared, line = _recorder(monkeypatch, None, calls=calls)
    assert calls == [["cache", "context", "equity_cutoff", "policy"]] and "kept_route" not in line
    assert line["by_detector"] == {"OS1": {"bull": 2, "bear": 0}, "OS2": {"bull": 0, "bear": 1}}
    assert prepared.kept is None


def test_record_keeps_the_route_and_puts_the_kept_route_beside_it(monkeypatch):
    calls = []
    prepared, line = _recorder(monkeypatch, "RECORD", calls=calls)
    assert calls == [["cache", "context", "equity_cutoff", "policy", "setup"]]
    # The route itself is unchanged: both OS1 signals and the OS2 one, NVDA calls + puts + AMD calls.
    assert line["totals"]["signals"] == 3 and line["by_detector"]["OS2"] == {"bull": 0, "bear": 1}
    kept = line["kept_route"]
    assert kept["mode"] == "RECORD" and kept["decides"] is False and kept["status"] == "OK"
    assert kept["detected"] == {"OS1": 2, "OS2": 1} and kept["dropped"] == {"OS2": 1, "OS1_NOT_A_SETUP": 1}
    assert kept["kept"] == 1 and kept["kept_signals"][0][:2] == ["NVDA", 1]
    assert kept["requested_contracts"] and all(ticker.startswith("O:NVDA-C-") for ticker in kept["requested_contracts"])
    assert kept["requested"] <= POLICY.per_window_cap and kept["cut_by_window_cap"] == 0
    assert set(line["requested"]) > set(kept["requested_contracts"])     # the old route asks for more
    assert prepared.stock_signal == frozenset()                          # the route is RECORD: nothing handed in


def test_on_makes_the_kept_route_the_route(monkeypatch):
    prepared, line = _recorder(monkeypatch, "ON")
    assert line["totals"]["signals"] == 1 and line["by_detector"] == {"OS1": {"bull": 1, "bear": 0}}
    assert line["requested"] == line["kept_route"]["requested_contracts"] and line["kept_route"]["decides"] is True
    assert all(ticker.startswith("O:NVDA-C-") for ticker in prepared.plan.requested)


def test_a_failed_setup_read_routes_nothing_under_on_and_says_why(monkeypatch):
    prepared, line = _recorder(monkeypatch, "ON", error="QueryCanceled: timeout")
    assert prepared.plan is None and line["requested"] == []
    assert line["kept_route"]["status"] == "READ_FAILED" and "QueryCanceled" in line["kept_route"]["reason"]
    assert json.dumps(line, default=str)


def test_the_reader_reads_the_setup_only_when_asked_and_a_failure_is_a_reason(monkeypatch):
    from test_options_signal_route_rb9 import CONTEXT, _Cursor

    from realtime import equity_bar_repository, equity_history

    monkeypatch.setattr(equity_history, "load_equity_history_cursor",
                        lambda cursor, **kwargs: SimpleNamespace(rows=()))
    monkeypatch.setattr(equity_bar_repository, "load_known_bar_revisions_cursor", lambda cursor, **kwargs: {})
    asked = []
    monkeypatch.setattr(route, "read_setup_names_cursor", lambda cursor, **kwargs: asked.append(kwargs) or (
        {"SPY": {}}, {"QQQ": "NO_15_DAILY_BARS"}))
    context = {**CONTEXT, "decision_at": EQUITY_CUTOFF, "underlyings": ("AVG", "QQQ", "SPY")}
    plain = route.read_signal_bars_cursor(_Cursor(None), equity_cutoff=EQUITY_CUTOFF, context=context, policy=POLICY,
                                          cache=route.DailyCache())
    assert asked == [] and plain.setup_names is None
    bars = route.read_signal_bars_cursor(_Cursor(None), equity_cutoff=EQUITY_CUTOFF, context=context, policy=POLICY,
                                         cache=route.DailyCache(), setup=True)
    assert bars.setup_names == {"SPY": {}} and bars.setup_missing == {"QQQ": "NO_15_DAILY_BARS"}
    assert asked[0]["underlyings"] == ("AVG", "SPY") and asked[0]["known_by"] == EQUITY_CUTOFF
    monkeypatch.setattr(route, "read_setup_names_cursor",
                        lambda cursor, **kwargs: (_ for _ in ()).throw(RuntimeError("canceled")))
    failed = route.read_signal_bars_cursor(_Cursor(None), equity_cutoff=EQUITY_CUTOFF, context=context, policy=POLICY,
                                           cache=route.DailyCache(), setup=True)
    assert failed.setup_names == {} and "canceled" in failed.setup_error


def test_the_scheduler_start_reads_the_kept_switch_with_the_route(monkeypatch):
    lines = []
    monkeypatch.setenv(route.SIGNAL_ROUTE_KEPT_SETTING, "RECORD")
    recorder = route.start_signal_route("RECORD", policy=POLICY, emit=lambda event, document: lines.append(document))
    assert recorder.kept_mode is route.SignalRouteMode.RECORD and lines[0]["kept_mode"] == "RECORD"
    monkeypatch.delenv(route.SIGNAL_ROUTE_KEPT_SETTING)
    lines.clear()
    recorder = route.start_signal_route("RECORD", policy=POLICY, emit=lambda event, document: lines.append(document))
    assert recorder.kept_mode is route.SignalRouteMode.OFF and "kept_mode" not in lines[0]
