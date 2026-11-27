"""G106 RB9: the STOCK_SIGNAL route (the broad scan asks the trade pass for the expression contracts of live OS1 / OS2
signals). No provider calls, no database: the read runs over fake cursors, the recorder over the RB fixtures."""
from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

from equity.domain import BarAvailabilityMode, BarSessionScope, BarSourceKind, EquityBarRevision
from realtime import advanced_options_breadth as breadth
from realtime import advanced_options_continuous_scheduler as scheduler
from realtime import options_broad_scan as scan
from realtime import options_broad_selector as v2
from realtime import options_rest_trades as rest
from realtime import options_signal_route as route
from realtime.contracts import canonical_sha256
from test_options_broad_scan_rb import CUTOFF as RB_CUTOFF
from test_options_broad_scan_rb import SESSION as RB_SESSION
from test_options_broad_scan_rb import T0 as RB_T0
from test_options_broad_scan_rb import TODAY as RB_TODAY
from test_options_broad_scan_rb import _Provider, _ticker

UTC = timezone.utc
POLICY = route.load_policy()
SECURITY = UUID("44444444-4444-4444-8444-444444444444")
AVG_SECURITY = UUID("55555555-5555-4555-8555-555555555555")

# ---- the RB scenario (Nov 24: three captures 19:02 / 19:07 / 19:12, cutoffs 19:00 / 19:05 / 19:10) ---------------------
EXPIRY = date(2026, 12, 18)          # 17 exchange sessions after Nov 24: inside the preferred band
DEC4 = date(2026, 12, 4)             # 7 sessions: the preferred band's first
NOV25 = date(2026, 11, 25)           # 1 session: the nearest expiry
QUOTE_ONLY = _ticker("SPY", EXPIRY, "call", 690)
STREAMED = _ticker("SPY", EXPIRY, "call", 695)
LEG = _ticker("SPY", EXPIRY, "put", 640)
P_NEAR = _ticker("SPY", NOV25, "put", 695)
P_DEC18_A = _ticker("SPY", EXPIRY, "put", 700)
P_DEC18_B = _ticker("SPY", EXPIRY, "put", 705)
P_STREAMED = _ticker("SPY", DEC4, "put", 700)
P_NO_DELTA = _ticker("SPY", EXPIRY, "put", 710)
P_WIDE = _ticker("SPY", EXPIRY, "put", 650)
P_ZERO_DTE = _ticker("SPY", RB_SESSION, "put", 690)
SPEC = (
    # ticker, underlying, kind, expiry, strike, day volume per capture, open interest, delta, quote / vwap
    (_ticker("SPY", EXPIRY, "call", 700), "SPY", "call", EXPIRY, 700, (1000, 1700, 1750), 100000, 0.52, {}),
    (_ticker("SPY", EXPIRY, "call", 705), "SPY", "call", EXPIRY, 705, (1000, 1100, 1900), 100000, 0.47,
     {"vwap": "30.00"}),
    (_ticker("SPY", EXPIRY, "call", 710), "SPY", "call", EXPIRY, 710, (1000, 1100, 1150), 100000, 0.41, {}),
    (P_ZERO_DTE, "SPY", "put", RB_SESSION, 690, (5000, 8000, 8100), 50000, -0.5, {}),
    (P_WIDE, "SPY", "put", EXPIRY, 650, (100, 900, 900), 100000, -0.35, {"bid": "1.00", "ask": "3.00"}),
    (_ticker("AVG", DEC4, "call", 285), "AVG", "call", DEC4, 285, (1500, 1650, 1700), 500, 0.5, {}),
    (QUOTE_ONLY, "SPY", "call", EXPIRY, 690, (10, 20, 30), 1000, 0.6, {}),
    (STREAMED, "SPY", "call", EXPIRY, 695, (10, 2000, 4000), 1000, 0.55, {}),
    (LEG, "SPY", "put", EXPIRY, 640, (5, 6, 6), 1000, -0.10, {}),
    (P_NEAR, "SPY", "put", NOV25, 695, (100, 150, 200), 3000, -0.50, {}),
    (P_DEC18_A, "SPY", "put", EXPIRY, 700, (50, 60, 60), 4000, -0.48, {}),
    (P_DEC18_B, "SPY", "put", EXPIRY, 705, (0, 0, 0), 4000, -0.58, {"bid": "2.00", "ask": "2.20"}),
    (P_STREAMED, "SPY", "put", DEC4, 700, (300, 400, 500), 4000, -0.50, {}),
    (P_NO_DELTA, "SPY", "put", EXPIRY, 710, (40, 50, 60), 4000, None, {}),
)
MEMBERS = [(QUOTE_ONLY, "Q"), (STREAMED, "Q"), (STREAMED, "T"), (P_STREAMED, "Q"), (P_STREAMED, "T")]
STREAM_TIMES = [(STREAMED, RB_TODAY), (P_STREAMED, RB_TODAY)]
CAPTURES = tuple((RB_T0 + timedelta(minutes=5 * index), RB_CUTOFF + timedelta(minutes=5 * index)) for index in range(3))


def _row(ticker, underlying, kind, expiry, strike, volume, oi, delta, extra):
    return breadth.BreadthRow(
        contract_ticker=ticker, underlying=underlying, contract_type=kind, expiration_date=expiry,
        strike_price=Decimal(str(strike)), day_volume=volume, open_interest=oi, last_trade_price=Decimal("2"),
        last_trade_at=RB_TODAY, bid=Decimal(extra.get("bid", "1.95")), ask=Decimal(extra.get("ask", "2.05")),
        quote_at=RB_TODAY, implied_volatility=None, delta=delta, gamma=None, theta=None, vega=None,
        underlying_price=Decimal("700"), day_vwap=Decimal(extra.get("vwap", "2.00")), day_last_updated=RB_TODAY)


def _captures(index):
    by_underlying: dict[str, list] = {}
    for ticker, underlying, kind, expiry, strike, volumes, oi, delta, extra in SPEC:
        by_underlying.setdefault(underlying, []).append(
            _row(ticker, underlying, kind, expiry, strike, volumes[index], oi, delta, extra))
    return [breadth.UnderlyingBreadth(name, tuple(rows), 1, 0, 100, "COMPLETE", None)
            for name, rows in sorted(by_underlying.items())]


def _fetches():
    # window 1: migration check, resident candidates, restart seed (captures, rows), bound sets; then bound sets only
    bound = [list(MEMBERS), list(STREAM_TIMES), [(LEG,)]]
    return [[], [], [], [], *bound, *bound, *bound]


class _Rest:
    """Stands in for the trade pass: records what it is handed, fetches nothing."""

    def __init__(self):
        self.handed = []

    def run_window(self, _provider, **kwargs):
        self.handed.append([[candidate.contract_ticker, list(candidate.sources), candidate.rank,
                             list(candidate.priority[:1]), list(candidate.capabilities)]
                            for candidate in kwargs["candidates"]])
        return {"status": "HANDED", "candidates": len(kwargs["candidates"])}


def _bar(interval, start, minutes, close, *, session, ticker="SPY", security=SECURITY, observed=None):
    close = Decimal(str(close))
    end = start + timedelta(minutes=minutes)
    return EquityBarRevision(
        bar_revision_id=uuid5(NAMESPACE_URL, f"rb9:{ticker}:{interval}:{start.isoformat()}"), security_id=security,
        ticker=ticker, interval=interval, session_date=session, bar_start=start, bar_end=end, open_price=close,
        high_price=close + 1, low_price=close - 1, close_price=close, volume=Decimal("1000"), vwap=None,
        transaction_count=None, source_kind=BarSourceKind.NATIVE_REST,
        availability_mode=BarAvailabilityMode.LIVE_OBSERVED, is_final=True,
        system_observed_at=observed or end + timedelta(seconds=10), replay_available_at=None, adjusted=False,
        payload_sha256="b" * 64, session_scope=BarSessionScope.RTH)


def _daily(session, *, ticker="SPY", security=SECURITY):
    first = session - timedelta(days=30)
    return [_bar("1d", datetime(first.year, first.month, first.day, 14, 30, tzinfo=UTC) + timedelta(days=index), 390,
                 100, session=first + timedelta(days=index), ticker=ticker, security=security) for index in range(15)]


def _signal_bars(session, first_end, *closes, ticker="SPY", security=SECURITY, observed=None):
    """15 daily bars at 100 (ATR14 2, band 99-101) and 5m bars ending at `first_end`, +5 min, ..."""
    five = [_bar("5m", first_end - timedelta(minutes=5) + timedelta(minutes=5 * index), 5, close, session=session,
                 ticker=ticker, security=security, observed=observed) for index, close in enumerate(closes)]
    return tuple((item, item.system_observed_at) for item in (*_daily(session, ticker=ticker, security=security),
                                                               *five))


# A bearish OS1 on SPY: 18:50-18:55 inside the band, 18:55-19:00 below it, then lower; alive 19:00-19:30.
RB_BARS = _signal_bars(RB_SESSION, RB_CUTOFF - timedelta(minutes=5), 100, 98.9, 98.5, 98.4)
CONTEXT = {"equity_receipt_id": "receipt", "history_source_cohort_id": UUID(int=9),
           "security_ids": {"SPY": SECURITY, "AVG": AVG_SECURITY}, "underlyings": ("AVG", "SPY")}


def _reader(bars=RB_BARS, calls=None):
    def read(_provider, *, equity_cutoff, context, policy, cache):
        if calls is not None:
            calls.append({"equity_cutoff": equity_cutoff, "context": context, "policy": policy.version})
        return route.SignalBars({"SPY": bars}, equity_cutoff + timedelta(seconds=20), {}, 1, 0, 0.1, 2, ())
    return read


def _scenario(monkeypatch, *, selector="V1", signal=None, context=True, lines=None):
    """Three windows of the RB scenario through the recorder; returns (lines, results, what the trade pass was
    handed)."""
    lines = [] if lines is None else lines
    monkeypatch.setattr(scan, "persist_observations_cursor", lambda _cursor, rows, **_k: len(rows))
    monkeypatch.setattr(scan, "time", SimpleNamespace(monotonic=lambda: 100.0))
    extra = {}
    if selector == "V2":
        policy = v2.load_policy()
        extra = {"selector": "V2", "selector_policy": policy, "selector_baseline": v2.load_baseline(policy)}
    if signal is not None:
        extra["signal_route"] = signal
    rest_pass = _Rest()
    recorder = scan.BroadScanRecorder(rest_trades=rest_pass, emit=lambda e, d: lines.append((e, d)),
                                      fault=lambda **_k: None, **extra)
    provider = _Provider(_fetches())
    results = []
    for index, (observed, cutoff) in enumerate(CAPTURES):
        for captured in _captures(index):
            recorder.observe_capture(captured, capture_id=UUID(int=7 + index), started_at=observed,
                                     observed_at=observed, equity_cutoff=cutoff)
        kwargs = {}
        if signal is not None and context:
            kwargs["signal_context"] = {**CONTEXT, "decision_at": cutoff + timedelta(seconds=150)}
        results.append(recorder.record_window(
            provider, session_date=RB_SESSION, equity_cutoff=cutoff, window_id=f"w{index}", cohort_id=UUID(int=5),
            clock=lambda: CAPTURES[-1][0] + timedelta(seconds=30), rest_context={}, **kwargs))
    return lines, results, rest_pass.handed


def _normal(value):
    return json.loads(json.dumps(value, sort_keys=True, default=str))


def _signal(mode, lines=None, **kwargs):
    kwargs.setdefault("reader", _reader())
    if "emit" not in kwargs:
        kwargs["emit"] = ((lambda *_a: None) if lines is None
                          else (lambda event, document: lines.append((event, document))))
    return route.SignalRouteRecorder(mode, policy=POLICY, fault=lambda **_k: None, **kwargs)


# ---- the switch -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD"),
                                          ("On", "ON")])
def test_the_switch_is_off_unless_record_or_on(raw, expected):
    """The broad scan it runs inside always runs since switch batch 2: the route no longer looks at the retired
    REALTIME_V3_OPTIONS_BROAD_SCAN key (absent, OFF or anything else)."""
    environ = {} if raw is None else {route.SIGNAL_ROUTE_SETTING: raw}
    assert route.signal_route_mode(environ).value == expected
    for old in ("OFF", "junk"):
        assert route.signal_route_mode({**environ, "REALTIME_V3_OPTIONS_BROAD_SCAN": old}).value == expected
    assert route.start_signal_route("OFF") is None


@pytest.mark.parametrize("raw", ["1", "true", "RECORDING", "ONN"])
def test_any_other_value_stops_the_scheduler_at_start(monkeypatch, raw):
    import importlib

    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    monkeypatch.setattr(script, "validate_target_database_v2", lambda *a, **k: None)
    monkeypatch.setenv(route.SIGNAL_ROUTE_SETTING, raw)
    argv = ["--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2", "--continuous",
            "--execute"]
    with pytest.raises(ValueError, match="REALTIME_V3_OPTIONS_SIGNAL_ROUTE must be OFF, RECORD or ON"):
        script.parse_args(argv)
    # Switch batch 2: RECORD no longer needs the broad scan's (retired) key, whatever it says.
    monkeypatch.setenv(route.SIGNAL_ROUTE_SETTING, "RECORD")
    for old in (None, "OFF", "junk"):
        if old is None:
            monkeypatch.delenv("REALTIME_V3_OPTIONS_BROAD_SCAN", raising=False)
        else:
            monkeypatch.setenv("REALTIME_V3_OPTIONS_BROAD_SCAN", old)
        assert script.parse_args(argv).execute is True
    monkeypatch.delenv(route.SIGNAL_ROUTE_SETTING)
    assert script.parse_args(argv).execute is True


def test_the_policy_file_is_pinned_by_its_content_and_range_checked(tmp_path):
    assert POLICY.sha256 == route.POLICY_SHA256 and POLICY.version == "options-signal-route-v1"
    assert (POLICY.dte_minimum, POLICY.dte_maximum, POLICY.preferred) == (1, 45, (7, 21))
    assert (POLICY.delta_minimum, POLICY.delta_maximum, POLICY.max_spread_fraction) == (0.30, 0.65, 0.15)
    assert (POLICY.strikes_per_expiry, POLICY.expiries_per_signal, POLICY.per_signal_cap,
            POLICY.per_window_cap) == (2, 3, 6, 24)
    assert POLICY.document["applied"] is False and "protective legs for spreads" in POLICY.document["not_in_v1"]
    changed = json.loads(route.POLICY_PATH.read_text(encoding="utf-8"))
    changed["selection"]["per_window_cap"] = 40
    path = tmp_path / "options_signal_route_v1.json"
    path.write_text(json.dumps(changed), encoding="utf-8")
    with pytest.raises(ValueError, match="is not the pinned"):
        route.load_policy(path)
    assert route.load_policy(path, pinned=None).per_window_cap == 40     # a new version needs a new pin
    for section, key, value in (("dte", "minimum", -1), ("dte", "preferred", [30, 50]), ("delta", "abs_maximum", 1.5),
                                ("delta", "target_abs", 0.9), ("quote", "max_spread_fraction_of_mid", 0),
                                ("quote", "ask_above_bid", False), ("selection", "per_signal_cap", 7),
                                ("dte", "basis", "CALENDAR")):
        broken = json.loads(route.POLICY_PATH.read_text(encoding="utf-8"))
        broken[section][key] = value
        with pytest.raises(ValueError):
            route.SignalRoutePolicy.from_document(broken)


# ---- DTE in exchange sessions and the contract choice -----------------------------------------------------------------

def test_dte_counts_exchange_sessions_so_thanksgiving_week_friday_is_one():
    dte = route.TradingDte()
    session = date(2026, 11, 25)
    assert dte(session, date(2026, 11, 27)) == 1                        # Nov 26 is Thanksgiving
    assert (date(2026, 11, 27) - session).days == 2                     # the calendar-day DTE recorded beside it
    assert dte(session, date(2026, 12, 4)) == 6 and dte(session, date(2026, 12, 18)) == 16
    assert dte(session, session) == 0 and dte(session, date(2026, 11, 24)) == -1
    assert dte(RB_SESSION, NOV25) == 1 and dte(RB_SESSION, DEC4) == 7 and dte(RB_SESSION, EXPIRY) == 17


def _obs(ticker, expiry, kind, *, delta, bid="1.95", ask="2.05", underlying="NVDA", observed=None):
    observed = observed or datetime(2026, 11, 25, 15, 12, 30, tzinfo=UTC)
    return scan.Observation(
        contract_ticker=ticker, underlying=underlying, contract_type=kind, expiration_date=expiry,
        strike_price=Decimal("100"), day_volume=100, day_vwap=Decimal("2"), day_last_updated=observed,
        open_interest=500, last_trade_price=Decimal("2"), last_trade_at=observed,
        bid=None if bid is None else Decimal(bid), ask=None if ask is None else Decimal(ask),
        quote_at=observed - timedelta(seconds=90), underlying_price=Decimal("100"), observed_at=observed,
        capture_id=str(UUID(int=1)), capture_state="COMPLETE", equity_cutoff=observed, delta=delta)


def _chain():
    """NVDA on Nov 25: expiries Nov 25 (0), Nov 27 (1), Dec 4 (6), Dec 11 (11), Dec 18 (16), Mar 19 2027 (> 45)."""
    session_expiries = {"N25": date(2026, 11, 25), "N27": date(2026, 11, 27), "D04": date(2026, 12, 4),
                        "D11": date(2026, 12, 11), "D18": date(2026, 12, 18), "M19": date(2027, 3, 19)}
    rows = [
        ("P-N25-50", "N25", "put", -0.50, {}),                          # 0DTE: DTE_OUT_OF_RANGE
        ("P-N27-40", "N27", "put", -0.40, {"ask": "2.15"}),
        ("P-N27-50", "N27", "put", -0.50, {}),
        ("P-N27-60", "N27", "put", -0.60, {}),                          # ties .40 on delta, tighter spread
        ("P-D04-48", "D04", "put", -0.48, {}),
        ("P-D04-52", "D04", "put", -0.52, {}),
        ("P-D11-45", "D11", "put", -0.45, {}),
        ("P-D11-55", "D11", "put", -0.55, {"ask": "2.10"}),
        ("P-D11-20", "D11", "put", -0.20, {}),                          # DELTA_OUT_OF_BAND
        ("P-D18-50", "D18", "put", -0.50, {}),
        ("P-D18-70", "D18", "put", -0.70, {}),                          # DELTA_OUT_OF_BAND
        ("P-D18-NONE", "D18", "put", None, {}),                         # DELTA_MISSING: skipped, never estimated
        ("P-D18-POS", "D18", "put", 0.45, {}),                          # DELTA_SIGN_MISMATCH
        ("P-D18-BID0", "D18", "put", -0.49, {"bid": "0"}),              # NO_BID
        ("P-D18-CROSS", "D18", "put", -0.51, {"bid": "2.10", "ask": "2.10"}),   # NO_ASK_ABOVE_BID
        ("P-D18-WIDE", "D18", "put", -0.47, {"bid": "1.70", "ask": "2.30"}),    # SPREAD_WIDE (30 % of mid)
        ("P-M19-50", "M19", "put", -0.50, {}),                          # DTE_OUT_OF_RANGE
        ("C-D11-50", "D11", "call", 0.50, {}),                          # the other side
        ("X-D11-50", "D11", "put", -0.50, {"underlying": "AMD"}),       # another name
    ]
    return [_obs(f"O:{name}", session_expiries[expiry], kind, delta=delta,
                 bid=extra.get("bid", "1.95"), ask=extra.get("ask", "2.05"),
                 underlying=extra.get("underlying", "NVDA")) for name, expiry, kind, delta, extra in rows]


def test_the_contract_choice_side_dte_band_delta_band_spread_caps_and_the_nearest_expiry():
    expression = route.choose_expression(_chain(), underlyer="NVDA", side="put", session_date=date(2026, 11, 25),
                                         policy=POLICY, dte_of=route.TradingDte())
    picked = [(pick.contract_ticker, pick.dte, pick.dte_calendar, pick.pick) for pick in expression.chosen]
    # Nearest expiry kept (Nov 27, 1 session) although outside 7-21; then the preferred band (Dec 11, Dec 18); Dec 4 (6)
    # would only fill. Inside an expiry the abs delta nearest 0.50 first, then the tighter spread.
    assert picked == [("O:P-N27-50", 1, 2, "NEAREST"), ("O:P-N27-60", 1, 2, "NEAREST"),
                      ("O:P-D11-45", 11, 16, "PREFERRED"), ("O:P-D11-55", 11, 16, "PREFERRED"),
                      ("O:P-D18-50", 16, 23, "PREFERRED")]
    assert expression.considered == 17 and expression.eligible == 8 and expression.expiries == 4
    assert expression.rejected == {"DELTA_MISSING": 1, "DELTA_OUT_OF_BAND": 2, "DELTA_SIGN_MISMATCH": 1,
                                   "DTE_OUT_OF_RANGE": 2, "NO_ASK_ABOVE_BID": 1, "NO_BID": 1, "SPREAD_WIDE": 1}
    assert all(0.30 <= abs(pick.delta) <= 0.65 and pick.spread_fraction <= 0.15 for pick in expression.chosen)
    assert expression.chosen[0].quote_age_seconds == 90.0
    # A bullish signal asks for calls only.
    calls = route.choose_expression(_chain(), underlyer="NVDA", side=route.side_of(1), session_date=date(2026, 11, 25),
                                    policy=POLICY, dte_of=route.TradingDte())
    assert [pick.contract_ticker for pick in calls.chosen] == ["O:C-D11-50"] and calls.considered == 1
    # Without the nearest-expiry rule the preferred band comes first; caps per expiry, expiries and signal hold.
    document = json.loads(json.dumps(POLICY.document))
    document["dte"]["keep_nearest_expiry"] = False
    document["selection"].update(strikes_per_expiry=1, expiries_per_signal=4, per_signal_cap=3)
    narrow = route.choose_expression(_chain(), underlyer="NVDA", side="put", session_date=date(2026, 11, 25),
                                     policy=route.SignalRoutePolicy.from_document(document), dte_of=route.TradingDte())
    assert [(pick.contract_ticker, pick.pick) for pick in narrow.chosen] == [
        ("O:P-D11-45", "PREFERRED"), ("O:P-D18-50", "PREFERRED"), ("O:P-N27-50", "FILL")]


def _route_signal(underlyer, direction, *, first=True, minute=0, detector="OS1"):
    at = datetime(2026, 11, 25, 15, 10, tzinfo=UTC) - timedelta(minutes=minute)
    return route.RouteSignal(detector, underlyer, direction, f"{underlyer}-{direction}-{minute}", at,
                             at + timedelta(minutes=30), first, Decimal("1"), Decimal("1"), Decimal("1"),
                             Decimal("1"), Decimal("1"), None)


def test_the_window_cap_takes_expressions_round_robin_and_streamed_contracts_take_no_slot():
    chain = _chain() + [replace(item, contract_ticker=item.contract_ticker.replace("O:", "O:AMD"), underlying="AMD")
                        for item in _chain() if item.underlying == "NVDA"]
    document = json.loads(json.dumps(POLICY.document))
    document["selection"]["per_window_cap"] = 4
    policy = route.SignalRoutePolicy.from_document(document)
    signals = [_route_signal("AMD", -1, first=False, minute=0), _route_signal("NVDA", -1, first=True, minute=10),
               _route_signal("NVDA", -1, first=False, minute=5, detector="OS2")]
    plan = route.plan_window(signals, chain, session_date=date(2026, 11, 25), policy=policy,
                             dte_of=route.TradingDte(), bound_quote={"O:P-D11-45", "O:P-N27-50"},
                             bound_trade={"O:P-N27-50"})
    # One expression per name and side (NVDA's two signals share it); a signal found as of this cutoff goes first.
    assert [request.key for request in plan.expressions] == ["NVDA:P", "AMD:P"]
    assert len(plan.expressions[0].signals) == 2
    # The streamed contract is chosen but needs no request and takes no slot; slots alternate between expressions.
    assert plan.stream_trades == ("O:P-N27-50",)
    assert plan.requested == ("O:P-N27-60", "O:AMDP-N27-50", "O:P-D11-45", "O:AMDP-N27-60")
    assert plan.cut_by_window_cap == (4 - 2) + (5 - 2)
    assert plan.capability["O:P-N27-50"] == "STREAM_TRADES" and plan.capability["O:P-D11-45"] == "STREAM_QUOTES"
    assert plan.capability["O:AMDP-N27-50"] == "CHAIN_ONLY"
    # No capture of the name this window: nothing to choose, nothing requested.
    empty = route.plan_window([_route_signal("TSLA", 1)], chain, session_date=date(2026, 11, 25), policy=policy,
                              dte_of=route.TradingDte())
    assert empty.requested == () and empty.expressions[0].expression.considered == 0


# ---- the signals: the window's computation, no look-ahead -------------------------------------------------------------

def _signals(bars, cutoff, *, known_by=None, decision=None):
    return route.route_signals({"SPY": bars}, security_ids={"SPY": SECURITY}, equity_cutoff=cutoff,
                               known_by=known_by or cutoff + timedelta(seconds=20),
                               decision_at=decision or cutoff + timedelta(seconds=150),
                               session_close=datetime(2026, 11, 24, 21, tzinfo=UTC))


def test_the_signals_are_the_window_roles_live_signals():
    from realtime.advanced_options_os_participation import live_signals

    signals, failures = _signals(RB_BARS, RB_CUTOFF)
    assert failures == {} and [(s.detector, s.underlyer, s.direction, s.first_window) for s in signals] == [
        ("OS1", "SPY", -1, True)]
    window = live_signals(security_id=SECURITY, underlyer="SPY", bars=RB_BARS, equity_cutoff=RB_CUTOFF,
                          decision_at=RB_CUTOFF + timedelta(seconds=150),
                          session_close=datetime(2026, 11, 24, 21, tzinfo=UTC))
    assert [str(signal.signal_id) for signal, _ in window] == [signals[0].signal_id]
    assert signals[0].levels is not None and signals[0].levels["pdc"] == "100"
    # Still alive two windows later, no longer its first window.
    later, _ = _signals(RB_BARS, RB_CUTOFF + timedelta(minutes=10))
    assert [(s.signal_id, s.first_window) for s in later] == [(signals[0].signal_id, False)]
    # A name without a security id or with too few daily bars has no signal, with a reason or silently as v1.
    _none, why = route.route_signals({"QQQ": RB_BARS}, security_ids={}, equity_cutoff=RB_CUTOFF, known_by=RB_CUTOFF,
                                     decision_at=RB_CUTOFF, session_close=datetime(2026, 11, 24, 21, tzinfo=UTC))
    assert why == {"QQQ": "NO_SECURITY_ID"}
    assert _signals(RB_BARS[1:], RB_CUTOFF)[0] == []


def test_no_look_ahead_a_bar_after_the_cutoff_or_observed_after_known_by_is_not_used():
    cutoff = RB_CUTOFF - timedelta(minutes=5)
    # The signal's second bar ends 19:00: as of 18:55 there is no signal even when that bar is handed in.
    assert _signals(RB_BARS, cutoff)[0] == []
    # Observed after the receipt's known-by time: not used at the cutoff it would complete.
    late = _signal_bars(RB_SESSION, RB_CUTOFF - timedelta(minutes=5), 100, 98.9,
                        observed=RB_CUTOFF + timedelta(minutes=1))
    assert _signals(late, RB_CUTOFF, known_by=RB_CUTOFF + timedelta(seconds=20))[0] == []
    assert len(_signals(late, RB_CUTOFF, known_by=RB_CUTOFF + timedelta(minutes=2))[0]) == 1


# ---- the read: the window role's inputs -------------------------------------------------------------------------------

def _bar_row(bar, created=None):
    return {
        "bar_revision_id": str(bar.bar_revision_id), "security_id": str(bar.security_id), "ticker": bar.ticker,
        "interval": bar.interval, "session_date": bar.session_date, "bar_start": bar.bar_start, "bar_end": bar.bar_end,
        "open_price": bar.open_price, "high_price": bar.high_price, "low_price": bar.low_price,
        "close_price": bar.close_price, "volume": bar.volume, "source_kind": bar.source_kind.value,
        "availability_mode": bar.availability_mode.value, "is_final": True, "observed_at": bar.system_observed_at,
        "adjustment_basis": "RAW_UNADJUSTED", "payload_sha256": bar.payload_sha256, "quality_codes": [],
        "session_scope": "RTH", "created_at": created or bar.system_observed_at,
    }


class _Cursor:
    def __init__(self, known_by):
        self.executed, self._known_by, self._last = [], known_by, ""

    def execute(self, statement, parameters=None):
        self.executed.append((statement, parameters))
        self._last = statement

    def fetchone(self):
        return {"known_by": self._known_by} if "cycle_receipts" in self._last else None

    def fetchall(self):
        if "rt.instruments" in self._last:
            return [{"instrument_id": 77, "security_id": str(SECURITY)},
                    {"instrument_id": 78, "security_id": str(AVG_SECURITY)}]
        return []


def test_the_read_takes_the_window_roles_os_inputs_and_keeps_the_daily_bars_for_the_session(monkeypatch):
    from options.calendar import OptionExchangeCalendar
    from realtime import equity_bar_repository, equity_history

    calendar = OptionExchangeCalendar("XNYS")
    sessions = calendar.trailing_sessions_before(RB_SESSION, 15)
    daily_rows = []
    for session in sessions:
        start, end = equity_history.equity_history_coordinates(calendar, "1d", session)[0]
        bar = _bar("1d", start, int((end - start).total_seconds() // 60), 100, session=session)
        daily_rows.append(_bar_row(bar))
    five = [_bar_row(item[0]) for item in RB_BARS if item[0].interval == "5m"]
    history_calls, known_calls = [], []

    def history(cursor, **kwargs):
        history_calls.append(kwargs)
        if kwargs["ticker"] == "AVG":
            return SimpleNamespace(rows=tuple(daily_rows[1:]))          # 14 sessions: incomplete
        return SimpleNamespace(rows=tuple(daily_rows))

    def known(cursor, **kwargs):
        known_calls.append(kwargs)
        return {77: [row for row in five if row["bar_end"] <= kwargs["end"]], 78: []}

    monkeypatch.setattr(equity_history, "load_equity_history_cursor", history)
    monkeypatch.setattr(equity_bar_repository, "load_known_bar_revisions_cursor", known)
    cache = route.DailyCache()
    context = {**CONTEXT, "decision_at": RB_CUTOFF + timedelta(seconds=150), "underlyings": ("AVG", "QQQ", "SPY")}
    cursor = _Cursor(RB_CUTOFF + timedelta(seconds=25))
    bars = route.read_signal_bars_cursor(cursor, equity_cutoff=RB_CUTOFF, context=context, policy=POLICY, cache=cache)
    assert cursor.executed[0][0] == "SET LOCAL statement_timeout = '10s'"
    assert bars.known_by == RB_CUTOFF + timedelta(seconds=25)          # the Equity receipt's known-by time
    assert [call["ticker"] for call in history_calls] == ["AVG", "SPY"]
    assert all(call["interval"] == "1d" and call["adjusted"] is False and call["sessions"] == sessions
               and call["checked_at"] == RB_CUTOFF and call["cohort_id"] == UUID(int=9) for call in history_calls)
    assert known_calls[0] == {"instrument_ids": (77, 78), "interval": "5m", "basis": "RAW_UNADJUSTED",
                              "known_by": RB_CUTOFF + timedelta(seconds=25),
                              "start": datetime(2026, 11, 24, tzinfo=UTC), "end": RB_CUTOFF, "scopes": ("RTH",),
                              "latest": 9}
    assert dict(bars.daily_missing) == {"AVG": "DAILY_INCOMPLETE", "QQQ": "NO_SECURITY_ID"}
    assert set(bars.bars_by_ticker) == {"SPY"}
    assert len(bars.bars_by_ticker["SPY"]) == 15 + 2 and bars.intraday_gaps == ("AVG",)
    signals, _ = route.route_signals(bars.bars_by_ticker, security_ids=CONTEXT["security_ids"],
                                     equity_cutoff=RB_CUTOFF, known_by=bars.known_by,
                                     decision_at=RB_CUTOFF + timedelta(seconds=150),
                                     session_close=datetime(2026, 11, 24, 21, tzinfo=UTC))
    assert [(s.detector, s.direction) for s in signals] == [("OS1", -1)]
    # The next window reads only the 5m bars and the name still missing.
    again = route.read_signal_bars_cursor(_Cursor(None), equity_cutoff=RB_CUTOFF + timedelta(minutes=5),
                                          context=context, policy=POLICY, cache=cache)
    assert [call["ticker"] for call in history_calls] == ["AVG", "SPY", "AVG"] and again.daily_cached == 1
    assert again.known_by == RB_CUTOFF + timedelta(minutes=5)          # no receipt row: the cutoff itself


# ---- the recorder: OFF byte-identical, RECORD changes nothing, ON hands the contracts in -------------------------------

# canonical sha256 of the OFF documents (every line, result and handed candidate list of the RB scenario, V1 and V2),
# computed on the tree before RB9 (9b770cbd) with the same scenario.
OFF_SHA256 = "2052c4efe7ae79a002031a9aa41f673899e8d42f5c9a6db7f2dde44c2abe27dd"


def test_off_is_byte_identical_to_the_code_before_the_route(monkeypatch):
    documents = {selector: _normal(_scenario(monkeypatch, selector=selector)) for selector in ("V1", "V2")}
    # The scenario is not empty: jumps, a top-up, a monitored leg and streamed contracts in every selector.
    for selector in ("V1", "V2"):
        lines, results, handed = documents[selector]
        assert [result["status"] for result in results] == ["RECORDED"] * 3 and len(lines) == 3
        assert lines[1][1]["by_source"]["BROAD_JUMP"] >= 1 and {row[0] for row in handed[1]} >= {QUOTE_ONLY, LEG}
    assert canonical_sha256(documents) == OFF_SHA256
    assert not any("SIGNAL" in event for selector in documents for event, _document in documents[selector][0])
    assert all("signal_route" not in result for selector in documents for result in documents[selector][1])


def test_the_cycle_builds_and_passes_a_signal_context_only_when_the_route_is_on():
    seen = []

    class Recorder:
        signal_route = None

        def record_window(self, _provider, **kwargs):
            seen.append(kwargs)
            return {"status": "RECORDED"}

    acquisition = SimpleNamespace(authority=SimpleNamespace(session_date=RB_SESSION, cohort_id=UUID(int=5),
                                                            acquisition_stop=RB_CUTOFF + timedelta(hours=2)))
    call = dict(package={"authorization_reference": "AUTH"}, acquisition=acquisition, equity_cutoff=RB_CUTOFF,
                window_id=UUID(int=3), api_key="k", clock=lambda: RB_T0, transport_factory=object)
    binding = SimpleNamespace(
        history=SimpleNamespace(source_cohort_id=UUID(int=9)),
        enrollment=SimpleNamespace(equity_plan=SimpleNamespace(security_ids=(("SPY", SECURITY),)),
                                   control_plane=SimpleNamespace(universe=SimpleNamespace(option_underlyings=("SPY",)))))
    off = Recorder()
    assert scheduler._signal_context(off, binding=binding, receipt=("r", RB_CUTOFF), options_cutoff=RB_T0) == {}
    scheduler._record_broad_scan(off, object(), **call,
                                 **scheduler._signal_context(off, binding=binding, receipt=("r", RB_CUTOFF),
                                                             options_cutoff=RB_T0))
    # OFF: exactly the keys the call had before RB9.
    assert set(seen[0]) == {"session_date", "equity_cutoff", "window_id", "cohort_id", "clock", "rest_context"}
    on = Recorder()
    on.signal_route = object()
    context = scheduler._signal_context(on, binding=binding, receipt=("r", RB_CUTOFF), options_cutoff=RB_T0)
    assert context == {"signal_context": {"equity_receipt_id": "r", "decision_at": RB_T0,
                                          "history_source_cohort_id": UUID(int=9), "security_ids": {"SPY": SECURITY},
                                          "underlyings": ("SPY",)}}
    scheduler._record_broad_scan(on, object(), **call, **context)
    assert seen[1]["signal_context"] == context["signal_context"]
    broken = scheduler._signal_context(on, binding=SimpleNamespace(), receipt=("r", RB_CUTOFF), options_cutoff=RB_T0)
    assert broken["signal_context"]["error"].startswith("AttributeError")


def test_the_service_with_the_route_off_starts_the_broad_scan_as_before(monkeypatch, capsys):
    from test_advanced_options_levels import _service

    monkeypatch.delenv(route.SIGNAL_ROUTE_SETTING, raising=False)
    calls = _service(monkeypatch, None)
    assert calls[0]["broad_scan"].signal_route is None
    assert "OPTIONS_SIGNAL_ROUTE" not in capsys.readouterr().err


def test_the_service_with_the_route_in_record_starts_one_route(monkeypatch, capsys):
    from test_advanced_options_levels import _service

    monkeypatch.setenv(route.SIGNAL_ROUTE_SETTING, "RECORD")
    calls = _service(monkeypatch, None)
    attached = calls[0]["broad_scan"].signal_route
    assert isinstance(attached, route.SignalRouteRecorder) and attached.mode is route.SignalRouteMode.RECORD
    assert capsys.readouterr().err.count("OPTIONS_SIGNAL_ROUTE_SETTING ") == 1


def _scan_lines(lines):
    return [document for event, document in lines if event == scan.BROAD_SCAN_RECORD_EVENT]


@pytest.mark.parametrize("selector", ["V1", "V2"])
def test_record_logs_the_signals_and_contracts_and_leaves_the_selection_unchanged(monkeypatch, selector):
    off_lines, off_results, off_handed = _scenario(monkeypatch, selector=selector)
    calls = []
    lines = []
    signal = _signal("RECORD", reader=_reader(calls=calls), emit=lambda e, d: lines.append((e, d)))
    _scan_all, results, handed = _scenario(monkeypatch, selector=selector, signal=signal, lines=lines)
    assert _normal(_scan_lines(lines)) == _normal(_scan_lines(off_lines)) and handed == off_handed
    assert [{key: value for key, value in result.items() if key != "signal_route"} for result in results] == \
        off_results
    records = [document for event, document in lines if event == route.SIGNAL_ROUTE_RECORD_EVENT]
    assert len(records) == 3 and len(calls) == 3
    first = records[0]
    assert first["mode"] == "RECORD" and first["applied"] is False and first["status"] == "OK"
    assert first["policy_sha256"] == route.POLICY_SHA256
    assert [row[:4] for row in first["signals"]] == [["OS1", "SPY", -1, first["signals"][0][3]]]
    assert first["signals"][0][-1] == "SPY:P" and first["by_detector"] == {"OS1": {"bear": 1, "bull": 0}}
    expression = first["expressions"][0]
    assert expression[:2] == ["SPY:P", "put"]
    assert [[row[0], row[2], row[10], row[11], row[12]] for row in expression[7]] == [
        [P_NEAR, 1, "NEAREST", "CHAIN_ONLY", True],
        [P_STREAMED, 7, "PREFERRED", "STREAM_TRADES", False],
        [P_DEC18_A, 17, "PREFERRED", "CHAIN_ONLY", True],
        [P_DEC18_B, 17, "PREFERRED", "CHAIN_ONLY", True],
    ]
    assert expression[6] == {"DELTA_MISSING": 1, "DELTA_OUT_OF_BAND": 1, "DTE_OUT_OF_RANGE": 1, "SPREAD_WIDE": 1}
    totals = first["totals"]
    assert (totals["signals"], totals["chosen"], totals["requested"], totals["stream_trades"]) == (1, 4, 3, 1)
    assert first["requested"] == [P_NEAR, P_DEC18_A, P_DEC18_B]
    assert totals["already_candidates"] == 0 and totals["would_be_new"] == 3
    # First window: nothing fetched yet; the contract with no trade today would cost no request.
    assert totals["first_page_estimate"] == 2
    assert results[0]["signal_route"] == {"status": "OK", "mode": "RECORD", "applied": False, "signals": 1,
                                          "requested": 3, "seconds": results[0]["signal_route"]["seconds"]}


@pytest.mark.parametrize("selector", ["V1", "V2"])
def test_on_hands_the_contracts_in_as_stock_signal_outside_the_pools_and_they_are_fetched(monkeypatch, selector):
    off_lines, _off_results, off_handed = _scenario(monkeypatch, selector=selector)
    lines = []
    signal = _signal("ON", emit=lambda event, document: lines.append((event, document)))
    _all, results, handed = _scenario(monkeypatch, selector=selector, signal=signal, lines=lines)
    off_scan, on_scan = _scan_lines(off_lines), _scan_lines(lines)
    requested = {P_NEAR, P_DEC18_A, P_DEC18_B}
    for window in range(3):
        off_rows = {row[0]: row for row in off_handed[window]}
        on_rows = {row[0]: row for row in handed[window]}
        assert set(on_rows) - set(off_rows) == requested - set(off_rows)
        for ticker in requested:
            assert "STOCK_SIGNAL" in on_rows[ticker][1]
            assert on_rows[ticker][3] == [scan.SOURCE_PRIORITY.index("STOCK_SIGNAL")]
        assert P_STREAMED not in on_rows                                # its trades are streamed: no request
        # Outside the pools: what the caps selected and how is unchanged.
        assert on_scan[window]["selected_after_caps"] == off_scan[window]["selected_after_caps"]
        assert on_scan[window].get("pools") == off_scan[window].get("pools")
        assert on_scan[window]["by_source"]["STOCK_SIGNAL"] == 3
        # Request order: monitored legs, then the signal's contracts, then top-ups and discoveries.
        order = [row[0] for row in handed[window]]
        assert order.index(LEG) < min(order.index(ticker) for ticker in requested) < order.index(QUOTE_ONLY)
    assert results[1]["signal_route"]["applied"] is True and results[1]["signal_route"]["requested"] == 3
    records = [document for event, document in lines if event == route.SIGNAL_ROUTE_RECORD_EVENT]
    assert [record["totals"]["stock_signal_candidates"] for record in records] == [3, 3, 3]
    assert [record["totals"]["signal_only"] for record in records] == [3, 3, 3]


def test_the_trade_pass_fetches_signal_contracts_first_and_an_unchanged_one_costs_nothing_once_settled():
    from test_options_broad_scan_rb import _change

    signal = _ticker("SPY", EXPIRY, "put", 700)
    quiet = _ticker("SPY", EXPIRY, "put", 705)
    jumps = [_ticker("SPY", EXPIRY, "call", 600 + index) for index in range(4)]
    changes = [_change(signal, 40), _change(quiet, 0)] + [_change(ticker, 900 + index) for index, ticker in
                                                          enumerate(jumps)]
    selection = scan.select_candidates(changes, session_date=RB_SESSION, stock_signal={signal, quiet})
    fetch_to = RB_T0 + timedelta(minutes=10)
    # Under a binding first-page cap the signal's contracts are planned before the discoveries: they displace them,
    # the pass's request count does not grow.
    tasks, skipped = rest.plan_fetch(selection.candidates, {}, fetch_to=fetch_to, request_cap=3)
    assert [task.contract_ticker for task in tasks][:2] == sorted([signal, quiet])
    assert len(tasks) == 3 and set(skipped) <= set(jumps) and set(skipped.values()) == {"NOT_FETCHED_BUDGET"}
    assert len(skipped) == len(selection.candidates) - 3
    # Once covered and settled, a signal contract whose chain volume did not change is not fetched (no request);
    # one that traded is fetched incrementally.
    covered = rest.Coverage(fetch_to - timedelta(minutes=31), fetch_to - timedelta(minutes=5),
                            fetch_to - timedelta(minutes=6), RB_T0 - timedelta(minutes=30))
    tasks, skipped = rest.plan_fetch(selection.candidates, {signal: covered, quiet: covered}, fetch_to=fetch_to,
                                     request_cap=340)
    kinds = {task.contract_ticker: task.kind for task in tasks}
    assert skipped.get(quiet) == "NOT_FETCHED_NO_CHANGE" and kinds[signal] == "INCREMENTAL"
    # First sight with no trade today: no request either.
    zero = scan.contract_change(replace(_change(quiet, 0).observation, day_volume=0), None, RB_SESSION)
    first = scan.select_candidates([zero], session_date=RB_SESSION, stock_signal={quiet})
    assert rest.plan_fetch(first.candidates, {}, fetch_to=fetch_to, request_cap=340) == (
        [], {quiet: "NOT_FETCHED_NO_CHANGE"})


@pytest.mark.parametrize("mode", ["RECORD", "ON"])
def test_a_failing_read_or_a_missing_context_requests_nothing_and_says_why(monkeypatch, mode):
    off_lines, off_results, off_handed = _scenario(monkeypatch)

    def broken(*_a, **_k):
        raise RuntimeError("statement timeout")

    lines = []
    _all, results, handed = _scenario(monkeypatch, signal=_signal(mode, lines, reader=broken), lines=lines)
    assert handed == off_handed and _normal(_scan_lines(lines)) == _normal(_scan_lines(off_lines))
    records = [document for event, document in lines if event == route.SIGNAL_ROUTE_RECORD_EVENT]
    assert [(r["status"], r["reason"], r["applied"], r["requested"]) for r in records] == [
        ("READ_FAILED", "RuntimeError: statement timeout", False, [])] * 3
    assert all(result["status"] == "RECORDED" for result in results)
    lines = []
    _all, _results, handed = _scenario(monkeypatch, signal=_signal(mode, lines), context=False, lines=lines)
    assert handed == off_handed
    assert {document["status"] for event, document in lines if event == route.SIGNAL_ROUTE_RECORD_EVENT} == {
        "NO_CONTEXT"}
    # A failure inside the computation, or of the line itself, never reaches the window.
    lines = []
    failing = _signal(mode, dte_of=lambda *_a: 1 / 0, emit=lambda e, d: lines.append((e, d)))
    _all, results, handed = _scenario(monkeypatch, signal=failing, lines=lines)
    assert handed == off_handed
    assert {document["status"] for event, document in lines if event == route.SIGNAL_ROUTE_RECORD_EVENT} == {
        "FAILED"}

    def emit(event, _document):
        if event == route.SIGNAL_ROUTE_RECORD_EVENT:
            raise OSError("stderr closed")

    _all, results, handed = _scenario(monkeypatch, signal=_signal(mode, emit=emit))
    assert all(result["status"] == "RECORDED" and result["signal_route"]["status"] == "FAILED" for result in results)


def test_the_line_stays_under_the_docker_limit_with_many_signals():
    from realtime.advanced_options_slot_rotation import LINE_BYTE_LIMIT, render_line

    names = [f"N{index:02d}" for index in range(25)]
    chain = [replace(item, contract_ticker=item.contract_ticker.replace("O:", f"O:{name}"), underlying=name)
             for name in names for item in _chain() if item.underlying == "NVDA"]
    signals = [_route_signal(name, direction, minute=minute, detector=detector) for name in names
               for direction in (1, -1) for minute, detector in ((0, "OS1"), (5, "OS2"))]
    recorder = _signal("RECORD")
    plan = route.plan_window(signals, chain, session_date=date(2026, 11, 25), policy=POLICY, dte_of=route.TradingDte())
    window = route.WindowRoute(route.SignalRouteMode.RECORD, date(2026, 11, 25), RB_CUTOFF, 0.0, plan=plan)
    document = recorder._document(window, selection=SimpleNamespace(candidates=[]), window_id="w", changes=(),
                                  coverage=None)
    assert document["totals"]["signals"] == 100 and document["totals"]["requested"] == POLICY.per_window_cap
    line = render_line(route.SIGNAL_ROUTE_RECORD_EVENT, document)
    assert len(line.encode("utf-8")) <= LINE_BYTE_LIMIT and '"totals"' in line
