"""Nov 23 (user): Pattern Watch beside the live price, the forming-bar analysis and the hold (`pattern_watch_live`)."""
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pandas as pd
import pytest

from realtime import pattern_watch_live as live
from realtime.portal_projection import build_portal_snapshot
from realtime.preflight import ProviderTier
from realtime.ticker_projection import TICKER_WORKSPACE_VERSION, produce_realtime_pattern_watch_publication

UTC = timezone.utc
COHORT_ID = UUID("d1baee6f-4ab2-543c-8a86-ce10f8952e69")
NEW_ROW_KEYS = {"last_price", "last_price_time", "last_price_source", "analyzed_through", "analyzed_session", "live",
                "watch"}


def _ts(text):
    return int(datetime.fromisoformat(text).timestamp())


def _triangle(*, end="2026-11-20T14:30:00+00:00", start="2026-10-23T13:30:00+00:00", bars=21, upper=(110.0, 110.0),
              lower=(100.0, 106.0), bias="BULLISH", kind="ASCENDING_TRIANGLE", invalidation=105.0, apex=10.0):
    return {
        "type": kind, "name": kind.title(), "status": "FORMING", "bias": bias, "grade": "VALID_GEOMETRY",
        "start_time": _ts(start), "end_time": _ts(end), "formation_bars": bars, "upper_touches": 2, "lower_touches": 2,
        "contraction_pct": 40.0, "apex_bars_ahead": apex, "fit_error_atr": 0.2, "flagpole_atr": None,
        "invalidation_price": invalidation, "readiness": "NEAR_EDGE", "boundary_role": "resistance",
        "boundary_price": upper[1], "edge_distance_atr": 0.5, "edge_distance_pct": 1.0,
        "lines": [
            {"role": "resistance", "points": [{"time": _ts(start), "price": upper[0]}, {"time": _ts(end), "price": upper[1]}]},
            {"role": "support", "points": [{"time": _ts(start), "price": lower[0]}, {"time": _ts(end), "price": lower[1]}]},
        ],
    }


def _workspace(ticker, *, price, as_of, patterns=None, interval="1d", analyzed="2026-11-20T21:00:00+00:00",
               last_close=108.5, channel=None):
    return {
        "profile": {"security": {"sector": "Technology"}},
        "quote": {"ticker": ticker, "price": price, "as_of": as_of, "trade_date": as_of[:10], "source": "5m"},
        "patterns": {interval: {"ticker": ticker, "interval": interval, "last_close": last_close,
                                "patterns": patterns or [], "computed_at": as_of}},
        "channels": {interval: {"channel": channel}},
        "chart_market_times": {interval: analyzed},
        "pattern_evidence_refs": {interval: [dict(cohort_id=str(COHORT_ID), evidence_id=str(COHORT_ID),
                                                  evidence_type="FEATURE_SNAPSHOT", market_time=analyzed,
                                                  payload_sha256="a" * 64)]},
    }


def _snapshot(ticker, payload, cutoff):
    return build_portal_snapshot(
        cohort_id=COHORT_ID, provider_tier=ProviderTier.MASSIVE_ADVANCED, snapshot_type=TICKER_WORKSPACE_VERSION,
        snapshot_key=ticker, source_generation=1,
        source_manifest={"reference": {"ticker": ticker, "security_revision_id": f"revision-{ticker}"}},
        payload=payload, generated_at=cutoff,
    )


def _inputs(cutoff, tickers=("AAPL",), session=date(2026, 11, 23)):
    return SimpleNamespace(cohort_id=COHORT_ID, provider_tier=ProviderTier.MASSIVE_ADVANCED, source_generation=1,
                           source_manifest_sha256="b" * 64, cutoff=cutoff, session=session,
                           identity_continuity_sha256=None, history_scopes=(),
                           members=tuple({"ticker": ticker} for ticker in tickers))


@pytest.fixture(autouse=True)
def _switches(monkeypatch):
    for name in (live.LIVE_PRICE_SWITCH, live.FORMING_BAR_SWITCH, live.HOLD_SWITCH):
        monkeypatch.delenv(name, raising=False)
    import realtime.ticker_projection as projection
    monkeypatch.setattr(projection, "source_manifest_continuity_fields", lambda inputs: {})


def test_switch_defaults_live_on_forming_and_hold_off(monkeypatch):
    assert live.live_price_enabled() is True
    assert live.forming_bar_mode() == "OFF" and live.hold_mode() == "OFF"
    monkeypatch.setenv(live.LIVE_PRICE_SWITCH, "OFF")
    monkeypatch.setenv(live.FORMING_BAR_SWITCH, "record")
    monkeypatch.setenv(live.HOLD_SWITCH, "bogus")
    assert live.live_price_enabled() is False
    assert live.forming_bar_mode() == "RECORD"
    assert live.hold_mode() == "OFF"


def test_bars_between_follows_the_stored_bar_starts():
    friday_open = "2026-11-20T14:30:00+00:00"
    # 1d: Friday's bar to Monday 11:05 ET is one session ahead; Thanksgiving week skips the holiday.
    assert live.bars_between("1d", friday_open, "2026-11-23T16:04:59+00:00") == 1
    assert live.bars_between("1d", "2026-11-25T14:30:00+00:00", "2026-11-27T15:00:00+00:00") == 1
    assert live.bars_between("1d", friday_open, friday_open) == 0
    # 1wk / 1mo: the next week / month bar holds the price
    assert live.bars_between("1wk", "2026-11-16T14:30:00+00:00", "2026-11-23T16:00:00+00:00") == 1
    assert live.bars_between("1mo", "2026-10-01T13:30:00+00:00", "2026-11-23T16:00:00+00:00") == 1
    # 30m: the last Friday bar (20:30) to Monday's first bar is one bar; to 16:04:59 three
    assert live.bars_between("30m", "2026-11-20T20:30:00+00:00", "2026-11-23T14:34:59+00:00") == 1
    assert live.bars_between("30m", "2026-11-20T20:30:00+00:00", "2026-11-23T16:04:59+00:00") == 4
    assert live.bars_between("1h", "2026-11-23T14:30:00+00:00", "2026-11-23T20:59:59+00:00") == 6
    # an early close (Nov 27, 13:00 ET): 7 half-hour bars that day
    assert live.bars_between("30m", "2026-11-27T14:30:00+00:00", "2026-11-30T14:30:00+00:00") == 7


def test_live_levels_project_the_lines_to_the_bar_holding_the_price():
    pattern = _triangle()
    # 21 bars from 100 to 106: the support rises 0.3 per bar; Monday's daily bar is one bar ahead
    levels = live.live_levels(pattern, None, "1d", 111.0, "2026-11-23T16:05:00+00:00")
    assert levels["bars_ahead"] == 1
    assert levels["upper"] == 110.0 and levels["lower"] == pytest.approx(106.3)
    assert levels["position"] == "ABOVE" and levels["boundary_role"] == "resistance"
    assert levels["boundary_distance_pct"] == pytest.approx(-0.9, abs=0.01)
    assert levels["invalidation_distance_pct"] == pytest.approx(-5.41, abs=0.01)
    inside = live.live_levels(pattern, None, "1d", 108.0, "2026-11-23T16:05:00+00:00")
    assert inside["position"] == "INSIDE"
    below = live.live_levels(pattern, None, "1d", 104.0, "2026-11-23T16:05:00+00:00")
    assert below["position"] == "BELOW"
    # a quote at the analyzed bar's own end is that bar (no projection)
    assert live.live_levels(pattern, None, "1d", 108.0, "2026-11-20T21:00:00+00:00")["bars_ahead"] == 0


def test_hold_does_not_carry_retired_pattern_types():
    """Dec 5: a stored publication's head and shoulders / triple rows are not carried into the hold."""
    row = lambda ticker, kind: dict(ticker=ticker, interval="1d", last_close=1.0,
                                    pattern=dict(type=kind, start_time=1, end_time=2))
    payload = {"views": {"1d": {"results": [row("AAPL", "RISING_WEDGE"), row("DIS", "HEAD_AND_SHOULDERS")],
                                "held_results": [dict(row("MSFT", "TRIPLE_TOP"), watch=dict(status="FORMING"))]}},
               "pattern_hold": {"in_views": True}}
    items = live.hold_items_from_publication(payload, generated_at="2026-12-04T21:00:00+00:00", session="2026-12-04")
    assert [key.split("|")[0] for key in items["1d"]] == ["AAPL"]

def test_publication_rows_carry_the_live_price_and_off_is_byte_identical(monkeypatch):
    cutoff = datetime(2026, 11, 23, 16, 5, tzinfo=UTC)
    payload = _workspace("AAPL", price=348.76, as_of=cutoff.isoformat(), patterns=[_triangle()],
                         last_close=342.85)
    snapshots = [_snapshot("AAPL", payload, cutoff)]
    monkeypatch.setenv(live.LIVE_PRICE_SWITCH, "OFF")
    off = produce_realtime_pattern_watch_publication(_inputs(cutoff), snapshots)
    monkeypatch.delenv(live.LIVE_PRICE_SWITCH)
    on = produce_realtime_pattern_watch_publication(_inputs(cutoff), snapshots)
    row = on.payload["views"]["1d"]["results"][0]
    assert row["last_close"] == 342.85  # unchanged meaning: the analyzed close
    assert row["last_price"] == 348.76 and row["last_price_time"] == cutoff.isoformat()
    assert row["analyzed_through"] == "2026-11-20T21:00:00+00:00" and row["analyzed_session"] == "2026-11-20"
    assert row["live"]["bars_ahead"] == 1 and row["live"]["position"] == "ABOVE"
    stripped = {key: value for key, value in row.items() if key not in NEW_ROW_KEYS}
    assert stripped == off.payload["views"]["1d"]["results"][0]
    assert set(on.payload) == set(off.payload)  # no new top-level keys while forming and hold are OFF
    assert "pattern_hold" not in on.payload and "forming_views" not in on.payload


def test_projection_golden_fixture_off_parity_and_on_only_adds_row_keys(monkeypatch):
    from tests.realtime.test_ticker_vertical_slice import ticker_fixture, ticker_projection

    inputs, projection = ticker_fixture(), ticker_projection()
    monkeypatch.setenv(live.LIVE_PRICE_SWITCH, "OFF")
    off = produce_realtime_pattern_watch_publication(inputs, projection.snapshots)
    monkeypatch.setenv(live.LIVE_PRICE_SWITCH, "ON")
    on = produce_realtime_pattern_watch_publication(inputs, projection.snapshots)
    rows = [row for view in on.payload["views"].values() for row in view["results"]]
    # Dec 5: the fixture's patterns were head and shoulders / triple types, now retired, so it may have no rows; the
    # live-price keys are covered by the live_fields tests above and the parity below still holds.
    assert all("last_price" in row and "live" in row for row in rows)
    assert {interval: dict(view, results=[{k: v for k, v in row.items() if k not in NEW_ROW_KEYS}
                                          for row in view["results"]])
            for interval, view in on.payload["views"].items()} == off.payload["views"]
    assert projection.pattern_forming == {}  # the forming-bar side channel stays empty while OFF


def _bar(start, end, session, open_, high, low, close, volume=1000):
    return SimpleNamespace(revision=SimpleNamespace(
        bar_start=start, bar_end=end, session_date=session, open_price=Decimal(str(open_)), high_price=Decimal(str(high)),
        low_price=Decimal(str(low)), close_price=Decimal(str(close)), volume=Decimal(str(volume))))


def _daily_history(last_session=date(2026, 11, 20), count=120):
    import exchange_calendars

    calendar = exchange_calendars.get_calendar("XNYS")
    sessions = calendar.sessions_in_range("2025-11-01", str(last_session))[-count:]
    bars = []
    for index, session in enumerate(sessions):
        opened = calendar.session_open(session).to_pydatetime()
        closed = calendar.session_close(session).to_pydatetime()
        base = 100 + 5 * ((index % 10) - 5) / 5
        bars.append(_bar(opened, closed, session.date(), base, base + 1.5, base - 1.5, base + 0.5))
    return tuple(bars)


def test_forming_daily_and_weekly_bars_from_today_five_minute_bars():
    session = date(2026, 11, 25)  # Wednesday: Monday and Tuesday are this week's completed days
    opened = datetime(2026, 11, 25, 14, 30, tzinfo=UTC)
    five = tuple(_bar(opened + timedelta(minutes=5 * i), opened + timedelta(minutes=5 * i + 5), session,
                      101 + i, 103 + i, 100 + i, 102 + i) for i in range(6))
    later = _bar(opened + timedelta(minutes=30), opened + timedelta(minutes=35), session, 1, 999, 1, 1)
    bar = live.forming_daily_bar((*five, later), session=session, cutoff=opened + timedelta(minutes=30))
    assert (bar["open"], bar["high"], bar["low"], bar["close"]) == (101.0, 108.0, 100.0, 107.0)
    assert bar["intraday_bars"] == 6 and bar["opening_bar"] is True and bar["bar_start"] == opened
    daily = _daily_history(date(2026, 11, 24))
    frame, weekly = live.forming_frame("1wk", daily[:-2], daily, bar, session=session)
    assert weekly["daily_bars"] == 2  # Monday and Tuesday
    assert weekly["bar_start"] == daily[-2].revision.bar_start
    assert weekly["open"] == float(daily[-2].revision.open_price) and weekly["close"] == 107.0
    assert frame.index[-1] == pd.Timestamp(weekly["bar_start"])
    frame, day = live.forming_frame("1d", daily, daily, bar, session=session)
    assert len(frame) == len(daily) + 1 and frame["close"].iloc[-1] == 107.0 and day["daily_bars"] == 0
    # today's final daily bar already present: no developing bar
    final = (*daily, _bar(opened, opened + timedelta(hours=6, minutes=30), session, 1, 2, 1, 2))
    assert live.forming_frame("1d", final, final, bar, session=session) == (None, "FORMING_BAR_ALREADY_FINAL")


def test_forming_analysis_skips_tickers_with_an_action_today_and_never_raises():
    session = date(2026, 11, 23)
    actions = ({"action_type": "SPLIT", "effective_date": session},)
    result = live.forming_pattern_analysis(intervals={"1d": ()}, session=session, cutoff=datetime(2026, 11, 23, 16, tzinfo=UTC),
                                           five_minute=(), daily=(), actions=actions)
    assert result == {"1d": dict(status="UNAVAILABLE", reason="ACTION_EFFECTIVE_TODAY")}
    broken = live.forming_pattern_analysis(intervals={"1d": (object(),) * 60}, session=session,
                                           cutoff=datetime(2026, 11, 23, 16, tzinfo=UTC),
                                           five_minute=(_bar(datetime(2026, 11, 23, 14, 30, tzinfo=UTC),
                                                             datetime(2026, 11, 23, 14, 35, tzinfo=UTC), session,
                                                             1, 2, 1, 2),),
                                           daily=(), actions=())
    assert broken["1d"]["status"] == "UNAVAILABLE" and broken["1d"]["reason"].startswith("FORMING_BAR_ERROR:")


def test_detector_flag_true_would_drop_the_developing_bar():
    """The forming-bar analysis must pass `input_includes_forming_bar=False` on the extended frame: True drops the
    newest row, which would repeat the completed-bar answer."""
    from research.forming_patterns import detect_forming_patterns
    from equity.materialization import bars_to_frame

    daily = _daily_history()
    completed = bars_to_frame(tuple(fact.revision for fact in daily))
    extended = pd.concat([completed, pd.DataFrame({"open": [90.0], "high": [130.0], "low": [80.0], "close": [125.0],
                                                   "volume": [1.0]}, index=pd.DatetimeIndex([
                                                       datetime(2026, 11, 23, 14, 30, tzinfo=UTC)]))])
    assert detect_forming_patterns(extended, input_includes_forming_bar=True) == detect_forming_patterns(
        completed, input_includes_forming_bar=False)


def test_forming_comparison_counts_differences_per_interval():
    views = {"1d": {"results": [dict(ticker="AAPL", pattern=dict(type="RISING_WEDGE", readiness="FORMING")),
                                dict(ticker="DIS", pattern=dict(type="BEAR_FLAG", readiness="AT_EDGE"))]}}
    forming = {"AAPL": {"1d": dict(status="FORMING_BAR", patterns=[dict(type="RISING_WEDGE", readiness="AT_EDGE"),
                                                                   dict(type="BULL_FLAG", readiness="FORMING")])},
               "DIS": {"1d": dict(status="UNAVAILABLE", reason="NO_SESSION_BARS_YET")}}
    summary = live.forming_comparison(views, forming)["1d"]
    assert summary == dict(tickers=1, completed=1, forming=2, same_type=1, readiness_changed=1, added=1, dropped=0,
                           unavailable={"NO_SESSION_BARS_YET": 1})


def test_forming_on_publishes_a_separate_view_and_record_only_logs(monkeypatch, caplog):
    cutoff = datetime(2026, 11, 23, 16, 5, tzinfo=UTC)
    payload = _workspace("AAPL", price=348.76, as_of=cutoff.isoformat(), patterns=[_triangle()])
    snapshots = [_snapshot("AAPL", payload, cutoff)]
    forming = {"AAPL": {"1d": dict(status="FORMING_BAR", last_close=348.76, patterns=[_triangle(
        end="2026-11-23T14:30:00+00:00")], forming_bar=dict(as_of=cutoff.isoformat(), bar_start="2026-11-23T14:30:00+00:00"))}}
    baseline = produce_realtime_pattern_watch_publication(_inputs(cutoff), snapshots)
    monkeypatch.setenv(live.FORMING_BAR_SWITCH, "RECORD")
    with caplog.at_level("INFO", logger="realtime.pattern_watch_live"):
        recorded = produce_realtime_pattern_watch_publication(_inputs(cutoff), snapshots, forming=forming)
    assert recorded.payload == baseline.payload
    assert any("PATTERN_WATCH_FORMING_RECORD" in message for message in caplog.messages)
    monkeypatch.setenv(live.FORMING_BAR_SWITCH, "ON")
    published = produce_realtime_pattern_watch_publication(_inputs(cutoff), snapshots, forming=forming)
    assert published.payload["views"] == baseline.payload["views"]
    view = published.payload["forming_views"]["1d"]
    assert view["results"][0]["analysis"] == "FORMING_BAR"
    assert view["results"][0]["analyzed_session"] == "2026-11-23"
    assert view["results"][0]["live"]["bars_ahead"] == 0


# ------------------------------------------------------------------------------------------------------------- hold

def _publish(cutoff, workspaces, *, source=None, session=None, mode="ON"):
    import os

    os.environ[live.HOLD_SWITCH] = mode
    try:
        snapshots = [_snapshot(ticker, payload, cutoff) for ticker, payload in workspaces.items()]
        return produce_realtime_pattern_watch_publication(
            _inputs(cutoff, tuple(workspaces), session or cutoff.date()), snapshots, hold_source=source)
    finally:
        os.environ.pop(live.HOLD_SWITCH, None)


def _chain(publication, cutoff):
    return dict(source="CHAIN", items=live.seed_hold_items([dict(payload=publication.payload,
                                                                 generated_at=cutoff.isoformat(),
                                                                 session=str(cutoff.date()))]), snapshot_id="x")


def test_hold_keeps_a_pattern_listed_with_sticky_status_then_drops_it():
    monday = datetime(2026, 11, 23, 16, 0, tzinfo=UTC)
    detected = _workspace("AAPL", price=108.0, as_of=monday.isoformat(), patterns=[_triangle()])
    first = _publish(monday, {"AAPL": detected}, source=dict(source="NONE", items={}))
    row = first.payload["views"]["1d"]["results"][0]
    assert row["watch"]["status"] == "FORMING" and row["watch"]["first_seen_session"] == "2026-11-23"
    assert first.payload["pattern_hold"]["in_views"] is True and "views" not in first.payload["pattern_hold"]
    # 16:05: the pattern is gone from the detection and the price is above the projected resistance
    t2 = monday + timedelta(minutes=5)
    gone = _workspace("AAPL", price=111.0, as_of=t2.isoformat())
    second = _publish(t2, {"AAPL": gone}, source=_chain(first, monday))
    held = second.payload["views"]["1d"]["held_results"][0]
    assert held["watch"]["status"] == "BREAKOUT_UP" and held["watch"]["detected"] is False
    assert held["watch"]["cross"] == dict(side="UP", at=t2.isoformat(), after=monday.isoformat(), price=111.0,
                                          level=110.0)
    assert held["last_price"] == 111.0 and held["channel"] is None
    assert second.payload["views"]["1d"]["results"] == []
    # 16:10: back inside, the crossing stays (sticky); then below the invalidation level: INVALIDATED
    t3 = t2 + timedelta(minutes=5)
    third = _publish(t3, {"AAPL": _workspace("AAPL", price=108.0, as_of=t3.isoformat())}, source=_chain(second, t2))
    assert third.payload["views"]["1d"]["held_results"][0]["watch"]["status"] == "BREAKOUT_UP"
    t4 = t3 + timedelta(minutes=5)
    fourth = _publish(t4, {"AAPL": _workspace("AAPL", price=104.0, as_of=t4.isoformat())}, source=_chain(third, t3))
    watch = fourth.payload["views"]["1d"]["held_results"][0]["watch"]
    assert watch["status"] == "INVALIDATED" and watch["invalidated"]["level"] == 105.0
    assert watch["cross"]["side"] == "UP"  # the first crossing is kept
    # two sessions later it is still listed (Wednesday), on the third it is gone (Thursday)
    wednesday = datetime(2026, 11, 25, 15, 0, tzinfo=UTC)
    fifth = _publish(wednesday, {"AAPL": _workspace("AAPL", price=104.0, as_of=wednesday.isoformat())},
                     source=_chain(fourth, t4))
    assert fifth.payload["views"]["1d"]["held_results"][0]["watch"]["sessions_since_detected"] == 2
    friday = datetime(2026, 11, 27, 15, 0, tzinfo=UTC)
    sixth = _publish(friday, {"AAPL": _workspace("AAPL", price=104.0, as_of=friday.isoformat())},
                     source=_chain(fifth, wednesday))
    assert sixth.payload["views"]["1d"]["held_results"] == []


def test_hold_expires_an_unbroken_pattern_in_its_last_session_and_past_the_apex():
    monday = datetime(2026, 11, 23, 16, 0, tzinfo=UTC)
    first = _publish(monday, {"AAPL": _workspace("AAPL", price=108.0, as_of=monday.isoformat(),
                                                 patterns=[_triangle(apex=30.0)])}, source=dict(source="NONE", items={}))
    tuesday = datetime(2026, 11, 24, 16, 0, tzinfo=UTC)
    second = _publish(tuesday, {"AAPL": _workspace("AAPL", price=108.0, as_of=tuesday.isoformat())},
                      source=_chain(first, monday))
    watch = second.payload["views"]["1d"]["held_results"][0]["watch"]
    assert (watch["status"], watch["sessions_since_detected"]) == ("FORMING", 1)
    wednesday = datetime(2026, 11, 25, 16, 0, tzinfo=UTC)
    third = _publish(wednesday, {"AAPL": _workspace("AAPL", price=108.5, as_of=wednesday.isoformat())},
                     source=_chain(second, tuesday))
    watch = third.payload["views"]["1d"]["held_results"][0]["watch"]
    assert (watch["status"], watch["expired_reason"]) == ("EXPIRED", "HOLD_ENDED")
    # converging lines past their apex: no crossing is read from them
    early = _publish(monday, {"AAPL": _workspace("AAPL", price=108.0, as_of=monday.isoformat(),
                                                 patterns=[_triangle(apex=0.5)])}, source=dict(source="NONE", items={}))
    later = _publish(tuesday, {"AAPL": _workspace("AAPL", price=150.0, as_of=tuesday.isoformat())},
                     source=_chain(early, monday))
    watch = later.payload["views"]["1d"]["held_results"][0]["watch"]
    assert (watch["status"], watch["expired_reason"], watch["cross"]) == ("EXPIRED", "APEX_PASSED", None)


def test_hold_record_keeps_views_unchanged_and_carries_state_separately():
    monday = datetime(2026, 11, 23, 16, 0, tzinfo=UTC)
    workspace = {"AAPL": _workspace("AAPL", price=108.0, as_of=monday.isoformat(), patterns=[_triangle()])}
    baseline = _publish(monday, workspace, mode="OFF")
    recorded = _publish(monday, workspace, source=dict(source="NONE", items={}), mode="RECORD")
    assert recorded.payload["views"] == baseline.payload["views"]
    state = recorded.payload["pattern_hold"]
    assert state["in_views"] is False and set(state["views"]["1d"]["watch"]) == {"AAPL|ASCENDING_TRIANGLE"}
    t2 = monday + timedelta(minutes=5)
    later = _publish(t2, {"AAPL": _workspace("AAPL", price=111.0, as_of=t2.isoformat())},
                     source=_chain(recorded, monday), mode="RECORD")
    assert "held_results" not in later.payload["views"]["1d"]
    assert later.payload["pattern_hold"]["views"]["1d"]["held"][0]["watch"]["cross"]["side"] == "UP"


def test_seed_merges_earlier_closes_keeping_the_first_sighting():
    pattern = _triangle()
    close18 = dict(views={"1d": {"results": [dict(ticker="AAPL", interval="1d", last_close=1, pattern=pattern)]}})
    close19 = dict(views={"1d": {"results": [dict(ticker="AAPL", interval="1d", last_close=2, pattern=pattern)]}})
    items = live.seed_hold_items([
        dict(payload=close18, generated_at="2026-11-18T21:00:00+00:00", session="2026-11-18"),
        dict(payload=close19, generated_at="2026-11-19T21:00:00+00:00", session="2026-11-19"),
    ])
    row, watch = items["1d"]["AAPL|ASCENDING_TRIANGLE"]
    assert row["last_close"] == 2
    assert watch["first_seen_session"] == "2026-11-18" and watch["last_detected_session"] == "2026-11-19"


class _Cursor:
    """Catalog rows by query, bodies by snapshot id."""

    def __init__(self, newest, bodies, closes=(), fail=False):
        self.newest, self.bodies, self.closes, self.fail, self.sql = list(newest), bodies, list(closes), fail, []
        self._last, self._params = None, None

    def execute(self, sql, params=None):
        self.sql.append(sql)
        if self.fail and "FROM catalog" in sql:
            raise RuntimeError("statement timeout")
        self._last, self._params = sql, params

    def fetchone(self):
        if self._last.startswith("SHOW"):
            return {"statement_timeout": "0"}
        return self.bodies.get(self._params[0])

    def fetchall(self):
        return self.closes if "SESSION_CLOSE" in self._last else self.newest


def test_load_hold_source_chain_seed_reconstruction_and_failure():
    inputs = _inputs(datetime(2026, 11, 23, 14, 35, tzinfo=UTC))
    pattern = _triangle()
    views = {"1d": {"results": [dict(ticker="AAPL", interval="1d", last_close=1, pattern=pattern,
                                      watch=dict(live._new_watch("2026-11-20T21:00:00+00:00", "2026-11-20"),
                                                 status="FORMING", detected=True))]}}
    newest = [dict(snapshot_id="s1", session_date=date(2026, 11, 20), generated_at=datetime(2026, 11, 20, 21, tzinfo=UTC))]
    bodies = {"s1": dict(views=views, pattern_hold=dict(policy=live.HOLD_POLICY, in_views=True), reconstruction=False)}
    relations = dict(snapshot_relation="body", identity_relation="catalog", snapshot_type="PATTERN_WATCH_V1")
    cursor = _Cursor(newest, bodies)
    source = live.load_hold_source_cursor(cursor, inputs, **relations)
    assert source["source"] == "CHAIN" and "AAPL|ASCENDING_TRIANGLE" in source["items"]["1d"]
    assert any("RELEASE SAVEPOINT" in sql for sql in cursor.sql)
    assert not any("payload" in sql and "FROM catalog" in sql for sql in cursor.sql)  # the choice reads no body
    # no hold state on the newest: seeded from the earlier closes (first sighting kept)
    plain = dict(views={"1d": {"results": [dict(views["1d"]["results"][0], watch=None)]}}, pattern_hold=None,
                 reconstruction=False)
    closes = [dict(snapshot_id="s0", session_date=date(2026, 11, 19), generated_at=datetime(2026, 11, 19, 21, tzinfo=UTC))]
    close_body = dict(views={"1d": {"results": [dict(ticker="AAPL", interval="1d", last_close=1, pattern=pattern)]}},
                      pattern_hold=None, reconstruction=False)
    seeded = live.load_hold_source_cursor(_Cursor(newest, {"s1": plain, "s0": close_body}, closes), inputs, **relations)
    assert seeded["source"] == "SEED"
    assert seeded["items"]["1d"]["AAPL|ASCENDING_TRIANGLE"][1]["first_seen_session"] == "2026-11-19"
    # a research reconstruction is skipped for the next candidate
    two = [dict(snapshot_id="r1", session_date=date(2026, 11, 18), generated_at=datetime(2026, 11, 22, 12, tzinfo=UTC)),
           *newest]
    skipped = live.load_hold_source_cursor(_Cursor(two, {**bodies, "r1": dict(bodies["s1"], reconstruction=True)}),
                                           inputs, **relations)
    assert skipped["snapshot_id"] == "s1" and skipped["source"] == "CHAIN"
    failing = _Cursor(newest, bodies, fail=True)
    failed = live.load_hold_source_cursor(failing, inputs, **relations)
    assert failed["source"] == "UNAVAILABLE" and failed["items"] == {}
    assert any("ROLLBACK TO SAVEPOINT" in sql for sql in failing.sql)


def test_projection_records_the_forming_bar_in_session_without_touching_the_workspace(monkeypatch):
    """The partial-session projection (the advanced 5m prefix fixture): RECORD fills the in-process side channel for
    1d / 1wk / 1mo and leaves every stored workspace byte-identical."""
    import tests.realtime.test_ticker_vertical_slice as slice_tests

    captured = []
    original = slice_tests.project_realtime_ticker_workspace

    def capture(*args, **kwargs):
        captured.append(original(*args, **kwargs))
        return captured[-1]

    monkeypatch.setattr(slice_tests, "project_realtime_ticker_workspace", capture)
    slice_tests.test_advanced_projection_retains_a_complete_five_minute_prefix()
    monkeypatch.setenv(live.FORMING_BAR_SWITCH, "RECORD")
    slice_tests.test_advanced_projection_retains_a_complete_five_minute_prefix()
    off, recorded = captured
    assert off.pattern_forming == {}
    assert [snapshot.payload for snapshot in recorded.snapshots] == [snapshot.payload for snapshot in off.snapshots]
    frames = recorded.pattern_forming["SPY"]
    assert set(frames) <= set(live.FORMING_INTERVALS) and frames
    assert all(value["status"] in {"FORMING_BAR", "UNAVAILABLE"} for value in frames.values())
    daily = frames.get("1d")
    if daily and daily["status"] == "FORMING_BAR":
        assert daily["forming_bar"]["intraday_bars"] > 0


def test_reader_adds_the_live_price_to_cross_frame_and_pattern_reads(monkeypatch):
    from realtime.ticker_repository import RealtimeTickerWorkspaceRepository

    cutoff = datetime(2026, 11, 23, 16, 5, tzinfo=UTC)
    payload = _workspace("AAPL", price=348.76, as_of=cutoff.isoformat(), patterns=[_triangle()])
    payload.update(
        ticker="AAPL", _chart_source={"provider_tier": "MASSIVE_ADVANCED", "instrument_id": 1},
        cross_patterns=dict(interval="all", results=[dict(ticker="AAPL", sector="Technology", interval="1d",
                                                          last_close=108.5, pattern=_triangle(), channel=None)],
                            missing_intervals=[]),
    )

    @contextmanager
    def cursor():
        yield object()

    repository = RealtimeTickerWorkspaceRepository(cursor)
    monkeypatch.setattr(repository, "_snapshot", lambda *args, **kwargs: payload)
    import realtime.ticker_repository as module
    monkeypatch.setattr(module, "_read_availability", lambda *args, **kwargs: {"status": "READY"})
    cross = repository.read("AAPL", "cross_patterns", available_by=cutoff, cohort_id=COHORT_ID)
    assert cross["results"][0]["last_price"] == 348.76 and cross["results"][0]["live"]["position"] == "ABOVE"
    assert "last_price" not in payload["cross_patterns"]["results"][0]  # the cached payload is not mutated
    patterns = repository.read("AAPL", "patterns", available_by=cutoff, cohort_id=COHORT_ID, interval="1d")
    assert patterns["last_close"] == 108.5 and patterns["last_price"] == 348.76
    assert patterns["analyzed_session"] == "2026-11-20" and "live" not in patterns
    assert "last_price" not in payload["patterns"]["1d"]


def test_hold_keeps_an_unavailable_members_patterns_waiting_not_held():
    monday = datetime(2026, 11, 23, 16, 0, tzinfo=UTC)
    first = _publish(monday, {"AAPL": _workspace("AAPL", price=108.0, as_of=monday.isoformat(), patterns=[_triangle()]),
                              "MSFT": _workspace("MSFT", price=50.0, as_of=monday.isoformat())},
                     source=dict(source="NONE", items={}))
    t2 = monday + timedelta(minutes=5)
    # AAPL has no workspace this window: listed unavailable, its pattern waits (not shown as held)
    snapshots = [_snapshot("MSFT", _workspace("MSFT", price=50.0, as_of=t2.isoformat()), t2)]
    import os
    os.environ[live.HOLD_SWITCH] = "ON"
    try:
        second = produce_realtime_pattern_watch_publication(_inputs(t2, ("AAPL", "MSFT")), snapshots,
                                                            hold_source=_chain(first, monday))
    finally:
        os.environ.pop(live.HOLD_SWITCH, None)
    assert second.payload["views"]["1d"]["unavailable_tickers"] == ["AAPL"]
    assert second.payload["views"]["1d"]["held_results"] == []
    assert second.payload["pattern_hold"]["waiting"]["1d"][0]["ticker"] == "AAPL"
    t3 = t2 + timedelta(minutes=5)
    third = _publish(t3, {"AAPL": _workspace("AAPL", price=108.0, as_of=t3.isoformat(), patterns=[_triangle()]),
                          "MSFT": _workspace("MSFT", price=50.0, as_of=t3.isoformat())}, source=_chain(second, t2))
    watch = third.payload["views"]["1d"]["results"][0]["watch"]
    assert watch["first_seen_at"] == monday.isoformat() and watch["status"] == "FORMING"


def test_a_failure_in_the_display_layer_never_fails_the_publication(monkeypatch):
    cutoff = datetime(2026, 11, 23, 16, 5, tzinfo=UTC)
    snapshots = [_snapshot("AAPL", _workspace("AAPL", price=348.76, as_of=cutoff.isoformat(), patterns=[_triangle()]),
                           cutoff)]
    monkeypatch.setenv(live.LIVE_PRICE_SWITCH, "OFF")
    baseline = produce_realtime_pattern_watch_publication(_inputs(cutoff), snapshots)
    monkeypatch.delenv(live.LIVE_PRICE_SWITCH)
    monkeypatch.setenv(live.HOLD_SWITCH, "ON")

    def broken(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(live, "eastern_date", broken)
    monkeypatch.setattr(live, "apply_hold", broken)
    published = produce_realtime_pattern_watch_publication(_inputs(cutoff), snapshots,
                                                           hold_source=dict(source="NONE", items={}))
    assert published.payload == baseline.payload


def test_a_new_detection_beyond_its_line_records_the_crossing_after_the_analyzed_bar():
    monday = datetime(2026, 11, 23, 14, 35, tzinfo=UTC)
    first = _publish(monday, {"AAPL": _workspace("AAPL", price=111.0, as_of=monday.isoformat(), patterns=[_triangle()])},
                     source=dict(source="NONE", items={}))
    watch = first.payload["views"]["1d"]["results"][0]["watch"]
    assert watch["status"] == "BREAKOUT_UP" and watch["detected"] is True
    assert watch["cross"]["after"] == "2026-11-20T21:00:00+00:00" and watch["cross"]["at"] == monday.isoformat()
