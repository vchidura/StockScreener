"""G102 R80 (Nov 22): what the schedule and session-length code returns for the early-close day Nov 27 2026.

The session closes at 13:00 New York (18:00 UTC): 210 minutes, 42 five-minute windows. These tests pin the values the
review computed with the real functions (no database, no provider), beside the regular day Nov 25, so a change that
brings back a fixed 21:00 UTC / 390 minutes / 78 windows assumption fails here.
"""
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import pandas as pd
import pytest

from options.calendar import OptionExchangeCalendar

UTC = timezone.utc
EARLY, REGULAR, FOLLOWING = date(2026, 11, 27), date(2026, 11, 25), date(2026, 11, 30)
CALENDAR = OptionExchangeCalendar("XNYS")


def _at(day, hour, minute=0, second=0):
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=UTC)


def test_the_calendar_knows_the_early_close_and_the_holiday_before_it():
    assert CALENDAR.session_open(EARLY) == _at(EARLY, 14, 30)
    assert CALENDAR.session_close(EARLY) == _at(EARLY, 18)
    assert CALENDAR.session_close(date(2026, 12, 24)) == datetime(2026, 12, 24, 18, tzinfo=UTC)
    assert CALENDAR.next_session_date(REGULAR) == EARLY  # Nov 26 is Thanksgiving
    assert CALENDAR.next_session_date(EARLY) == FOLLOWING
    assert CALENDAR.expiration_cutoff(EARLY) == _at(EARLY, 18)
    assert CALENDAR.latest_completed_session(_at(EARLY, 18, 0, 1)) == EARLY
    assert CALENDAR.latest_completed_minute_start(_at(EARLY, 19)) == _at(EARLY, 17, 59)


def test_equity_and_decision_windows_end_at_the_early_close():
    from realtime.advanced_realtime_session_scheduler import build_advanced_session_windows
    from realtime.session_windows import advanced_session_windows

    windows = advanced_session_windows(EARLY, finality_delay_seconds=30, completion_budget_seconds=300,
                                       serving_lag_seconds=30)
    assert len(windows) == 42
    assert windows[0].cutoff == _at(EARLY, 14, 35) and windows[-1].cutoff == _at(EARLY, 18)
    assert windows[-1].deadline == _at(EARLY, 18, 5, 30)
    assert len(advanced_session_windows(REGULAR, finality_delay_seconds=30, completion_budget_seconds=300,
                                        serving_lag_seconds=30)) == 78
    decisions = build_advanced_session_windows(EARLY)
    assert len(decisions) == 42 and decisions[-1].key == "advanced-5m-20261127T180000Z"
    assert decisions[-1].latest_options_cutoff > _at(EARLY, 18)


def test_the_equity_lifecycle_drains_and_goes_idle_after_the_early_close():
    from realtime.advanced_equity_lifecycle import AdvancedEquityLifecyclePhase as Phase
    from realtime.advanced_equity_lifecycle import AdvancedEquityLifecyclePlanner

    def plan(now):
        return AdvancedEquityLifecyclePlanner(clock=lambda: now).plan(
            drain_seconds=600, finality_delay_seconds=30, completion_budget_seconds=300)

    assert plan(_at(EARLY, 17, 59, 59)).phase is Phase.MARKET_HOURS
    draining = plan(_at(EARLY, 18))
    assert draining.phase is Phase.DRAINING and draining.session_close == _at(EARLY, 18)
    assert draining.preparation_session_date == FOLLOWING
    idle = plan(_at(EARLY, 18, 10, 1))
    assert idle.phase is Phase.IDLE and idle.target_session_date == FOLLOWING
    assert plan(_at(REGULAR, 18, 10, 1)).phase is Phase.MARKET_HOURS


def test_session_bound_roles_sleep_45_minutes_after_the_early_close():
    from realtime.advanced_session_schedule import session_wake_window

    assert session_wake_window(_at(EARLY, 15), CALENDAR) == (_at(EARLY, 14, 10), _at(EARLY, 18, 45))
    assert session_wake_window(_at(EARLY, 18, 46), CALENDAR) == (_at(FOLLOWING, 14, 10), _at(FOLLOWING, 21, 45))
    assert session_wake_window(_at(REGULAR, 21, 46), CALENDAR) == (_at(EARLY, 14, 10), _at(EARLY, 18, 45))


def test_history_expectations_follow_the_session_length():
    from realtime.equity_history import equity_history_coordinates
    from realtime.equity_intraday_history import _last_sessions, _session_bar_count
    from realtime.equity_portal_history import build_realtime_equity_portal_history_plan
    from realtime.session_close_coverage import five_minute_session

    counts = {interval: len(equity_history_coordinates(CALENDAR, interval, EARLY))
              for interval in ("1m", "5m", "15m", "30m", "1h", "1d")}
    assert counts == {"1m": 210, "5m": 42, "15m": 14, "30m": 7, "1h": 4, "1d": 1}
    assert equity_history_coordinates(CALENDAR, "1h", EARLY)[-1] == (_at(EARLY, 17, 30), _at(EARLY, 18))
    assert equity_history_coordinates(CALENDAR, "1d", EARLY) == ((_at(EARLY, 14, 30), _at(EARLY, 18)),)
    assert five_minute_session(EARLY).closed_at == _at(EARLY, 18)
    # the session after the early close expects the short day's bars, not 390 / 78 of them
    regular = dict(((i, b), c) for i, b, c in build_realtime_equity_portal_history_plan(REGULAR).expected_counts_per_ticker)
    after = dict(((i, b), c) for i, b, c in build_realtime_equity_portal_history_plan(FOLLOWING).expected_counts_per_ticker)
    assert after[("1m", "RAW_UNADJUSTED")] == regular[("1m", "RAW_UNADJUSTED")] - 180
    assert after[("5m", "RAW_UNADJUSTED")] == regular[("5m", "RAW_UNADJUSTED")] - 36
    assert after[("1h", "RAW_UNADJUSTED")] == regular[("1h", "RAW_UNADJUSTED")] - 3
    assert _session_bar_count(_last_sessions(FOLLOWING, 2), "1m") == 390 + 210
    assert _session_bar_count(_last_sessions(EARLY, 1), "5m") == 42


def test_provider_and_stream_bars_after_the_early_close_are_left_out():
    from equity.domain import BarAvailabilityMode
    from equity.polygon import normalize_native_bars
    from equity.stream import normalize_stream_minute

    start = _at(EARLY, 9)  # 04:00 New York: pre-market, regular and post-market minutes
    rows = [{"t": int((start + timedelta(minutes=index)).timestamp() * 1000), "o": 10, "h": 11, "l": 9, "c": 10,
             "v": 100, "vw": 10, "n": 5} for index in range(16 * 60)]
    kept = normalize_native_bars(uuid4(), "TEST", "1m", rows, observed_at=_at(FOLLOWING, 12), adjusted=False,
                                 availability_mode=BarAvailabilityMode.HISTORICAL_RECONSTRUCTED)
    assert len(kept) == 210 and kept[0].bar_start == _at(EARLY, 14, 30) and kept[-1].bar_end == _at(EARLY, 18)
    (daily,) = normalize_native_bars(uuid4(), "TEST", "1d", [{"t": int(_at(EARLY, 5).timestamp() * 1000), "o": 10,
                                                               "h": 11, "l": 9, "c": 10, "v": 100}],
                                     observed_at=_at(FOLLOWING, 12), adjusted=True,
                                     availability_mode=BarAvailabilityMode.HISTORICAL_RECONSTRUCTED)
    assert (daily.bar_start, daily.bar_end) == (_at(EARLY, 14, 30), _at(EARLY, 18))

    def minute(hour, minute_of_hour):
        begins = _at(EARLY, hour, minute_of_hour)
        message = {"sym": "TEST", "s": int(begins.timestamp() * 1000), "o": 10, "h": 11, "l": 9, "c": 10, "v": 100}
        return normalize_stream_minute(uuid4(), message, observed_at=begins + timedelta(minutes=2))

    assert minute(17, 59) is not None
    assert minute(18, 0) is None and minute(19, 30) is None


def test_options_stops_and_the_close_snapshot_follow_the_early_close():
    from realtime.advanced_options_f0dte import entry_time_bounds
    from realtime.advanced_options_pkg_horizon import expiry_close
    from realtime.option_breadth_daily import SessionStillOpen, require_closed_session, snapshot_allowed_at

    assert snapshot_allowed_at(EARLY) == _at(EARLY, 18, 20)
    with pytest.raises(SessionStillOpen):
        require_closed_session(EARLY, now=_at(EARLY, 18, 19))
    assert require_closed_session(EARLY, now=_at(EARLY, 18, 20)) == _at(EARLY, 18, 20)
    assert expiry_close(EARLY) == _at(EARLY, 18)
    first, last = entry_time_bounds(CALENDAR.session_open(EARLY), CALENDAR.session_close(EARLY))
    assert first < last <= _at(EARLY, 18)


def test_the_window_sweep_settles_105_minutes_after_the_early_close():
    from realtime.window_sweep import StaleWindow, plan_sweep

    window = StaleWindow("w", "E:2026-11-27T17:00", "PENDING", EARLY, _at(EARLY, 17), _at(EARLY, 17, 5), None, 1)
    assert not plan_sweep([window], now=_at(EARLY, 19, 44), calendar=CALENDAR).eligible
    assert plan_sweep([window], now=_at(EARLY, 19, 46), calendar=CALENDAR).eligible


def test_daily_products_attach_to_the_1800_close_release():
    from realtime.daily_products import closes_session

    assert closes_session({"session_date": EARLY, "cutoff": _at(EARLY, 18)}, EARLY)
    assert not closes_session({"session_date": EARLY, "cutoff": _at(EARLY, 17, 55)}, EARLY)
    assert not closes_session({"session_date": REGULAR, "cutoff": _at(REGULAR, 18)}, REGULAR)


def _research_bars(sessions, interval):
    seconds = {"30m": 1800, "1h": 3600}.get(interval)
    rows = []
    for day in sessions:
        opened, closed = CALENDAR.session_open(day), CALENDAR.session_close(day)
        spans, cursor = [], opened
        while seconds is not None and cursor + timedelta(seconds=seconds) <= closed:
            spans.append((cursor, cursor + timedelta(seconds=seconds)))
            cursor += timedelta(seconds=seconds)
        for start, end in spans or [(opened, closed)]:
            rows.append(dict(
                security_id="S", source_id=f"{interval}-{len(rows)}", revision="1", start=start.isoformat(),
                market_at=end.isoformat(), available_at=end.isoformat(), received_at=end.isoformat(),
                interval=interval, completed=True, adjustment_id="RAW", segment_id="S:raw", open=10.0, high=11.0,
                low=9.0, close=10.0, volume=1000.0 + len(rows), vwap=10.0))
    return rows


def test_stock_alert_history_stays_continuous_across_the_early_close():
    """The research contract accepts the short day's bars (a 14:30-18:00 daily bar, 7 thirty-minute and 3 full hourly
    bars) and the next session continues the same history: no warm-up restart (R66). Volume ratios compare a slot only
    with sessions of the same length, so they are unavailable on the short day itself and unaffected after it."""
    from research.equity_models.data import ResearchData

    sessions = list(CALENDAR.trailing_sessions_before(date(2026, 12, 2), 30))
    data = ResearchData(dict(
        schema="equity_research_dataset_v1", availability_mode="OBSERVED",
        bars=_research_bars(sessions, "30m") + _research_bars(sessions, "1h") + _research_bars(sessions, "1d")))
    known = pd.Timestamp(datetime(2026, 12, 1, 21, tzinfo=UTC))
    for interval, on_early in (("30m", 7), ("1h", 3), ("1d", 1)):
        frame = data.history("S", interval, known)
        assert frame.session.nunique() == 30, interval  # the tail was never cut at Nov 27 or Nov 30
        assert int((frame.session == "2026-11-27").sum()) == on_early
    thirty = data.history("S", "30m", known)
    assert thirty[thirty.session == "2026-11-27"].slot_rvol.isna().all()
    assert thirty[thirty.session == "2026-11-30"].slot_rvol.notna().all()

    late = _research_bars([EARLY], "1d")[0]
    late["market_at"] = late["available_at"] = late["received_at"] = _at(EARLY, 21).isoformat()
    with pytest.raises(ValueError, match="exact RTH session"):
        ResearchData(dict(schema="equity_research_dataset_v1", availability_mode="OBSERVED", bars=[late]))


def test_same_day_expiry_time_counts_to_the_early_close():
    """Details and the every-session comparison with the old rule: test_early_close_r80_expiry_close.py."""
    from realtime.advanced_options_projection import _time_to_expiration_years
    from realtime.option_alert_valuation import time_to_expiration_years

    five_minutes = 300 / (365.0 * 86400.0)
    now = _at(EARLY, 17, 55)
    assert _time_to_expiration_years(EARLY, now) == pytest.approx(five_minutes)
    assert time_to_expiration_years(EARLY, now) == pytest.approx(five_minutes)
