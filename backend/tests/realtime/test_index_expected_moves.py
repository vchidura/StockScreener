"""Dec 5 2026 (user): SPY / QQQ options-implied expected moves (`index_expected_moves`)."""
from datetime import date, datetime, timedelta, timezone

from realtime import index_expected_moves as moves

UTC = timezone.utc


def _bar(day: date, close: float, high=None, low=None):
    start = datetime(day.year, day.month, day.day, 14, 30, tzinfo=UTC)
    return dict(time=int(start.timestamp()), open=close, high=high or close + 1, low=low or close - 1, close=close)


def _row(session, expiry, kind, strike, bid, ask, observed="2026-11-27T17:56:00+00:00"):
    return dict(session_date=session, expiration_date=expiry, contract_type=kind, strike_price=strike, bid=bid, ask=ask,
                quote_at=datetime.fromisoformat(observed), observed_at=datetime.fromisoformat(observed))


def test_next_period_sessions_follow_the_exchange_calendar():
    # Thanksgiving week: Wed Nov 25 -> next session Fri Nov 27 (the 26th is closed).
    assert moves.period_sessions(date(2026, 11, 25), "daily") == (date(2026, 11, 27),)
    # The week after Fri Nov 27 is Nov 30 - Dec 4.
    week = moves.period_sessions(date(2026, 11, 27), "weekly")
    assert week[0] == date(2026, 11, 30) and week[-1] == date(2026, 12, 4) and len(week) == 5
    # The month after November: Dec 1 - Dec 31.
    month = moves.period_sessions(date(2026, 11, 30), "monthly")
    assert month[0] == date(2026, 12, 1) and month[-1] == date(2026, 12, 31)


def test_anchors_are_the_last_session_of_each_ended_period():
    sessions = [date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 27),
                date(2026, 11, 30), date(2026, 12, 1)]
    assert moves.anchors(sessions, "weekly", date(2026, 12, 1)) == [date(2026, 11, 27)]
    assert moves.anchors(sessions, "monthly", date(2026, 12, 1)) == [date(2026, 11, 30)]
    assert moves.anchors(sessions, "daily", date(2026, 12, 1)) == sessions


def test_expiry_is_the_periods_last_session_else_the_latest_inside_it():
    week = (date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3), date(2026, 12, 4))
    assert moves.pick_expiry({date(2026, 12, 3), date(2026, 12, 4), date(2026, 12, 11)}, week) == date(2026, 12, 4)
    assert moves.pick_expiry({date(2026, 12, 2), date(2026, 12, 3), date(2026, 12, 11)}, week) == date(2026, 12, 3)
    assert moves.pick_expiry({date(2026, 12, 11)}, week) is None


def test_straddle_takes_the_strike_nearest_the_close_quoted_on_both_sides():
    session, expiry = date(2026, 11, 27), date(2026, 12, 4)
    rows = [
        _row(session, expiry, "call", 728, 8.60, 8.66), _row(session, expiry, "put", 728, 9.30, 9.38),
        _row(session, expiry, "call", 727, 9.19, 9.24),  # no put at 727: not a straddle
        _row(session, expiry, "call", 729, 8.04, 8.10), _row(session, expiry, "put", 729, 0, 9.83),  # no bid
    ]
    found = moves.straddle(rows, 727.4)
    assert found["strike"] == 728 and found["move"] == round(8.63 + 9.34, 4) and found["wide"] is False


def test_bands_center_on_the_anchor_close_and_report_the_outcome():
    days = [date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2),
            date(2026, 12, 3), date(2026, 12, 4)]
    bars = [_bar(day, 728.0) for day in days[:2]] + [_bar(day, 735.0, high=749.0) for day in days[2:]]
    anchor, expiry = date(2026, 11, 27), date(2026, 12, 4)
    expiries = {anchor: {date(2026, 11, 30), expiry, date(2026, 12, 31)}}
    chains = {(anchor, expiry): [_row(anchor, expiry, "call", 728, 8.60, 8.66), _row(anchor, expiry, "put", 728, 9.30, 9.38)]}
    weekly = moves.bands(bars, expiries, chains)["weekly"]
    assert len(weekly) == 1
    band = weekly[0]
    assert (band["anchor_session"], band["expiry"], band["start"], band["end"]) == (
        "2026-11-27", "2026-12-04", "2026-11-30", "2026-12-04")
    assert band["move"] == 17.97 and band["upper"] == 745.97 and band["lower"] == 710.03
    assert band["outcome"]["complete"] is True and band["outcome"]["touched_upper"] is True
    assert band["outcome"]["closed"] == "INSIDE"
    daily = moves.bands(bars, expiries, chains)["daily"]
    assert [row["reason"] for row in daily] == ["STRADDLE_UNQUOTED"]  # Nov 27 -> Nov 30 expiry, no rows read


def test_chain_requests_only_name_anchors_with_a_capture():
    bars = [_bar(date(2026, 11, 27), 728.0), _bar(date(2026, 11, 30), 730.0)]
    wanted = moves.chain_requests(bars, {date(2026, 11, 27): {date(2026, 11, 30), date(2026, 12, 4), date(2026, 12, 31)}})
    assert {(item[0], item[1]) for item in wanted} == {
        (date(2026, 11, 27), date(2026, 11, 30)), (date(2026, 11, 27), date(2026, 12, 4))}
    assert all(abs(item[2] - 728 * 0.97) < 1e-9 for item in wanted)


def test_answer_without_a_chain_is_an_answer_with_a_reason():
    result = moves.answer("SPY", [_bar(date(2026, 12, 4), 735.0)], None, reason="CHAIN_UNAVAILABLE")
    assert result["reason"] == "CHAIN_UNAVAILABLE" and result["bands"] == {"daily": [], "weekly": [], "monthly": []}
    assert result["bars"][0]["session"] == "2026-12-04" and result["execution_permission"] is False
