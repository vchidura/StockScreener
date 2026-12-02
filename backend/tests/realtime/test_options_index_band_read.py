"""Index band read for the Market Board (G106 section 17, Nov 30 2026): the same rule as the window's record line,
from 5-minute chart points, with the same-day call and put from the chain capture."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from realtime import options_index_band_read as module

OPEN_UTC = (14, 30)  # 09:30 New York in November


def _points(day: date, opened: float, closes: list[float]) -> list[dict]:
    start = datetime(day.year, day.month, day.day, *OPEN_UTC, tzinfo=timezone.utc)
    return [{"time": int((start + timedelta(minutes=5 * slot)).timestamp()), "open": opened if slot == 0 else close,
             "high": close, "low": close, "close": close, "volume": 1} for slot, close in enumerate(closes)]


def _history(sessions: int = 14, move: float = 0.002) -> list[dict]:
    points, day = [], date(2026, 11, 2)
    for _ in range(sessions):
        points += _points(day, 100.0, [100.0 * (1 + move)] * 78)
        day += timedelta(days=1)
    return points


def test_band_state_with_a_signal():
    closes = [100.1] * 20
    closes[11] = 100.6   # 10:30, above 100.2 x 1.002
    closes[-1] = 100.9
    state = module.band_state(_history() + _points(date(2026, 11, 30), 100.0, closes))
    assert state["available"] and state["session_date"] == "2026-11-30" and state["full_sessions"] == 14
    assert state["position"] == "ABOVE" and state["price"] == 100.9 and state["prior_close"] == 100.2
    assert state["upper"] == round(100.2 * 1.002, 2) and state["lower"] == round(100.0 * 0.998, 2)
    assert state["signal"]["side"] == 1 and state["signal"]["bar_end"] == "2026-11-30T15:30:00+00:00"
    assert state["signal"]["move_since_fraction"] == round(100.9 / 100.6 - 1, 6)
    assert state["as_of"] == "2026-11-30T16:10:00+00:00"


def test_band_state_inside_and_unavailable_cases():
    inside = module.band_state(_history() + _points(date(2026, 11, 30), 100.0, [100.1] * 8))
    assert inside["available"] and inside["position"] == "INSIDE" and inside["signal"] is None
    assert module.band_state([]) == {"available": False, "reason": "NO_BARS"}
    short = module.band_state(_history(sessions=5) + _points(date(2026, 11, 30), 100.0, [100.1] * 8))
    assert short["available"] is False and short["reason"] == "HISTORY_SHORT" and short["full_sessions"] == 5
    late = module.band_state(_history() + _points(date(2026, 11, 30), 100.0, [100.1] * 8)[2:])
    assert late["reason"] == "NO_OPENING_BAR"


def _row(ticker, kind, strike, bid, ask, observed):
    return {"contract_ticker": ticker, "contract_type": kind, "strike_price": strike, "bid": bid, "ask": ask,
            "quote_at": observed - timedelta(seconds=20), "observed_at": observed, "delta": 0.5}


def test_same_day_takes_the_newest_capture_and_the_nearest_strikes():
    new, old = datetime(2026, 11, 30, 16, 8, tzinfo=timezone.utc), datetime(2026, 11, 30, 16, 3, tzinfo=timezone.utc)
    rows = [_row("C100", "call", 100, 1.2, 1.3, new), _row("C101", "call", 101, 0.7, 0.8, new),
            _row("C101old", "call", 101, 0.5, 0.6, old), _row("P101", "put", 101, 0.9, 1.0, new),
            _row("P102", "put", 102, None, 1.5, new), _row("P100", "put", 100, 0.0, 0.4, new)]
    found = module.same_day_from_rows(rows, price=100.9)
    assert found["observed_at"] == new.isoformat()
    assert found["call"]["contract"] == "C101" and found["call"]["ask"] == 0.8
    assert found["put"]["contract"] == "P101" and found["put"]["quote_at"] == (new - timedelta(seconds=20)).isoformat()
    assert module.same_day_from_rows([], price=100.0) is None


def test_answer_is_an_observation():
    answer = module.index_band_answer("QQQ", {"available": False, "reason": "NO_BARS"}, None)
    assert answer["execution_permission"] is False and answer["contract"] == "options-index-band-v1"
    assert answer["same_day"] is None and "not a trade signal" in answer["note"]
