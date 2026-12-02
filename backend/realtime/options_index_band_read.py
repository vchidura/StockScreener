"""Index noise band read for the Market Board (G106 section 17, Nov 30 2026): SPY / QQQ against their intraday noise
band, the session's half-hour signal and the same-day at-the-money call and put from the stored chain capture.

User, Nov 30: show it on the Market Board's Options positioning with the trading price. The rule is the record line's
(`advanced_options_index_noise_band`, `index_noise_band_record_v1`), computed here from the bars the 5-minute chart
read already serves, so the board and the window's `INDEX_NOISE_BAND_RECORD` line say the same thing. It is an
observation: on 2024-2025 the trigger held to the close gave QQQ +0.03% / +0.10% and SPY -0.06% / +0.11% on the ETF and
did not pass its test (step 12). Nothing here is an alert, a package or an order (`execution_permission` false).

The option prices are the chain capture's bid / ask (one capture a window, so they are minutes old; `quote_at` says how
old), not a streamed mark.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

from .advanced_options_index_noise_band import (
    FULL_SESSION_BARS, POLICY_SHA256, POLICY_VERSION, band, band_signal, session_moves, sigma_by_slot,
)

INDEX_BAND_CONTRACT = "options-index-band-v1"
INDEX_BAND_NAMES = ("SPY", "QQQ")
EXCHANGE = ZoneInfo("America/New_York")
STRIKE_BAND = 0.03   # same-day strikes read within 3% of the price
NOTE = ("Observation, not a trade signal: the first half-hour close outside the band (the usual move from the open at "
        "that time of day over 14 sessions). On 2024-2025 it did not pass its test.")

SAME_DAY_SQL = (
    "SELECT contract_ticker,contract_type,strike_price,bid,ask,quote_at,observed_at,delta "
    "FROM rt.option_breadth_current WHERE session_date=%s AND underlying=%s AND expiration_date=%s "
    "AND observed_at<=%s AND strike_price BETWEEN %s AND %s"
)


def sessions_from_points(points: Sequence[Mapping]) -> dict[date, list[tuple]]:
    """{exchange date: [(slot, bar_start, open, close)]} from chart points (`time` = the bar start, epoch seconds)."""
    by_day: dict[date, list[tuple]] = {}
    for point in points:
        start = datetime.fromtimestamp(int(point["time"]), timezone.utc)
        local = start.astimezone(EXCHANGE)
        slot = ((local.hour * 60 + local.minute) - (9 * 60 + 30)) // 5
        if 0 <= slot < FULL_SESSION_BARS and local.minute % 5 == 0:
            by_day.setdefault(local.date(), []).append((slot, start, float(point["open"]), float(point["close"])))
    return {day: sorted(rows) for day, rows in by_day.items()}


def band_state(points: Sequence[Mapping]) -> dict:
    """The newest session's band, position and signal from 5-minute chart points. `available` false with a reason
    when the history is short or the session has no opening bar."""
    by_day = sessions_from_points(points)
    if not by_day:
        return {"available": False, "reason": "NO_BARS"}
    session = max(by_day)
    history, prior_close = [], None
    for day in sorted(by_day):
        if day >= session:
            break
        rows = by_day[day]
        moves = session_moves([(row[1], row[2], row[3]) for row in rows])
        if moves is not None:
            history.append(moves)
        prior_close = rows[-1][3]
    sigma = sigma_by_slot(history)
    base = {"session_date": session.isoformat(), "full_sessions": len(history)}
    if sigma is None or prior_close is None:
        return {**base, "available": False, "reason": "HISTORY_SHORT"}
    today = {row[0]: row for row in by_day[session]}
    if 0 not in today:
        return {**base, "available": False, "reason": "NO_OPENING_BAR"}
    opened = today[0][2]
    closes = {slot: row[3] for slot, row in today.items()}
    latest = max(closes)
    upper, lower = band(opened, prior_close, sigma[latest])
    price = closes[latest]
    signal = band_signal(opened, prior_close, closes, sigma)
    answer = {
        **base, "available": True, "reason": None,
        "as_of": (today[latest][1] + timedelta(minutes=5)).isoformat(), "price": price, "open": opened,
        "prior_close": prior_close, "upper": round(upper, 2), "lower": round(lower, 2),
        "sigma_fraction": round(sigma[latest], 6),
        "position": "ABOVE" if price > upper else "BELOW" if price < lower else "INSIDE",
        "signal": None,
    }
    if signal is not None:
        answer["signal"] = {
            "side": signal["side"], "close": signal["close"],
            "bar_end": (today[signal["slot"]][1] + timedelta(minutes=5)).isoformat(),
            "move_since_fraction": round(signal["side"] * (price / signal["close"] - 1), 6),
        }
    return answer


def same_day_from_rows(rows: Sequence[Mapping], *, price: float) -> dict | None:
    """The newest capture's call and put nearest the price, among rows with a bid and an ask. None without rows."""
    usable = [row for row in rows if row.get("bid") is not None and row.get("ask") is not None
              and float(row["bid"]) > 0 and float(row["ask"]) >= float(row["bid"])]
    if not usable:
        return None
    newest = max(row["observed_at"] for row in usable)
    answer: dict = {"observed_at": newest.isoformat(), "call": None, "put": None}
    for kind in ("call", "put"):
        typed = [row for row in usable if row["observed_at"] == newest and str(row["contract_type"]).lower() == kind]
        if not typed:
            continue
        row = min(typed, key=lambda item: (abs(float(item["strike_price"]) - price), str(item["contract_ticker"])))
        answer[kind] = {
            "contract": str(row["contract_ticker"]), "strike": float(row["strike_price"]),
            "bid": float(row["bid"]), "ask": float(row["ask"]),
            "delta": None if row.get("delta") is None else round(float(row["delta"]), 4),
            "quote_at": None if row.get("quote_at") is None else row["quote_at"].isoformat(),
        }
    return answer if answer["call"] or answer["put"] else None


def same_day_cursor(cursor, *, underlyer: str, session_date: date, price: float, available_by: datetime) -> dict | None:
    cursor.execute(SAME_DAY_SQL, (session_date, underlyer, session_date, available_by,
                                  price * (1 - STRIKE_BAND), price * (1 + STRIKE_BAND)))
    names = ("contract_ticker", "contract_type", "strike_price", "bid", "ask", "quote_at", "observed_at", "delta")
    rows = [row if isinstance(row, Mapping) else dict(zip(names, row)) for row in cursor.fetchall()]
    return same_day_from_rows(rows, price=price)


def index_band_answer(underlyer: str, state: Mapping, same_day: Mapping | None) -> dict:
    return {"contract": INDEX_BAND_CONTRACT, "underlyer": underlyer, "policy": POLICY_VERSION,
            "policy_sha256": POLICY_SHA256, "execution_permission": False, "note": NOTE, **state,
            "same_day": same_day}


__all__ = ["INDEX_BAND_CONTRACT", "INDEX_BAND_NAMES", "band_state", "index_band_answer", "same_day_cursor",
           "same_day_from_rows", "sessions_from_points"]
