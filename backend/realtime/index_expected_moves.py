"""Options-implied expected moves of SPY and QQQ for the next session, week and month (user, Dec 5 2026).

For each period the band is set at the close of the period before it: the close plus or minus the at-the-money
straddle (call mid + put mid at the strike nearest that close) of the expiry that ends the period, read from that
session's stored chain capture (`rt.option_breadth_daily`, the session's last row per contract). Daily: the next
session's expiry; weekly: the expiry on the next week's last session; monthly: the expiry on the next month's last
session. When that session has no expiry (a holiday) the latest expiry inside the period is used and named.

The chain capture keeps expiries up to 60 days out and has run since Nov 9 2026, so the history starts there; a
quarterly band would need a longer capture and is not offered (user, Dec 5). The band is the market's priced range,
not a forecast and not a signal: nothing here is an alert.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from functools import lru_cache
from typing import Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

CONTRACT = "index-expected-moves-v1"
NAMES = ("SPY", "QQQ", "IWM")  # Dec 5 (user): IWM added; its chain is captured like SPY / QQQ
PERIODS = ("daily", "weekly", "monthly")
STRIKE_BAND = 0.03          # strikes read within 3% of the anchor close
WIDE_SPREAD = 0.25          # a straddle whose summed spread exceeds a quarter of its mid is flagged WIDE
BAR_LOOKBACK_DAYS = 380     # candles: a year of sessions, so the page's 1Y range is full (Dec 5; was 200, about six months)
EXCHANGE = ZoneInfo("America/New_York")
NOTE = ("The range options priced at the previous period's close: the close plus or minus the at-the-money straddle "
        "of the expiry that ends the period. About two times in three the period ends inside it when options are "
        "fairly priced; it is context, not a signal.")

EXPIRIES_SQL = (
    "SELECT DISTINCT session_date, expiration_date FROM rt.option_breadth_daily "
    "WHERE underlying=%s AND session_date=ANY(%s::date[]) AND observed_at<=%s"
)
CHAIN_SQL = (
    "SELECT session_date, expiration_date, contract_type, strike_price, bid, ask, quote_at, observed_at "
    "FROM rt.option_breadth_daily WHERE underlying=%s AND observed_at<=%s "
    "AND (session_date, expiration_date) IN (SELECT * FROM unnest(%s::date[], %s::date[])) "
    "AND strike_price BETWEEN %s AND %s"
)


@lru_cache(maxsize=1)
def _calendar():
    import exchange_calendars

    return exchange_calendars.get_calendar("XNYS")


def _key(day: date, period: str):
    if period == "daily":
        return day
    if period == "weekly":
        iso = day.isocalendar()
        return iso[0], iso[1]
    return day.year, day.month


@lru_cache(maxsize=64)
def _sessions(first: date, last: date) -> tuple[date, ...]:
    return tuple(stamp.date() for stamp in _calendar().sessions_in_range(str(first), str(last)))


def period_sessions(anchor: date, period: str) -> tuple[date, ...]:
    """The XNYS sessions of the period after the one holding `anchor` (daily: the next session)."""
    ahead = _sessions(anchor + timedelta(days=1), anchor + timedelta(days=70))
    if not ahead:
        return ()
    if period == "daily":
        return ahead[:1]
    own = _key(anchor, period)
    following = next((_key(day, period) for day in ahead if _key(day, period) != own), None)
    return tuple(day for day in ahead if _key(day, period) == following)


def anchors(sessions: Sequence[date], period: str, latest: date) -> list[date]:
    """The sessions whose close sets a band: each stored session for daily; the last session of every week / month
    that has ended by `latest` (its last calendar session is on or before it)."""
    if period == "daily":
        return sorted(sessions)
    by_key: dict = {}
    for day in sorted(sessions):
        by_key[_key(day, period)] = day
    found = []
    for day in by_key.values():
        following = _sessions(day + timedelta(days=1), day + timedelta(days=10))
        ends_period = not following or _key(following[0], period) != _key(day, period)
        if ends_period and day <= latest:
            found.append(day)
    return found


def pick_expiry(expiries: Iterable[date], target: Sequence[date]) -> date | None:
    """The expiry on the period's last session, else the latest expiry inside the period."""
    if not target:
        return None
    inside = sorted(expiry for expiry in expiries if target[0] <= expiry <= target[-1])
    if target[-1] in inside:
        return target[-1]
    return inside[-1] if inside else None


def straddle(rows: Sequence[Mapping], close: float) -> dict | None:
    """The at-the-money straddle nearest `close` among strikes quoted on both sides (bid > 0, ask >= bid), from the
    newest capture of the rows."""
    usable = [row for row in rows if row.get("bid") is not None and row.get("ask") is not None
              and float(row["bid"]) > 0 and float(row["ask"]) >= float(row["bid"])]
    if not usable:
        return None
    sides: dict = {}
    for row in usable:
        strike = float(row["strike_price"])
        kind = str(row["contract_type"]).lower()
        current = sides.setdefault(strike, {}).get(kind)
        if current is None or row["observed_at"] > current["observed_at"]:
            sides[strike][kind] = row
    paired = [strike for strike, pair in sides.items() if "call" in pair and "put" in pair]
    if not paired:
        return None
    strike = min(paired, key=lambda value: (abs(value - close), value))
    call, put = sides[strike]["call"], sides[strike]["put"]
    call_mid = (float(call["bid"]) + float(call["ask"])) / 2
    put_mid = (float(put["bid"]) + float(put["ask"])) / 2
    spread = float(call["ask"]) - float(call["bid"]) + float(put["ask"]) - float(put["bid"])
    move = call_mid + put_mid
    quoted = [value for value in (call.get("quote_at"), put.get("quote_at")) if value is not None]
    return {
        "strike": strike, "call_mid": round(call_mid, 4), "put_mid": round(put_mid, 4), "move": round(move, 4),
        "wide": move <= 0 or spread / move > WIDE_SPREAD,
        "quote_at": min(quoted).isoformat() if quoted else None,
        "observed_at": max(call["observed_at"], put["observed_at"]).isoformat(),
    }


def _session_of(point: Mapping) -> date:
    return datetime.fromtimestamp(int(point["time"]), EXCHANGE).date()


def plan(bars: Sequence[Mapping], latest: date | None = None) -> dict:
    """period -> [(anchor session, anchor close, target sessions)] from daily bars (oldest first)."""
    closes = {_session_of(bar): float(bar["close"]) for bar in bars}
    if not closes:
        return {period: [] for period in PERIODS}
    latest = latest or max(closes)
    result = {}
    for period in PERIODS:
        result[period] = [(anchor, closes[anchor], period_sessions(anchor, period))
                          for anchor in anchors(list(closes), period, latest)]
    return result


def bands(bars: Sequence[Mapping], expiries: Mapping[date, set], chains: Mapping[tuple, list], *,
          latest: date | None = None) -> dict:
    """period -> band rows. `expiries`: anchor session -> the expiries its capture holds; `chains`: (anchor, expiry)
    -> chain rows. A period whose anchor has no capture is left out (the capture started Nov 9); one whose capture
    holds no usable straddle is listed with a reason. `outcome` compares the period's stored bars with the band."""
    by_session = {_session_of(bar): bar for bar in bars}
    result = {}
    for period, entries in plan(bars, latest).items():
        rows = []
        for anchor, close, target in entries:
            if anchor not in expiries or not target:
                continue
            expiry = pick_expiry(expiries[anchor], target)
            row = {"anchor_session": anchor.isoformat(), "close": round(close, 2), "start": target[0].isoformat(),
                   "end": target[-1].isoformat(), "expiry": None if expiry is None else expiry.isoformat(),
                   "strike": None, "move": None, "move_fraction": None, "upper": None, "lower": None,
                   "wide": None, "quote_at": None, "reason": None, "outcome": None}
            found = None if expiry is None else straddle(chains.get((anchor, expiry), ()), close)
            if expiry is None:
                row["reason"] = "NO_EXPIRY_IN_PERIOD"
            elif found is None:
                row["reason"] = "STRADDLE_UNQUOTED"
            else:
                move = found["move"]
                row.update(strike=found["strike"], move=round(move, 2), move_fraction=round(move / close, 6),
                           upper=round(close + move, 2), lower=round(close - move, 2), wide=found["wide"],
                           quote_at=found["quote_at"])
                inside = [by_session[day] for day in target if day in by_session]
                if inside:
                    high = max(float(bar["high"]) for bar in inside)
                    low = min(float(bar["low"]) for bar in inside)
                    last = float(inside[-1]["close"])
                    row["outcome"] = {
                        "complete": len(inside) == len(target), "sessions": len(inside), "high": high, "low": low,
                        "last_close": last, "touched_upper": high >= row["upper"], "touched_lower": low <= row["lower"],
                        "closed": "ABOVE" if last > row["upper"] else "BELOW" if last < row["lower"] else "INSIDE",
                    }
            rows.append(row)
        result[period] = rows
    return result


def chain_requests(bars: Sequence[Mapping], expiries: Mapping[date, set], *, latest: date | None = None):
    """The (anchor, expiry, strike low, strike high) reads `bands` needs."""
    wanted = []
    for entries in plan(bars, latest).values():
        for anchor, close, target in entries:
            if anchor in expiries and target:
                expiry = pick_expiry(expiries[anchor], target)
                if expiry is not None:
                    wanted.append((anchor, expiry, close * (1 - STRIKE_BAND), close * (1 + STRIKE_BAND)))
    return sorted(set(wanted))


def expected_moves_cursor(cursor, *, underlyer: str, bars: Sequence[Mapping], available_by: datetime) -> dict:
    """Two bounded reads: which expiries each anchor's capture holds, then the near-the-money rows of the chosen
    (anchor, expiry) pairs."""
    sessions = sorted({_session_of(bar) for bar in bars})
    cursor.execute(EXPIRIES_SQL, (underlyer, sessions, available_by))
    expiries: dict = {}
    for row in cursor.fetchall():
        session, expiry = (row["session_date"], row["expiration_date"]) if isinstance(row, Mapping) else row
        expiries.setdefault(session, set()).add(expiry)
    requests = chain_requests(bars, expiries)
    chains: dict = {}
    if requests:
        low = min(item[2] for item in requests)
        high = max(item[3] for item in requests)
        cursor.execute(CHAIN_SQL, (underlyer, available_by, [item[0] for item in requests],
                                   [item[1] for item in requests], low, high))
        names = ("session_date", "expiration_date", "contract_type", "strike_price", "bid", "ask", "quote_at",
                 "observed_at")
        limits = {(item[0], item[1]): (item[2], item[3]) for item in requests}
        for raw in cursor.fetchall():
            row = raw if isinstance(raw, Mapping) else dict(zip(names, raw))
            key = (row["session_date"], row["expiration_date"])
            lower, upper = limits[key]
            if lower <= float(row["strike_price"]) <= upper:
                chains.setdefault(key, []).append(row)
    return {"expiries": expiries, "chains": chains}


def answer(underlyer: str, bars: Sequence[Mapping], read: Mapping | None, *, reason: str | None = None) -> dict:
    computed = bands(bars, read["expiries"], read["chains"]) if read is not None else {period: [] for period in PERIODS}
    return {
        "contract": CONTRACT, "underlyer": underlyer, "periods": list(PERIODS), "note": NOTE,
        "bars": [dict(session=_session_of(bar).isoformat(), open=bar["open"], high=bar["high"], low=bar["low"],
                      close=bar["close"]) for bar in bars],
        "bands": computed, "reason": reason, "execution_permission": False,
    }


__all__ = ["CONTRACT", "NAMES", "PERIODS", "answer", "anchors", "bands", "chain_requests", "expected_moves_cursor",
           "period_sessions", "pick_expiry", "plan", "straddle"]
