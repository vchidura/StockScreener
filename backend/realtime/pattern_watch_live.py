"""Pattern Watch beside the live price (user, Nov 23 2026).

During a session the Equity window analyses 1d / 1wk / 1mo on the previous session's completed bars (the history plan
is built for the previous session), so a daily pattern row read "analyzed close 342.85" (the Nov 20 close) while AAPL
traded 348.76. Three additions, all on top of the unchanged completed-bar rows (`last_close` keeps its meaning, the
persisted SETUP_INTERVALS evidence stays on completed bars):

1. Live price (switch `REALTIME_V2_PATTERN_WATCH_LIVE_PRICE`, ON when unset, OFF = today's rows). Each Pattern Watch row
   carries the price at the window cutoff (`last_price`, `last_price_time`: the newest 5m bar the workspace quotes),
   `analyzed_through` / `analyzed_session` (the end and session of the bar the pattern was measured on) and `live`:
   the pattern's boundaries projected to the bar that holds the live price, where the price stands (INSIDE / ABOVE /
   BELOW) and the distances from the live price to the decision boundary, the invalidation level and the channel's
   support and resistance. Display level only: nothing is re-detected.
2. Forming-bar analysis (switch `REALTIME_V2_PATTERN_WATCH_FORMING_BAR`, OFF / RECORD / ON, OFF when unset). 1d / 1wk /
   1mo are also measured with today's developing bar appended (daily: open = the session's first 5m open, running
   high / low, close = the last 5m close, from today's 5m bars at the cutoff; the current week / month bar is this
   period's completed daily bars plus today's). RECORD logs one bounded `PATTERN_WATCH_FORMING_RECORD` line per window
   and publishes nothing new; ON publishes the rows as a separate `forming_views` block beside the unchanged views.
3. Hold (switch `REALTIME_V2_PATTERN_WATCH_HOLD`, OFF / RECORD / ON, OFF when unset). A pattern stays listed for up to
   `HOLD_SESSIONS` sessions after it was last detected, with a status against the live price: FORMING, BREAKOUT_UP /
   BREAKDOWN (first crossing, sticky), INVALIDATED (the pattern's own invalidation level, sticky) or EXPIRED. The state
   is carried in the publication itself (`pattern_hold`) and read back from the newest earlier PATTERN_WATCH_V1 (one
   bounded read per window; the previous sessions' SESSION_CLOSE publications seed it when that one has no state).
   No migration, no new table. RECORD stores the state and logs `PATTERN_WATCH_HOLD_RECORD`; ON also lists held rows
   (`held_results`) and a `watch` block on each row.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import json
import logging
import math
import os
import time as clock
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

LIVE_PRICE_SWITCH = "REALTIME_V2_PATTERN_WATCH_LIVE_PRICE"
FORMING_BAR_SWITCH = "REALTIME_V2_PATTERN_WATCH_FORMING_BAR"
HOLD_SWITCH = "REALTIME_V2_PATTERN_WATCH_HOLD"
MODES = ("OFF", "RECORD", "ON")

LIVE_POLICY = "pattern_watch_live_price_v1"
FORMING_POLICY = "pattern_watch_forming_bar_v1"
HOLD_POLICY = "pattern_watch_hold_v1"
FORMING_INTERVALS = ("1d", "1wk", "1mo")
# User (Nov 23): "when a pattern is observed, let it be shown for a day or two". Two sessions: a daily pattern last seen
# on Tuesday is still listed on Wednesday and Thursday, long enough to show whether Wednesday's or Thursday's trading
# broke it; a 30m / 1h pattern spans the next two sessions (26 / 14 bars), past which an intraday formation's lines
# have run far from where they were measured. In its last listed session an unbroken held pattern reads EXPIRED.
HOLD_SESSIONS = 2
# Bounds the publication: at most this many held rows per interval (newest detections first). 45 tickers x 3 patterns
# x 3 sessions is ~400 at most; the bound leaves room for the 400-ticker universe without an unbounded payload.
HOLD_MAX_HELD_PER_INTERVAL = 1500
# The read looks back at most this far for the newest earlier publication (a long weekend plus a holiday).
HOLD_LOOKBACK = timedelta(days=10)
HOLD_READ_TIMEOUT = "5s"

CONVERGING = frozenset({
    "ASCENDING_TRIANGLE", "DESCENDING_TRIANGLE", "SYMMETRICAL_TRIANGLE", "RISING_WEDGE", "FALLING_WEDGE",
    "BULL_PENNANT", "BEAR_PENNANT",
})
FLAGS = frozenset({"BULL_FLAG", "BEAR_FLAG"})
_EASTERN = ZoneInfo("America/New_York")
_INTRADAY_MINUTES = {"30m": 30, "1h": 60, "15m": 15, "5m": 5}


# ----------------------------------------------------------------------------------------------------------- switches

def _mode(name, environ, default="OFF"):
    raw = str((os.environ if environ is None else environ).get(name, "") or "").strip().upper()
    if not raw:
        return default
    if raw not in MODES:
        logger.warning("ignoring %s=%r (expected OFF, RECORD or ON): %s", name, raw, default)
        return default
    return raw


def live_price_enabled(environ=None) -> bool:
    """ON unless the switch says OFF (the user asked for it by default, Nov 23)."""
    return _mode(LIVE_PRICE_SWITCH, environ, default="ON") != "OFF"


def forming_bar_mode(environ=None) -> str:
    return _mode(FORMING_BAR_SWITCH, environ)


def hold_mode(environ=None) -> str:
    return _mode(HOLD_SWITCH, environ)


# ------------------------------------------------------------------------------------------------------- time helpers

def _utc(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, timezone.utc)
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if parsed.tzinfo is None:
        raise ValueError("Pattern Watch live clocks must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def eastern_date(value) -> date:
    """The trading date of an instant (a bar end at the close belongs to that day)."""
    return (_utc(value) - timedelta(microseconds=1)).astimezone(_EASTERN).date()


@lru_cache(maxsize=1)
def _calendar():
    import exchange_calendars

    return exchange_calendars.get_calendar("XNYS")


@lru_cache(maxsize=2048)
def _session_bounds(day: date):
    calendar = _calendar()
    if not calendar.is_session(str(day)):
        return None
    return (calendar.session_open(str(day)).to_pydatetime().astimezone(timezone.utc),
            calendar.session_close(str(day)).to_pydatetime().astimezone(timezone.utc))


@lru_cache(maxsize=4096)
def sessions_after(first: date, last: date) -> int:
    """XNYS sessions s with first < s <= last (0 when last <= first)."""
    if last <= first:
        return 0
    calendar = _calendar()
    sessions = calendar.sessions_in_range(str(first + timedelta(days=1)), str(last))
    return int(len(sessions))


def _intraday_starts(day: date, minutes: int):
    bounds = _session_bounds(day)
    if bounds is None:
        return ()
    opened, closed = bounds
    count = math.ceil((closed - opened).total_seconds() / 60 / minutes)
    return tuple(opened + timedelta(minutes=minutes * index) for index in range(count))


def _intraday_index(moment: datetime, minutes: int):
    """(session date, index of the bar holding `moment`) or None outside a session."""
    day = moment.astimezone(_EASTERN).date()
    starts = _intraday_starts(day, minutes)
    if not starts or moment < starts[0]:
        return None
    index = max(position for position, start in enumerate(starts) if start <= moment)
    return day, index


def bars_between(interval: str, start, end) -> int | None:
    """Bars of `interval` from the bar starting at `start` to the bar holding the instant `end` (0 = the same bar).
    Bar starts follow the stored bars: daily at the session open, weekly / monthly at the period's first open, intraday
    every width minutes from the open. None when it cannot be counted (an instant outside any session)."""
    start, end = _utc(start), _utc(end)
    if end <= start:
        return 0
    if interval == "1d":
        return sessions_after(start.astimezone(_EASTERN).date(), end.astimezone(_EASTERN).date())
    if interval == "1wk":
        first, last = start.astimezone(_EASTERN).date(), end.astimezone(_EASTERN).date()
        return ((last - timedelta(days=last.weekday())) - (first - timedelta(days=first.weekday()))).days // 7
    if interval == "1mo":
        first, last = start.astimezone(_EASTERN).date(), end.astimezone(_EASTERN).date()
        return (last.year * 12 + last.month) - (first.year * 12 + first.month)
    minutes = _INTRADAY_MINUTES.get(interval)
    if minutes is None:
        return None
    first, last = _intraday_index(start, minutes), _intraday_index(end, minutes)
    if first is None:
        return None
    if last is None:  # after the close (or before the open): the last bar of the latest session up to `end`
        day = end.astimezone(_EASTERN).date()
        while _session_bounds(day) is None or _session_bounds(day)[0] > end:
            day -= timedelta(days=1)
            if day < first[0]:
                return 0
        last = (day, len(_intraday_starts(day, minutes)) - 1)
    if last[0] == first[0]:
        return max(0, last[1] - first[1])
    count = len(_intraday_starts(first[0], minutes)) - first[1] - 1
    day = first[0] + timedelta(days=1)
    guard = 0
    while day < last[0]:
        count += len(_intraday_starts(day, minutes))
        day += timedelta(days=1)
        guard += 1
        if guard > 60:
            return None
    return count + last[1] + 1


# --------------------------------------------------------------------------------------------------- pattern geometry

def _line(pattern, role):
    return next((line for line in pattern.get("lines") or () if line.get("role") == role), None)


def _sloped(line, interval, bars=None):
    """(end price, slope per bar) of a two-point line (first and last point)."""
    points = line.get("points") or ()
    if len(points) < 2:
        return None
    first, last = points[0], points[-1]
    if bars is None:
        bars = bars_between(interval, first["time"], last["time"])
    if bars is None:
        return None
    slope = (float(last["price"]) - float(first["price"])) / bars if bars > 0 else 0.0
    return float(last["price"]), slope


def _flat(price):
    return (float(price), 0.0) if price is not None else None


def pattern_bounds(pattern: dict, interval: str) -> dict:
    """The upper and lower boundary of a forming pattern as (price at its last analyzed bar, slope per bar).

    Triangles, wedges, pennants and flags: the fitted resistance and support lines. Head and shoulders and triple
    top: the neckline below and the pattern's invalidation level above (an inverse head and shoulders, a triple bottom
    and a cup and handle mirror it: the neckline / rim above, the invalidation level below)."""
    kind = pattern.get("type")
    invalidation = pattern.get("invalidation_price")
    upper = lower = None
    upper_role = lower_role = None
    if kind in CONVERGING or kind in FLAGS:
        bars = max(int(pattern.get("formation_bars") or 0) - 1, 0) or None
        resistance, support = _line(pattern, "resistance"), _line(pattern, "support")
        if resistance is not None:
            start_matches = resistance["points"][0]["time"] == pattern.get("start_time")
            upper = _sloped(resistance, interval, bars if start_matches else None)
            upper_role = "resistance"
        if support is not None:
            start_matches = support["points"][0]["time"] == pattern.get("start_time")
            lower = _sloped(support, interval, bars if start_matches else None)
            lower_role = "support"
    elif kind == "HEAD_AND_SHOULDERS":
        neck = _line(pattern, "neckline")
        lower, lower_role = (_sloped(neck, interval) if neck else None), "neckline"
        upper, upper_role = _flat(invalidation), "invalidation"
    elif kind == "INVERSE_HEAD_AND_SHOULDERS":
        neck = _line(pattern, "neckline")
        upper, upper_role = (_sloped(neck, interval) if neck else None), "neckline"
        lower, lower_role = _flat(invalidation), "invalidation"
    elif kind == "TRIPLE_TOP":
        neck = _line(pattern, "support")
        lower, lower_role = (_sloped(neck, interval) if neck else None), "neckline"
        upper, upper_role = _flat(invalidation), "invalidation"
    elif kind == "TRIPLE_BOTTOM":
        neck = _line(pattern, "resistance")
        upper, upper_role = (_sloped(neck, interval) if neck else None), "neckline"
        lower, lower_role = _flat(invalidation), "invalidation"
    elif kind == "CUP_AND_HANDLE":
        rim = _line(pattern, "rim")
        upper, upper_role = (_flat(rim["points"][-1]["price"]) if rim else None), "rim"
        lower, lower_role = _flat(invalidation), "invalidation"
    if upper is None and lower is None and pattern.get("boundary_price") is not None:
        if pattern.get("boundary_role") == "support":
            lower, lower_role = _flat(pattern["boundary_price"]), "support"
        else:
            upper, upper_role = _flat(pattern["boundary_price"]), "resistance"
    return dict(upper=upper, lower=lower, upper_role=upper_role, lower_role=lower_role)


def _at(bound, offset):
    return None if bound is None else bound[0] + bound[1] * offset


def _pct(level, price):
    if level is None or not price:
        return None
    return round((level - price) / price * 100, 2)


def _round(value):
    return None if value is None else round(float(value), 2)


def _price_instant(as_of) -> datetime:
    """A quote's time is its bar's END; the price belongs to the bar that ends there."""
    return _utc(as_of) - timedelta(microseconds=1)


def live_levels(pattern: dict, channel: dict | None, interval: str, price: float, price_time) -> dict:
    """Where the live price stands against the pattern (projected to the bar holding the price) and its channel."""
    offset = bars_between(interval, pattern["end_time"], _price_instant(price_time))
    bounds = pattern_bounds(pattern, interval)
    upper = _at(bounds["upper"], offset or 0)
    lower = _at(bounds["lower"], offset or 0)
    apex = pattern.get("apex_bars_ahead")
    apex_passed = bool(pattern.get("type") in CONVERGING and apex is not None and offset is not None and offset > apex)
    position = (
        "ABOVE" if upper is not None and price > upper else
        "BELOW" if lower is not None and price < lower else
        "INSIDE"
    )
    bias = pattern.get("bias")
    if bias == "BULLISH" and upper is not None:
        boundary, role = upper, bounds["upper_role"]
    elif bias == "BEARISH" and lower is not None:
        boundary, role = lower, bounds["lower_role"]
    elif upper is not None and (lower is None or abs(upper - price) <= abs(price - lower)):
        boundary, role = upper, bounds["upper_role"]
    else:
        boundary, role = lower, bounds["lower_role"]
    invalidation = pattern.get("invalidation_price")
    result = dict(
        bars_ahead=offset, upper=_round(upper), lower=_round(lower), upper_role=bounds["upper_role"],
        lower_role=bounds["lower_role"], position=position, apex_passed=apex_passed,
        boundary=_round(boundary), boundary_role=role, boundary_distance_pct=_pct(boundary, price),
        invalidation_distance_pct=_pct(invalidation, price),
    )
    if channel:
        channel_offset = bars_between(interval, channel["end_time"], _price_instant(price_time)) or 0
        support = resistance = None
        bars = max(int(channel.get("formation_bars") or 0) - 1, 0) or None
        for line in channel.get("lines") or ():
            sloped = _sloped(line, interval, bars)
            if line.get("role") == "support":
                support = _at(sloped, channel_offset)
            elif line.get("role") == "resistance":
                resistance = _at(sloped, channel_offset)
        result.update(
            channel_support=_round(support), channel_resistance=_round(resistance),
            channel_support_distance_pct=_pct(support, price), channel_resistance_distance_pct=_pct(resistance, price),
        )
    return result


# ---------------------------------------------------------------------------------------------------------- live rows

def workspace_price(payload: dict) -> tuple[float, str, str] | None:
    """(price, as_of, source) of a workspace's quote: the newest 5m bar's close at the cutoff (daily before any)."""
    quote = payload.get("quote") if isinstance(payload, dict) else None
    if not quote or quote.get("price") is None or not quote.get("as_of"):
        return None
    return float(quote["price"]), str(quote["as_of"]), str(quote.get("source") or "")


def live_fields(row: dict | None, payload: dict, interval: str) -> dict:
    """The live-price fields of one Pattern Watch row from its own workspace (empty without a quote). Without a row
    (`None`) only the price and the analyzed bar, no levels."""
    price = workspace_price(payload)
    analyzed = (payload.get("chart_market_times") or {}).get(interval)
    if price is None or not analyzed:
        return {}
    value, as_of, source = price
    fields = dict(
        last_price=round(value, 2), last_price_time=as_of, last_price_source=source,
        analyzed_through=analyzed, analyzed_session=str(eastern_date(analyzed)),
    )
    if row is None:
        return fields
    try:
        fields["live"] = live_levels(row["pattern"], row.get("channel"), interval, value, as_of)
    except (KeyError, TypeError, ValueError, ZeroDivisionError) as error:  # display only: never fails the window
        fields["live"] = dict(status="UNAVAILABLE", reason=f"{type(error).__name__}")
    return fields


# -------------------------------------------------------------------------------------------------- forming-bar frames

def forming_daily_bar(five_minute_facts, *, session: date, cutoff: datetime) -> dict | None:
    """Today's developing daily bar from the session's final 5m bars ending by the cutoff (RAW, which is today's
    adjusted price unless an action takes effect today: the caller skips those tickers)."""
    bars = sorted((fact.revision for fact in five_minute_facts
                   if fact.revision.session_date == session and fact.revision.bar_end <= cutoff),
                  key=lambda bar: bar.bar_start)
    bounds = _session_bounds(session)
    if not bars or bounds is None:
        return None
    return dict(
        bar_start=bounds[0], open=float(bars[0].open_price), high=max(float(bar.high_price) for bar in bars),
        low=min(float(bar.low_price) for bar in bars), close=float(bars[-1].close_price),
        volume=float(sum(bar.volume for bar in bars)), as_of=bars[-1].bar_end, intraday_bars=len(bars),
        opening_bar=bars[0].bar_start == bounds[0],
    )


def _period_start(interval: str, session: date) -> date:
    return session - timedelta(days=session.weekday()) if interval == "1wk" else session.replace(day=1)


def forming_frame(interval: str, completed, daily, forming: dict, *, session: date, window: int = 300):
    """The interval's last `window - 1` completed bars plus the developing bar: today's for 1d, this week's / month's
    completed daily bars plus today's for 1wk / 1mo. Returns (frame, developing bar) or (None, reason)."""
    import pandas as pd

    from equity.materialization import bars_to_frame

    revisions = tuple(fact.revision for fact in completed)[-(window - 1):]
    if revisions and revisions[-1].bar_start >= forming["bar_start"]:
        return None, "FORMING_BAR_ALREADY_FINAL"
    if interval == "1d":
        bar = dict(forming, daily_bars=0)
    else:
        start = _period_start(interval, session)
        if revisions and eastern_date(revisions[-1].bar_end) >= start:
            return None, "PERIOD_BAR_ALREADY_FINAL"
        days = [fact.revision for fact in daily if start <= fact.revision.session_date < session]
        rows = [(float(day.open_price), float(day.high_price), float(day.low_price), float(day.close_price),
                 float(day.volume)) for day in days]
        rows.append((forming["open"], forming["high"], forming["low"], forming["close"], forming["volume"]))
        bar = dict(
            forming, bar_start=days[0].bar_start if days else forming["bar_start"], open=rows[0][0],
            high=max(row[1] for row in rows), low=min(row[2] for row in rows), close=forming["close"],
            volume=sum(row[4] for row in rows), daily_bars=len(days),
        )
    frame = bars_to_frame(revisions)
    developing = pd.DataFrame(
        {"open": [bar["open"]], "high": [bar["high"]], "low": [bar["low"]], "close": [bar["close"]],
         "volume": [bar["volume"]]},
        index=pd.DatetimeIndex([bar["bar_start"]]),
    )
    return pd.concat([frame, developing]), bar


def forming_pattern_analysis(*, intervals, session, cutoff, five_minute, daily, actions) -> dict:
    """Per interval: patterns measured with the developing bar (the detector treats it as the newest bar:
    `input_includes_forming_bar=False`, or it would drop it and repeat the completed-bar answer), or the reason
    there is none. Never raises: a failure is a reason, so the forming-bar analysis cannot fail a window."""
    from equity.materialization import _json_safe
    from equity.polygon import canonical_json as evidence_canonical_json
    from research.forming_patterns import detect_forming_patterns

    started = clock.perf_counter()
    result = {}
    try:
        if any(str(row.get("effective_date")) == str(session) for row in actions or ()):
            return {interval: dict(status="UNAVAILABLE", reason="ACTION_EFFECTIVE_TODAY") for interval in intervals}
        forming = forming_daily_bar(five_minute, session=session, cutoff=cutoff)
        if forming is None:
            return {interval: dict(status="UNAVAILABLE", reason="NO_SESSION_BARS_YET") for interval in intervals}
        for interval, completed in intervals.items():
            if len(completed) < 50:
                result[interval] = dict(status="UNAVAILABLE", reason="PATTERN_HISTORY_UNAVAILABLE")
                continue
            frame, bar = forming_frame(interval, completed, daily, forming, session=session)
            if frame is None:
                result[interval] = dict(status="UNAVAILABLE", reason=bar)
                continue
            patterns = [json.loads(evidence_canonical_json(_json_safe(dict(pattern))))
                        for pattern in detect_forming_patterns(frame, input_includes_forming_bar=False)]
            result[interval] = dict(
                status="FORMING_BAR", patterns=patterns, last_close=round(bar["close"], 2),
                forming_bar=dict(
                    bar_start=bar["bar_start"].isoformat(), as_of=bar["as_of"].isoformat(),
                    open=round(bar["open"], 2), high=round(bar["high"], 2), low=round(bar["low"], 2),
                    close=round(bar["close"], 2), volume=int(bar["volume"]), intraday_bars=bar["intraday_bars"],
                    daily_bars=bar["daily_bars"], opening_bar=bar["opening_bar"],
                ),
            )
    except Exception as error:  # noqa: BLE001 - research only; never fails the window
        logger.warning("pattern_watch_forming_bar failed: %s: %s", type(error).__name__, str(error)[:200])
        return {interval: dict(status="UNAVAILABLE", reason=f"FORMING_BAR_ERROR:{type(error).__name__}")
                for interval in intervals}
    for value in result.values():
        value["compute_ms"] = round((clock.perf_counter() - started) * 1000, 1)
    return result


def _pattern_key(row):
    return row["ticker"], row["pattern"].get("type")


def forming_comparison(views: dict, forming: dict) -> dict:
    """Per interval: how the forming-bar rows differ from the completed-bar rows (by ticker and pattern type)."""
    summary = {}
    for interval in FORMING_INTERVALS:
        completed = {_pattern_key(row): row["pattern"] for row in (views.get(interval) or {}).get("results", ())}
        analyzed, unavailable, formed = 0, Counter(), {}
        for ticker, frames in (forming or {}).items():
            value = frames.get(interval)
            if value is None:
                continue
            if value.get("status") != "FORMING_BAR":
                unavailable[value.get("reason") or "UNKNOWN"] += 1
                continue
            analyzed += 1
            for pattern in value["patterns"]:
                formed[(ticker, pattern.get("type"))] = pattern
        tickers = {ticker for ticker, frames in (forming or {}).items()
                   if (frames.get(interval) or {}).get("status") == "FORMING_BAR"}
        base = {key: value for key, value in completed.items() if key[0] in tickers}
        same = [key for key in base if key in formed]
        summary[interval] = dict(
            tickers=analyzed, completed=len(base), forming=len(formed), same_type=len(same),
            readiness_changed=sum(base[key].get("readiness") != formed[key].get("readiness") for key in same),
            added=len(set(formed) - set(base)), dropped=len(set(base) - set(formed)),
            unavailable=dict(unavailable),
        )
    return summary


# ---------------------------------------------------------------------------------------------------------------- hold

def geometry_horizon(pattern: dict, levels: dict) -> str | None:
    """Why the pattern's lines no longer say anything at the live bar (None while they do): converging lines past
    their apex, or a projection further ahead than the pattern is long (a 6-bar flag two sessions later)."""
    offset = levels.get("bars_ahead")
    if levels.get("apex_passed"):
        return "APEX_PASSED"
    if offset is None:
        return "BARS_UNCOUNTABLE"
    if offset > max(int(pattern.get("formation_bars") or 0), 1):
        return "BEYOND_PATTERN_LENGTH"
    if levels.get("upper") is not None and levels.get("lower") is not None and levels["upper"] <= levels["lower"]:
        return "LINES_CROSSED"
    return None


def _watch_status(watch, *, detected, sessions_since, horizon):
    if watch.get("invalidated"):
        return "INVALIDATED", None
    cross = watch.get("cross")
    if cross:
        return ("BREAKOUT_UP" if cross["side"] == "UP" else "BREAKDOWN"), None
    if detected:
        return "FORMING", None
    if horizon is not None:
        return "EXPIRED", horizon
    if sessions_since >= HOLD_SESSIONS:
        return "EXPIRED", "HOLD_ENDED"
    return "FORMING", None


def _evaluate(watch, row, interval, price, after=None):
    """Compare this window's price with the pattern and record the first boundary crossing and the invalidation
    crossing (both sticky). `after` is the previous comparison (or the last detection): the crossing happened between
    the two, which is one window apart in a running chain and wider for a pattern seeded from earlier closes.
    Returns (levels, horizon) or (None, None) without a newer price."""
    if price is None:
        return None, None
    value, as_of, _ = price
    pattern = row["pattern"]
    analyzed = row.get("analyzed_through")
    if analyzed and _utc(as_of) <= _utc(analyzed):
        return None, None  # the price is the analyzed bar's own close: nothing new to compare
    levels = live_levels(pattern, None, interval, value, as_of)
    horizon = geometry_horizon(pattern, levels)
    after = after or watch.get("evaluated_at") or watch.get("last_detected_at")
    if watch.get("cross") is None and horizon is None and levels["position"] != "INSIDE":
        side = "UP" if levels["position"] == "ABOVE" else "DOWN"
        watch["cross"] = dict(side=side, at=as_of, after=after, price=round(value, 2),
                              level=levels["upper"] if side == "UP" else levels["lower"])
    invalidation = pattern.get("invalidation_price")
    if watch.get("invalidated") is None and invalidation is not None:
        broken = (value < invalidation if pattern.get("bias") == "BULLISH"
                  else value > invalidation if pattern.get("bias") == "BEARISH" else False)
        if broken:
            watch["invalidated"] = dict(at=as_of, after=after, price=round(value, 2), level=round(float(invalidation), 2))
    watch["evaluated_at"] = as_of
    return levels, horizon


def _stored_row(row):
    """The part of a row the hold keeps (the channel and the live block are rebuilt by the window that shows it)."""
    keep = ("ticker", "sector", "interval", "last_close", "pattern", "analyzed_through", "analyzed_session")
    return {key: deepcopy(row[key]) for key in keep if key in row}


def _new_watch(at, session):
    return dict(first_seen_at=at, first_seen_session=session, last_detected_at=at, last_detected_session=session,
                cross=None, invalidated=None)


_VIEW_ONLY_WATCH_KEYS = ("detected", "status", "expired_reason", "sessions_since_detected")


def _carried_watch(watch):
    return {key: deepcopy(value) for key, value in watch.items() if key not in _VIEW_ONLY_WATCH_KEYS}


def _row_key(row):
    return "|".join(map(str, _pattern_key(row)))


def hold_items_from_publication(payload, *, generated_at, session) -> dict:
    """interval -> key -> (row, watch) from one stored Pattern Watch payload: its detected rows (with the carried watch
    when it has one) and its held rows. ON keeps the hold in the views (`watch` on each row, `held_results`); RECORD
    keeps it in `pattern_hold.views` only."""
    items = {}
    hold = payload.get("pattern_hold") or {}
    in_views = bool(hold.get("in_views"))
    state = hold.get("views") or {}
    for interval, view in (payload.get("views") or {}).items():
        carried = (state.get(interval) or {}).get("watch") or {}
        bucket = items.setdefault(interval, {})
        for row in view.get("results") or ():
            key = _row_key(row)
            watch = row.get("watch") if in_views else carried.get(key)
            bucket[key] = (_stored_row(row),
                           _carried_watch(watch) if watch else _new_watch(str(generated_at), str(session)))
        held_rows = view.get("held_results") if in_views else (state.get(interval) or {}).get("held")
        waiting = (hold.get("waiting") or {}).get(interval)
        for held in (*(held_rows or ()), *(waiting or ())):
            bucket.setdefault(_row_key(held), (_stored_row(held), _carried_watch(held["watch"])))
    return items


def _overlaps(earlier, later):
    return int(later["pattern"].get("start_time") or 0) <= int(earlier["pattern"].get("end_time") or 0)


def seed_hold_items(sources) -> dict:
    """Merge stored publications (oldest first) into one item set: a pattern seen again keeps its first sighting."""
    merged = {}
    for source in sources:
        items = hold_items_from_publication(source["payload"], generated_at=source["generated_at"],
                                            session=source["session"])
        for interval, bucket in items.items():
            target = merged.setdefault(interval, {})
            for key, (row, watch) in bucket.items():
                previous = target.get(key)
                if previous is not None and _overlaps(previous[0], row):
                    first = previous[1]
                    watch = dict(watch, first_seen_at=first["first_seen_at"],
                                 first_seen_session=first["first_seen_session"],
                                 cross=watch.get("cross") or first.get("cross"),
                                 invalidated=watch.get("invalidated") or first.get("invalidated"))
                target[key] = (row, watch)
    return merged


def apply_hold(views, *, snapshots_by_ticker, members, cutoff, session, source, mode, live=True) -> tuple:
    """This window's hold: every detected row keeps (or starts) its watch, and every earlier pattern no longer
    detected stays listed while it is at most `HOLD_SESSIONS` sessions past its last detection, compared with this
    window's price. Returns (state, counts); ON also adds `watch` to each row and `held_results` to each view."""
    previous = source.get("items") or {}
    session_text, cutoff_text = str(session), _utc(cutoff).isoformat()
    record_views, counts, waiting = {}, {}, {}
    for interval, view in views.items():
        carried = previous.get(interval) or {}
        # A member without a workspace this window is not "no longer detected": its items wait, unchanged and unshown.
        unavailable = set(view.get("unavailable_tickers") or ())
        watches, held, seen, tally = {}, [], set(), Counter()
        for row in view["results"]:
            key = _row_key(row)
            seen.add(key)
            before = carried.get(key)
            carried_on = before is not None and _overlaps(before[0], row)
            watch = deepcopy(before[1]) if carried_on else _new_watch(cutoff_text, session_text)
            # a crossing happened after the previous comparison (a carried pattern) or after the analyzed bar (a new one)
            after = (watch.get("evaluated_at") or watch.get("last_detected_at")) if carried_on else row.get("analyzed_through")
            watch.update(last_detected_at=cutoff_text, last_detected_session=session_text)
            payload = snapshots_by_ticker.get(row["ticker"])
            try:
                _evaluate(watch, row, interval, workspace_price(payload) if payload else None, after=after)
            except (KeyError, TypeError, ValueError, ZeroDivisionError):
                pass
            watch["status"] = _watch_status(watch, detected=True, sessions_since=0, horizon=None)[0]
            watches[key] = watch
            tally[watch["status"]] += 1
        for key, (row, watch) in carried.items():
            if key in seen or row.get("ticker") not in members:
                continue
            if row.get("ticker") in unavailable:
                waiting.setdefault(interval, []).append(dict(row, watch=_carried_watch(watch)))
                tally["waiting"] += 1
                continue
            since = sessions_after(date.fromisoformat(watch["last_detected_session"]), session)
            if since > HOLD_SESSIONS:
                continue
            watch = deepcopy(watch)
            payload = snapshots_by_ticker.get(row["ticker"])
            horizon = None
            try:
                levels, horizon = _evaluate(watch, row, interval, workspace_price(payload) if payload else None)
                price = workspace_price(payload) if payload else None
                if levels is None and price is not None:
                    horizon = geometry_horizon(row["pattern"], live_levels(row["pattern"], None, interval, *price[:2]))
            except (KeyError, TypeError, ValueError, ZeroDivisionError):
                horizon = "BARS_UNCOUNTABLE"
            status, reason = _watch_status(watch, detected=False, sessions_since=since, horizon=horizon)
            watch.update(status=status, expired_reason=reason, sessions_since_detected=since)
            held.append((row, watch))
            tally[f"held_{status}"] += 1
        held.sort(key=lambda item: (item[1]["last_detected_at"], item[0]["ticker"], item[0]["pattern"].get("type")),
                  reverse=True)
        if len(held) > HOLD_MAX_HELD_PER_INTERVAL:
            tally["held_trimmed"] += len(held) - HOLD_MAX_HELD_PER_INTERVAL
            held = held[:HOLD_MAX_HELD_PER_INTERVAL]
        counts[interval] = dict(detected=len(view["results"]), held=len(held), **tally)
        if mode == "ON":
            for row in view["results"]:
                row["watch"] = dict(watches[_row_key(row)], detected=True)
            held_rows = []
            for row, watch in held:
                payload = snapshots_by_ticker.get(row["ticker"])
                # The channel stays with the detected rows: a held row is the pattern, compared with today's price.
                shown = dict(row, channel=None, watch=dict(watch, detected=False))
                if payload and live:
                    shown.update(live_fields(dict(shown), payload, interval))
                held_rows.append(shown)
            view["held_results"] = held_rows
        else:
            record_views[interval] = dict(
                watch={key: _carried_watch(watch) for key, watch in watches.items()},
                held=[dict(row, watch=_carried_watch(watch)) for row, watch in held],
            )
    state = dict(policy=HOLD_POLICY, hold_sessions=HOLD_SESSIONS, mode=mode, session=session_text,
                 computed_at=cutoff_text, source=source.get("source"), source_snapshot_id=source.get("snapshot_id"),
                 in_views=mode == "ON")
    if mode != "ON":
        state["views"] = record_views
    if waiting:
        state["waiting"] = waiting
    return state, counts


# ----------------------------------------------------------------------------------------------------- the stored read

def _body(cursor, snapshot_relation, snapshot_id):
    """One publication's views and hold state (None for a research reconstruction: it is never a chain source)."""
    cursor.execute(
        "SELECT snapshot.payload->'views' AS views, snapshot.payload->'pattern_hold' AS pattern_hold, "
        "(snapshot.payload ? 'reconstruction') AS reconstruction FROM " + snapshot_relation +
        " WHERE snapshot.snapshot_id=%s::uuid AND snapshot.payload IS NOT NULL",
        (str(snapshot_id),),
    )
    row = cursor.fetchone()
    if row is None or row["reconstruction"]:
        return None
    return dict(views=row["views"] or {}, pattern_hold=row["pattern_hold"])


def load_hold_source_cursor(cursor, inputs, *, snapshot_relation, identity_relation, snapshot_type) -> dict:
    """One bounded read per window: the newest earlier Pattern Watch publication of the provider tier (any cohort:
    each session has its own), chosen from the catalog alone, then its views and hold state (one body). Only when it
    carries no hold state (the first window after the switch, or a gap) the SESSION_CLOSE publications of the
    `HOLD_SESSIONS` sessions before this one are read as the seed. Runs in a savepoint with a short statement timeout;
    a failure is logged and the window publishes without carried state."""
    started = clock.perf_counter()
    tier = inputs.provider_tier.value
    cutoff = _utc(inputs.cutoff)
    cursor.execute("SHOW statement_timeout")
    shown = cursor.fetchone()
    timeout_before = next(iter(shown.values())) if isinstance(shown, dict) else shown[0]
    cursor.execute("SAVEPOINT pattern_watch_hold_read")
    try:
        cursor.execute("SET LOCAL statement_timeout = %s", (HOLD_READ_TIMEOUT,))
        cursor.execute(
            "SELECT snapshot.snapshot_id, snapshot.session_date, snapshot.generated_at FROM " + identity_relation +
            " WHERE snapshot.snapshot_type=%s AND snapshot.snapshot_key='PLATFORM' AND snapshot.provider_tier=%s "
            "AND snapshot.generated_at<%s AND snapshot.generated_at>=%s "
            "ORDER BY snapshot.generated_at DESC, snapshot.snapshot_class DESC, snapshot.snapshot_id LIMIT 3",
            (snapshot_type, tier, cutoff, cutoff - HOLD_LOOKBACK),
        )
        newest, latest = None, None
        for candidate in [dict(row) for row in cursor.fetchall()]:
            body = _body(cursor, snapshot_relation, candidate["snapshot_id"])
            if body is not None:
                newest, latest = candidate, dict(payload=body, generated_at=_utc(candidate["generated_at"]).isoformat(),
                                                 session=str(candidate["session_date"]))
                break
        sources, kind, snapshot_id = [], "NONE", None
        if newest is not None:
            snapshot_id = str(newest["snapshot_id"])
            if (latest["payload"]["pattern_hold"] or {}).get("policy") == HOLD_POLICY:
                sources, kind = [latest], "CHAIN"
            else:
                cursor.execute(
                    "SELECT DISTINCT ON (snapshot.session_date) snapshot.snapshot_id, snapshot.session_date, "
                    "snapshot.generated_at FROM " + identity_relation +
                    " WHERE snapshot.snapshot_type=%s AND snapshot.snapshot_key='PLATFORM' "
                    "AND snapshot.provider_tier=%s AND snapshot.snapshot_class='SESSION_CLOSE' "
                    "AND snapshot.session_date<%s AND snapshot.session_date>=%s AND snapshot.generated_at<%s "
                    "ORDER BY snapshot.session_date DESC, snapshot.generated_at DESC, snapshot.snapshot_id",
                    (snapshot_type, tier, inputs.session, inputs.session - timedelta(days=14), cutoff),
                )
                closes = [dict(row) for row in cursor.fetchall()
                          if str(row["snapshot_id"]) != snapshot_id][:HOLD_SESSIONS]
                seeds = []
                for row in reversed(closes):
                    body = _body(cursor, snapshot_relation, row["snapshot_id"])
                    if body is not None:
                        seeds.append(dict(payload=dict(views=body["views"]), session=str(row["session_date"]),
                                          generated_at=_utc(row["generated_at"]).isoformat()))
                sources, kind = [*seeds, latest], "SEED"
        cursor.execute("SET LOCAL statement_timeout = %s", (timeout_before,))
        cursor.execute("RELEASE SAVEPOINT pattern_watch_hold_read")
    except Exception as error:  # noqa: BLE001 - the hold is display state; the window publishes without it
        cursor.execute("ROLLBACK TO SAVEPOINT pattern_watch_hold_read")
        logger.warning("pattern_watch_hold read failed cutoff=%s: %s: %s", cutoff.isoformat(),
                       type(error).__name__, str(error)[:200])
        return dict(source="UNAVAILABLE", items={}, snapshot_id=None,
                    read_ms=round((clock.perf_counter() - started) * 1000, 1))
    items = seed_hold_items(sources) if sources else {}
    return dict(source=kind, items=items, snapshot_id=snapshot_id,
                read_ms=round((clock.perf_counter() - started) * 1000, 1))


# ------------------------------------------------------------------------------------------------------- publication

LIVE_ROW_KEYS = ("last_price", "last_price_time", "last_price_source", "analyzed_through", "analyzed_session", "live")
HOLD_ROW_KEYS = ("watch",)


def _strip(views, keys, *, held=False):
    for view in views.values():
        for row in view["results"]:
            for key in keys:
                row.pop(key, None)
        if held:
            view.pop("held_results", None)


def extend_publication(views, *, inputs, snapshots, hold_source=None, forming=None, environ=None) -> dict:
    """Adds the live-price fields to the views' rows (in place) and returns the extra payload keys: `forming_views`
    (forming bar ON) and `pattern_hold` (hold RECORD / ON). With every switch OFF nothing changes. Display state only:
    a failure in any of the three is logged and that part is left out, the publication itself never fails here."""
    started = clock.perf_counter()
    extra = {}
    by_ticker = {snapshot.snapshot_key: snapshot.payload for snapshot in snapshots}
    cutoff_text = _utc(inputs.cutoff).isoformat()
    live = live_price_enabled(environ)
    if live:
        try:
            for interval, view in views.items():
                for row in view["results"]:
                    payload = by_ticker.get(row["ticker"])
                    if payload is not None:
                        row.update(live_fields(row, payload, interval))
        except Exception as error:  # noqa: BLE001
            logger.warning("pattern_watch_live price fields failed cutoff=%s: %s: %s", cutoff_text,
                           type(error).__name__, str(error)[:200])
            _strip(views, LIVE_ROW_KEYS)
            live = False
    forming_mode = forming_bar_mode(environ)
    if forming_mode != "OFF" and forming:
        try:
            summary = forming_comparison(views, forming)
            logger.info("PATTERN_WATCH_FORMING_RECORD cutoff=%s mode=%s %s", cutoff_text, forming_mode,
                        " ".join(f"{interval}={json.dumps(value, sort_keys=True, separators=(',', ':'))}"
                                 for interval, value in summary.items())[:1800])
            if forming_mode == "ON":
                extra["forming_views"] = _forming_views(views, forming, by_ticker, inputs, live)
        except Exception as error:  # noqa: BLE001
            logger.warning("pattern_watch_live forming view failed cutoff=%s: %s: %s", cutoff_text,
                           type(error).__name__, str(error)[:200])
            extra.pop("forming_views", None)
    mode = hold_mode(environ)
    if mode != "OFF":
        source = hold_source if hold_source is not None else dict(source="NONE", items={})
        try:
            members = {member["ticker"] for member in inputs.members}
            state, counts = apply_hold(views, snapshots_by_ticker=by_ticker, members=members, cutoff=inputs.cutoff,
                                       session=inputs.session, source=source, mode=mode, live=live)
            extra["pattern_hold"] = state
            logger.info("PATTERN_WATCH_HOLD_RECORD cutoff=%s mode=%s source=%s read_ms=%s %s", cutoff_text,
                        mode, source.get("source"), source.get("read_ms"),
                        " ".join(f"{interval}={json.dumps(value, sort_keys=True, separators=(',', ':'))}"
                                 for interval, value in counts.items())[:1800])
        except Exception as error:  # noqa: BLE001
            logger.warning("pattern_watch_live hold failed cutoff=%s: %s: %s", cutoff_text,
                           type(error).__name__, str(error)[:200])
            _strip(views, HOLD_ROW_KEYS, held=True)
            extra.pop("pattern_hold", None)
    if live or forming_mode != "OFF" or mode != "OFF":
        logger.info("pattern_watch_live cutoff=%s live=%s forming=%s hold=%s ms=%.1f", cutoff_text,
                    "ON" if live else "OFF", forming_mode, mode, (clock.perf_counter() - started) * 1000)
    return extra


def _forming_views(views, forming, by_ticker, inputs, live):
    from equity.ticker_contracts import sort_pattern_watch_rows

    result = {}
    for interval in FORMING_INTERVALS:
        rows, unavailable, times = [], {}, []
        for ticker, frames in sorted((forming or {}).items()):
            value = frames.get(interval)
            if value is None:
                continue
            if value.get("status") != "FORMING_BAR":
                unavailable[ticker] = value.get("reason")
                continue
            payload = by_ticker.get(ticker) or {}
            channel = ((payload.get("channels") or {}).get(interval) or {}).get("channel")
            times.append(value["forming_bar"]["as_of"])
            for pattern in value["patterns"]:
                row = dict(ticker=ticker, sector=((payload.get("profile") or {}).get("security") or {}).get("sector"),
                           interval=interval, last_close=value["last_close"], pattern=pattern, channel=channel,
                           forming_bar=value["forming_bar"], analysis="FORMING_BAR")
                if live and payload:
                    row.update(live_fields(row, payload, interval))
                    row["analyzed_through"] = value["forming_bar"]["as_of"]
                    row["analyzed_session"] = str(inputs.session)
                rows.append(row)
        if not rows and not unavailable:
            continue
        sort_pattern_watch_rows(rows)
        result[interval] = dict(
            interval=interval, policy=FORMING_POLICY, results=rows, unavailable=unavailable,
            matched_tickers=len({row["ticker"] for row in rows}), computed_at=_utc(inputs.cutoff).isoformat(),
            market_time=min(times) if times else None,
        )
    return result

