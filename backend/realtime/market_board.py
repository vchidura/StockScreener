"""Market board: multi-session market, sector and ticker context for the Market Conditions page.

Computed at read time from the retained Ticker Workspace summary and the stored daily and monthly chart bars of its
members. Nothing is fetched from a provider and nothing is stored. The functions here are pure; `MarketBoardReader`
adds the per-session series cache the API route uses.
"""
from __future__ import annotations

import math
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from statistics import median
from threading import Lock
from zoneinfo import ZoneInfo

CONTRACT = "market-board-v1"
NEW_YORK = ZoneInfo("America/New_York")
BENCHMARKS = ("SPY", "QQQ")
BROAD_MARKET = {
    "SPY": "S&P 500",
    "QQQ": "Nasdaq 100",
    "IWM": "Russell 2000",
    "DIA": "Dow 30",
}
# The eleven sector ETFs. Other ETFs in the cohort (an industry fund such as SMH) are not sector rows.
SECTOR_ETF_LABELS = {
    "XLK": "Technology",
    "XLF": "Financials",
    "XLV": "Health Care",
    "XLY": "Consumer Discretionary",
    "XLC": "Communication Services",
    "XLI": "Industrials",
    "XLP": "Consumer Staples",
    "XLE": "Energy",
    "XLU": "Utilities",
    "XLB": "Materials",
    "XLRE": "Real Estate",
}
# The sector ETF of each stock sector name (mapped from SIC); both Information Technology groups use XLK.
SECTOR_PROXY = {
    "IT - Software & Services": "XLK",
    "IT - Semiconductors & Hardware": "XLK",
    "Financials": "XLF",
    "Health Care": "XLV",
    "Consumer Discretionary": "XLY",
    "Communication Services": "XLC",
    "Industrials": "XLI",
    "Consumer Staples": "XLP",
    "Energy": "XLE",
    "Utilities": "XLU",
    "Materials": "XLB",
    "Real Estate": "XLRE",
}
HORIZONS = (5, 20, 60, 120, 250)
RELATIVE_HORIZONS = (1, 5, 20, 60)
SERIES_SESSIONS = 252
ROTATION_WINDOW = 20
ROTATION_STEP = 5
ROTATION_TRAIL = 5
STATISTICS_WINDOW = 60
# How far back the bulk bar read reaches: the retained daily sessions (about 13 months) and monthly bars (5 years).
SERIES_LOOKBACKS = {"1d": timedelta(days=450), "1mo": timedelta(days=366 * 6)}
VOLATILITY_WINDOW = 20
BREADTH_AVERAGE = 50
BREADTH_HISTORY = 120
NEAR_EXTREME = 0.02
# Dec 2 2026 (user): the market regime every other read sits inside - each broad index against its own 200-session
# average, whether the session is calm or volatile for it, and how many tracked stocks hold above their own average.
REGIME_AVERAGE = 200
REGIME_SHORT_AVERAGES = (20, 50)  # Dec 5 (user): drawn with the 200-day on Market Conditions
USUAL_MOVE_SESSIONS = 252
USUAL_MOVE_MINIMUM = 120
SECTOR_PREFIX = "SECTOR:"


def _number(value) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _rounded(value, digits=6):
    return None if value is None else round(value, digits)


def bar_date(timestamp) -> str:
    """The session (or month) a daily, weekly or monthly bar belongs to. A bar stamped at midnight UTC names its
    date directly; any other stamp is a New York market time."""
    moment = datetime.fromtimestamp(int(timestamp), timezone.utc)
    if (moment.hour, moment.minute, moment.second) == (0, 0, 0):
        return moment.date().isoformat()
    return moment.astimezone(NEW_YORK).date().isoformat()


def _closes(points) -> dict[str, float]:
    closes = {}
    for point in points or ():
        close = _number(point.get("close"))
        if close is not None and close > 0:
            closes[bar_date(point["time"])] = close
    return closes


def _with_live(closes, row):
    """The stored closes with the summary row's price for its own session: replaces that session's bar, or adds the
    session when the bars stop before it."""
    session, close = row.get("date"), _number(row.get("close"))
    if not closes or not session or close is None or close <= 0 or session < max(closes):
        return closes
    return {**closes, session: close}


def _change(closes, calendar, end, sessions) -> float | None:
    start = end - sessions
    if start < 0 or end >= len(calendar):
        return None
    last, first = closes.get(calendar[end]), closes.get(calendar[start])
    return None if last is None or first is None else last / first - 1


def _daily_returns(closes, calendar, end, window):
    values = {}
    for index in range(max(1, end - window + 1), end + 1):
        value = _change(closes, calendar, index, 1)
        if value is not None:
            values[index] = value
    return values


def _statistics(closes, benchmark, calendar, end):
    own = _daily_returns(closes, calendar, end, STATISTICS_WINDOW)
    other = _daily_returns(benchmark, calendar, end, STATISTICS_WINDOW)
    pairs = [(own[index], other[index]) for index in own if index in other]
    if len(pairs) < STATISTICS_WINDOW // 2:
        return {"beta": None, "correlation": None, "sessions": len(pairs)}
    mean_own = sum(pair[0] for pair in pairs) / len(pairs)
    mean_other = sum(pair[1] for pair in pairs) / len(pairs)
    covariance = sum((a - mean_own) * (b - mean_other) for a, b in pairs)
    variance_own = sum((a - mean_own) ** 2 for a, _ in pairs)
    variance_other = sum((b - mean_other) ** 2 for _, b in pairs)
    return {
        "beta": _rounded(covariance / variance_other, 3) if variance_other > 0 else None,
        "correlation": (
            _rounded(covariance / math.sqrt(variance_own * variance_other), 3)
            if variance_own > 0 and variance_other > 0 else None
        ),
        "sessions": len(pairs),
    }


def _volatility(closes, calendar, end):
    values = list(_daily_returns(closes, calendar, end, VOLATILITY_WINDOW).values())
    if len(values) < VOLATILITY_WINDOW - 2:
        return None
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / (len(values) - 1) * 252)


def _averages(closes, calendar, length):
    """The average close of the `length` sessions ending at each session of the calendar; None where one is missing."""
    values = [closes.get(session) for session in calendar]
    result, total, missing = [None] * len(values), 0.0, 0
    for index, value in enumerate(values):
        if value is None:
            missing += 1
        else:
            total += value
        if index >= length:
            old = values[index - length]
            if old is None:
                missing -= 1
            else:
                total -= old
        if index >= length - 1 and missing == 0:
            result[index] = total / length
    return result


def _trend(closes, calendar, end, averages):
    """Which side of its long average the close is on, how far, and for how many sessions in a row. `complete` is
    False when the run reaches the first session the average is known for, so it is "at least" that long."""
    close, average = closes.get(calendar[end]), averages[end]
    if close is None or average is None:
        return None
    above, index = close >= average, end
    while index >= 0 and averages[index] is not None and (value := closes.get(calendar[index])) is not None \
            and (value >= averages[index]) == above:
        index -= 1
    complete = index >= 0 and averages[index] is not None and closes.get(calendar[index]) is not None
    return {
        "above": above, "average": _rounded(average, 4), "distance": _rounded(close / average - 1),
        "sessions": end - index, "since": calendar[index + 1], "complete": complete,
    }


def _usual_move(closes, calendar, index):
    """The median size of the daily moves of the sessions before this one (up to a year of them); None until there
    are enough. The session itself is not in it, so it can be compared with it."""
    sizes = [
        abs(value) for position in range(max(1, index - USUAL_MOVE_SESSIONS), index)
        if (value := _change(closes, calendar, position, 1)) is not None
    ]
    return (median(sizes), len(sizes)) if len(sizes) >= USUAL_MOVE_MINIMUM else (None, len(sizes))


def _day_states(closes, calendar, end):
    """index -> True (a volatile session for this series: its move was larger than its usual move) or False (calm)."""
    states = {}
    for index in range(1, end + 1):
        move, (usual, _count) = _change(closes, calendar, index, 1), _usual_move(closes, calendar, index)
        if move is not None and usual is not None:
            states[index] = abs(move) > usual
    return states


def _regime(closes, calendar, end):
    """The regime block: one row per tracked broad index, read against the first benchmark's calm and volatile days."""
    reference = next((name for name in BENCHMARKS if name in closes), None)
    if reference is None or end < 1:
        return None
    states = _day_states(closes[reference], calendar, end)
    markets = []
    for ticker, label in BROAD_MARKET.items():
        series = closes.get(ticker)
        if not series:
            continue
        averages = _averages(series, calendar, REGIME_AVERAGE)
        move = _change(series, calendar, end, 1)
        usual, counted = _usual_move(series, calendar, end)
        sizes = {True: [], False: []}
        for index, volatile in states.items():
            if index != end and (value := _change(series, calendar, index, 1)) is not None:
                sizes[volatile].append(abs(value))
        markets.append({
            "ticker": ticker, "label": label,
            "trend": _trend(series, calendar, end, averages),
            "day": None if move is None else {
                "move": _rounded(move), "usual_move": _rounded(usual), "sessions": counted,
                "state": None if usual is None else "VOLATILE" if abs(move) > usual else "CALM",
            },
            "typical_move": {
                "calm": _rounded(sum(sizes[False]) / len(sizes[False])) if sizes[False] else None,
                "volatile": _rounded(sum(sizes[True]) / len(sizes[True])) if sizes[True] else None,
                "calm_sessions": len(sizes[False]), "volatile_sessions": len(sizes[True]),
            },
            "average_series": [_rounded(value, 3) for value in averages[-SERIES_SESSIONS:]],
            # Dec 5 (user): the 20- and 50-day averages beside the 200-day, as on Stocks Research.
            **{f"average{days}_series": [_rounded(value, 3) for value in _averages(series, calendar, days)[-SERIES_SESSIONS:]]
               for days in REGIME_SHORT_AVERAGES},
        })
    return {"reference": reference, "markets": markets} if markets else None


def rotation_state(strength, change) -> str:
    if strength > 0:
        return "LEADING_STRENGTHENING" if change > 0 else "LEADING_WEAKENING"
    return "LAGGING_IMPROVING" if change > 0 else "LAGGING_DETERIORATING"


def _rotation(closes, benchmark, calendar, end):
    """Relative strength (the 20-session return minus the benchmark's) against its change over five sessions, at
    the latest session and at four earlier five-session steps, oldest first."""
    def strength(index):
        own = _change(closes, calendar, index, ROTATION_WINDOW)
        other = _change(benchmark, calendar, index, ROTATION_WINDOW)
        return None if own is None or other is None else own - other

    trail = []
    for step in range(ROTATION_TRAIL - 1, -1, -1):
        index = end - step * ROTATION_STEP
        now, before = strength(index), strength(index - ROTATION_STEP)
        if now is not None and before is not None:
            trail.append({"session": calendar[index], "strength": _rounded(now), "change": _rounded(now - before)})
    if not trail or trail[-1]["session"] != calendar[end]:
        return None
    return {"state": rotation_state(trail[-1]["strength"], trail[-1]["change"]), "trail": trail}


def _composite(members, calendar):
    """An equal-weight index (100 at its first session) of the members' one-session returns."""
    series, level = {}, 100.0
    for index, session in enumerate(calendar):
        if index:
            values = [value for closes in members if (value := _change(closes, calendar, index, 1)) is not None]
            if not values:
                continue
            level *= 1 + sum(values) / len(values)
        elif not any(session in closes for closes in members):
            continue
        series[session] = level
    return series


def _kind(ticker, sector):
    if ticker in BROAD_MARKET:
        return "BENCHMARK"
    if ticker in SECTOR_ETF_LABELS:
        return "SECTOR_ETF"
    return "ETF" if sector == "ETF" or not sector else "STOCK"


def _instrument(key, closes, calendar, end, benchmarks):
    result = {
        "returns": {str(sessions): _rounded(_change(closes, calendar, end, sessions)) for sessions in HORIZONS},
        "relative": {},
        "statistics": {},
        "rotation": {},
        "volatility20": _rounded(_volatility(closes, calendar, end), 4),
        "series": [_rounded(closes.get(session), 3) for session in calendar[-SERIES_SESSIONS:]],
    }
    for name, benchmark in benchmarks.items():
        if name == key:
            continue
        relative = {}
        for sessions in RELATIVE_HORIZONS:
            own = _change(closes, calendar, end, sessions)
            other = _change(benchmark, calendar, end, sessions)
            relative[str(sessions)] = None if own is None or other is None else _rounded(own - other)
        result["relative"][name] = relative
        result["statistics"][name] = _statistics(closes, benchmark, calendar, end)
        result["rotation"][name] = _rotation(closes, benchmark, calendar, end)
    return result


def _breadth(rows, stock_closes, calendar, end):
    def above(field):
        values = [
            float(row["close"]) >= average
            for row in rows if (average := _number(row.get(field))) is not None
        ]
        return {"above": sum(values), "evaluated": len(values)}

    changes = [value for row in rows if (value := _number(row.get("chg_pct"))) is not None]
    highs = lows = 0
    for row in rows:
        close, high, low = _number(row.get("close")), _number(row.get("high_52w")), _number(row.get("low_52w"))
        if close and high and close >= high * (1 - NEAR_EXTREME):
            highs += 1
        if close and low and close <= low * (1 + NEAR_EXTREME):
            lows += 1
    long_averages = [_averages(closes, calendar, REGIME_AVERAGE) for closes in stock_closes]
    history, line = [], 0
    for index in range(max(BREADTH_AVERAGE, end - BREADTH_HISTORY + 1), end + 1):
        over = counted = advancing = declining = 0
        long_over = long_counted = 0
        for closes, averages in zip(stock_closes, long_averages):
            if averages[index] is not None and (latest := closes.get(calendar[index])) is not None:
                long_counted += 1
                long_over += latest >= averages[index]
        for closes in stock_closes:
            window = [closes.get(session) for session in calendar[index - BREADTH_AVERAGE + 1:index + 1]]
            if None not in window:
                counted += 1
                over += window[-1] >= sum(window) / BREADTH_AVERAGE
            change = _change(closes, calendar, index, 1)
            if change is not None:
                advancing += change > 0
                declining += change < 0
        line += advancing - declining
        history.append({
            "session": calendar[index],
            "above_average50": _rounded(over / counted, 4) if counted else None,
            "above_average200": _rounded(long_over / long_counted, 4) if long_counted else None,
            "advancing": advancing,
            "declining": declining,
            "advance_decline_line": line,
        })
    return {
        "stocks": len(rows),
        "advancing": sum(value > 0 for value in changes),
        "declining": sum(value < 0 for value in changes),
        "unchanged": sum(value == 0 for value in changes),
        "sma20": above("sma_20"),
        "sma50": above("sma_50"),
        "sma200": above("sma_200"),
        "near_high": highs,
        "near_low": lows,
        "near_extreme_fraction": NEAR_EXTREME,
        "history": history,
    }


def seasonality(points, session, live_close=None):
    """Month-of-year statistics from monthly bars. The month of `session` is still forming: it is reported as
    `current` and left out of the statistics."""
    closes = _closes(points)
    months = sorted((int(key[:4]), int(key[5:7]), close) for key, close in closes.items())
    current_key = (int(session[:4]), int(session[5:7]))
    by_month, current = defaultdict(list), None
    for (year, month, close), (last_year, last_month, last_close) in zip(months[1:], months):
        if (last_year * 12 + last_month) + 1 != year * 12 + month:
            continue
        if (year, month) == current_key:
            current = (live_close or close) / last_close - 1
        elif (year, month) < current_key:
            by_month[month].append((year, close / last_close - 1))
    if current is None and months and live_close:
        year, month, close = months[-1]
        if year * 12 + month + 1 == current_key[0] * 12 + current_key[1]:
            current = live_close / close - 1
    rows = []
    for month in range(1, 13):
        values = [value for _, value in by_month[month]]
        rows.append({
            "month": month,
            "observations": len(values),
            "average": _rounded(sum(values) / len(values)) if values else None,
            "median": _rounded(median(values)) if values else None,
            "positive_fraction": _rounded(sum(value > 0 for value in values) / len(values), 4) if values else None,
            "best": _rounded(max(values)) if values else None,
            "worst": _rounded(min(values)) if values else None,
            "years": [[year, _rounded(value)] for year, value in by_month[month]],
        })
    observed = [year * 100 + month for year, month, _ in months]
    return {
        "months": rows,
        "current": {"month": current_key[1], "year": current_key[0], "value": _rounded(current)},
        "first_month": f"{observed[0] // 100}-{observed[0] % 100:02d}" if observed else None,
        "observations": sum(row["observations"] for row in rows),
    }


def _weekdays(closes, calendar, end):
    grouped = defaultdict(list)
    for index, value in _daily_returns(closes, calendar, end, len(calendar)).items():
        grouped[datetime.fromisoformat(calendar[index]).weekday()].append(value)
    return [
        {
            "weekday": weekday,
            "observations": len(grouped[weekday]),
            "average": _rounded(sum(grouped[weekday]) / len(grouped[weekday])) if grouped[weekday] else None,
            "positive_fraction": (
                _rounded(sum(value > 0 for value in grouped[weekday]) / len(grouped[weekday]), 4)
                if grouped[weekday] else None
            ),
        }
        for weekday in range(5)
    ]


def build_market_board(summary, daily, monthly, unavailable=None, fallback=None):
    """The board for one retained summary. `daily` and `monthly` map a ticker to its chart points; a ticker with no
    daily bars keeps its one-session values and is listed in `unavailable`. `fallback` (Nov 28, P1-2; None = the
    board as before): the members the summary lacks, from the newest earlier publication that has each
    (`RealtimeTickerWorkspaceRepository.summary_member_fallback`); see `MEMBER_FALLBACK_SWITCH`."""
    publication = summary["publication"]
    session = publication["session"]
    rows = {row["ticker"]: row for row in summary["overview"]}
    fallback_rows = {}
    if fallback:
        fallback_rows = {ticker: item for ticker, item in fallback["rows"].items() if ticker not in rows}
        rows = dict(sorted({**rows, **{ticker: item["row"] for ticker, item in fallback_rows.items()}}.items()))
    unavailable = dict(unavailable or {})
    if fallback:
        for ticker in fallback.get("missing", ()):
            if ticker not in rows:
                unavailable.setdefault(ticker, "NOT_IN_PUBLICATION")
    closes = {}
    for ticker, row in rows.items():
        series = _with_live(_closes(daily.get(ticker)), row)
        if series:
            closes[ticker] = series
        else:
            unavailable.setdefault(ticker, "NO_DAILY_BARS")
    reference = next((name for name in BENCHMARKS if name in closes), None) or max(
        closes, key=lambda name: len(closes[name]), default=None)
    calendar = sorted(closes[reference]) if reference else []
    end = len(calendar) - 1
    benchmarks = {name: closes[name] for name in BENCHMARKS if name in closes}

    groups = defaultdict(list)
    for ticker, row in rows.items():
        if _kind(ticker, row.get("sector")) == "STOCK":
            groups[row["sector"]].append(ticker)

    instruments = []
    for ticker, row in rows.items():
        kind = _kind(ticker, row.get("sector"))
        close = _number(row.get("close"))
        low, high = _number(row.get("low_52w")), _number(row.get("high_52w"))
        proxy = SECTOR_PROXY.get(row.get("sector")) if kind == "STOCK" else None
        item = {
            "key": ticker,
            "ticker": ticker,
            "label": BROAD_MARKET.get(ticker) or SECTOR_ETF_LABELS.get(ticker) or row.get("sector") or ticker,
            "kind": kind,
            "sector": row.get("sector") if kind == "STOCK" else None,
            "sector_key": SECTOR_PREFIX + row["sector"] if kind == "STOCK" else None,
            "proxy": proxy if proxy in rows else None,
            "close": close,
            "session": row.get("date"),
            "return1": None if _number(row.get("chg_pct")) is None else _rounded(float(row["chg_pct"]) / 100),
            "relative_volume": _number(row.get("rel_vol")),
            "range252": {
                "low": low, "high": high,
                "position": (
                    _rounded(max(0.0, min(1.0, (close - low) / (high - low))), 4)
                    if close is not None and low is not None and high is not None and high > low else None
                ),
            },
            "above_sma": {
                str(length): None if (average := _number(row.get(f"sma_{length}"))) is None or close is None
                else close >= average
                for length in (20, 50, 200)
            },
        }
        if ticker in closes and calendar:
            item.update(_instrument(ticker, closes[ticker], calendar, end, benchmarks))
            for name, relative in item["relative"].items():
                other = _number(rows.get(name, {}).get("chg_pct"))
                if item["return1"] is not None and other is not None:
                    relative["1"] = _rounded(item["return1"] - other / 100)
        if ticker in fallback_rows:
            # Nov 28 (P1-2): this member is not in the summary; its values are from an earlier publication.
            source = fallback_rows[ticker]
            item["fallback"] = {key: source[key] for key in (
                "reason", "as_of", "summary_snapshot_id", "workspace_snapshot_id")}
        instruments.append(item)

    for sector, members in sorted(groups.items()):
        member_closes = [closes[ticker] for ticker in members if ticker in closes]
        changes = [value for ticker in members if (value := _number(rows[ticker].get("chg_pct"))) is not None]
        proxy = SECTOR_PROXY.get(sector)
        item = {
            "key": SECTOR_PREFIX + sector,
            "ticker": None,
            "label": sector,
            "kind": "SECTOR",
            "sector": sector,
            "sector_key": SECTOR_PREFIX + sector,
            "proxy": proxy if proxy in rows else None,
            "members": sorted(members),
            "advancing": sum(value > 0 for value in changes),
            "declining": sum(value < 0 for value in changes),
            "return1": _rounded(sum(changes) / len(changes) / 100) if changes else None,
        }
        composite = _composite(member_closes, calendar) if member_closes else {}
        if composite:
            item.update(_instrument(item["key"], composite, calendar, end, benchmarks))
            for name, relative in item["relative"].items():
                other = _number(rows.get(name, {}).get("chg_pct"))
                if item["return1"] is not None and other is not None:
                    relative["1"] = _rounded(item["return1"] - other / 100)
        instruments.append(item)

    stock_rows = [row for ticker, row in rows.items() if _kind(ticker, row.get("sector")) == "STOCK"]
    stock_closes = [closes[row["ticker"]] for row in stock_rows if row["ticker"] in closes]
    seasonal = {
        ticker: seasonality(points, session, _number(rows[ticker].get("close")))
        for ticker, points in monthly.items() if ticker in rows and points
    }
    board = {
        "contract": CONTRACT,
        "status": publication["status"],
        "stale": publication["status"] != "READY",
        "session": session,
        "expected_session": publication["expected_market_time"][:10],
        "as_of": publication["market_time"],
        "generated_at": publication["generated_at"],
        "snapshot_id": publication["snapshot_id"],
        "cohort_id": publication.get("cohort_id"),
        "price_basis": publication.get("price_basis"),
        "benchmarks": list(benchmarks),
        "calendar": calendar[-SERIES_SESSIONS:],
        "daily_sessions": len(calendar),
        "instruments": instruments,
        "breadth": _breadth(stock_rows, stock_closes, calendar, end) if calendar else None,
        "regime": _regime(closes, calendar, end) if calendar else None,
        "seasonality": seasonal,
        "weekdays": {
            ticker: _weekdays(closes[ticker], calendar, end)
            for ticker in rows if ticker in closes and calendar
        },
        "definitions": {
            "horizons": list(HORIZONS),
            "relative_horizons": list(RELATIVE_HORIZONS),
            "rotation_window": ROTATION_WINDOW,
            "rotation_step": ROTATION_STEP,
            "statistics_window": STATISTICS_WINDOW,
            "volatility_window": VOLATILITY_WINDOW,
            "breadth_average": BREADTH_AVERAGE,
            "regime_average": REGIME_AVERAGE,
            "usual_move_sessions": USUAL_MOVE_SESSIONS,
            "usual_move_minimum": USUAL_MOVE_MINIMUM,
        },
        "unavailable": unavailable,
        # Members with no sector: other ETFs, and stocks whose SIC code maps to none. They are in no sector row,
        # the stocks table or breadth, so the page names them.
        "unclassified": sorted(ticker for ticker, row in rows.items() if _kind(ticker, row.get("sector")) == "ETF"),
        "provider_fetch_performed": False,
    }
    if publication.get("bar_date"):
        # Nov 25: running-close rows - `as_of` is the live price's time; the daily bars (open / high / low / volume,
        # relative volume) end with this completed session.
        board["bar_date"] = publication["bar_date"]
    if fallback_rows:
        board["fallback_members"] = sorted(fallback_rows)
    return board


# Nov 28 2026 (fix session, item P1-2 backend). Nov 27 E:18:00 (the session close) published 17 of 147 Ticker
# Workspaces (130 failed in the close projection, P0-2), and its summary - the one the board is built from until the
# next session's first window - had rows for those 17 only: the "Session close" board showed 23 instruments and no
# SPY / QQQ / IWM / sector ETFs ("Not tracked").
# REALTIME_V2_API_MARKET_BOARD_MEMBER_FALLBACK (API role; read per board request):
# - unset / blank / OFF: the board as before, byte for byte (members the summary lacks are not on it).
# - RECORD: the board as before; the fallback is looked up and one `MARKET_BOARD_MEMBER_FALLBACK_RECORD` line per
#   summary snapshot names how many members it would add (and the benchmarks among them).
# - ON: each member the summary names unavailable is taken from the newest earlier summary of the same cohort and
#   session that has it (the window before, whose row was built from that member's newest workspace - the one the
#   release still points to), verified by its stored digests. Its instrument carries `fallback` {reason, as_of (that
#   publication's cutoff), summary_snapshot_id, workspace_snapshot_id}; the board lists them in
#   `fallback_members`, and a member found nowhere is in `unavailable` as NOT_IN_PUBLICATION. Benchmarks, sectors,
#   breadth and rotation then include them. A board with nothing missing is unchanged.
# Anything but OFF / RECORD / ON raises (the board answers 503).
MEMBER_FALLBACK_SWITCH = "REALTIME_V2_API_MARKET_BOARD_MEMBER_FALLBACK"


def member_fallback_mode(environ=None) -> str:
    import os

    raw = (os.environ if environ is None else environ).get(MEMBER_FALLBACK_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "RECORD", "ON"):
        raise ValueError(f"{MEMBER_FALLBACK_SWITCH} must be OFF, RECORD or ON, not {raw!r}")
    return value


def fallback_signature(fallback):
    """What a board built with `fallback` depends on beyond its summary (None without one)."""
    if not fallback:
        return None
    return (tuple(sorted((ticker, item["summary_snapshot_id"], item["workspace_snapshot_id"])
                         for ticker, item in fallback["rows"].items())), tuple(sorted(fallback.get("missing", ()))))


class MarketBoardReader:
    """Builds the board for a summary. The board is kept per summary snapshot, so every new window gets its own.
    The members' daily and monthly bars are loaded once per cohort and session: completed bars do not change during
    a session, and the session's own price comes from the summary row. `ttl` (seconds) reloads them sooner."""

    def __init__(self, *, clock=time.monotonic, ttl=None):
        self._clock, self._ttl = clock, ttl
        self._lock = Lock()
        self._series = None
        self._board = None

    def read(self, summary, load_series, fallback=None):
        """`load_series()` returns interval -> ticker -> chart points for "1d" and "1mo" (one bulk read).
        `fallback`: see `build_market_board` (None = as before)."""
        publication = summary["publication"]
        tickers = tuple(row["ticker"] for row in summary["overview"])
        board_key = (publication.get("cohort_id"), publication["snapshot_id"], publication["status"])
        signature = fallback_signature(fallback)
        if signature is not None:
            tickers += tuple(sorted(fallback["rows"]))
            board_key += (signature,)
        with self._lock:
            if self._board is not None and self._board[0] == board_key:
                return self._board[1]
            series_key = (publication.get("cohort_id"), publication["session"], tickers)
            now = self._clock()
            expired = self._ttl is not None and self._series is not None and now - self._series[1] > self._ttl
            if self._series is None or self._series[0] != series_key or expired:
                loaded = load_series()
                self._series = (series_key, now, loaded.get("1d", {}), loaded.get("1mo", {}))
            _, _, daily, monthly = self._series
            board = (build_market_board(summary, daily, monthly) if signature is None
                     else build_market_board(summary, daily, monthly, fallback=fallback))
            self._board = (board_key, board)
            return board
