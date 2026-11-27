"""Stocks Research (Nov 26, user): one stock's research read and the board of every tracked ticker.

Computed at read time from two stored things and nothing else:

- completed daily bars (the bulk chart read Market Conditions uses, reaching further back so a 200-day average exists
  for every charted session) and monthly bars (seasonality);
- `rt.strategy_session_facts`: each session's six strategy states per ticker (see `strategy_session_facts.py`).

What the page reads from it: the trend (price against its 20, 50 and 200-day averages), a list of direction readings,
volatility and its place in the stock's own year, strength against SPY, QQQ and the sector ETF, each strategy across
sessions, what followed each active setup, and the levels around the last close.

Everything is of completed sessions: the forming session is not in it. Outcomes are hindsight over the stored window,
without costs. Read-only; nothing is stored. The whole universe is built once per cohort session (bars) and strategy
history date, kept in memory, and each stock's answer is cut from it without another query.
"""
from __future__ import annotations

import math
import time
from collections import OrderedDict
from statistics import median
from threading import Lock

import numpy as np

from .market_board import SECTOR_PROXY, _kind, _number, bar_date, seasonality
from .strategy_session_facts import RULE_VERSION, STRATEGIES

CONTRACT = "stock-research-v1"
BOARD_CONTRACT = "stock-research-board-v1"
BENCHMARKS = ("SPY", "QQQ")
WINDOW = 250
HORIZONS = (5, 10, 20)
BOARD_SESSIONS = 10
RELATIVE_HORIZONS = (5, 20, 60, 120)
STATISTICS_WINDOW = 60
LEVEL_REACH = 0.2
LIVE_RETURNS = (5, 20, 60)
FACTS_RECHECK_SECONDS = 300
STOCK_CACHE = 64
TREND_LABELS = {2: "Uptrend", 1: "Uptrend, pulling back", 0: "No trend", -1: "Downtrend, bouncing", -2: "Downtrend"}
NOT_EVALUATED = "Not evaluated"
# Reaches about 520 sessions back: 250 charted sessions, each with a 200-day average and a 20-session slope behind it.
SERIES_LOOKBACKS_DAYS = {"1d": 800, "1mo": 366 * 6}


def _r(value, digits=4):
    if value is None:
        return None
    value = float(value)
    return round(value, digits) if math.isfinite(value) else None


def rolling_mean(values, length):
    out = np.full(len(values), np.nan)
    if len(values) >= length:
        total = np.cumsum(np.insert(values, 0, 0.0))
        out[length - 1:] = (total[length:] - total[:-length]) / length
    return out


def rolling_std(values, length):
    """Sample standard deviation over a moving window (NaN inputs give NaN until the window is clear of them)."""
    out = np.full(len(values), np.nan)
    if len(values) >= length:
        out[length - 1:] = np.lib.stride_tricks.sliding_window_view(values, length).std(axis=1, ddof=1)
    return out


def ema(values, span):
    out = np.empty(len(values))
    alpha, level = 2.0 / (span + 1), values[0] if len(values) else 0.0
    for index, value in enumerate(values):
        level = level + alpha * (value - level)
        out[index] = level
    return out


def wilder(values, period):
    """Wilder's smoothing; NaN until `period` values have been seen."""
    out = np.full(len(values), np.nan)
    level = None
    for index, value in enumerate(values):
        if not math.isfinite(value):
            continue
        level = value if level is None else level + (value - level) / period
        if index >= period - 1:
            out[index] = level
    return out


def indicators(bars) -> dict:
    """The series the page reads, from one ticker's daily bars (numpy arrays `high`, `low`, `close`)."""
    close, high, low = bars["close"], bars["high"], bars["low"]
    out = {"close": close}
    for length in (20, 50, 200):
        out[f"sma{length}"] = rolling_mean(close, length)
    with np.errstate(divide="ignore", invalid="ignore"):
        change = np.diff(close, prepend=close[:1])
        gain, loss = wilder(np.maximum(change, 0), 14), wilder(np.maximum(-change, 0), 14)
        out["rsi"] = np.where(loss == 0, 100.0, 100 - 100 / (1 + gain / loss))
        out["rsi"][~np.isfinite(gain)] = np.nan
        previous = np.concatenate((close[:1], close[:-1]))
        true_range = np.maximum(high - low, np.maximum(np.abs(high - previous), np.abs(low - previous)))
        atr = wilder(true_range, 14)
        up, down = np.diff(high, prepend=high[:1]), -np.diff(low, prepend=low[:1])
        plus = np.where((up > down) & (up > 0), up, 0.0)
        minus = np.where((down > up) & (down > 0), down, 0.0)
        out["plus_di"], out["minus_di"] = 100 * wilder(plus, 14) / atr, 100 * wilder(minus, 14) / atr
        spread = 100 * np.abs(out["plus_di"] - out["minus_di"]) / (out["plus_di"] + out["minus_di"])
        out["adx"] = wilder(spread, 14)
        out["atr_pct"] = atr / close
        returns = np.concatenate(([np.nan], np.log(close[1:] / close[:-1])))
        out["hv20"] = rolling_std(returns, 20) * math.sqrt(252)
        out["hv60"] = rolling_std(returns, 60) * math.sqrt(252)
        out["bb_width"] = 4 * rolling_std(close, 20) / out["sma20"]
        macd = ema(close, 12) - ema(close, 26)
        out["macd_hist"] = macd - ema(macd, 9)
        sma50, sma200 = out["sma50"], out["sma200"]
        earlier = np.concatenate((np.full(min(20, len(sma50)), np.nan), sma50[:-20]))
        rising, falling = sma50 > earlier, sma50 < earlier
        up_trend = (close > sma50) & (sma50 > sma200) & rising
        down_trend = (close < sma50) & (sma50 < sma200) & falling
        trend = np.where(up_trend, np.where(close >= out["sma20"], 2.0, 1.0),
                         np.where(down_trend, np.where(close <= out["sma20"], -2.0, -1.0), 0.0))
        # Unknown until a 200-day average and a 50-day average of 20 sessions earlier both exist.
        trend[~(np.isfinite(sma200) & np.isfinite(earlier))] = np.nan
        out["trend"] = trend
    return out


def _bars(points):
    """Daily chart points as arrays, one bar per session date, positive closes only."""
    seen = {}
    for point in points or ():
        close = point.get("close")
        if close is not None and close > 0:
            seen[bar_date(point["time"])] = point
    dates = sorted(seen)
    column = lambda name: np.array([float(seen[day].get(name) or seen[day]["close"]) for day in dates], dtype=float)  # noqa: E731
    return {"dates": dates, "index": {day: at for at, day in enumerate(dates)}, "open": column("open"), "high": column("high"),
            "low": column("low"), "close": column("close"), "volume": [int(seen[day].get("volume") or 0) for day in dates]}


def _stats(values, drift=0.0):
    if not values:
        return {"n": 0, "hit": None, "median": None, "average": None, "excess": None}
    average = sum(values) / len(values)
    return {"n": len(values), "hit": _r(sum(value > 0 for value in values) / len(values)), "median": _r(median(values)),
            "average": _r(average), "excess": _r(average - drift)}


def _percentile(series):
    known = series[np.isfinite(series)]
    return None if not len(known) or not math.isfinite(series[-1]) else _r(float(np.mean(known <= series[-1])), 2)


class Universe:
    """Every tracked ticker's bars, indicators and strategy lanes for one cohort session; the board and each stock's
    answer are cut from it."""

    def __init__(self, summary, daily, monthly, facts):
        publication = summary["publication"]
        self.publication = publication
        self.sectors = {row["ticker"]: row.get("sector") for row in summary["overview"]}
        self.kinds = {ticker: ("STOCK" if _kind(ticker, sector) == "STOCK" else "ETF") for ticker, sector in self.sectors.items()}
        self.bars = {ticker: _bars(daily.get(ticker)) for ticker in self.sectors}
        self.bars = {ticker: bars for ticker, bars in self.bars.items() if len(bars["dates"]) >= 2}
        self.unavailable = sorted(ticker for ticker in self.sectors if ticker not in self.bars)
        self.ind = {ticker: indicators(bars) for ticker, bars in self.bars.items()}
        self.monthly = monthly
        self.facts = facts
        self.session = max((bars["dates"][-1] for bars in self.bars.values()), default=None)
        self.lanes = {ticker: self._lanes(ticker) for ticker in self.bars}
        self.entries = {ticker: self._entries(ticker) for ticker in self.bars}
        self.stocks = [ticker for ticker in self.bars if self.kinds[ticker] == "STOCK"]
        ranked = sorted((ticker for ticker in self.stocks if self._return(ticker, 60) is not None), key=lambda ticker: self._return(ticker, 60))
        self.rank = {ticker: index / max(1, len(ranked) - 1) for index, ticker in enumerate(ranked)}
        self.pooled = self._pooled()
        self.reads = {ticker: self._reads(ticker) for ticker in self.bars}
        self.board = self._board()

    # ---- strategy lanes
    def _window(self, ticker):
        return self.bars[ticker]["dates"][-WINDOW:]

    def _lanes(self, ticker):
        stored = self.facts["lanes"].get(ticker, {})
        return {key: [stored.get(key, {}).get(day) for day in self._window(ticker)] for key, _label, _contract in STRATEGIES}

    def _entries(self, ticker):
        """Per strategy: (direction, bar index) of every session an active setup began (the session before it was
        evaluated and was not the same active side)."""
        offset, found = len(self.bars[ticker]["dates"]) - len(self._window(ticker)), {}
        for key, lane in self.lanes[ticker].items():
            starts = []
            for index in range(1, len(lane)):
                cell, before = lane[index], lane[index - 1]
                if cell and before and cell[1] == 2 and cell[0] and not (before[1] == 2 and before[0] == cell[0]):
                    starts.append((cell[0], offset + index))
            found[key] = starts
        return found

    def _forward(self, ticker, starts, horizon):
        close = self.ind[ticker]["close"]
        return [direction * (close[index + horizon] / close[index] - 1) for direction, index in starts if index + horizon < len(close)]

    def _drift(self, ticker, horizon):
        close = self.ind[ticker]["close"][-WINDOW:]
        return float(np.mean(close[horizon:] / close[:-horizon] - 1)) if len(close) > horizon else 0.0

    def _pooled(self):
        pooled = {}
        for key, _label, _contract in STRATEGIES:
            pooled[key] = {}
            for horizon in HORIZONS:
                values, drifts = [], []
                for ticker in self.stocks:
                    starts = [start for start in self.entries[ticker][key] if start[1] + horizon < len(self.ind[ticker]["close"])]
                    values.extend(self._forward(ticker, starts, horizon))
                    drifts.extend(direction * self._drift(ticker, horizon) for direction, _ in starts)
                pooled[key][str(horizon)] = _stats(values, sum(drifts) / len(drifts) if drifts else 0.0)
        return pooled

    def outcomes(self, ticker):
        rows = []
        for key, label, _contract in STRATEGIES:
            own = {}
            for horizon in HORIZONS:
                starts = [start for start in self.entries[ticker][key] if start[1] + horizon < len(self.ind[ticker]["close"])]
                drift = sum(direction for direction, _ in starts) / len(starts) * self._drift(ticker, horizon) if starts else 0.0
                own[str(horizon)] = _stats(self._forward(ticker, starts, horizon), drift)
            longs = sum(direction > 0 for direction, _ in self.entries[ticker][key])
            rows.append({"key": key, "label": label, "long_entries": longs, "short_entries": len(self.entries[ticker][key]) - longs,
                         "stock": own, "all": self.pooled[key]})
        return rows

    # ---- reads
    def _return(self, ticker, sessions):
        close = self.ind[ticker]["close"]
        return None if len(close) <= sessions else float(close[-1] / close[-1 - sessions] - 1)

    def _aligned(self, ticker, benchmark):
        """The benchmark's closes on the ticker's own sessions (NaN where it has no bar)."""
        other = self.bars[benchmark]
        return np.array([other["close"][other["index"][day]] if day in other["index"] else np.nan for day in self.bars[ticker]["dates"]])

    def relative(self, ticker, benchmark):
        if benchmark is None or benchmark == ticker or benchmark not in self.bars:
            return None
        own, other = self.ind[ticker]["close"], self._aligned(ticker, benchmark)
        if not math.isfinite(other[-1]):
            return None
        rel = {}
        for sessions in RELATIVE_HORIZONS:
            known = len(own) > sessions and math.isfinite(other[-1 - sessions])
            rel[str(sessions)] = _r(own[-1] / own[-1 - sessions] - other[-1] / other[-1 - sessions]) if known else None
        beta = correlation = None
        a, b = own[-STATISTICS_WINDOW - 1:], other[-STATISTICS_WINDOW - 1:]
        if len(a) == STATISTICS_WINDOW + 1 and np.isfinite(b).all():
            x, y = np.diff(np.log(b)), np.diff(np.log(a))
            if x.std() > 0 and y.std() > 0:
                beta, correlation = _r(np.cov(y, x)[0, 1] / np.var(x, ddof=1), 2), _r(np.corrcoef(y, x)[0, 1], 2)
        ratio = own / other
        fast, slow = rolling_mean(ratio, 20)[-1], rolling_mean(ratio, 50)[-1]
        recent = ratio[-60:]
        return {"benchmark": benchmark, "relative": rel, "beta": beta, "correlation": correlation,
                "ratio_trend": None if not (math.isfinite(fast) and math.isfinite(slow)) else "RISING" if fast > slow else "FALLING",
                "ratio_high_60": bool(np.isfinite(recent).all() and len(recent) == 60 and ratio[-1] >= recent.max() * 0.999),
                "ratio_low_60": bool(np.isfinite(recent).all() and len(recent) == 60 and ratio[-1] <= recent.min() * 1.001),
                "closes": [_r(value, 2) for value in other[-WINDOW:]]}

    def sector_etf(self, ticker):
        proxy = SECTOR_PROXY.get(self.sectors.get(ticker)) if self.kinds[ticker] == "STOCK" else None
        return proxy if proxy in self.bars else None

    def _reads(self, ticker):
        ind, bars = self.ind[ticker], self.bars[ticker]
        close, last = ind["close"], float(ind["close"][-1])
        number = lambda name, back=1: float(ind[name][-back]) if len(close) >= back and math.isfinite(ind[name][-back]) else None  # noqa: E731
        trend = int(ind["trend"][-1]) if math.isfinite(ind["trend"][-1]) else None
        signs = np.sign(ind["trend"][-WINDOW:])
        since = 0 if trend is None else next((index for index in range(1, len(signs)) if not signs[-1 - index] == signs[-1]), len(signs))
        sma50, sma50_before, sma200 = number("sma50"), number("sma50", 21), number("sma200")
        slope = None if sma50 is None or sma50_before is None else sma50 / sma50_before - 1
        adx, rsi, plus, minus = number("adx"), number("rsi"), number("plus_di"), number("minus_di")
        hist, hist_before = number("macd_hist"), number("macd_hist", 3)
        hv, width = ind["hv20"][-WINDOW:], ind["bb_width"][-WINDOW:]
        hv_last, hv_before = number("hv20"), number("hv20", 6)
        width_rank = _percentile(width)
        high, low = float(bars["high"][-252:].max()), float(bars["low"][-252:].min())
        relatives = [item for item in (self.relative(ticker, name) for name in (*BENCHMARKS, self.sector_etf(ticker))) if item]
        evidence = []
        add = lambda group, name, value, lean: evidence.append({"group": group, "name": name, "value": value, "lean": int(lean)})  # noqa: E731
        if sma200 is not None and trend is not None:
            add("Trend", "Trend structure", TREND_LABELS[trend] + ("" if trend else " · above 200-day" if last > sma200 else " · below 200-day"), np.sign(trend))
        if sma200 is not None:
            add("Trend", "Price against 200-day average", f"{(last / sma200 - 1) * 100:+.1f}%", 1 if last > sma200 else -1)
        if slope is not None:
            add("Trend", "50-day average slope (20 sessions)", f"{slope * 100:+.1f}%", 1 if slope > 0.005 else -1 if slope < -0.005 else 0)
        if hist is not None and hist_before is not None:
            rising = hist > hist_before
            add("Momentum", "MACD histogram", f"{'above' if hist > 0 else 'below'} zero, {'rising' if rising else 'falling'}",
                1 if hist > 0 and rising else -1 if hist < 0 and not rising else 0)
        if rsi is not None:
            add("Momentum", "RSI 14", f"{rsi:.0f}", 1 if rsi > 55 else -1 if rsi < 45 else 0)
        if adx is not None and plus is not None and minus is not None:
            add("Momentum", f"+DI against −DI (ADX {adx:.0f})", f"{plus:.0f} / {minus:.0f}", 0 if adx < 20 else 1 if plus > minus else -1)
        for item in relatives:
            value = item["relative"]["20"]
            if value is not None:
                add("Relative strength", f"20 sessions against {item['benchmark']}", f"{value * 100:+.1f} pts", 1 if value > 0.01 else -1 if value < -0.01 else 0)
        for key, label, _contract in STRATEGIES:
            cell = self.lanes[ticker][key][-1] if self.lanes[ticker][key] else None
            if cell:
                add("Strategies", label, cell[2] + (" (context only)" if cell[1] == 1 else ""), cell[0] if cell[1] == 2 else 0)
        longs, shorts = sum(item["lean"] > 0 for item in evidence), sum(item["lean"] < 0 for item in evidence)
        net = longs - shorts
        return {
            "trend": {"state": trend, "label": "Not enough history" if trend is None else TREND_LABELS[trend], "sessions": int(since), "adx": _r(adx, 1),
                      "strength": None if adx is None else "weak" if adx < 20 else "strong" if adx >= 35 else "established",
                      "slope50": _r(slope), "distance": {str(length): _r(last / value - 1) if (value := number(f"sma{length}")) else None for length in (20, 50, 200)},
                      "range_position": _r((last - low) / (high - low), 3) if high > low else None, "high_52w": _r(high, 2), "low_52w": _r(low, 2)},
            "direction": {"label": "Long bias" if net >= 4 else "Short bias" if net <= -4 else "Leaning long" if net >= 2 else "Leaning short" if net <= -2 else "Mixed",
                          "long": longs, "short": shorts, "neutral": len(evidence) - longs - shorts, "net": net, "evidence": evidence},
            "volatility": {"hv20": _r(hv_last), "hv60": _r(number("hv60")), "hv_percentile": _percentile(hv), "atr_pct": _r(number("atr_pct")),
                           "bb_width": _r(number("bb_width")), "bb_width_percentile": width_rank,
                           "state": None if width_rank is None else "Compressed" if width_rank <= 0.2 else "Expanded" if width_rank >= 0.8 else "Normal",
                           "direction": None if hv_last is None or hv_before is None else "rising" if hv_last > hv_before else "falling",
                           "expected_move_1d": _r(number("atr_pct")), "expected_move_5d": _r(hv_last * math.sqrt(5 / 252)) if hv_last is not None else None},
            "relative": {"benchmarks": relatives, "sector_etf": self.sector_etf(ticker), "rank_60": _r(self.rank.get(ticker), 2)},
        }

    def levels(self, ticker):
        ind, bars = self.ind[ticker], self.bars[ticker]
        last, out = float(ind["close"][-1]), []
        def add(price, label, kind, top=None):
            if price is not None and math.isfinite(price) and price > 0:
                out.append({"price": _r(price, 2), "top": _r(top, 2) if top else None, "label": label, "kind": kind})
        for length in (20, 50, 200):
            add(float(ind[f"sma{length}"][-1]), f"{length}-day average", "average")
        add(float(bars["high"][-252:].max()), "52-week high", "range")
        add(float(bars["low"][-252:].min()), "52-week low", "range")
        details = self.facts["details"].get(ticker, {}) if self._facts_current(ticker) else {}
        for zone in (details.get("gaps") or {}).get("zones", ()):
            if zone.get("gap_low") and zone.get("gap_high"):
                fill = zone.get("fill_pct")
                add(zone["gap_low"], f"Open gap {str(zone.get('gap_direction', '')).lower()} · {str(zone.get('gap_date', ''))[5:]}"
                    + (f" · {fill:.0f}% filled" if isinstance(fill, (int, float)) else ""), "gap", zone["gap_high"])
        for zone in (details.get("fvg") or {}).get("zones", ())[:3]:
            if zone.get("fvg_low") and zone.get("fvg_high"):
                add(zone["fvg_low"], f"{str(zone.get('fvg_type', '')).split()[0]} fair value gap · {str(zone.get('gap_date', ''))[5:]} · {str(zone.get('status', '')).lower()}", "fvg", zone["fvg_high"])
        fib = (details.get("fibonacci") or {}).get("primary")
        if fib:
            for name, field in (("23.6%", "fib_236"), ("38.2%", "fib_382"), ("50%", "fib_500"), ("61.8%", "fib_618"), ("78.6%", "fib_786")):
                add(fib.get(field), f"Fibonacci {name}", "fibonacci")
            add(fib.get("swing_high"), f"Swing high · {str(fib.get('swing_high_date', ''))[5:]}", "swing")
            add(fib.get("swing_low"), f"Swing low · {str(fib.get('swing_low_date', ''))[5:]}", "swing")
        for item in out:
            inside = item["top"] is not None and item["price"] <= last <= item["top"]
            centre = (item["price"] + item["top"]) / 2 if item["top"] else item["price"]
            item["distance"] = 0.0 if inside else _r(centre / last - 1)
        near = [item for item in out if abs(item["distance"]) <= LEVEL_REACH]
        return sorted(near, key=lambda item: -(item["top"] or item["price"]))

    def _facts_current(self, ticker):
        """The newest strategy rows describe the ticker's last bar (not an older session)."""
        latest = self.facts["latest"]
        return latest is not None and str(latest) == self.bars[ticker]["dates"][-1]

    def strategy_cards(self, ticker):
        cards = []
        details = self.facts["details"].get(ticker, {}) if self._facts_current(ticker) else {}
        for key, label, _contract in STRATEGIES:
            lane = self.lanes[ticker][key]
            cell = lane[-1] if lane else None
            if not cell:
                cards.append({"key": key, "label": label, "direction": 0, "strength": 0, "state": NOT_EVALUATED, "evaluated": False,
                              "run": 0, "previous": None, "active_20": sum(bool(item) and item[1] == 2 for item in lane[-20:]), "detail": None})
                continue
            run = next((index for index in range(len(lane)) if not lane[-1 - index] or lane[-1 - index][:2] != cell[:2]), len(lane))
            before = lane[-1 - run] if run < len(lane) else None
            cards.append({"key": key, "label": label, "direction": cell[0], "strength": cell[1], "state": cell[2], "evaluated": True, "run": run,
                          "previous": before[2] if before else None, "active_20": sum(bool(item) and item[1] == 2 for item in lane[-20:]),
                          "detail": (details.get(key) or {}).get("primary")})
        return cards

    def coverage(self, ticker):
        days = [day for day, cell in zip(self._window(ticker), next(iter(self.lanes[ticker].values()), [])) if cell]
        evaluated = {day for lane in self.lanes[ticker].values() for day, cell in zip(self._window(ticker), lane) if cell}
        return {"available": bool(evaluated), "sessions": len(evaluated), "first": min(evaluated) if evaluated else None,
                "latest": None if self.facts["latest"] is None else str(self.facts["latest"]), "current": self._facts_current(ticker),
                "reconstructed": bool(self.facts["reconstructed"]), "rule_version": RULE_VERSION, "gaps": len(days)}

    def stock(self, ticker):
        ind, bars = self.ind[ticker], self.bars[ticker]
        cut = lambda name, digits=4: [_r(value, digits) for value in ind[name][-WINDOW:]]  # noqa: E731
        lanes = []
        for key, label, _contract in STRATEGIES:
            lane = self.lanes[ticker][key]
            lanes.append({"key": key, "label": label, "cells": [[cell[0], cell[1]] if cell else [0, 0] for cell in lane],
                          "states": [cell[2] if cell else NOT_EVALUATED for cell in lane], "evaluated": [bool(cell) for cell in lane]})
        monthly = self.monthly.get(ticker)
        return {
            "contract": CONTRACT, "ticker": ticker, "sector": self.sectors.get(ticker), "kind": self.kinds[ticker],
            "session": bars["dates"][-1], "sessions": self._window(ticker), "cohort_id": self.publication.get("cohort_id"),
            "close": cut("close", 2), "volume": bars["volume"][-WINDOW:],
            "series": {name: cut(name, 2 if name.startswith("sma") else 4) for name in
                       ("sma20", "sma50", "sma200", "rsi", "adx", "plus_di", "minus_di", "hv20", "hv60", "atr_pct", "bb_width", "macd_hist")},
            "trend": [int(value) if math.isfinite(value) else None for value in ind["trend"][-WINDOW:]], "lanes": lanes, "reads": self.reads[ticker],
            "strategies": self.strategy_cards(ticker), "outcomes": self.outcomes(ticker), "levels": self.levels(ticker),
            "seasonality": seasonality(monthly, bars["dates"][-1], float(ind["close"][-1])) if monthly else None,
            "horizons": list(HORIZONS), "facts": self.coverage(ticker), "provider_fetch_performed": False,
        }

    def _scan(self, ticker):
        """The extra per-ticker fields the All Tickers table scans and sorts on (Nov 26): volume, returns, distance
        from the averages, momentum, the 52-week range, strength against each benchmark and a short price line."""
        ind, bars, reads = self.ind[ticker], self.bars[ticker], self.reads[ticker]
        close = ind["close"]
        last = lambda name, back=1: float(ind[name][-back]) if len(close) >= back and math.isfinite(ind[name][-back]) else None  # noqa: E731
        volume = bars["volume"]
        usual = sum(volume[-21:-1]) / 20 if len(volume) >= 21 else 0
        high, low = reads["trend"]["high_52w"], reads["trend"]["low_52w"]
        hist, before = last("macd_hist"), last("macd_hist", 3)
        return {
            "volume": volume[-1], "relative_volume": _r(volume[-1] / usual, 2) if usual > 0 else None,
            "returns": {str(sessions): _r(self._return(ticker, sessions)) for sessions in (5, 20, 60)},
            "distance": reads["trend"]["distance"], "slope50": reads["trend"]["slope50"],
            "rsi": _r(last("rsi"), 1), "macd": None if hist is None or before is None else {
                "above": hist > 0, "rising": hist > before, "lean": 1 if hist > 0 and hist > before else -1 if hist < 0 and hist < before else 0},
            "atr_pct": reads["volatility"]["atr_pct"], "band_rank": reads["volatility"]["bb_width_percentile"],
            "range_position": reads["trend"]["range_position"],
            "from_high": _r(close[-1] / high - 1) if high else None, "from_low": _r(close[-1] / low - 1) if low else None,
            "strength": {item["benchmark"]: {key: item["relative"][key] for key in ("5", "20", "60")} for item in reads["relative"]["benchmarks"]},
            "beta": next((item["beta"] for item in reads["relative"]["benchmarks"] if item["benchmark"] == "SPY"), None),
            "spark": [_r(value, 2) for value in close[-21:]],
        }

    def _board(self):
        rows = []
        for ticker in self.bars:
            reads, ind, lanes = self.reads[ticker], self.ind[ticker], self.lanes[ticker]
            recent = {key: lane[-BOARD_SESSIONS:] for key, lane in lanes.items()}
            active = [(key, lane[-1]) for key, lane in lanes.items() if lane and lane[-1] and lane[-1][1] == 2]
            fresh = [label for key, label, _contract in STRATEGIES
                     if any(start[1] == len(ind["close"]) - 1 for start in self.entries[ticker][key])]
            rows.append({
                "ticker": ticker, "sector": self.sectors.get(ticker), "kind": self.kinds[ticker], "session": self.bars[ticker]["dates"][-1],
                "close": _r(ind["close"][-1], 2), "change": _r(ind["close"][-1] / ind["close"][-2] - 1),
                "trend": reads["trend"]["state"], "trend_label": reads["trend"]["label"], "trend_sessions": reads["trend"]["sessions"],
                "adx": reads["trend"]["adx"], "net": reads["direction"]["net"], "direction": reads["direction"]["label"],
                "hv20": reads["volatility"]["hv20"], "hv_percentile": reads["volatility"]["hv_percentile"], "volatility_state": reads["volatility"]["state"],
                "relative": {item["benchmark"]: item["relative"]["20"] for item in reads["relative"]["benchmarks"]},
                "sector_etf": reads["relative"]["sector_etf"], "rank_60": reads["relative"]["rank_60"],
                "lanes": {key: [[cell[0], cell[1]] if cell else [0, 0] for cell in lane] for key, lane in recent.items()},
                "active_long": sum(cell[0] > 0 for _key, cell in active), "active_short": sum(cell[0] < 0 for _key, cell in active), "new_today": fresh,
                **self._scan(ticker),
            })
        calendar = self.bars.get("SPY") or next(iter(self.bars.values()), {"dates": []})
        return {
            "contract": BOARD_CONTRACT, "session": self.session, "sessions": calendar["dates"][-BOARD_SESSIONS:],
            "cohort_id": self.publication.get("cohort_id"), "strategies": [{"key": key, "label": label} for key, label, _contract in STRATEGIES],
            "rows": rows, "unavailable": self.unavailable,
            # Strategy pages (Nov 26): what followed each strategy's setups across the universe.
            "outcomes": self.pooled,
            "facts": {"available": self.facts["latest"] is not None, "latest": None if self.facts["latest"] is None else str(self.facts["latest"]),
                      "reconstructed": bool(self.facts["reconstructed"]), "rule_version": RULE_VERSION, "reason": self.facts.get("reason")},
            "provider_fetch_performed": False,
        }


def _trend_state(price, sma20, sma50, sma200, rising, falling):
    """The trend rule of `indicators` for one price against given averages (None when an average is missing)."""
    if None in (sma20, sma50, sma200) or rising is None:
        return None
    if price > sma50 > sma200 and rising:
        return 2 if price >= sma20 else 1
    if price < sma50 < sma200 and falling:
        return -2 if price <= sma20 else -1
    return 0


def live_board(universe: "Universe", summary) -> dict:
    """The board with today's price so far (All Tickers, Nov 26). During a session the retained summary's rows carry
    the running price and are dated after the last completed bar; for those tickers the fields that are plain price
    arithmetic are recomputed with that price: last, change, returns, distance from the averages (the averages
    themselves stay those of the last close), the 52-week range, strength against each benchmark, the 60-session rank,
    the trend state and the short price line. Volume, volatility, momentum readings, the direction score and every
    strategy state stay as of the last close: they are daily results. Every row also gets its distance from the 50
    and 200-week averages, which only the summary holds. Nothing is read; a few hundred multiplications."""
    rows = {row["ticker"]: row for row in summary["overview"]}
    live = {}
    for ticker, bars in universe.bars.items():
        row = rows.get(ticker) or {}
        price, session = _number(row.get("close")), row.get("date")
        if price is not None and price > 0 and session and str(session) > bars["dates"][-1]:
            live[ticker] = (str(session), price, _number(row.get("chg_pct")))

    def price_of(ticker):
        return live[ticker][1] if ticker in live else float(universe.ind[ticker]["close"][-1])

    def ret(ticker, sessions):
        if ticker not in live:
            return universe._return(ticker, sessions)
        close = universe.ind[ticker]["close"]
        return None if len(close) < sessions else live[ticker][1] / float(close[-sessions]) - 1

    ranked = sorted((ticker for ticker in universe.stocks if ret(ticker, 60) is not None), key=lambda ticker: ret(ticker, 60))
    rank = {ticker: index / max(1, len(ranked) - 1) for index, ticker in enumerate(ranked)}
    out = []
    for base in universe.board["rows"]:
        ticker = base["ticker"]
        row, source = dict(base), rows.get(ticker) or {}
        price = price_of(ticker)
        row["weekly"] = {length: _r(price / average - 1) if (average := _number(source.get(f"wsma_{length}"))) else None for length in ("50", "200")}
        row["live"] = ticker in live
        if ticker in live:
            session, _price, change = live[ticker]
            ind, bars = universe.ind[ticker], universe.bars[ticker]
            last = lambda name, back=1: float(ind[name][-back]) if len(ind["close"]) >= back and math.isfinite(ind[name][-back]) else None  # noqa: E731
            sma20, sma50, sma200, before = last("sma20"), last("sma50"), last("sma200"), last("sma50", 21)
            high, low = max(float(bars["high"][-251:].max()), price), min(float(bars["low"][-251:].min()), price)
            state = _trend_state(price, sma20, sma50, sma200, None if before is None or sma50 is None else sma50 > before,
                                 None if before is None or sma50 is None else sma50 < before)
            same = state is not None and base["trend"] is not None and (state > 0) == (base["trend"] > 0) and (state < 0) == (base["trend"] < 0)
            strength = {}
            for name in base["strength"]:
                strength[name] = {str(sessions): None if (own := ret(ticker, sessions)) is None or (other := ret(name, sessions)) is None
                                  else _r(own - other) for sessions in LIVE_RETURNS}
            row.update(
                session=session, close=_r(price, 2),
                change=_r(change / 100) if change is not None else _r(price / float(ind["close"][-1]) - 1),
                returns={str(sessions): _r(ret(ticker, sessions)) for sessions in LIVE_RETURNS},
                distance={"20": _r(price / sma20 - 1) if sma20 else None, "50": _r(price / sma50 - 1) if sma50 else None,
                          "200": _r(price / sma200 - 1) if sma200 else None},
                range_position=_r((price - low) / (high - low), 3) if high > low else None,
                from_high=_r(price / high - 1), from_low=_r(price / low - 1),
                trend=state, trend_label="Not enough history" if state is None else TREND_LABELS[state],
                trend_sessions=0 if state is None else base["trend_sessions"] + 1 if same else 1,
                strength=strength, relative={name: values["20"] for name, values in strength.items()},
                rank_60=_r(rank.get(ticker), 2) if ticker in rank else None,
                spark=[*base["spark"][1:], _r(price, 2)],
            )
        elif ticker in rank:
            row["rank_60"] = _r(rank[ticker], 2)
        out.append(row)
    publication = summary["publication"]
    return dict(universe.board, rows=out, live=None if not live else {
        "session": max(session for session, _price, _change in live.values()), "tickers": len(live),
        "as_of": publication.get("market_time") or publication.get("generated_at"),
    })


class StockResearchReader:
    """Keeps one universe. It is rebuilt when the cohort, its session or its members change, and when the strategy
    history has a newer session (looked up at most every `FACTS_RECHECK_SECONDS`)."""

    def __init__(self, *, clock=time.monotonic, recheck=FACTS_RECHECK_SECONDS):
        self._clock, self._recheck = clock, recheck
        self._lock = Lock()
        self._key = self._universe = None
        self._checked = 0.0
        self._stocks: OrderedDict = OrderedDict()
        self._live = None

    def _current(self, summary, load, latest):
        publication = summary["publication"]
        key = (publication.get("cohort_id"), publication["session"], tuple(row["ticker"] for row in summary["overview"]))
        now = self._clock()
        stale = self._universe is None or self._key != key
        if not stale and now - self._checked > self._recheck:
            self._checked = now
            newest = latest()
            stale = (None if newest is None else str(newest)) != (
                None if self._universe.facts["latest"] is None else str(self._universe.facts["latest"]))
        if stale:
            loaded = load()
            self._universe = Universe(summary, loaded["series"].get("1d", {}), loaded["series"].get("1mo", {}), loaded["facts"])
            self._key, self._checked = key, now
            self._stocks.clear()
        return self._universe

    def board(self, summary, load, latest):
        """`load()` returns {"series": interval -> ticker -> chart points, "facts": load_facts_cursor's answer};
        `latest()` returns the newest recorded strategy session (or None)."""
        with self._lock:
            universe = self._current(summary, load, latest)
            key = (id(universe), summary["publication"].get("snapshot_id"))
            if self._live is None or self._live[0] != key:
                self._live = (key, live_board(universe, summary))
            return self._live[1]

    def stock(self, summary, load, latest, ticker):
        with self._lock:
            universe = self._current(summary, load, latest)
            if ticker not in universe.bars:
                return None
            if ticker not in self._stocks:
                self._stocks[ticker] = universe.stock(ticker)
                while len(self._stocks) > STOCK_CACHE:
                    self._stocks.popitem(last=False)
            self._stocks.move_to_end(ticker)
            return self._stocks[ticker]
