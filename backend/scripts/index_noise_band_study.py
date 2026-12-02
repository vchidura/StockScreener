"""Index intraday trend trigger for a 0DTE lane: the noise band on SPY / QQQ / IWM, 5-minute bars (research only).

Why: on 30-minute bars (2021-09 to 2025-12, Nov 30 2026) the first close further from the open than usual for that
time of day was followed by a move the same way to the close on QQQ in all three periods (+0.10% / +0.06% / +0.15%,
right 56-58% of the time) and weakly on SPY (+0.02% / +0.02% / +0.16%); IWM not. The 30-minute opening range (A1) was
positive on QQQ only and smaller. This repeats it on 5-minute bars with the exits declared first. The idea follows
Zarattini, Aziz, Barbon (2024), "Beat the Market: An Effective Intraday Momentum Strategy for S&P500 ETF (SPY)".

Everything below was written down before this script first ran on index data.

BAND      For the 5-minute bar ending at clock time t: sigma(t) = the mean of |close(t) / session open - 1| at the same
          clock time over the prior 14 sessions. Upper = max(open, prior close) x (1 + sigma(t)); lower = min(open,
          prior close) x (1 - sigma(t)).
SIGNAL    The first bar of the session whose close is above the upper band (long) or below the lower band (short),
          looked at only at check times. One signal a session. No signal in the last 30 minutes.
            CHECK30  check times are bars ending on the half hour, from 10:00 (the published form)
            CHECK5   every 5-minute bar from 09:35
ENTRY     the close of the signal bar.
EXITS     CLOSE    hold to the session close
          TRAIL    at each later check time, exit when the close is back inside the band or on the wrong side of the
                   session VWAP (long: close < max(upper band, VWAP); short: close > min(lower band, VWAP)); else the
                   session close
          and, without an exit, the move 30 and 60 minutes after the entry.
A1        for comparison: the first later 5-minute close outside the high / low of the first 5, 15 and 30 minutes, held
          to the close.
COST      1 basis point a trade on the ETF. No option prices exist for these years: this measures the ETF only.

Reading rule: the trigger goes to a record-only 0DTE lane for an ETF when, for that ETF, CHECK30 + CLOSE is positive
after cost in 2024 and in 2025 and its t over both years together is 2 or more. CHECK5 and TRAIL are read as
refinements of a trigger that passed, never as a second chance for one that did not.

Sessions with fewer than 78 five-minute bars (half days, gaps) are left out and do not feed sigma.

    python backend/scripts/index_noise_band_study.py <5m history folder> [tickers, default SPY,QQQ,IWM] [first] [last] [split]
"""
from __future__ import annotations

import sys
from collections import defaultdict
from datetime import timedelta
from pathlib import Path
from statistics import mean, pstdev

LOOKBACK, FULL_SESSION, COST, NO_ENTRY_LAST = 14, 78, 0.0001, 6


def study(sessions, check_every: int, trail: bool):
    """`sessions` = [(day, prior_close, bars)] oldest first, bars = [(open, high, low, close, volume)] x 78."""
    out, history = [], []
    for day, prior_close, bars in sessions:
        opened = bars[0][0]
        moves = [abs(bar[3] / opened - 1) for bar in bars]
        if len(history) >= LOOKBACK and prior_close:
            sigma = [mean(item[slot] for item in history[-LOOKBACK:]) for slot in range(FULL_SESSION)]
            upper = [max(opened, prior_close) * (1 + value) for value in sigma]
            lower = [min(opened, prior_close) * (1 - value) for value in sigma]
            traded = volume = 0.0
            vwap = []
            for bar in bars:
                traded += (bar[1] + bar[2] + bar[3]) / 3 * bar[4]
                volume += bar[4]
                vwap.append(traded / volume if volume > 0 else bar[3])
            checks = [slot for slot in range(FULL_SESSION) if (slot + 1) % check_every == 0 and slot + 1 >= max(check_every, 1)]
            if check_every == 6:
                checks = [slot for slot in checks if slot >= 5]  # 10:00 on
            for slot in checks:
                if slot >= FULL_SESSION - NO_ENTRY_LAST:
                    break
                close = bars[slot][3]
                side = 1 if close > upper[slot] else -1 if close < lower[slot] else 0
                if not side:
                    continue
                exit_slot = FULL_SESSION - 1
                if trail:
                    for later in checks:
                        if later <= slot:
                            continue
                        level = max(upper[later], vwap[later]) if side == 1 else min(lower[later], vwap[later])
                        if side * (bars[later][3] - level) < 0:
                            exit_slot = later
                            break

                def after(steps):
                    return side * (bars[slot + steps][3] / close - 1) if slot + steps < FULL_SESSION else None

                out.append({"day": day, "side": side, "slot": slot, "result": side * (bars[exit_slot][3] / close - 1) - COST,
                            "m30": after(6), "m60": after(12), "held": (exit_slot - slot) * 5})
                break
        history.append(moves)
    return out


def opening_range(sessions, bars_in_range: int):
    out = []
    for day, _, bars in sessions:
        high = max(bar[1] for bar in bars[:bars_in_range])
        low = min(bar[2] for bar in bars[:bars_in_range])
        for slot in range(bars_in_range, FULL_SESSION - NO_ENTRY_LAST):
            close = bars[slot][3]
            side = 1 if close > high else -1 if close < low else 0
            if side:
                out.append({"day": day, "side": side, "slot": slot, "result": side * (bars[-1][3] / close - 1) - COST,
                            "m30": None, "m60": None, "held": (FULL_SESSION - 1 - slot) * 5})
                break
    return out


def t_value(values):
    spread = pstdev(values) if len(values) > 1 else 0.0
    return mean(values) / (spread / len(values) ** 0.5) if spread else 0.0


def main(history: str, tickers: str = "SPY,QQQ,IWM", first: str = "2024-01-01", last: str = "2025-12-31", split: str = "2025-01-01") -> int:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from stock_alert_rule_study import read_bars

    names = [item.strip().upper() for item in tickers.split(",") if item.strip()]
    intraday = read_bars(history, "5m", first, last, set(names))
    periods = (("2024", first, split[:4] + "-01-01"), ("2025", split, "9999"))
    results = {}
    for name in names:
        sessions, prior_close, skipped = [], None, 0
        for day in sorted(day for ticker, day in intraday if ticker == name):
            rows = sorted(intraday[(name, day)])
            starts = [row[0] for row in rows]
            regular = len(rows) == FULL_SESSION and all(b - a == timedelta(minutes=5) for a, b in zip(starts, starts[1:]))
            if regular:
                sessions.append((day, prior_close, [(row[1], row[2], row[3], row[4], row[5]) for row in rows]))
            else:
                skipped += 1
            prior_close = rows[-1][4] if rows else prior_close
        print(f"{name}: sessions {len(sessions)}, left out (not 78 bars) {skipped}")
        results[name] = {
            "BAND CHECK30 CLOSE": study(sessions, 6, False), "BAND CHECK30 TRAIL": study(sessions, 6, True),
            "BAND CHECK5 CLOSE": study(sessions, 1, False), "BAND CHECK5 TRAIL": study(sessions, 1, True),
            "A1 5-minute range": opening_range(sessions, 1), "A1 15-minute range": opening_range(sessions, 3),
            "A1 30-minute range": opening_range(sessions, 6),
        }

    def line(label, rows):
        text = f"    {label:34s}"
        for period, start, stop in periods:
            part = [row["result"] * 100 for row in rows if start <= row["day"] < stop]
            text += (f" | {period} n={len(part):3d} {mean(part):+.3f}% up {sum(v > 0 for v in part) / len(part):.2f} t={t_value(part):+.1f}"
                     if len(part) > 1 else f" | {period} n={len(part)}")
        both = [row["result"] * 100 for row in rows]
        if len(both) > 1:
            text += f" | both n={len(both)} {mean(both):+.3f}% t={t_value(both):+.1f} held {mean(row['held'] for row in rows):.0f}m"
        print(text)

    for name in names + ["ALL"]:
        print(f"== {name}")
        for rule in next(iter(results.values())):
            rows = [row for ticker in names if name in ("ALL", ticker) for row in results[ticker][rule]]
            line(rule, rows)
            if rule == "BAND CHECK30 CLOSE":
                line("   longs", [row for row in rows if row["side"] == 1])
                line("   shorts", [row for row in rows if row["side"] == -1])
                line("   signal by 10:30", [row for row in rows if row["slot"] <= 11])
                line("   signal 10:30 to 12:00", [row for row in rows if 11 < row["slot"] <= 29])
                line("   signal after 12:00", [row for row in rows if row["slot"] > 29])
                for key, label in (("m30", "   move 30 minutes on"), ("m60", "   move 60 minutes on")):
                    line(label, [{**row, "result": row[key]} for row in rows if row[key] is not None])
    print("reading rule: BAND CHECK30 CLOSE positive in 2024 and in 2025 and t over both years >= 2, per ETF")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(*sys.argv[1:6]))
