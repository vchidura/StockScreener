"""G106 S1-FB: opening-range and OS-band false breakouts beside the S1 opening option flow.

Offline research only (user, Nov 23 2026: a false breakout is often followed by a reversal, so published alerts need a
guard that follows them). For each name-day this module labels the first 5m close beyond a level in each direction:

* the opening range, first 15 and first 30 minutes (high / low of the range's 5m bars);
* the OS band, prior close +/- 0.5 ATR14 (the OS1 alert level, as in SP1b).

A breakout is FALSE within N minutes when a later 5m close is back inside the level within N minutes; it REVERSES when
a later 5m close is beyond the opposite side (range low / high, lower / upper band edge). Each breakout also carries:

* the S1 signed option premium known at the breakout bar's end (all DTE and without 0DTE), and the S1 30-minute
  opening-window score where it is causal;
* what the stock did after the fade (back beyond the level, inside, or beyond the opposite side at +30 / +60 / close);
* candidate "alert guard" rules evaluated as exits against holding to the close.

The stock return from the next bar's open in the breakout direction stands in for a long-premium position: no delta,
gamma, theta, spread or fee is modelled. Nothing here selects a contract, publishes an alert, or grants execution
permission.
"""
from __future__ import annotations

import bisect
import math
import random
import statistics
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from typing import Callable, Iterable, Mapping, Sequence

from research.options_opening_flow import (
    OpeningFlowObservation,
    OpeningFlowPolicy,
    OpeningFlowPrint,
    StockBar,
    _sha,
    _utc,
    score_opening_flow,
)

POLICY_VERSION = "g106-opening-false-breakout-v1"
BREAKOUT_CONTRACT = "g106-opening-breakout-label-v1"
NAME_DAY_CONTRACT = "g106-opening-breakout-name-day-v1"
SUMMARY_CONTRACT = "g106-false-breakout-summary-v1"

OS_BAND = "OS_BAND"
ALL_DTE, EX_0DTE = "ALL_DTE", "EX_0DTE"
AGREE, DISAGREE, NO_FLOW = "AGREE", "DISAGREE", "NO_FLOW"
CONTINUATION, CHOP, REVERSAL = "CONTINUATION", "CHOP", "REVERSAL"
LABELED = "LABELED"


def _round(value: float | None, digits: int = 4) -> float | None:
    return None if value is None else round(value, digits)


@dataclass(frozen=True, slots=True)
class FalseBreakoutPolicy:
    """One frozen false-breakout research cell. Thresholds are uncalibrated research seeds."""

    opening_range_minutes: tuple[int, ...] = (15, 30)
    os_band_atr_multiple: float = 0.5
    atr_sessions: int = 14
    bar_minutes: int = 5
    false_breakout_minutes: tuple[int, ...] = (30, 60)
    horizons_minutes: tuple[int, ...] = (30, 60)
    guard_fade_minutes: tuple[int, ...] = (5, 15, 30, 60)
    giveback_arm_bp: float = 25.0
    giveback_fractions: tuple[float, ...] = (0.5, 1.0)
    flow_guard_minutes: int = 15
    flow_guard_minimum_premium: float = 50_000.0
    lead_contract_minimum_premium: float = 25_000.0
    flow_minimum_classified_premium: float = 100_000.0
    flow_minimum_absolute_score: float = 0.30
    flow_minimum_classified_share: float = 0.25
    flow_opening_window_minutes: int = 30
    bootstrap_samples: int = 1000
    bootstrap_seed: int = 20261123

    def __post_init__(self) -> None:
        if self.bar_minutes <= 0:
            raise ValueError("bar_minutes must be positive")
        for name in (
            "opening_range_minutes",
            "false_breakout_minutes",
            "horizons_minutes",
            "guard_fade_minutes",
        ):
            values = getattr(self, name)
            if not values or any(value <= 0 or value % self.bar_minutes for value in values):
                raise ValueError(f"{name} must be positive multiples of bar_minutes")
        for name in ("flow_guard_minutes", "flow_opening_window_minutes"):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        if self.os_band_atr_multiple <= 0 or self.atr_sessions <= 0:
            raise ValueError("the OS band needs a positive ATR multiple and session count")
        if self.giveback_arm_bp < 0 or any(not 0 < value <= 1 for value in self.giveback_fractions):
            raise ValueError("give-back fractions must be in (0, 1] and the arm non-negative")
        if min(self.flow_guard_minimum_premium, self.lead_contract_minimum_premium) < 0:
            raise ValueError("flow guard floors must be non-negative")
        if self.bootstrap_samples < 100:
            raise ValueError("bootstrap_samples must be at least 100")
        # the S1 floors are validated by OpeningFlowPolicy
        self.flow_policy(self.flow_opening_window_minutes, include_zero_dte=True)

    @property
    def levels(self) -> tuple[str, ...]:
        return (*(f"OR{minutes}" for minutes in self.opening_range_minutes), OS_BAND)

    @property
    def guards(self) -> tuple[str, ...]:
        return (
            *(f"FADE_WITHIN_{minutes}M" for minutes in self.guard_fade_minutes),
            "FADE_ANY_TIME",
            "FADE_TWO_CLOSES",
            "BREAKOUT_BAR_LOST",
            "REVERSAL_OPPOSITE_SIDE",
            "VWAP_CLOSE_AGAINST",
            "FADE_AND_VWAP_AGAINST",
            *(f"GIVEBACK_{round(fraction * 100)}" for fraction in self.giveback_fractions),
            "NAME_FLOW_AGAINST",
            "LEAD_CONTRACT_SOLD",
        )

    def flow_policy(self, window_minutes: int, *, include_zero_dte: bool) -> OpeningFlowPolicy:
        return OpeningFlowPolicy(
            window_minutes=window_minutes,
            minimum_classified_premium=self.flow_minimum_classified_premium,
            minimum_absolute_score=self.flow_minimum_absolute_score,
            minimum_classified_share=self.flow_minimum_classified_share,
            include_zero_dte=include_zero_dte,
        )

    def identity(self) -> dict[str, object]:
        return {
            "version": POLICY_VERSION,
            **asdict(self),
            "levels": {
                "OPENING_RANGE": "high / low of the 5m bars in [session_open, session_open + minutes)",
                OS_BAND: "prior close +/- os_band_atr_multiple x ATR(atr_sessions), simple true range, SP1b",
            },
            "breakout": {
                "OPENING_RANGE": "first 5m close beyond the level after the range, previous close not beyond it",
                OS_BAND: "first 5m close outside the band with the previous close inside it (OS1)",
                "per": "name, day, level and direction; a later bar must exist for the entry",
            },
            "false_breakout": "a later 5m close back inside the level within N minutes of the breakout bar's end",
            "reversal": "a later 5m close beyond the opposite side of the range / band",
            "entry": "open of the bar after the breakout bar, signed by the breakout direction",
            "exit_on_guard": "open of the bar after the guard's bar (its close on the last bar)",
            "flow": {
                "cells": [ALL_DTE, EX_0DTE],
                "to_breakout": "S1 signed premium over [session_open, breakout bar end)",
                "opening_window": "S1 score over the opening window, causal only when it ends by the breakout bar end",
                "guards": "post-breakout prints only, all DTE, trailing flow_guard_minutes",
            },
            "stock_return_stands_in_for_long_premium": True,
            "thresholds": "UNCALIBRATED_RESEARCH_SEEDS",
            "execution_permission": False,
        }

    @property
    def sha256(self) -> str:
        return _sha(self.identity())


@dataclass(frozen=True, slots=True)
class DailyBar:
    underlyer: str
    session_date: date
    open: float
    high: float
    low: float
    close: float

    def __post_init__(self) -> None:
        if not self.underlyer.strip():
            raise ValueError("daily bar must have an underlyer")
        if min(self.open, self.high, self.low, self.close) <= 0 or self.high < self.low:
            raise ValueError("daily bar prices must be positive with high >= low")


def daily_bar_from_session(bars: Sequence[StockBar], session_date: date) -> DailyBar | None:
    """A regular-hours daily bar from one complete session of 5m bars (None when a range is missing)."""
    rows = sorted(bars, key=lambda bar: bar.bar_end)
    if not rows or any(bar.open is None or bar.high is None or bar.low is None for bar in rows):
        return None
    return DailyBar(
        rows[0].underlyer.upper(),
        session_date,
        rows[0].open,
        max(bar.high for bar in rows),
        min(bar.low for bar in rows),
        rows[-1].close,
    )


def os_band_context(
    daily: Iterable[DailyBar], session_date: date, policy: FalseBreakoutPolicy
) -> tuple[float, float] | str:
    """(prior close, ATR) from the sessions before `session_date`, or the reason it is unavailable."""
    prior = sorted((bar for bar in daily if bar.session_date < session_date), key=lambda bar: bar.session_date)
    prior = prior[-(policy.atr_sessions + 1):]
    if len(prior) < policy.atr_sessions + 1:
        return "ATR_HISTORY_SHORT"
    for before, after in zip(prior, prior[1:]):
        if not 0.7 < after.close / before.close < 1.4:
            return "SPLIT_IN_ATR_WINDOW"
    ranges = [
        max(after.high - after.low, abs(after.high - before.close), abs(after.low - before.close))
        for before, after in zip(prior, prior[1:])
    ]
    atr = sum(ranges) / policy.atr_sessions
    return "ATR_ZERO" if atr <= 0 else (prior[-1].close, atr)


@dataclass(frozen=True, slots=True)
class BreakoutLabel:
    session_date: date
    underlyer: str
    level_kind: str
    direction: int
    breakout_at: datetime
    minutes_after_open: int
    level: float
    opposite_level: float
    entry_price: float
    bars_after: int
    bars_to_fade: int | None
    bars_to_reversal: int | None
    false_within: Mapping[str, bool | None]
    reversal_within: Mapping[str, bool | None]
    returns_bp: Mapping[str, float | None]
    excursion_bp: Mapping[str, float]
    after_fade: Mapping[str, object] | None
    flow: Mapping[str, object] | None
    guards: Mapping[str, Mapping[str, object]]
    policy_sha256: str

    @property
    def worked_close(self) -> bool:
        return (self.returns_bp.get("close") or 0.0) > 0

    def record(self) -> dict[str, object]:
        return {
            "contract": BREAKOUT_CONTRACT,
            "session_date": self.session_date.isoformat(),
            "underlyer": self.underlyer,
            "level_kind": self.level_kind,
            "direction": self.direction,
            "breakout_at": self.breakout_at.isoformat(),
            "minutes_after_open": self.minutes_after_open,
            "level": round(self.level, 6),
            "opposite_level": round(self.opposite_level, 6),
            "entry_price": round(self.entry_price, 6),
            "bars_after": self.bars_after,
            "bars_to_fade": self.bars_to_fade,
            "bars_to_reversal": self.bars_to_reversal,
            "false_within": dict(self.false_within),
            "reversal_within": dict(self.reversal_within),
            "returns_bp": {key: _round(value, 3) for key, value in self.returns_bp.items()},
            "worked_close": self.worked_close,
            "excursion_bp": {key: _round(value, 3) for key, value in self.excursion_bp.items()},
            "after_fade": None if self.after_fade is None else dict(self.after_fade),
            "flow": None if self.flow is None else dict(self.flow),
            "guards": {name: dict(value) for name, value in self.guards.items()},
            "policy": POLICY_VERSION,
            "policy_sha256": self.policy_sha256,
            "execution_permission": False,
        }


@dataclass(frozen=True, slots=True)
class NameDayLabels:
    session_date: date
    underlyer: str
    status: str
    reasons: tuple[str, ...]
    levels: Mapping[str, object]
    flow_available: bool
    breakouts: tuple[BreakoutLabel, ...]
    policy_sha256: str

    def record(self) -> dict[str, object]:
        return {
            "contract": NAME_DAY_CONTRACT,
            "session_date": self.session_date.isoformat(),
            "underlyer": self.underlyer,
            "status": self.status,
            "reasons": list(self.reasons),
            "levels": dict(self.levels),
            "flow_available": self.flow_available,
            "breakouts": len(self.breakouts),
            "policy": POLICY_VERSION,
            "policy_sha256": self.policy_sha256,
            "execution_permission": False,
        }


# --- the labels (pure) ----------------------------------------------------------------------------------------------


def _session_rows(
    bars: Iterable[StockBar], underlyer: str, start: datetime, end: datetime, step: timedelta
) -> tuple[list[StockBar], str | None]:
    rows = sorted(
        (bar for bar in bars if bar.underlyer.upper() == underlyer and start < bar.bar_end <= end),
        key=lambda bar: bar.bar_end,
    )
    expected = int((end - start) / step)
    if [bar.bar_end for bar in rows] != [start + step * (index + 1) for index in range(expected)]:
        return rows, "INCOMPLETE_SESSION"
    if any(bar.open is None or bar.high is None or bar.low is None for bar in rows):
        return rows, "BAR_RANGE_UNAVAILABLE"
    return rows, None


def _vwaps(rows: Sequence[StockBar]) -> list[float | None]:
    if any(bar.volume is None for bar in rows):
        return [None] * len(rows)
    values: list[float | None] = []
    weighted = volume = 0.0
    for bar in rows:
        weighted += (bar.high + bar.low + bar.close) / 3 * bar.volume
        volume += bar.volume
        values.append(None if volume <= 0 else weighted / volume)
    return values


def _first_breakouts(
    closes: Sequence[float], upper: float, lower: float, start: int, *, inside_band: bool
) -> dict[int, int]:
    found: dict[int, int] = {}
    for index in range(max(start, 1), len(closes) - 1):
        previous, close = closes[index - 1], closes[index]
        for side in (1, -1):
            if side in found:
                continue
            beyond = close > upper if side > 0 else close < lower
            if inside_band:
                prior_ok = lower <= previous <= upper
            else:
                prior_ok = previous <= upper if side > 0 else previous >= lower
            if beyond and prior_ok:
                found[side] = index
    return found


@dataclass(frozen=True, slots=True)
class _SignedPrint:
    at: datetime
    premium: float
    direction: int
    contract: str


def _signed_prints(prints: Sequence[OpeningFlowPrint], policy: OpeningFlowPolicy) -> list[_SignedPrint]:
    seen: set[tuple[str, int]] = set()
    rows = []
    for item in sorted(prints, key=lambda row: (row.event_time, row.event_id, row.revision)):
        identity = (item.event_id, item.revision)
        if identity in seen:
            continue
        seen.add(identity)
        direction = item.signed_direction(policy)
        if direction:
            rows.append(_SignedPrint(item.event_time, item.premium, direction, item.contract_ticker))
    return rows


def _flow_view(observation: OpeningFlowObservation, side: int, *, causal: bool = True) -> dict[str, object]:
    direction = observation.direction
    relation = NO_FLOW if direction is None else AGREE if direction == side else DISAGREE
    record = observation.record()
    captured = observation.available_from is not None and observation.available_from < observation.window_end
    return {
        "causal": causal,
        "window_end": record["window_end"],
        "capture_started": captured,
        "minutes_observed": max(0.0, float(record["minutes_observed"])) if captured else 0.0,
        "classified_premium": record["classified_premium"],
        "classified_share": record["classified_share"],
        "score": record["score"],
        "status": observation.status,
        "qualified": observation.status.startswith("RESEARCH_CANDIDATE"),
        "relation": relation,
    }


def _guard_fire(
    name: str,
    *,
    policy: FalseBreakoutPolicy,
    rows: Sequence[StockBar],
    vwaps: Sequence[float | None],
    index: int,
    side: int,
    level: float,
    opposite: float,
    entry: float,
    fade_offset: int | None,
    reversal_offset: int | None,
    flow_rows: Sequence[_SignedPrint] | None,
    lead_contract: str | None,
) -> tuple[bool, int | None]:
    """(available, bar index of the first firing bar) for one guard; bars after the breakout bar only."""
    closes = [bar.close for bar in rows]
    later = range(index + 1, len(rows))

    def inside(at: int) -> bool:
        return closes[at] <= level if side > 0 else closes[at] >= level

    if name.startswith("FADE_WITHIN_"):
        bars = int(name[len("FADE_WITHIN_"):-1]) // policy.bar_minutes
        return True, None if fade_offset is None or fade_offset > bars else index + fade_offset
    if name == "FADE_ANY_TIME":
        return True, None if fade_offset is None else index + fade_offset
    if name == "FADE_TWO_CLOSES":
        return True, next((at for at in later if at - 1 > index and inside(at - 1) and inside(at)), None)
    if name == "BREAKOUT_BAR_LOST":
        stop = rows[index].low if side > 0 else rows[index].high
        return True, next((at for at in later if side * (closes[at] - stop) < 0), None)
    if name == "REVERSAL_OPPOSITE_SIDE":
        return True, None if reversal_offset is None else index + reversal_offset
    if name in ("VWAP_CLOSE_AGAINST", "FADE_AND_VWAP_AGAINST"):
        if any(value is None for value in vwaps):
            return False, None
        need_inside = name == "FADE_AND_VWAP_AGAINST"
        return True, next(
            (
                at
                for at in later
                if side * (closes[at] - vwaps[at]) < 0 and (not need_inside or inside(at))
            ),
            None,
        )
    if name.startswith("GIVEBACK_"):
        fraction = int(name[len("GIVEBACK_"):]) / 100
        peak = 0.0
        for at in later:
            extreme = rows[at].high if side > 0 else rows[at].low
            peak = max(peak, side * (extreme - entry))
            armed = peak / entry * 1e4 >= policy.giveback_arm_bp and peak > 0
            if armed and side * (closes[at] - entry) <= (1 - fraction) * peak:
                return True, at
        return True, None
    if name in ("NAME_FLOW_AGAINST", "LEAD_CONTRACT_SOLD"):
        if flow_rows is None:
            return False, None
        if name == "LEAD_CONTRACT_SOLD" and lead_contract is None:
            return False, None
        floor = (
            policy.flow_guard_minimum_premium
            if name == "NAME_FLOW_AGAINST"
            else policy.lead_contract_minimum_premium
        )
        alerted_at = rows[index].bar_end
        span = timedelta(minutes=policy.flow_guard_minutes)
        times = [item.at for item in flow_rows]
        for at in later:
            end = rows[at].bar_end
            start = max(end - span, alerted_at)
            with_side = against = 0.0
            for item in flow_rows[bisect.bisect_left(times, start):bisect.bisect_left(times, end)]:
                if name == "LEAD_CONTRACT_SOLD" and item.contract != lead_contract:
                    continue
                if item.direction == side:
                    with_side += item.premium
                else:
                    against += item.premium
            if against >= floor and against > with_side:
                return True, at
        return True, None
    raise ValueError(f"unknown guard {name}")


def _breakout_label(
    *,
    policy: FalseBreakoutPolicy,
    session_date: date,
    underlyer: str,
    session_open: datetime,
    level_kind: str,
    rows: Sequence[StockBar],
    vwaps: Sequence[float | None],
    index: int,
    side: int,
    level: float,
    opposite: float,
    prints: Sequence[OpeningFlowPrint] | None,
    available_from: datetime | None,
    opening_window: Mapping[str, OpeningFlowObservation] | None,
) -> BreakoutLabel:
    closes = [bar.close for bar in rows]
    last = len(rows) - 1
    step = policy.bar_minutes
    entry = rows[index + 1].open
    bars_after = last - index

    def inside(at: int) -> bool:
        return closes[at] <= level if side > 0 else closes[at] >= level

    def beyond(at: int) -> bool:
        return closes[at] > level if side > 0 else closes[at] < level

    def beyond_opposite(at: int) -> bool:
        return closes[at] < opposite if side > 0 else closes[at] > opposite

    def signed_bp(price: float, base: float) -> float:
        return side * (price - base) / base * 1e4

    fade_offset = next((at - index for at in range(index + 1, len(rows)) if inside(at)), None)
    reversal_offset = next((at - index for at in range(index + 1, len(rows)) if beyond_opposite(at)), None)

    def within(offset: int | None, minutes: int) -> bool | None:
        bars = minutes // step
        if offset is not None and offset <= bars:
            return True
        return False if bars_after >= bars else None

    returns: dict[str, float | None] = {
        f"+{minutes}": (
            signed_bp(closes[index + minutes // step], entry) if index + minutes // step <= last else None
        )
        for minutes in policy.horizons_minutes
    }
    returns["close"] = signed_bp(closes[last], entry)
    path = rows[index + 1:]
    excursion = {
        "favorable": max(signed_bp(bar.high if side > 0 else bar.low, entry) for bar in path),
        "adverse": min(signed_bp(bar.low if side > 0 else bar.high, entry) for bar in path),
    }

    after_fade = None
    if fade_offset is not None:
        fade_at = index + fade_offset
        exit_price = rows[fade_at + 1].open if fade_at < last else closes[fade_at]
        points: dict[str, object] = {}
        for label, target in (
            *((f"+{minutes}", fade_at + minutes // step) for minutes in policy.horizons_minutes),
            ("close", last),
        ):
            if fade_at >= last or target > last:
                points[label] = None
                continue
            position = CONTINUATION if beyond(target) else REVERSAL if beyond_opposite(target) else CHOP
            points[label] = {"position": position, "regret_bp": round(signed_bp(closes[target], exit_price), 3)}
        after_fade = {
            "fade_at": rows[fade_at].bar_end.isoformat(),
            "bars_to_fade": fade_offset,
            "exit_price": round(exit_price, 6),
            "exit_return_bp": round(signed_bp(exit_price, entry), 3),
            "points": points,
        }

    flow = None
    flow_rows = None
    lead_contract = None
    if prints is not None:
        breakout_end = rows[index].bar_end
        minutes = int((breakout_end - session_open).total_seconds() // 60)
        flow = {}
        for cell, include in ((ALL_DTE, True), (EX_0DTE, False)):
            observation = score_opening_flow(
                prints,
                session_date=session_date,
                underlyer=underlyer,
                session_open=session_open,
                available_from=available_from,
                policy=policy.flow_policy(minutes, include_zero_dte=include),
            )
            window = None if opening_window is None else opening_window.get(cell)
            flow[cell] = {
                "to_breakout": _flow_view(observation, side),
                "opening_window": (
                    None
                    if window is None
                    else _flow_view(window, side, causal=window.window_end <= breakout_end)
                ),
            }
        signed = _signed_prints(prints, policy.flow_policy(policy.flow_opening_window_minutes, include_zero_dte=True))
        flow_rows = [item for item in signed if item.at >= session_open]
        lead: Counter[str] = Counter()
        for item in flow_rows:
            if item.at < breakout_end and item.direction == side:
                lead[item.contract] += item.premium
        lead_contract = None if not lead else sorted(lead.items(), key=lambda pair: (-pair[1], pair[0]))[0][0]
        flow["name_retained_prints"] = sum(1 for item in prints if item.retained)
        if not flow["name_retained_prints"]:
            flow_rows, lead_contract = None, None
        flow["lead_contract"] = lead_contract
        flow["lead_contract_premium"] = None if lead_contract is None else round(lead[lead_contract], 4)

    guards: dict[str, dict[str, object]] = {}
    hold_close = returns["close"]
    horizon_60 = 60 // step
    hold_60 = signed_bp(closes[index + horizon_60], entry) if index + horizon_60 <= last else None
    for name in policy.guards:
        available, fire_at = _guard_fire(
            name,
            policy=policy,
            rows=rows,
            vwaps=vwaps,
            index=index,
            side=side,
            level=level,
            opposite=opposite,
            entry=entry,
            fade_offset=fade_offset,
            reversal_offset=reversal_offset,
            flow_rows=flow_rows,
            lead_contract=lead_contract,
        )
        if not available:
            guards[name] = {"available": False}
            continue
        if fire_at is None:
            exit_return = hold_close
            delta_60 = None if hold_60 is None else 0.0
        else:
            exit_price = rows[fire_at + 1].open if fire_at < last else closes[fire_at]
            exit_return = signed_bp(exit_price, entry)
            if hold_60 is None:
                delta_60 = None
            else:
                delta_60 = exit_return - hold_60 if fire_at < index + horizon_60 else 0.0
        guards[name] = {
            "available": True,
            "fired": fire_at is not None,
            "bars_after": None if fire_at is None else fire_at - index,
            "exit_return_bp": round(exit_return, 3),
            "delta_close_bp": round(exit_return - hold_close, 3),
            "delta_60_bp": _round(delta_60, 3),
        }

    return BreakoutLabel(
        session_date=session_date,
        underlyer=underlyer,
        level_kind=level_kind,
        direction=side,
        breakout_at=rows[index].bar_end,
        minutes_after_open=int((rows[index].bar_end - session_open).total_seconds() // 60),
        level=level,
        opposite_level=opposite,
        entry_price=entry,
        bars_after=bars_after,
        bars_to_fade=fade_offset,
        bars_to_reversal=reversal_offset,
        false_within={f"{minutes}m": within(fade_offset, minutes) for minutes in policy.false_breakout_minutes},
        reversal_within={
            **{f"{minutes}m": within(reversal_offset, minutes) for minutes in policy.false_breakout_minutes},
            "session": reversal_offset is not None,
        },
        returns_bp=returns,
        excursion_bp=excursion,
        after_fade=after_fade,
        flow=flow,
        guards=guards,
        policy_sha256=policy.sha256,
    )


def label_name_day(
    bars: Iterable[StockBar],
    *,
    session_date: date,
    underlyer: str,
    session_open: datetime,
    session_close: datetime,
    daily: Iterable[DailyBar] = (),
    prints: Sequence[OpeningFlowPrint] | None = None,
    available_from: datetime | None = None,
    policy: FalseBreakoutPolicy = FalseBreakoutPolicy(),
) -> NameDayLabels:
    """Label every first breakout of one name-day. `prints=None` means no option prints exist for the session."""
    start = _utc(session_open, "session_open")
    end = _utc(session_close, "session_close")
    name = underlyer.strip().upper()
    step = timedelta(minutes=policy.bar_minutes)
    rows, problem = _session_rows(bars, name, start, end, step)
    if problem is not None:
        return NameDayLabels(session_date, name, problem, (problem,), {}, prints is not None, (), policy.sha256)

    name_prints = None
    opening_window = None
    if prints is not None:
        name_prints = [
            item for item in prints if item.session_date == session_date and item.underlyer.upper() == name
        ]
        opening_window = {
            cell: score_opening_flow(
                name_prints,
                session_date=session_date,
                underlyer=name,
                session_open=start,
                available_from=available_from,
                policy=policy.flow_policy(policy.flow_opening_window_minutes, include_zero_dte=include),
            )
            for cell, include in ((ALL_DTE, True), (EX_0DTE, False))
        }

    closes = [bar.close for bar in rows]
    vwaps = _vwaps(rows)
    reasons: list[str] = []
    levels: dict[str, object] = {}
    found: list[tuple[str, int, int, float, float]] = []
    for minutes in policy.opening_range_minutes:
        count = minutes // policy.bar_minutes
        kind = f"OR{minutes}"
        if count >= len(rows) - 1:
            reasons.append(f"{kind}_SESSION_TOO_SHORT")
            continue
        high = max(bar.high for bar in rows[:count])
        low = min(bar.low for bar in rows[:count])
        levels[kind] = {"high": round(high, 6), "low": round(low, 6)}
        for side, index in _first_breakouts(closes, high, low, count, inside_band=False).items():
            found.append((kind, side, index, high if side > 0 else low, low if side > 0 else high))
    context = os_band_context(daily, session_date, policy)
    if isinstance(context, str):
        reasons.append(f"OS_BAND_{context}")
    else:
        prior_close, atr = context
        half = policy.os_band_atr_multiple * atr
        upper, lower = prior_close + half, prior_close - half
        levels[OS_BAND] = {
            "prior_close": round(prior_close, 6),
            "atr": round(atr, 6),
            "upper": round(upper, 6),
            "lower": round(lower, 6),
        }
        for side, index in _first_breakouts(closes, upper, lower, 1, inside_band=True).items():
            found.append((OS_BAND, side, index, upper if side > 0 else lower, lower if side > 0 else upper))

    labels = tuple(
        _breakout_label(
            policy=policy,
            session_date=session_date,
            underlyer=name,
            session_open=start,
            level_kind=kind,
            rows=rows,
            vwaps=vwaps,
            index=index,
            side=side,
            level=level,
            opposite=opposite,
            prints=name_prints,
            available_from=available_from,
            opening_window=opening_window,
        )
        for kind, side, index, level, opposite in sorted(found, key=lambda item: (item[0], item[2], -item[1]))
    )
    if vwaps and vwaps[0] is None:
        reasons.append("VWAP_UNAVAILABLE_NO_VOLUME")
    return NameDayLabels(
        session_date, name, LABELED, tuple(reasons), levels, prints is not None, labels, policy.sha256
    )


# --- the summary (pure) ---------------------------------------------------------------------------------------------


def wilson_interval(hits: int, n: int, z: float = 1.96) -> list[float] | None:
    """95% Wilson score interval for a proportion, in percent (treats rows as independent)."""
    if n <= 0:
        return None
    share = hits / n
    denominator = 1 + z * z / n
    centre = (share + z * z / (2 * n)) / denominator
    half = z * math.sqrt(share * (1 - share) / n + z * z / (4 * n * n)) / denominator
    return [round(100 * max(0.0, centre - half), 1), round(100 * min(1.0, centre + half), 1)]


def _rate(rows: Sequence[BreakoutLabel], predicate: Callable[[BreakoutLabel], bool | None]) -> dict[str, object]:
    values = [predicate(row) for row in rows]
    usable = [value for value in values if value is not None]
    hits = sum(bool(value) for value in usable)
    return {
        "k": hits,
        "n": len(usable),
        "pct": None if not usable else round(100 * hits / len(usable), 1),
        "ci95": wilson_interval(hits, len(usable)),
    }


def _mean(
    rows: Sequence[BreakoutLabel],
    value: Callable[[BreakoutLabel], float | None],
    policy: FalseBreakoutPolicy,
) -> dict[str, object]:
    """Mean with a 95% interval from resampling whole sessions (names move together within a day)."""
    pairs = [(row.session_date, value(row)) for row in rows]
    pairs = [(session, number) for session, number in pairs if number is not None]
    if not pairs:
        return {"n": 0, "sessions": 0, "mean": None, "median": None, "positive": None, "ci95": None}
    numbers = [number for _, number in pairs]
    by_session: dict[date, list[float]] = defaultdict(list)
    for session, number in pairs:
        by_session[session].append(number)
    sessions = sorted(by_session)
    interval = None
    if len(sessions) >= 2:
        generator = random.Random(policy.bootstrap_seed)
        means = []
        for _ in range(policy.bootstrap_samples):
            sample = [
                number
                for session in generator.choices(sessions, k=len(sessions))
                for number in by_session[session]
            ]
            means.append(statistics.fmean(sample))
        means.sort()
        low = means[int(0.025 * len(means))]
        high = means[int(0.975 * len(means)) - 1]
        interval = [round(low, 2), round(high, 2)]
    return {
        "n": len(numbers),
        "sessions": len(sessions),
        "mean": round(statistics.fmean(numbers), 2),
        "median": round(statistics.median(numbers), 2),
        "positive": round(100 * sum(number > 0 for number in numbers) / len(numbers), 1),
        "ci95": interval,
    }


def _quantile(values: Sequence[float], share: float) -> float | None:
    ordered = sorted(values)
    return None if not ordered else round(ordered[min(len(ordered) - 1, int(share * len(ordered)))], 2)


def _path_block(rows: Sequence[BreakoutLabel]) -> dict[str, object]:
    return {
        "breakouts": len(rows),
        "up": sum(row.direction > 0 for row in rows),
        "down": sum(row.direction < 0 for row in rows),
        "false_30m": _rate(rows, lambda row: row.false_within.get("30m")),
        "false_60m": _rate(rows, lambda row: row.false_within.get("60m")),
        "faded_same_day": _rate(rows, lambda row: row.bars_to_fade is not None),
        "reversal_60m": _rate(rows, lambda row: row.reversal_within.get("60m")),
        "reversal_same_day": _rate(rows, lambda row: row.reversal_within.get("session")),
        "worked_close": _rate(rows, lambda row: row.worked_close),
    }


def _flow_view_of(row: BreakoutLabel, cell: str, feature: str) -> Mapping[str, object] | None:
    """The flow view when it can be read: prints for the name that day, causal, capture started before its end."""
    if row.flow is None or not row.flow.get("name_retained_prints"):
        return None
    view = (row.flow.get(cell) or {}).get(feature)
    if view is None or not view.get("causal", True) or not view.get("capture_started"):
        return None
    return view


def _flow_relation(row: BreakoutLabel, cell: str, feature: str) -> str | None:
    view = _flow_view_of(row, cell, feature)
    return None if view is None else str(view["relation"])


def _separation_block(rows: Sequence[BreakoutLabel], policy: FalseBreakoutPolicy) -> dict[str, object]:
    return {
        "n": len(rows),
        "false_30m": _rate(rows, lambda row: row.false_within.get("30m")),
        "false_60m": _rate(rows, lambda row: row.false_within.get("60m")),
        "reversal_same_day": _rate(rows, lambda row: row.reversal_within.get("session")),
        "worked_close": _rate(rows, lambda row: row.worked_close),
        "return_60_bp": _mean(rows, lambda row: row.returns_bp.get("+60"), policy),
        "return_close_bp": _mean(rows, lambda row: row.returns_bp.get("close"), policy),
    }


def _premium_bucket(view: Mapping[str, object]) -> str:
    premium = float(view.get("classified_premium") or 0)
    if premium < 100_000:
        return "UNDER_100K"
    return "100K_TO_1M" if premium < 1_000_000 else "1M_PLUS"


def _share_bucket(view: Mapping[str, object]) -> str:
    share = view.get("classified_share")
    return "SHARE_UNKNOWN" if share is None else "SHARE_25_PLUS" if float(share) >= 0.25 else "SHARE_UNDER_25"


def summarize_false_breakouts(
    name_days: Sequence[NameDayLabels], policy: FalseBreakoutPolicy = FalseBreakoutPolicy()
) -> dict[str, object]:
    """Q1 frequencies, Q2 flow separation, Q3 after the fade, Q4 guards; per level kind."""
    labeled = [item for item in name_days if item.status == LABELED]
    breakouts = [row for item in labeled for row in item.breakouts]
    levels: dict[str, object] = {}
    for kind in policy.levels:
        rows = [row for row in breakouts if row.level_kind == kind]
        days_with_level = [item for item in labeled if kind in item.levels]
        broke = Counter((row.session_date, row.underlyer) for row in rows)
        frequencies = {
            "name_days_with_level": len(days_with_level),
            "name_days_with_breakout": len(broke),
            "name_days_both_sides": sum(count == 2 for count in broke.values()),
            "overall": _path_block(rows),
            "up": _path_block([row for row in rows if row.direction > 0]),
            "down": _path_block([row for row in rows if row.direction < 0]),
            "by_name": {
                name: _path_block([row for row in rows if row.underlyer == name])
                for name in sorted({row.underlyer for row in rows})
            },
            "by_session": {
                session.isoformat(): _path_block([row for row in rows if row.session_date == session])
                for session in sorted({row.session_date for row in rows})
            },
        }

        flow_rows = [row for row in rows if row.flow is not None]
        separation: dict[str, object] = {
            "breakouts_with_session_prints": len(flow_rows),
            "breakouts_with_name_prints": sum(bool(row.flow.get("name_retained_prints")) for row in flow_rows),
        }
        for cell in (ALL_DTE, EX_0DTE):
            for feature in ("to_breakout", "opening_window"):
                block: dict[str, object] = {}
                causal = [row for row in flow_rows if _flow_relation(row, cell, feature) is not None]
                for relation in (AGREE, DISAGREE, NO_FLOW):
                    block[relation] = _separation_block(
                        [row for row in causal if _flow_relation(row, cell, feature) == relation], policy
                    )
                for relation in (AGREE, DISAGREE):
                    block[f"QUALIFIED_{relation}"] = _separation_block(
                        [
                            row
                            for row in causal
                            if _flow_relation(row, cell, feature) == relation
                            and _flow_view_of(row, cell, feature)["qualified"]
                        ],
                        policy,
                    )
                    for bucket_name, bucket in (("premium", _premium_bucket), ("share", _share_bucket)):
                        groups: dict[str, list[BreakoutLabel]] = defaultdict(list)
                        for row in causal:
                            if _flow_relation(row, cell, feature) == relation:
                                groups[bucket(_flow_view_of(row, cell, feature))].append(row)
                        block[f"{relation}_by_{bucket_name}"] = {
                            key: _separation_block(value, policy) for key, value in sorted(groups.items())
                        }
                separation[f"{cell}.{feature}"] = block

        after: dict[str, object] = {}
        for minutes in policy.false_breakout_minutes:
            faded = [row for row in rows if row.false_within.get(f"{minutes}m") and row.after_fade is not None]
            points: dict[str, object] = {}
            for label in (*(f"+{value}" for value in policy.horizons_minutes), "close"):
                usable = [row for row in faded if row.after_fade["points"].get(label) is not None]
                positions = Counter(row.after_fade["points"][label]["position"] for row in usable)
                points[label] = {
                    "n": len(usable),
                    "position_pct": {
                        key: round(100 * positions[key] / len(usable), 1) if usable else None
                        for key in (CONTINUATION, CHOP, REVERSAL)
                    },
                    "regret_bp": _mean(usable, lambda row, label=label: row.after_fade["points"][label]["regret_bp"], policy),
                }
            after[f"false_{minutes}m"] = {
                "n": len(faded),
                "exit_at_fade_bp": _mean(faded, lambda row: row.after_fade["exit_return_bp"], policy),
                "hold_to_close_bp": _mean(faded, lambda row: row.returns_bp.get("close"), policy),
                "points_after_fade": points,
            }
        held = [row for row in rows if row.false_within.get("30m") is False]
        after["held_30m"] = {
            "n": len(held),
            "hold_to_close_bp": _mean(held, lambda row: row.returns_bp.get("close"), policy),
        }

        guards: dict[str, object] = {}
        for name in policy.guards:
            usable = [row for row in rows if row.guards.get(name, {}).get("available")]
            fired = [row for row in usable if row.guards[name]["fired"]]
            worked = [row for row in usable if row.worked_close]
            failed = [row for row in usable if not row.worked_close]
            guarded = [float(row.guards[name]["exit_return_bp"]) for row in usable]
            held_returns = [float(row.returns_bp["close"]) for row in usable]
            guards[name] = {
                "available": len(usable),
                "fired": _rate(usable, lambda row, name=name: row.guards[name]["fired"]),
                "fired_on_worked_close": _rate(worked, lambda row, name=name: row.guards[name]["fired"]),
                "fired_on_failed_close": _rate(failed, lambda row, name=name: row.guards[name]["fired"]),
                "fired_on_false_30m": _rate(
                    [row for row in usable if row.false_within.get("30m")],
                    lambda row, name=name: row.guards[name]["fired"],
                ),
                "fired_on_held_30m": _rate(
                    [row for row in usable if row.false_within.get("30m") is False],
                    lambda row, name=name: row.guards[name]["fired"],
                ),
                "median_bars_to_fire": (
                    None if not fired else statistics.median(int(row.guards[name]["bars_after"]) for row in fired)
                ),
                "exit_beat_hold_when_fired": _rate(
                    fired, lambda row, name=name: float(row.guards[name]["delta_close_bp"]) > 0
                ),
                "delta_close_bp_all": _mean(usable, lambda row, name=name: row.guards[name]["delta_close_bp"], policy),
                "delta_close_bp_fired": _mean(fired, lambda row, name=name: row.guards[name]["delta_close_bp"], policy),
                "delta_60_bp_all": _mean(usable, lambda row, name=name: row.guards[name]["delta_60_bp"], policy),
                "hold_close_p10_bp": _quantile(held_returns, 0.10),
                "guarded_close_p10_bp": _quantile(guarded, 0.10),
                "hold_close_mean_bp": None if not held_returns else round(statistics.fmean(held_returns), 2),
                "guarded_close_mean_bp": None if not guarded else round(statistics.fmean(guarded), 2),
            }
        levels[kind] = {
            "frequencies": frequencies,
            "flow_separation": separation,
            "after_false_breakout": after,
            "guards": guards,
        }

    skipped = Counter(reason for item in name_days if item.status != LABELED for reason in item.reasons)
    return {
        "contract": SUMMARY_CONTRACT,
        "policy": POLICY_VERSION,
        "policy_sha256": policy.sha256,
        "sessions": len({item.session_date for item in name_days}),
        "name_days": len(name_days),
        "name_days_labeled": len(labeled),
        "name_days_skipped": dict(sorted(skipped.items())),
        "name_days_with_prints": sum(item.flow_available for item in labeled),
        "breakouts": len(breakouts),
        "levels": levels,
        "execution_permission": False,
    }


__all__ = [
    "AGREE",
    "ALL_DTE",
    "BREAKOUT_CONTRACT",
    "BreakoutLabel",
    "DISAGREE",
    "DailyBar",
    "EX_0DTE",
    "FalseBreakoutPolicy",
    "NAME_DAY_CONTRACT",
    "NO_FLOW",
    "NameDayLabels",
    "OS_BAND",
    "SUMMARY_CONTRACT",
    "daily_bar_from_session",
    "label_name_day",
    "os_band_context",
    "summarize_false_breakouts",
    "wilson_interval",
]
