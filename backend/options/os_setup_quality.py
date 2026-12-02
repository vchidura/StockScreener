"""OS setup quality v1: the stock side of a corrected OS1 / OS2 (pure rule, research and RECORD use only).

Why (assessment of Nov 30 2026 on the Nov 27 copy and the 2024-2025 history, tracker section 17): the live stock rule
(`options/stock_bar_detection.py`, read on 5-minute bars) made 1,191 signals in 105 name / day / direction groups in
six sessions (median 11 a group). OS2's "pullback" is one 5-minute close slightly nearer the prior close, so it fires
again and again while a stock trends outside the band; OS1 cannot see a stock that opens outside the band; alerts
were issued up to 30 minutes after the signal into a move already back inside the band; and on Nov 25 24 names
signalled the same direction (one market move, 22 alerts).

The rule here keeps the live band (prior close +/- 0.5 x ATR14) and 5-minute closes, and changes four things:

SETUP       a close outside the band while that direction is armed. Both directions start the session armed, so a gap
            that holds through the first 5-minute bar is a setup (flagged `gap`). There is no separate OS2 pattern: a
            pullback is a return inside the band, and the next close outside is setup number 2.
RE-ARM      a direction that fired is armed again only after `rearm_inside_closes` consecutive closes inside the band,
            and it fires at most `maximum_setups_per_direction` times a session.
ISSUE GATE  an alert may be issued for a setup only while the latest 5-minute close is still outside the band on the
            setup's side (`still_outside`).
MARKET WIDE when at least `market_wide_share` of the names with a bar are outside their bands on the setup's side, the
            setup is market-driven (`market_wide`); the consumer decides what to do with those (proposal: alert the
            index ETFs only).

Nothing in the live path imports this module. It is the rule the lab study (`scripts/os_setup_quality_study.py`)
measures; a RECORD lane follows only if the study supports it.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Iterable, Mapping, Sequence

POLICY_VERSION = "os_setup_quality_v1"
POLICY_DOCUMENT = {
    "version": POLICY_VERSION,
    "thresholds": "UNCALIBRATED_SEEDS",
    "bar": "5m",
    "band": "PRIOR_CLOSE_PLUS_MINUS_HALF_ATR14_AS_CANONICAL_STOCK_BAR_SIGNAL_V2",
    "setup": "CLOSE_OUTSIDE_THE_BAND_WHILE_THE_DIRECTION_IS_ARMED_BOTH_ARMED_AT_THE_OPEN",
    "rearm_inside_closes": 3,
    "maximum_setups_per_direction": 2,
    "issue_gate": "LATEST_5M_CLOSE_STILL_OUTSIDE_THE_BAND_ON_THE_SETUP_SIDE",
    "market_wide_share": "0.34",
    "market_wide_minimum_names": 10,
}
POLICY_SHA256 = hashlib.sha256(json.dumps(POLICY_DOCUMENT, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

REARM_INSIDE_CLOSES = POLICY_DOCUMENT["rearm_inside_closes"]
MAXIMUM_SETUPS = POLICY_DOCUMENT["maximum_setups_per_direction"]
MARKET_WIDE_SHARE = float(POLICY_DOCUMENT["market_wide_share"])
MARKET_WIDE_MINIMUM_NAMES = POLICY_DOCUMENT["market_wide_minimum_names"]


@dataclass(frozen=True, slots=True)
class Setup:
    position: int  # index into the closes given
    slot: int      # 5-minute slot of the session (0 = the first bar)
    side: int      # +1 above the band, -1 below
    number: int    # 1 = the first setup of that direction today
    gap: bool      # the session's first bar closed outside the band


def band_side(close, prior_close, threshold) -> int:
    """+1 above the band, -1 below it, 0 inside (the edges are inside, as live)."""
    return 1 if close > prior_close + threshold else -1 if close < prior_close - threshold else 0


def setups(closes: Sequence, slots: Sequence[int], prior_close, threshold, *, rearm: int = REARM_INSIDE_CLOSES,
           maximum: int | None = MAXIMUM_SETUPS) -> list[Setup]:
    """The session's setups from its completed 5-minute closes, oldest first; `slots` are their 5-minute slot numbers.

    A missing bar (a jump in `slots`) is not read across: the bar after it cannot fire and the count of closes inside
    the band starts again. A session whose first bar is missing fires only after it has re-armed.
    """
    if len(closes) != len(slots) or rearm < 1:
        raise ValueError("closes and slots must match and rearm must be at least 1")
    out: list[Setup] = []
    armed = {1: True, -1: True}
    fired = {1: 0, -1: 0}
    inside = 0
    previous_slot = -1
    for position, (close, slot) in enumerate(zip(closes, slots)):
        contiguous = slot == previous_slot + 1
        if not contiguous:
            inside = 0
            if previous_slot == -1:  # the open is missing: nothing is known about where the stock started
                armed = {1: False, -1: False}
        side = band_side(close, prior_close, threshold)
        if side == 0:
            inside += 1
            if inside >= rearm:
                armed = {1: True, -1: True}
        else:
            inside = 0
            if contiguous and armed[side] and (maximum is None or fired[side] < maximum):
                fired[side] += 1
                out.append(Setup(position, slot, side, fired[side], slot == 0))
            if contiguous:
                armed[side] = False
        previous_slot = slot
    return out


def still_outside(side: int, latest_close, prior_close, threshold) -> bool:
    """The issue gate: the latest close is still outside the band on the setup's side."""
    return band_side(latest_close, prior_close, threshold) == side


def market_wide(sides: Iterable[int] | Mapping[str, int], side: int, *, share: float = MARKET_WIDE_SHARE,
                minimum_names: int = MARKET_WIDE_MINIMUM_NAMES) -> tuple[bool, float | None]:
    """(market-driven?, share of names outside their band on `side`) from every name's current band side."""
    values = list(sides.values()) if isinstance(sides, Mapping) else list(sides)
    if len(values) < minimum_names:
        return False, None
    fraction = sum(value == side for value in values) / len(values)
    return fraction >= share, fraction
