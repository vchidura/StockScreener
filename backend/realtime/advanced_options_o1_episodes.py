"""The O1 episode policy (G106 O1 episodes, Nov 19 2026), kept after its RECORD lane was retired.

The episode lane (`REALTIME_V3_O1_EPISODES` on the Options window, RECORD live: one alert per underlying and direction
per session, recorded as `O1_EPISODES_RECORD`, ON would fold later alerts) was retired in switch batch 2 (Nov 27 2026):
the window no longer reads the episode inputs, logs no `O1_EPISODES_RECORD` line and writes no `o1_episode` block; the
key is not read any more (a value still set is ignored).

What stays is the policy (`o1_alert_episodes_v1`) and its thresholds, because the PKG_HORIZON record prices the O1 stop
from `invalidation_adverse_move_bp` (`advanced_options_pkg_horizon._o1_levels`). The thresholds are read once per
process (`REALTIME_V3_O1_EPISODES_MIN_GAP_MINUTES` / `_PREMIUM_MULTIPLE_PCT` / `_MAX_ALERTS` / `_INVALIDATION_BP`; unset
= the defaults); a value that is not a non-negative integer, or an alert cap or move under 1, stops the window service
at start, as before.
"""
from __future__ import annotations

import os
from functools import lru_cache
from typing import Literal, Mapping

from pydantic import Field

from equity.behavior import Contract

from .advanced_options_o1_liquidity_floor import non_negative_int_setting

O1_EPISODES_MIN_GAP_MINUTES_SETTING = "REALTIME_V3_O1_EPISODES_MIN_GAP_MINUTES"
O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING = "REALTIME_V3_O1_EPISODES_PREMIUM_MULTIPLE_PCT"
O1_EPISODES_MAX_ALERTS_SETTING = "REALTIME_V3_O1_EPISODES_MAX_ALERTS"
O1_EPISODES_INVALIDATION_BP_SETTING = "REALTIME_V3_O1_EPISODES_INVALIDATION_BP"


class O1EpisodePolicy(Contract):
    """G106 O1 episodes: one alert per (underlying, direction) per session unless the episode grows (gap, premium, cap)
    and the underlying has not moved against it."""

    version: Literal["o1_alert_episodes_v1"] = "o1_alert_episodes_v1"
    episode_key: Literal["UNDERLYING_AND_DIRECTION_PER_SESSION"] = "UNDERLYING_AND_DIRECTION_PER_SESSION"
    scope: Literal["NEW_O1_SESSION_ALERTS_ONLY"] = "NEW_O1_SESSION_ALERTS_ONLY"
    realert_minimum_gap_minutes: int = Field(default=60, ge=0, strict=True)
    realert_minimum_premium_multiple_pct: int = Field(default=200, ge=0, strict=True)
    maximum_alerts_per_key: int = Field(default=2, ge=1, strict=True)
    invalidation_adverse_move_bp: int = Field(default=150, ge=1, strict=True)
    signal_premium_basis: Literal["PREMIUM_OF_THE_ALERT_SELECTED_TRADES_IN_ITS_WINDOW_READ"] = (
        "PREMIUM_OF_THE_ALERT_SELECTED_TRADES_IN_ITS_WINDOW_READ")
    spot_basis: Literal["LATEST_1M_RAW_BAR_CLOSE_KNOWN_BY_THE_CUTOFF"] = "LATEST_1M_RAW_BAR_CLOSE_KNOWN_BY_THE_CUTOFF"
    invalidation_basis: Literal["ANY_1M_BAR_CLOSE_AFTER_THE_OPENING_ALERT_BEYOND_THE_MOVE"] = (
        "ANY_1M_BAR_CLOSE_AFTER_THE_OPENING_ALERT_BEYOND_THE_MOVE")
    execution_permission: Literal[False] = False


O1_EPISODE_POLICY = O1EpisodePolicy()


def o1_episode_policy_from(environ: Mapping[str, str]) -> O1EpisodePolicy:
    """The effective policy for these settings; every value unset = `O1_EPISODE_POLICY` itself. A set value must be a
    non-negative integer (digits only); the alert cap and the invalidation move must be at least 1."""
    default = O1_EPISODE_POLICY
    values = {
        "realert_minimum_gap_minutes": non_negative_int_setting(
            environ, O1_EPISODES_MIN_GAP_MINUTES_SETTING, default.realert_minimum_gap_minutes),
        "realert_minimum_premium_multiple_pct": non_negative_int_setting(
            environ, O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING, default.realert_minimum_premium_multiple_pct),
        "maximum_alerts_per_key": non_negative_int_setting(
            environ, O1_EPISODES_MAX_ALERTS_SETTING, default.maximum_alerts_per_key),
        "invalidation_adverse_move_bp": non_negative_int_setting(
            environ, O1_EPISODES_INVALIDATION_BP_SETTING, default.invalidation_adverse_move_bp),
    }
    for key, name in (("maximum_alerts_per_key", O1_EPISODES_MAX_ALERTS_SETTING),
                      ("invalidation_adverse_move_bp", O1_EPISODES_INVALIDATION_BP_SETTING)):
        if values[key] < 1:
            raise ValueError(f"{name} must be at least 1, not {values[key]}")
    if all(values[key] == getattr(default, key) for key in values):
        return default
    return O1EpisodePolicy(**values)


@lru_cache(maxsize=1)
def o1_episode_policy() -> O1EpisodePolicy:
    """The process's episode policy, read once from the environment (the window service calls this at start)."""
    return o1_episode_policy_from(os.environ)


__all__ = [
    "O1_EPISODES_INVALIDATION_BP_SETTING", "O1_EPISODES_MAX_ALERTS_SETTING", "O1_EPISODES_MIN_GAP_MINUTES_SETTING",
    "O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING", "O1_EPISODE_POLICY", "O1EpisodePolicy", "o1_episode_policy",
    "o1_episode_policy_from",
]
