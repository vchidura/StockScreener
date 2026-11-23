"""Switches of the published trade plan (Equity scheduler).

`REALTIME_V2_PLAN_STOPS_BEYOND_ENTRY` (G102 R86, Nov 22): OFF (or unset) = the plan's stops bracket the last close,
as before; ON = when an entry is a zone away from the close on the adverse side, the stops sit beyond that zone
(`equity.setup_composition._stops_beyond_entry`). Any other value is refused: at the scheduler's start through
`validate_plan_switches`, and at the first use otherwise."""
from __future__ import annotations

import os
from typing import Mapping

PLAN_STOPS_BEYOND_ENTRY_SWITCH = "REALTIME_V2_PLAN_STOPS_BEYOND_ENTRY"


def plan_stops_beyond_entry(environ: Mapping[str, str] | None = None) -> bool:
    raw = (os.environ if environ is None else environ).get(PLAN_STOPS_BEYOND_ENTRY_SWITCH, "").strip().upper()
    if raw in ("", "OFF"):
        return False
    if raw == "ON":
        return True
    raise ValueError(f"{PLAN_STOPS_BEYOND_ENTRY_SWITCH} must be OFF or ON, not {raw!r}")


SETUP_GRADE_SWITCH = "REALTIME_V2_SETUP_GRADE"


def setup_grade_rule(environ: Mapping[str, str] | None = None) -> str:
    """G102 TP4: OFF (or unset) = the setup-quality grade counts every direction reason, both sides together, as
    before; V2 = the grade is the net of the bias side's vote points over the opposing side's, and a Neutral setup
    has no grade (`equity.setup_composition.compose_setup_confluence`). Any other value is refused."""
    raw = (os.environ if environ is None else environ).get(SETUP_GRADE_SWITCH, "").strip().upper()
    if raw in ("", "OFF"):
        return "OFF"
    if raw == "V2":
        return "V2"
    raise ValueError(f"{SETUP_GRADE_SWITCH} must be OFF or V2, not {raw!r}")


SETUP_RSI_SWITCH = "REALTIME_V2_SETUP_RSI"
SETUP_ATR_SWITCH = "REALTIME_V2_SETUP_ATR"


def _smoothing_method(switch: str, environ: Mapping[str, str] | None) -> str:
    raw = (os.environ if environ is None else environ).get(switch, "").strip().upper()
    if raw in ("", "OFF"):
        return "OFF"
    if raw == "WILDER":
        return "WILDER"
    raise ValueError(f"{switch} must be OFF or WILDER, not {raw!r}")


def setup_rsi_method(environ: Mapping[str, str] | None = None) -> str:
    """G102 TP8: OFF (or unset) = the setup RSI is the simple average of the last 14 gains and losses, as before;
    WILDER = Wilder's RSI(14), the one charting tools show (`equity.technicals.compute_trade_setup_technicals`).
    The stored `rsi`, `rsi_state`, the direction vote and the timing read the one field. Any other value is refused."""
    return _smoothing_method(SETUP_RSI_SWITCH, environ)


def setup_atr_method(environ: Mapping[str, str] | None = None) -> str:
    """G102 TP8: OFF (or unset) = the setup ATR is the simple mean of the last 14 true ranges, as before; WILDER =
    Wilder's ATR(14). The ATR stop and target, the directional levels' `atr`, the confluence-zone tolerance and
    `atr_pct` follow. Every process that materializes setups (Equity scheduler, Options O1 / O3 structural levels)
    must carry the same value. Any other value is refused."""
    return _smoothing_method(SETUP_ATR_SWITCH, environ)


def validate_plan_switches(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """The plan switches as they will be applied; raises on an invalid value (call at a role's start)."""
    applied = {PLAN_STOPS_BEYOND_ENTRY_SWITCH: "ON" if plan_stops_beyond_entry(environ) else "OFF"}
    grade_rule = setup_grade_rule(environ)  # TP4: always validated; listed only when it leaves the default
    if grade_rule != "OFF":
        applied[SETUP_GRADE_SWITCH] = grade_rule
    for switch, method in (  # TP8: the same
        (SETUP_RSI_SWITCH, setup_rsi_method(environ)), (SETUP_ATR_SWITCH, setup_atr_method(environ)),
    ):
        if method != "OFF":
            applied[switch] = method
    return applied
