"""G102 R106 (Nov 21): one stock's quote gap costs every name's Options window - RECORD the windows it happens to.

Why (ops `evidence/first-window-20261120/RESULT.md` D3): Nov 20 the provider's AMZN option quotes stalled ~14:35-14:46.
The window check's per-underlying limit (more than half of one underlying's contracts left out blocks the whole window)
turned it into a lost window for all 16 names (E:14:35 FAILED). Degrading per name (that name's lanes UNAVAILABLE, the
others run) changes the window identity and what the portal shows: the user's decision. This switch only counts how
often one or two names block a window; nothing it does changes a window.

`REALTIME_V3_ONE_NAME_BLOCK_RECORD` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today, byte for byte: nothing is evaluated, no line |
| RECORD | one `advanced_options_window_one_name_block` line per window attempt the per-name limit blocks: each name above
           the limit (it blocks the window on its own) with its counts and reasons, the names left out below the limit,
           the check's other blocking reasons (none = degrading the named stocks alone would have cleared this check),
           and which check (ROLLING market-state heads, MARKS unmarked contracts) |
Anything else and the window service refuses to start (never silently OFF). Recording never raises.

Not visible here: the scheduler's quiet-contract rule (every underlying / side pair needs a fresh contract, else the
Equity window is skipped: `SNAPSHOT_STALE_SKIPPED`, Nov 20 E:14:40) acts before a window exists, so a window never sees
it; its count comes from the scheduler's skip line. Each line says so (`scheduler_quiet_rule`).
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Mapping

from .advanced_options_rolling_state import OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT, RollingAvailability

ONE_NAME_BLOCK_RECORD_SETTING = "REALTIME_V3_ONE_NAME_BLOCK_RECORD"
ONE_NAME_BLOCK_EVENT = "advanced_options_window_one_name_block"
_MODES = ("OFF", "RECORD")
_HEADS_ROW = "MARKET_STATE_HEADS"
_NAMES_LISTED = 40


def one_name_block_record_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_ONE_NAME_BLOCK_RECORD`: OFF (unset or blank) or RECORD, any case. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(ONE_NAME_BLOCK_RECORD_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in _MODES:
        raise ValueError(f"{ONE_NAME_BLOCK_RECORD_SETTING} must be OFF or RECORD, not {raw!r}")
    return value


def _check(error) -> str | None:
    from .advanced_options_mark_producer import AdvancedOptionsMarkPreflightBlocked
    from .advanced_options_rolling_producer import AdvancedOptionsRollingPreflightBlocked

    if isinstance(error, AdvancedOptionsRollingPreflightBlocked):
        return "ROLLING"
    if isinstance(error, AdvancedOptionsMarkPreflightBlocked):
        return "MARKS"
    return None


def one_name_block_document(window_key: str, error) -> dict[str, object] | None:
    """The line's document for a blocked check that names one or more underlyings above the per-name limit; None for
    any other block (or a check that did not say which names). Pure."""
    check = _check(error)
    if check is None:
        return None
    result = error.result
    if OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT not in tuple(result.reason_codes):
        return None
    names = getattr(result, "excluded_by_underlying", None)
    if names is None or not names.over_limit:
        return None
    over = set(names.over_limit)
    blocking = {}
    below = {}
    for name, out, total, reasons in names.names:
        if name in over:
            blocking[name] = {"excluded": out, "contracts": total, "reasons": dict(reasons)}
        else:
            below[name] = f"{out}/{total}"
    if check == "ROLLING":
        # Every other blocking row's reasons, and the heads row's reasons that are no single name's. The rows that
        # list each left-out contract (EXCLUDED_CONTRACT) are READY: they only say what a window would tolerate.
        others = set(names.heads_reasons)
        for row in result.evidence:
            if row.availability is RollingAvailability.READY or row.member_kind == _HEADS_ROW:
                continue
            others.update(row.reason_codes)
    else:
        others = set()  # a mark check blocks only on the per-name limit
    other_blockers = sorted(others)
    return {
        "event": ONE_NAME_BLOCK_EVENT,
        "contract": "one-name-block-record-v1",
        "mode": "RECORD",
        "window_id": window_key,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "check": check,
        "blocking_names": len(blocking),
        "blocking": dict(sorted(blocking.items())[:_NAMES_LISTED]),
        "excluded_below_limit": dict(sorted(below.items())[:_NAMES_LISTED]),
        "other_blockers": other_blockers,
        # True: degrading the named stocks alone would have cleared this check (as far as it judged: the rolling check
        # judges no underlying tick once the heads block, `ticks_judged`).
        "alone": not other_blockers,
        "ticks_judged": bool(names.ticks_judged),
        "scheduler_quiet_rule": "NOT_VISIBLE_IN_THE_WINDOW",
    }


def record_one_name_block(window_key: str, error, environ: Mapping[str, str] | None = None) -> None:
    """The window loop's hook for a blocked check. OFF: nothing. RECORD: one line when the per-name limit blocks.
    Never raises (an invalid value is refused at service start)."""
    try:
        if one_name_block_record_mode(environ) == "OFF":
            return
        document = one_name_block_document(window_key, error)
        if document is not None:
            print(json.dumps(document, sort_keys=True, default=str), flush=True)
    except Exception:  # noqa: BLE001 - a record line never fails the window
        return


__all__ = [
    "ONE_NAME_BLOCK_EVENT", "ONE_NAME_BLOCK_RECORD_SETTING", "one_name_block_document", "one_name_block_record_mode",
    "record_one_name_block",
]
