"""Nov 25: name the stock behind OPTION_EVENT_UNDERLYING_NOT_ALIGNED - RECORD the window attempts it blocks.

Why: Options E:19:55 (Nov 24) and E:17:40 (Nov 25) were lost the same way. The residents caught up, then every attempt of
the window was DEFERRED OPTION_EVENT_UNDERLYING_NOT_ALIGNED until its deadline (33 attempts on Nov 25) and the window
never ran. The rolling check judges each underlying's snapshot price against the window's frozen `known_at` and the
name's newest option event of the session (`UnderlyingSnapshotTick.require_usable`: price not after the decision,
option event not after it, price age <= 300 s, option / price skew <= 300 s). One name failing blocks the window, and
because `known_at` and the price are fixed for the window, a retry cannot pass. Nothing said which name or which limit,
so the cause (snapshot price age, or heads read as current) could not be told apart.

`REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today, byte for byte: nothing is evaluated, no line |
| RECORD | one `advanced_options_window_underlying_not_aligned` line the first time a window attempt is blocked by
           OPTION_EVENT_UNDERLYING_NOT_ALIGNED for a given set of names and conditions (the retries of the same block
           print nothing more): each name with the refused conditions, its price time and contract, the option time,
           `known_at`, the price age and option / price skew against the limit; the check's other blocking reasons
           (none = the named stocks alone blocked this attempt) |
Anything else and the window service refuses to start (never silently OFF). Recording never raises and changes nothing:
the check's evidence, codes, hashes and retries are those of OFF.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Mapping

from .advanced_options_rolling_state import RollingAvailability

UNDERLYING_ALIGNMENT_RECORD_SETTING = "REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD"
UNDERLYING_ALIGNMENT_EVENT = "advanced_options_window_underlying_not_aligned"
NOT_ALIGNED = "OPTION_EVENT_UNDERLYING_NOT_ALIGNED"
_MODES = ("OFF", "RECORD")
_NAMES_LISTED = 40
_SEEN_BOUND = 4096
_SEEN: set[tuple[str, tuple]] = set()  # (window, names and conditions) already printed; per process


def underlying_alignment_record_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD`: OFF (unset or blank) or RECORD, any case. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(UNDERLYING_ALIGNMENT_RECORD_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in _MODES:
        raise ValueError(f"{UNDERLYING_ALIGNMENT_RECORD_SETTING} must be OFF or RECORD, not {raw!r}")
    return value


def _jsonable(value):
    if isinstance(value, tuple):
        return [_jsonable(item) for item in value]
    return value


def underlying_alignment_document(window_key: str, error) -> dict[str, object] | None:
    """The line's document for a rolling check blocked by OPTION_EVENT_UNDERLYING_NOT_ALIGNED; None for any other
    block. Pure."""
    from .advanced_options_rolling_producer import AdvancedOptionsRollingPreflightBlocked

    if not isinstance(error, AdvancedOptionsRollingPreflightBlocked):
        return None
    result = error.result
    if NOT_ALIGNED not in tuple(result.reason_codes):
        return None
    diagnostics = getattr(result, "excluded_by_underlying", None)
    details = tuple(getattr(diagnostics, "not_aligned", ()) or ()) if diagnostics is not None else ()
    names = {
        ticker: {key: _jsonable(value) for key, value in items}
        for ticker, items in details[:_NAMES_LISTED]
    }
    others = set(getattr(diagnostics, "heads_reasons", ()) or ())
    for row in result.evidence:
        if row.availability is RollingAvailability.READY:
            continue
        others.update(code for code in row.reason_codes if code != NOT_ALIGNED)
    other_blockers = sorted(others)
    conditions: dict[str, int] = {}
    for detail in names.values():
        for condition in detail.get("conditions", ()):
            conditions[condition] = conditions.get(condition, 0) + 1
    return {
        "event": UNDERLYING_ALIGNMENT_EVENT,
        "contract": "underlying-alignment-record-v1",
        "mode": "RECORD",
        "window_id": window_key,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "check": "ROLLING",
        "names_count": len(details),
        "names": dict(sorted(names.items())),
        "conditions": dict(sorted(conditions.items())),
        # False only if the check said NOT_ALIGNED but this process kept no detail (should not happen).
        "detail_found": bool(details),
        "underlyings": int(getattr(diagnostics, "underlyings", 0) or 0),
        "other_blockers": other_blockers,
        # True: the named stocks alone blocked this attempt (no other reason; as far as the check judged).
        "alone": not other_blockers,
    }


def _signature(document: Mapping[str, object]) -> tuple:
    names = document.get("names") or {}
    return tuple(sorted(
        (ticker, tuple(detail.get("conditions", ()))) for ticker, detail in names.items()  # type: ignore[union-attr]
    )) + (tuple(document.get("other_blockers") or ()),)


def record_underlying_alignment(window_key: str, error, environ: Mapping[str, str] | None = None) -> None:
    """The window loop's hook for a blocked check. OFF: nothing. RECORD: one line per window and block shape. Never
    raises (an invalid value is refused at service start)."""
    try:
        if underlying_alignment_record_mode(environ) == "OFF":
            return
        document = underlying_alignment_document(window_key, error)
        if document is None:
            return
        key = (str(window_key), _signature(document))
        if key in _SEEN:
            return
        if len(_SEEN) >= _SEEN_BOUND:
            _SEEN.clear()
        _SEEN.add(key)
        print(json.dumps(document, sort_keys=True, default=str), flush=True)
    except Exception:  # noqa: BLE001 - a record line never fails the window
        return


__all__ = [
    "UNDERLYING_ALIGNMENT_EVENT", "UNDERLYING_ALIGNMENT_RECORD_SETTING", "record_underlying_alignment",
    "underlying_alignment_document", "underlying_alignment_record_mode",
]
