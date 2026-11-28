"""G102 R106 / A2.2 (Nov 22): degrade per underlying - one name's quote gap no longer costs every name's Options window.

Why (ops `evidence/first-window-20261120/RESULT.md` D3, INV-7 "one member never fails the others"): Nov 20 the provider's
AMZN option quotes stalled ~14:35-14:46. Two per-name checks of the window (the rolling check over the market-state heads,
then the mark check) block the whole window when more than half of one underlying's contracts are left out
(`OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT`), so E:14:35 was lost for all 16 names.

`REALTIME_V3_UNDERLYING_DEGRADE` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today, byte for byte: nothing is evaluated, every hash and stored document as it is |
| RECORD | one `advanced_options_window_underlying_degrade` line per window attempt the per-name limit blocks: the names ON
           would set aside, the cap verdict, whether the rolling check's tick step would then pass (rolling check only;
           the mark check needs the rolling state and cannot be previewed). Nothing else changes |
| ON     | a name above the limit is UNAVAILABLE for the window and the others run, when the names above the limit are
           within the cap (`maximum_degraded_underlyings`) and are not every name. Above the cap, or every name, or any
           other blocking reason: today's block with today's codes |
Anything else and the window service refuses to start (never silently OFF).

ON, for a degraded name (whole name, also when only 13 of its 24 contracts are left out):
- the rolling state keeps its underlying tick (the stock price is fine; the closure needs a tick for every name) and
  names it in `degraded_underlyings` (in the state's identity and stored document only when not empty) with
  `OPTION_UNDERLYINGS_DEGRADED` among the state's `degraded_reason_codes`;
- the mark check gives none of its contracts a mark (`OPTION_UNDERLYING_UNAVAILABLE` on each), so the window's existing
  unmarked path leaves every one of them unpackaged in every lane;
- the Alerts read names it (`run.unavailable_underlyers`, status PARTIAL).
A window with no name above the limit is the same under ON as under OFF, hash for hash.

The cap is a constant: max(1, min(2, names // 8)), 2 of 16. One provider-side name gap is independent of the others;
three or more names at once is a shared fault (a clock skew, a late stream start), where failing as today is right.

`MemberUnavailable(reason_codes, details)`: the typed outcome of one member's unavailable input (G102 target design
section 6). A per-member step raises it; the loop over members catches only it. Any other exception stays an error.

The scheduler's quiet-contract rule (before a window exists) has its own switch:
`advanced_options_snapshot_underlying_degrade` (`REALTIME_V3_SNAPSHOT_UNDERLYING_DEGRADE`, OFF / RECORD).
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Iterable, Mapping

UNDERLYING_DEGRADE_SETTING = "REALTIME_V3_UNDERLYING_DEGRADE"
UNDERLYING_DEGRADE_EVENT = "advanced_options_window_underlying_degrade"
UNDERLYINGS_DEGRADED_EVENT = "advanced_options_window_underlyings_degraded"
# The member's code (on its evidence and on each of its contracts' mark evidence) and the window-level code (among the
# rolling state's degraded reasons). Stable strings.
OPTION_UNDERLYING_UNAVAILABLE = "OPTION_UNDERLYING_UNAVAILABLE"
OPTION_UNDERLYINGS_DEGRADED = "OPTION_UNDERLYINGS_DEGRADED"
RULE_ROLLING_HEADS = "ROLLING_HEADS"
RULE_MARKS = "MARKS"
_MODES = ("OFF", "RECORD", "ON")
_NAMES_LISTED = 40


class MemberUnavailable(Exception):
    """One member's input is unavailable: its outcome, not the stage's failure (INV-7). `reason_codes` are stable
    strings; `details` is JSON-serializable."""

    def __init__(self, reason_codes: Iterable[str], details: Mapping[str, object] | None = None) -> None:
        self.reason_codes = tuple(str(code) for code in reason_codes)
        self.details = dict(details or {})
        if not self.reason_codes:
            raise ValueError("MemberUnavailable needs a reason code")
        super().__init__(",".join(self.reason_codes))


def underlying_degrade_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_UNDERLYING_DEGRADE`: OFF (unset or blank), RECORD or ON, any case. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(UNDERLYING_DEGRADE_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in _MODES:
        raise ValueError(f"{UNDERLYING_DEGRADE_SETTING} must be OFF, RECORD or ON, not {raw!r}")
    return value


def maximum_degraded_underlyings(underlying_count: int) -> int:
    """How many names one window may set aside: max(1, min(2, names // 8))."""
    return max(1, min(2, int(underlying_count) // 8))


def degrade_within_cap(over_limit_count: int, underlying_count: int) -> bool:
    """True when the names above the limit can be set aside: one or more, within the cap, and not every name."""
    return 0 < over_limit_count <= maximum_degraded_underlyings(underlying_count) and over_limit_count < underlying_count


def member_outcome(name: str, *, rule: str, excluded: int, contracts: int,
                   reasons: Iterable[tuple[str, int]] = (), reason_codes: Iterable[str] = ()) -> dict[str, object]:
    """One degraded name's outcome record (the log line's and the fault's document)."""
    counts = {str(reason): int(count) for reason, count in reasons}
    return {
        "member": str(name),
        "outcome": "UNAVAILABLE",
        "rule": rule,
        "reason_codes": sorted({OPTION_UNDERLYING_UNAVAILABLE, *(str(code) for code in reason_codes), *counts}),
        "excluded": int(excluded),
        "contracts": int(contracts),
        "reasons": dict(sorted(counts.items())),
    }


def degraded_names(rolling_state) -> tuple[str, ...]:
    """The tickers a rolling state set aside; () for a state of today (or anything without the field)."""
    return tuple(str(row[0]) for row in (getattr(rolling_state, "degraded_underlyings", ()) or ()))


def underlying_degrade_document(window_key: str, error) -> dict[str, object] | None:
    """RECORD: the line's document for a blocked check that names one or more underlyings above the per-name limit; None
    for any other block. Pure."""
    from .advanced_options_mark_producer import AdvancedOptionsMarkPreflightBlocked
    from .advanced_options_rolling_producer import AdvancedOptionsRollingPreflightBlocked
    from .advanced_options_rolling_state import OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT, RollingAvailability

    if isinstance(error, AdvancedOptionsRollingPreflightBlocked):
        check = "ROLLING"
    elif isinstance(error, AdvancedOptionsMarkPreflightBlocked):
        check = "MARKS"
    else:
        return None
    result = error.result
    if OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT not in tuple(result.reason_codes):
        return None
    names = getattr(result, "excluded_by_underlying", None)
    if names is None or not names.over_limit:
        return None
    over = set(names.over_limit)
    underlyings = int(getattr(names, "underlyings", 0) or 0)
    within = degrade_within_cap(len(over), underlyings) if underlyings else None
    if check == "ROLLING":
        others = set(names.heads_reasons)
        for row in result.evidence:
            if row.availability is RollingAvailability.READY or row.member_kind == "MARKET_STATE_HEADS":
                continue
            others.update(row.reason_codes)
    else:
        others = set()
    preview = getattr(names, "degrade_preview", None)
    would_degrade = bool(within) and not others
    return {
        "event": UNDERLYING_DEGRADE_EVENT,
        "contract": "underlying-degrade-record-v1",
        "mode": "RECORD",
        "window_id": window_key,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "check": check,
        "underlyings": underlyings or None,
        "cap": maximum_degraded_underlyings(underlyings) if underlyings else None,
        "over_limit": {
            name: {"excluded": out, "contracts": total, "reasons": dict(reasons)}
            for name, out, total, reasons in sorted(names.names)[:_NAMES_LISTED] if name in over
        },
        "within_cap": within,
        "other_blockers": sorted(others),
        # What ON would do with this attempt's check: set the names aside (the window goes on to its next step), or
        # block as today (above the cap, every name, or another blocking reason).
        "action": "WOULD_DEGRADE" if would_degrade else "WOULD_BLOCK",
        # Rolling check only: whether its underlying-tick step passes with the names set aside (None: not judged, the
        # mark check, or the preview failed). The mark check that follows is not previewed.
        "tick_step_passes": preview if check == "ROLLING" and would_degrade else None,
    }


def record_underlying_degrade(window_key: str, error, environ: Mapping[str, str] | None = None) -> None:
    """The window loop's hook for a blocked check, before R102 and R105. OFF: nothing. RECORD: one line when the per-name
    limit blocks. ON: nothing here (the checks themselves set the names aside; what still blocks is above the cap).
    Never raises (an invalid value is refused at service start)."""
    try:
        if underlying_degrade_mode(environ) != "RECORD":
            return
        document = underlying_degrade_document(window_key, error)
        if document is not None:
            print(json.dumps(document, sort_keys=True, default=str), flush=True)
    except Exception:  # noqa: BLE001 - a record line never fails the window
        return


def underlyings_degraded_line(window_id, cutoff, outcomes: Iterable[Mapping[str, object]]) -> dict[str, object]:
    """ON: the window's one line naming the names it set aside (rolling and mark rule)."""
    members = sorted((dict(row) for row in outcomes), key=lambda row: (str(row.get("member")), str(row.get("rule"))))
    return {
        "event": UNDERLYINGS_DEGRADED_EVENT,
        "contract": "underlyings-degraded-v1",
        "mode": "ON",
        "window_id": str(window_id),
        "cutoff": cutoff.isoformat() if hasattr(cutoff, "isoformat") else str(cutoff),
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "reason_code": OPTION_UNDERLYINGS_DEGRADED,
        "members": members,
        "names": sorted({str(row.get("member")) for row in members}),
    }


_WINDOW_UNAVAILABLE: dict[tuple[str, str], dict[str, list[str]]] = {}
_WINDOWS_KEPT = 8


def _window_key(cohort_id, cutoff) -> tuple[str, str]:
    return str(cohort_id), cutoff.isoformat() if hasattr(cutoff, "isoformat") else str(cutoff)


def note_window_unavailable(cohort_id, cutoff, outcomes: Iterable[Mapping[str, object]]) -> None:
    """Keeps, for this process, the names a window set aside (the window's attempt notes them before its stages run, on
    every attempt), for the Alerts projection of the same window. A window with none clears its entry."""
    key = _window_key(cohort_id, cutoff)
    names: dict[str, set[str]] = {}
    for row in outcomes:
        names.setdefault(str(row["member"]), set()).update(str(code) for code in row.get("reason_codes", ()))
    _WINDOW_UNAVAILABLE.pop(key, None)
    if names:
        _WINDOW_UNAVAILABLE[key] = {name: sorted(codes) for name, codes in sorted(names.items())}
        while len(_WINDOW_UNAVAILABLE) > _WINDOWS_KEPT:
            _WINDOW_UNAVAILABLE.pop(next(iter(_WINDOW_UNAVAILABLE)))


def window_unavailable_underlyers(cohort_id, cutoff) -> dict[str, list[str]]:
    """{ticker: reason codes} for the names the window at this cutoff set aside; {} for any other window."""
    return {name: list(codes) for name, codes in _WINDOW_UNAVAILABLE.get(_window_key(cohort_id, cutoff), {}).items()}


def report_window_degraded(window_id, cutoff, rolling_state, mark_preflight, *, cohort_id=None) -> dict[str, object] | None:
    """The window's report of the names it set aside (ON only; nothing for a window with none, in any mode): one
    `advanced_options_window_underlyings_degraded` line and one DEGRADED fault; the names are noted for the Alerts
    projection of this window. Returns the line's document. Never raises."""
    try:
        if cohort_id is not None:
            _WINDOW_UNAVAILABLE.pop(_window_key(cohort_id, cutoff), None)
        outcomes = []
        rolling_names = set()
        for name, out, total, reasons in getattr(rolling_state, "degraded_underlyings", ()) or ():
            rolling_names.add(str(name))
            # P1-1 (Nov 28): a name the rolling check set aside as not aligned (REALTIME_V3_WINDOW_SET_ASIDE=ON) is
            # named with that rule and code; R106's names as before.
            not_aligned = "OPTION_EVENT_UNDERLYING_NOT_ALIGNED" in {str(reason) for reason, _count in reasons}
            outcomes.append(member_outcome(name, rule="NOT_ALIGNED" if not_aligned else RULE_ROLLING_HEADS, excluded=out,
                                           contracts=total, reasons=reasons,
                                           reason_codes=(() if not_aligned
                                                         else ("OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT",))))
        for name, out, total, reasons, rule in getattr(mark_preflight, "degraded_underlyings", ()) or ():
            if str(name) in rolling_names:
                continue  # already named by the rolling check
            outcomes.append(member_outcome(name, rule=rule, excluded=out, contracts=total, reasons=reasons,
                                           reason_codes=("OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT",)))
        if not outcomes:
            return None
        if cohort_id is not None:
            note_window_unavailable(cohort_id, cutoff, outcomes)
        document = underlyings_degraded_line(window_id, cutoff, outcomes)
        print(json.dumps(document, sort_keys=True, default=str), flush=True)
        from .fault_journal import emit_fault

        names = ",".join(document["names"])
        emit_fault(kind="ITEM_REJECTED", severity="DEGRADED", recoverable=True, action="UNDERLYING_UNAVAILABLE",
                   service="options-window", key="underlying-degraded|" + names,
                   message=f"window {window_id}: {names} unavailable for this window, the other names run"[:300],
                   context={"window_id": str(window_id), "cutoff": document["cutoff"], "members": document["members"]})
        return document
    except Exception:  # noqa: BLE001 - a report never fails the window
        return None


__all__ = [
    "MemberUnavailable", "OPTION_UNDERLYINGS_DEGRADED", "OPTION_UNDERLYING_UNAVAILABLE", "RULE_MARKS",
    "RULE_ROLLING_HEADS", "UNDERLYINGS_DEGRADED_EVENT", "UNDERLYING_DEGRADE_EVENT", "UNDERLYING_DEGRADE_SETTING",
    "degrade_within_cap", "degraded_names", "maximum_degraded_underlyings", "member_outcome",
    "note_window_unavailable", "window_unavailable_underlyers",
    "record_underlying_degrade", "report_window_degraded", "underlying_degrade_document", "underlying_degrade_mode", "underlyings_degraded_line",
]
