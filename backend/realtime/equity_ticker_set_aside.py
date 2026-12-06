"""r207 iso2 (Dec 4 2026): one Equity ticker's bad data no longer fails a window or crash-loops a role.

The Equity half of the r205 iso rule (`advanced_options_reference_set_aside`, Options): the smallest unit that failed is
set aside for this pass, reported by name (ticker, cause, error), and taken again by the next pass. Two paths use it:

E3 - the Equity window's input gate (`stage_runners_advanced_equity.advanced_input_gate_identity`). Before: one member
     minute with neither a stored 1m bar nor a provider-confirmed-empty record (the repair WAIVED or stuck, Nov 27
     AMT 15:11 / 17:00, FTNT 15:34) raised `AdvancedInputGateMissingMinutes`; after the gate's short wait the stage
     blocked (ADVANCED_INPUT_NOT_READY) and the window FAILED for every member, 147 tickers, and the Options window of
     the same cutoff was never created. Now (ON), after the same wait, the holed members are set aside for the window:
     the gate no longer requires their missing minutes (every other member, minute, lineage, checkpoint, repair and gap
     check is unchanged), its identity names them (`set_aside_members`, a key present only when non-empty, so every
     other window's identity is byte-identical), and the window's 5m finalization leaves them out. The published
     screening row is marked `MEMBER_MINUTE_SET_ASIDE`. The later B20 sweep keeps its existing policy: gap-free
     coverage can include a WAIVED minute and produce a sparse final LATE 5m bar. This change documents and marks that
     outcome; it does not change the finalizer policy (r208 review finding 5).
     One `EQUITY_TICKER_SET_ASIDE` line per window and one MEMBER_SET_ASIDE fault per member; MEMBER_RECOVERED when a
     later window takes the member again.
E12 - the Advanced Equity preparation resident (`advanced_equity_preparation.AdvancedEquityPreparationResident`).
     Before: a ValueError / TypeError / ArithmeticError / LookupError from `_derive`, `_warmup`, the source, the one-time
     bootstrap history or the chunk completion escaped `run_once` and ended the role; the restarted role re-claimed the same
     row after its lease ran out, with no attempt cap, so preparation and the idle-slot refreshes (Fed calendar,
     earnings, fundamentals) stalled. Now (ON) the row goes to RETRY with reason `INTERNAL:<error type>` through
     `retry_equity_preparation_work_cursor` (its own backoff and member budget, as a provider error), one
     `EQUITY_TICKER_SET_ASIDE` line and one ITEM_REJECTED fault; the next pass (after the backoff) claims it again.

Switch `REALTIME_V2_TICKER_SET_ASIDE` (read per pass, never raises):
| unset / blank / OFF    | r208 exactly, without RECORD lines |
| RECORD                 | report what ON would isolate, but preserve r208 outcomes and payloads |
| ON                     | isolate within the valve |
| anything else          | OFF, with one EQUITY_TICKER_SET_ASIDE_SETTING line naming the refused value |

Safety valve (systemic), the r205 rule: more than `systemic_limit(n) = max(1, n // 5)` of the n members in one pass, or
every member, is not one ticker's data (a stream outage, a provider fault, a code change): nothing is set aside, one
`SYSTEMIC_REFUSED` line and one ERROR fault, and the pass behaves exactly as OFF (the gate blocks; the preparation error
raises). For preparation one resident claim is one member, so the valve counts durably across claims: the members of the
revision whose row still carries an internal-error count (`source_lineage.internal_error_consecutive`, cleared by the
next completion), plus this one (r209 review fix; `within_valve(1, n)` alone could never trip). A deterministic row fails terminally after three consecutive internal
errors instead of retrying forever; the retry/failure line is emitted only after the fenced state write succeeds.

With nothing failing, nothing here runs beyond reading the switch: every identity, receipt and row is byte-identical.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import timedelta
from typing import Iterable, Mapping

TICKER_SET_ASIDE_SETTING = "REALTIME_V2_TICKER_SET_ASIDE"
TICKER_SET_ASIDE_EVENT = "EQUITY_TICKER_SET_ASIDE"
TICKER_SET_ASIDE_SETTING_EVENT = "EQUITY_TICKER_SET_ASIDE_SETTING"
MEMBER_SET_ASIDE = "MEMBER_SET_ASIDE"
MEMBER_RECOVERED = "MEMBER_RECOVERED"
ITEM_REJECTED = "ITEM_REJECTED"
# E3: a member minute with neither a bar nor a provider-confirmed-empty record.
MEMBER_MINUTE_MISSING = "MEMBER_MINUTE_MISSING"
MEMBER_MINUTE_SET_ASIDE = "MEMBER_MINUTE_SET_ASIDE"
EQUITY_TICKER_SET_ASIDE_DEGRADED = "EQUITY_TICKER_SET_ASIDE"
# E12: an internal (non-provider, non-database) error while preparing one member.
INTERNAL_PREFIX = "INTERNAL:"
# What one member's bad data may raise: r205's set plus LookupError (a malformed stored target or watermark raises
# KeyError / IndexError in `_derive`). A database error (psycopg2.Error), a lost lease (RuntimeError), a provider or
# budget error are not one of these: they keep their own handling or raise as before.
ITEM_ERRORS = (ValueError, TypeError, ArithmeticError, LookupError)
_DETAIL_LENGTH = 200
_KEPT = 256
INTERNAL_ERROR_MAXIMUM_ATTEMPTS = 3
_SETTING_LOGGED: set[str] = set()
_WINDOW_REPORTED: set[tuple[str, str, tuple[int, ...]]] = set()
_SYSTEMIC_REPORTED: set[tuple[str, str, str, tuple[int, ...]]] = set()
_LAST_ASIDE: dict[int, tuple[str, str]] = {}  # member -> (window, ticker) of the newest window that set it aside
_PREPARATION_FAILED: dict[tuple[str, str], set[str]] = {}
_LAST_WINDOW_SET_ASIDE: tuple[str, object, frozenset[int]] | None = None
_WINDOW_REPEAT_DECISIONS: dict[str, frozenset[int]] = {}


def ticker_set_aside_mode(environ: Mapping[str, str] | None = None) -> str:
    """Return OFF, RECORD or ON. Only an explicit RECORD or ON changes r208 behavior."""
    try:
        raw = (os.environ if environ is None else environ).get(TICKER_SET_ASIDE_SETTING)
        value = (raw or "").strip().upper() or "OFF"
        if value in ("ON", "OFF", "RECORD"):
            return value
        if value not in _SETTING_LOGGED:
            _SETTING_LOGGED.add(value)
            _emit(TICKER_SET_ASIDE_SETTING_EVENT, {"setting": TICKER_SET_ASIDE_SETTING, "refused": str(raw)[:40],
                                                   "mode": "OFF"})
        return "OFF"
    except Exception:  # noqa: BLE001 - preserve r208 on an unproven setting read
        return "OFF"


def systemic_limit(member_count: int) -> int:
    """How many members one pass may set aside: max(1, n // 5) (the r205 valve)."""
    return max(1, int(member_count) // 5)


def within_valve(failed: int, member_count: int) -> bool:
    """Not systemic: at least one, at most `systemic_limit(n)`, and never every member."""
    return 0 < int(failed) <= systemic_limit(member_count) and int(failed) < int(member_count)


def error_detail(error: BaseException) -> dict[str, str]:
    return {"error_type": type(error).__name__, "error": str(error)[:_DETAIL_LENGTH]}


def _emit(prefix: str, document: Mapping[str, object]) -> None:
    try:
        print(f"{prefix} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stdout, flush=True)
    except Exception:  # noqa: BLE001 - a log line never changes the work
        pass


def _fault(**fields) -> None:
    try:
        from .fault_journal import emit_fault

        emit_fault(**fields)
    except Exception:  # noqa: BLE001 - a fault record never changes the work
        pass


def _iso(value) -> str | None:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _bound(store) -> None:
    if len(store) > _KEPT:
        store.clear()


# ------------------------------------------------------------------------------------------------ E3: the window gate
def report_window_set_aside(*, window_id, cutoff, members: Mapping[int, Iterable], member_count: int,
                            tickers: Mapping[int, str] | None = None, stage: str = "EQUITY_INPUT_GATE",
                            mode: str = "ON", action: str | None = None) -> None:
    """One line and one MEMBER_SET_ASIDE fault per member for a window whose gate set members aside (once per window
    and member set in this process: the gate and the materialize stage both compute it), plus MEMBER_RECOVERED for a
    member an earlier window set aside that this window takes. Never raises."""
    try:
        window = str(window_id)
        names = dict(tickers or {})
        aside = {int(member): tuple(sorted(_iso(start) for start in starts)) for member, starts in members.items()}
        action = action or ("SET_ASIDE" if mode == "ON" else "WOULD_SET_ASIDE")
        if mode == "ON" and action == "SET_ASIDE":
            _recovered(window, cutoff, set(aside))
        key = (window, action, tuple(sorted(aside)))
        if not aside or key in _WINDOW_REPORTED:
            return
        _bound(_WINDOW_REPORTED)
        _WINDOW_REPORTED.add(key)
        items = [
            {"instrument_id": member, "ticker": names.get(member), "reason_code": MEMBER_MINUTE_MISSING,
             "cause": "NO_BAR_AND_NO_CONFIRMED_EMPTY_RECORD", "missing_minutes": list(starts),
             "error_type": "AdvancedInputGateMissingMinutes",
             "error": "Advanced input gate lacks exact stream/repair bar coverage"}
            for member, starts in sorted(aside.items())
        ]
        _emit(TICKER_SET_ASIDE_EVENT, {
            "event": "TICKER_SET_ASIDE", "contract": "equity-ticker-set-aside-v1", "mode": mode, "stage": stage,
            "action": action, "window_id": window, "cutoff": _iso(cutoff), "items": items,
            "members": member_count, "systemic_limit": systemic_limit(member_count),
        })
        if mode != "ON" or action != "SET_ASIDE":
            return
        for item in items:
            label = item["ticker"] or f"instrument {item['instrument_id']}"
            _fault(kind=MEMBER_SET_ASIDE, severity="DEGRADED", recoverable=True, action="SET_ASIDE_FOR_WINDOW",
                   service="equity-window", key=f"equity-set-aside|{item['instrument_id']}",
                   message=(f"{label} set aside for Equity window {_iso(cutoff)}: minute(s) "
                            f"{','.join(item['missing_minutes'])} have no bar and no confirmed-empty record; "
                            "no 5m bar is derived for it from this window, the other members complete")[:300],
                   context={"window_id": window, "cutoff": _iso(cutoff), **item})
    except Exception:  # noqa: BLE001 - reporting never changes the work
        pass


def repeated_window_members(*, window_id, cutoff, members: Iterable[int]) -> frozenset[int]:
    """Members set aside in the immediately preceding five-minute window. Same-window retries are stable."""
    global _LAST_WINDOW_SET_ASIDE
    window = str(window_id)
    current = frozenset(int(member) for member in members)
    if window in _WINDOW_REPEAT_DECISIONS:
        return _WINDOW_REPEAT_DECISIONS[window]
    repeated = frozenset()
    previous = _LAST_WINDOW_SET_ASIDE
    if previous is not None:
        previous_window, previous_cutoff, previous_members = previous
        try:
            consecutive = previous_window != window and cutoff - previous_cutoff == timedelta(minutes=5)
        except Exception:
            consecutive = False
        if consecutive:
            repeated = current & previous_members
    _LAST_WINDOW_SET_ASIDE = (window, cutoff, current)
    _bound(_WINDOW_REPEAT_DECISIONS)
    _WINDOW_REPEAT_DECISIONS[window] = repeated
    return repeated


def _recovered(window: str, cutoff, current: set[int]) -> None:
    back = sorted(member for member, (seen, _ticker) in _LAST_ASIDE.items()
                  if seen != window and member not in current)
    for member in back:
        _seen, ticker = _LAST_ASIDE.pop(member)
        _emit(TICKER_SET_ASIDE_EVENT, {
            "event": "TICKER_SET_ASIDE", "contract": "equity-ticker-set-aside-v1", "mode": "ON",
            "stage": "EQUITY_INPUT_GATE", "action": "RECOVERED", "window_id": window, "cutoff": _iso(cutoff),
            "items": [{"instrument_id": member, "ticker": ticker or None}],
        })
        _fault(kind=MEMBER_RECOVERED, severity="RECOVERED", recoverable=True, action="TAKEN_AGAIN",
               service="equity-window", key=f"equity-set-aside|{member}",
               message=f"{ticker or member} is covered again in Equity window {_iso(cutoff)} and included",
               context={"window_id": window, "cutoff": _iso(cutoff), "instrument_id": member})
    for member in current:
        _LAST_ASIDE[member] = (window, _LAST_ASIDE.get(member, ("", ""))[1])


def remember_tickers(tickers: Mapping[int, str]) -> None:
    """Ticker labels for the RECOVERED line of members set aside (best effort)."""
    for member, ticker in tickers.items():
        if int(member) in _LAST_ASIDE:
            window, _old = _LAST_ASIDE[int(member)]
            _LAST_ASIDE[int(member)] = (window, str(ticker))


def report_window_systemic(*, window_id, cutoff, members: Iterable[int], member_count: int,
                           stage: str = "EQUITY_INPUT_GATE", action: str = "SYSTEMIC_REFUSED",
                           mode: str = "ON") -> None:
    """The gate's holes exceed the valve: nothing is set aside and the window blocks as before (one line and one
    ERROR fault per window and member set). Never raises."""
    try:
        failed = tuple(sorted(int(member) for member in members))
        key = (str(window_id), mode, action, failed)
        if key in _SYSTEMIC_REPORTED:
            return
        _bound(_SYSTEMIC_REPORTED)
        _SYSTEMIC_REPORTED.add(key)
        _emit(TICKER_SET_ASIDE_EVENT, {
            "event": "TICKER_SET_ASIDE", "contract": "equity-ticker-set-aside-v1", "mode": mode, "stage": stage,
            "action": action, "window_id": str(window_id), "cutoff": _iso(cutoff),
            "instrument_ids": list(failed[:64]), "failed": len(failed), "members": member_count,
            "systemic_limit": systemic_limit(member_count),
        })
        if mode != "ON":
            return
        _fault(kind="TICKER_SET_ASIDE_SYSTEMIC", severity="ERROR", recoverable=True, action="BLOCKED_AS_BEFORE",
               service="equity-window", key=f"equity-set-aside-systemic|{stage}",
               message=(f"{len(failed)} of {member_count} Equity members cannot be isolated in window {_iso(cutoff)} "
                        f"(limit {systemic_limit(member_count)}, action {action}); the window blocks as before")
               [:300],
               context={"window_id": str(window_id), "cutoff": _iso(cutoff), "failed": len(failed),
                        "members": member_count})
    except Exception:  # noqa: BLE001
        pass


# ------------------------------------------------------------------------------------------- E12: the preparation role
def preparation_set_aside(*, revision_id, stage: str, ticker: str, error: BaseException, member_count: int,
                          attempts: int | None = None, environ: Mapping[str, str] | None = None,
                          failed_members: int | None = None) -> bool:
    """Decide whether ON may isolate one failed claim. RECORD emits a preview and returns False.

    `failed_members` (r209 review fix): the members of this revision currently set aside for an internal error,
    INCLUDING this one (the caller counts the other members' rows durably: one resident claim is one member, so the
    per-pass valve must count across claims). The valve trips when that count exceeds `systemic_limit(n)` (or reaches
    every member): a systemic bug hitting many members then raises as before instead of marking each one FAILED.
    None counts only this member (one)."""
    try:
        mode = ticker_set_aside_mode(environ)
        if mode == "OFF":
            return False
        failed = 1 if failed_members is None else max(1, int(failed_members))
        detail = error_detail(error)
        document = {
            "event": "TICKER_SET_ASIDE", "contract": "equity-ticker-set-aside-v1", "mode": mode,
            "stage": "EQUITY_PREPARATION", "preparation_stage": str(stage), "revision_id": str(revision_id),
            "items": [{"ticker": str(ticker), "reason_code": INTERNAL_PREFIX + detail["error_type"],
                       "attempts": attempts, **detail}],
            "members": int(member_count),
            "failed_members": failed,
            "systemic_limit": systemic_limit(member_count),
        }
        if not within_valve(failed, member_count):
            _emit(TICKER_SET_ASIDE_EVENT, {**document, "action": "SYSTEMIC_REFUSED"})
            _fault(kind="TICKER_SET_ASIDE_SYSTEMIC", severity="ERROR", recoverable=False, action="RAISED_AS_BEFORE",
                   service="equity-preparation", key=f"equity-preparation-systemic|{stage}",
                   message=(f"{failed} of {member_count} Equity members hit an internal preparation error "
                            f"(now {stage}, limit {systemic_limit(member_count)}): not one ticker's data; raised as "
                            f"before: {detail['error_type']}: {detail['error']}")[:300],
                   context={"revision_id": str(revision_id), "stage": str(stage), "failed": failed})
            return False
        if mode == "RECORD":
            _emit(TICKER_SET_ASIDE_EVENT, {**document, "action": "WOULD_RETRY"})
            return False
        return True
    except Exception:  # noqa: BLE001 - not proven: raise as before
        return False


def report_preparation_result(*, revision_id, stage: str, ticker: str, error: BaseException, attempts: int,
                              action: str, next_retry_at=None, member_count: int | None = None) -> None:
    """Report only after the fenced RETRY/BLOCKED/FAILED write succeeds."""
    try:
        key = (str(revision_id), str(stage))
        failed = _PREPARATION_FAILED.setdefault(key, set())
        failed.add(str(ticker))
        _bound(_PREPARATION_FAILED)
        detail = error_detail(error)
        reason = INTERNAL_PREFIX + detail["error_type"]
        _emit(TICKER_SET_ASIDE_EVENT, {
            "event": "TICKER_SET_ASIDE", "contract": "equity-ticker-set-aside-v1", "mode": "ON",
            "stage": "EQUITY_PREPARATION", "preparation_stage": str(stage), "revision_id": str(revision_id),
            "action": str(action), "items": [{"ticker": str(ticker), "reason_code": reason,
                                             "attempts": attempts, **detail}],
            "next_retry_at": _iso(next_retry_at),
            **(
                {"members": int(member_count), "systemic_limit": systemic_limit(member_count)}
                if member_count is not None
                else {}
            ),
        })
        terminal = action == "FAILED_ATTEMPTS_EXHAUSTED"
        _fault(kind=ITEM_REJECTED, severity="DEGRADED", recoverable=not terminal,
               action="FAILED_ATTEMPTS_EXHAUSTED" if terminal else "RETRY_LATER",
               service="equity-preparation", key=f"equity-preparation|{ticker}|{stage}",
               message=(f"{ticker} {stage} preparation failed ({reason}: {detail['error']}); "
                        + ("failed after the internal-error attempt cap"
                           if terminal else "recorded before the other members continue"))[:300],
               context={"revision_id": str(revision_id), "stage": str(stage), "ticker": str(ticker),
                        "attempts": attempts, "terminal": terminal, **detail})
    except Exception:  # noqa: BLE001 - reporting never changes the work
        pass


def preparation_attempt_exhausted(internal_error_count: int) -> bool:
    return int(internal_error_count) + 1 >= INTERNAL_ERROR_MAXIMUM_ATTEMPTS


def preparation_recovered(*, revision_id, stage: str, ticker: str) -> None:
    """A row of a ticker that hit an internal error completed or progressed: it leaves the (revision, stage) count and
    one MEMBER_RECOVERED fault says so. Nothing when it never failed. Never raises."""
    try:
        key = (str(revision_id), str(stage))
        failed = _PREPARATION_FAILED.get(key)
        if not failed or str(ticker) not in failed:
            return
        failed.discard(str(ticker))
        _fault(kind=MEMBER_RECOVERED, severity="RECOVERED", recoverable=True, action="PREPARED_AGAIN",
               service="equity-preparation", key=f"equity-preparation|{ticker}|{stage}",
               message=f"{ticker} {stage} preparation progressed again after an internal error",
               context={"revision_id": str(revision_id), "stage": str(stage), "ticker": str(ticker)})
    except Exception:  # noqa: BLE001
        pass


__all__ = [
    "EQUITY_TICKER_SET_ASIDE_DEGRADED", "INTERNAL_ERROR_MAXIMUM_ATTEMPTS", "INTERNAL_PREFIX", "ITEM_ERRORS",
    "ITEM_REJECTED", "MEMBER_MINUTE_MISSING", "MEMBER_MINUTE_SET_ASIDE", "MEMBER_RECOVERED", "MEMBER_SET_ASIDE",
    "TICKER_SET_ASIDE_EVENT", "TICKER_SET_ASIDE_SETTING", "TICKER_SET_ASIDE_SETTING_EVENT", "error_detail",
    "preparation_attempt_exhausted", "preparation_recovered", "preparation_set_aside", "remember_tickers",
    "repeated_window_members", "report_preparation_result", "report_window_set_aside", "report_window_systemic",
    "systemic_limit", "ticker_set_aside_mode", "within_valve",
]
