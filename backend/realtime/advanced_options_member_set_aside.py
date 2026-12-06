"""P1-1 (fix session Nov 28 2026, builder p11): one quiet Options name no longer holds every name.

Why (Fri Nov 27 live, HANDOVER-20261126-LIVE.md entries 14:32-14:47 and 17:32-17:50):
- the open: DELL's chain answered `NO_USABLE_CONTRACTS:DELL:rows=400:NON_POSITIVE_ASK=400` at open + 90 s (14:31:41).
  Its attempt counter was 145 (the pre-open "provider window is not open" retries), so the next try came at the 300 s
  cap (14:36:41). The allocation name's CAPACITY_SHARDS waits on every name's CATALOG_QUOTE evidence and the other
  names' CAPACITY_SHARDS wait on it, each in its own exponential backoff (2 ** attempt s, up to 256-300 s): they
  completed 14:40:49-14:44:36 although DELL completed at 14:36:43. SESSION_ACTIVATION waits on every name, so the
  Options stream started 14:44:46 (first window E:14:45) instead of ~14:37.
- the windows: the rolling check refuses a name whose newest option event is more than 300 s behind its snapshot price
  (OPTION_EVENT_UNDERLYING_NOT_ALIGNED / OPTION_PRICE_SKEW_ABOVE_LIMIT). With the residents at the window's barrier and
  the price fixed for the window, no retry can pass (`advanced_options_underlying_alignment`), so the whole window
  defers to its deadline: E:16:55 (BAC), E:17:25, E:17:40, E:17:45 (WMT) were lost for all 25 names.

Two switches, one per service. Both are read per call; an invalid value is refused when the service starts.

(a) `REALTIME_V3_OPEN_SET_ASIDE` on the Options lifecycle (`realtime-v3-options-lifecycle`):
| OFF (default, unset, blank) | today, byte for byte: nothing is read, nothing evaluated, no line |
| RECORD | lines only (`OPTIONS_OPEN_SET_ASIDE` with mode RECORD): the names ON would set aside at open + N min, the
           short retry ON would schedule for a NO_USABLE_CONTRACTS answer, the dependent rows ON would wake. No write,
           no retry time, no list changes (a name an earlier ON set aside stays aside: RECORD never re-adds) |
| ON     | 1. a CATALOG_QUOTE answer `NO_USABLE_CONTRACTS:...` between the open and open + N min retries 30 s later
             (not after the 30-300 s backoff of an attempt counter the pre-open waits inflated);
           2. at open + N min, before the session is activated, a name whose CATALOG_QUOTE is still RETRY with
             NO_USABLE_CONTRACTS is set aside for the day: its CATALOG_QUOTE row becomes BLOCKED with
             `MEMBER_SET_ASIDE:<the provider reason>` (durable: it is never claimed again and stays aside after a
             restart), the session's `option_underlyings` leave it out (the same path as a name whose Equity is not
             eligible, Nov 15), and the rest prepares, allocates the subscription and activates. At most
             `maximum_degraded_underlyings` names (2 of 25), never every name: more names without contracts at once is a
             provider-side fault, and the session waits as today. One MEMBER_SET_ASIDE fault per name;
           3. when a CATALOG_QUOTE or CAPACITY_SHARDS row completes (and when a name is set aside), the rows of the same
             revision in RETRY on "<that stage> evidence is unavailable" are due at once instead of sitting out their
             backoff |
`REALTIME_V3_OPEN_SET_ASIDE_MINUTES`: N (default 5, 2..30).
Re-adding a name set aside for the day (phase 2: its own catalog capture, its share of the 900 T+Q subscription cap kept
in reserve, a subscription change on the live stream) is DESIGN ONLY in this build: the name stays aside until the next
session. Manual undo before activation: set the row back to RETRY (one guarded UPDATE, item file P1-1.md).

(b) `REALTIME_V3_WINDOW_SET_ASIDE` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | today, byte for byte: nothing is evaluated, no line, no state |
| RECORD | one `advanced_options_window_member_set_aside` line per window (action WOULD_SET_ASIDE) when the condition below
           holds, with whether the rolling check's tick step would then pass; the window defers to its deadline as today |
| ON     | the same condition sets the names aside for that window: the next attempt's rolling check dates their option
           clock with their own price (as R106 does for a name with no contract left), names them in the rolling state's
           `degraded_underlyings` (reason OPTION_EVENT_UNDERLYING_NOT_ALIGNED), the mark check gives none of their
           contracts a mark (so no lane packages them), the window's Alerts read names them UNAVAILABLE (status PARTIAL)
           and the other names complete. One MEMBER_SET_ASIDE fault per window, one MEMBER_RECOVERED when a later window
           takes the name again. Names set aside for the day by (a) are added to the Alerts read's unavailable names too |
`REALTIME_V3_WINDOW_SET_ASIDE_WAIT_SECONDS`: the short wait (default 30, 0..240).
The condition (all of it): the rolling check blocked with OPTION_EVENT_UNDERLYING_NOT_ALIGNED and no other reason; every
refused name failed only OPTION_PRICE_SKEW_ABOVE_LIMIT (a quiet option book; a stale stock price or a clock past the
cutoff blocks as today); the three resident roles reported the window's barrier; the names are within the R106 cap and
not every name; each was refused for at least the wait in this window.
This switch never turns R106 on: `REALTIME_V3_UNDERLYING_DEGRADE` (the user's Nov 20 decision, OFF) keeps its own rule for
names above the excluded-contract limit; the mark check honours this rule's names whatever R106's switch says.

(c) r207 iso2 (Dec 4, the r205 survey's O16): the open set-aside (a) covered only a CATALOG_QUOTE `NO_USABLE_CONTRACTS:`
answer; one name stuck in any other per-name stage still held SESSION_ACTIVATION for every name (a HISTORY row retrying
"required Options history is incomplete", an EquityHistoryIdentityError that became FAILED, a CATALOG_QUOTE refused for
another reason). With `REALTIME_V3_OPEN_SET_ASIDE` ON (RECORD: the line only), `REALTIME_V3_REFERENCE_SET_ASIDE`
not OFF (r205's per-ticker kill switch; unset = ON) and (r209 review fix) `REALTIME_V2_TICKER_SET_ASIDE=ON` (unset / OFF /
RECORD: r208 exactly, see `_stuck_set_aside_enabled`), at open + N min, before activation, such a name is set aside for the
day exactly like (a): its stuck row becomes BLOCKED with `MEMBER_SET_ASIDE:<STAGE>_UNAVAILABLE:<reason>` (durable), the
session's list leaves it out, the rest activates. Stuck = a CATALOG_QUOTE / REFERENCE_OI / HISTORY row FAILED, or RETRY
at least twice since the open for the name's own reason: not a wait on another stage's evidence, the provider budget,
provider window, HTTP / transport / timeout reason, or exception-type-prefixed reason. One budget with
(a): at most `maximum_degraded_underlyings` names set aside for the day (2 of 25), never every name; above it the session
waits as today (one ABOVE_CAP_WAIT line). If the allocation (the first name's CAPACITY_SHARDS) was already computed with
a name now set aside, every CAPACITY_SHARDS row not running is due again (`MEMBER_SET_ASIDE_REALLOCATION`), so the
allocation is recomputed for the names that remain before activation (checked on every pass until activation, so an
allocation that was running at the set-aside is redone too); activation is held until that recheck. After activation
nothing changes. OFF: r206 exactly (the
statements of (a) only). Re-adding the name the same day stays phase 2 (design only), as for (a).
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from typing import Mapping

from .advanced_options_underlying_degrade import degrade_within_cap, maximum_degraded_underlyings

OPEN_SET_ASIDE_SETTING = "REALTIME_V3_OPEN_SET_ASIDE"
OPEN_SET_ASIDE_MINUTES_SETTING = "REALTIME_V3_OPEN_SET_ASIDE_MINUTES"
WINDOW_SET_ASIDE_SETTING = "REALTIME_V3_WINDOW_SET_ASIDE"
WINDOW_SET_ASIDE_WAIT_SETTING = "REALTIME_V3_WINDOW_SET_ASIDE_WAIT_SECONDS"
OPEN_SET_ASIDE_EVENT = "OPTIONS_OPEN_SET_ASIDE"
WINDOW_SET_ASIDE_EVENT = "advanced_options_window_member_set_aside"
# Fault journal kinds (`realtime.fault_journal`): a name left out (for the day or for one window) and its return.
MEMBER_SET_ASIDE = "MEMBER_SET_ASIDE"
MEMBER_RECOVERED = "MEMBER_RECOVERED"
NO_USABLE_CONTRACTS_PREFIX = "NO_USABLE_CONTRACTS:"
SET_ASIDE_REASON_PREFIX = "MEMBER_SET_ASIDE:"
MEMBER_SET_ASIDE_FOR_SESSION = "MEMBER_SET_ASIDE_FOR_SESSION"
NOT_ALIGNED = "OPTION_EVENT_UNDERLYING_NOT_ALIGNED"
PRICE_SKEW = "OPTION_PRICE_SKEW_ABOVE_LIMIT"
RULE_NOT_ALIGNED = "NOT_ALIGNED"
DEFAULT_OPEN_SET_ASIDE_MINUTES = 5
DEFAULT_WINDOW_SET_ASIDE_WAIT_SECONDS = 30
OPEN_SHORT_RETRY_SECONDS = 30
_OPEN_FLOOR_SECONDS = 90  # = advanced_options_lifecycle.OPTIONS_REFRESH_OPEN_FLOOR_SECONDS (no import cycle)
_MODES = ("OFF", "RECORD", "ON")
_DEPENDENCY_STAGES = ("CATALOG_QUOTE", "CAPACITY_SHARDS")
_REASON_LENGTH = 160
_KEPT = 64


def _mode(setting: str, environ: Mapping[str, str] | None) -> str:
    raw = (os.environ if environ is None else environ).get(setting)
    value = (raw or "").strip().upper() or "OFF"
    if value not in _MODES:
        raise ValueError(f"{setting} must be OFF, RECORD or ON, not {raw!r}")
    return value


def _whole(setting: str, default: int, low: int, high: int, environ: Mapping[str, str] | None) -> int:
    raw = (os.environ if environ is None else environ).get(setting)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw.strip())
    except ValueError:
        value = low - 1
    if not low <= value <= high:
        raise ValueError(f"{setting} must be a whole number from {low} to {high}, not {raw!r}")
    return value


def open_set_aside_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_OPEN_SET_ASIDE`: OFF (unset or blank), RECORD or ON, any case. Anything else raises."""
    return _mode(OPEN_SET_ASIDE_SETTING, environ)


def open_set_aside_minutes(environ: Mapping[str, str] | None = None) -> int:
    """`REALTIME_V3_OPEN_SET_ASIDE_MINUTES`: 2..30, default 5. Anything else raises."""
    return _whole(OPEN_SET_ASIDE_MINUTES_SETTING, DEFAULT_OPEN_SET_ASIDE_MINUTES, 2, 30, environ)


def window_set_aside_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_WINDOW_SET_ASIDE`: OFF (unset or blank), RECORD or ON, any case. Anything else raises."""
    return _mode(WINDOW_SET_ASIDE_SETTING, environ)


def window_set_aside_wait_seconds(environ: Mapping[str, str] | None = None) -> int:
    """`REALTIME_V3_WINDOW_SET_ASIDE_WAIT_SECONDS`: 0..240, default 30. Anything else raises."""
    return _whole(WINDOW_SET_ASIDE_WAIT_SETTING, DEFAULT_WINDOW_SET_ASIDE_WAIT_SECONDS, 0, 240, environ)


def validate_open_set_aside_settings(environ: Mapping[str, str] | None = None) -> str:
    """The lifecycle service's start check (both keys); returns the mode."""
    open_set_aside_minutes(environ)
    return open_set_aside_mode(environ)


def validate_window_set_aside_settings(environ: Mapping[str, str] | None = None) -> str:
    """The window service's start check (both keys); returns the mode."""
    window_set_aside_wait_seconds(environ)
    return window_set_aside_mode(environ)


def _emit(prefix: str | None, document: Mapping[str, object]) -> None:
    try:
        text = json.dumps(document, sort_keys=True, default=str)
        print(text if prefix is None else f"{prefix} {text}", file=sys.stdout, flush=True)
    except Exception:  # noqa: BLE001 - a log line never changes the work
        pass


def _fault(**fields) -> None:
    try:
        from .fault_journal import emit_fault

        emit_fault(**fields)
    except Exception:  # noqa: BLE001 - a fault record never changes the work
        pass


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("set-aside clock must be timezone-aware")
    return value.astimezone(timezone.utc)


def _session_open(session_date: date, calendar) -> datetime:
    if calendar is None:
        from options.calendar import OptionExchangeCalendar

        calendar = OptionExchangeCalendar("XNYS")
    return _utc(calendar.session_open(session_date))


def open_set_aside_deadline(session_date: date, *, calendar=None, environ: Mapping[str, str] | None = None) -> datetime:
    """open + N minutes for the session."""
    return _session_open(session_date, calendar) + timedelta(minutes=open_set_aside_minutes(environ))


# ------------------------------------------------------------------------------------------------- (a) the lifecycle
def open_short_retry_at(
    *,
    ticker: str,
    stage: str,
    reason: str,
    requested_at: datetime,
    session_date: date,
    default_retry_at: datetime,
    calendar=None,
    environ: Mapping[str, str] | None = None,
) -> datetime:
    """The lifecycle's hook for a preparation stage the provider failed (`AdvancedOptionsPreparationProviderFailed`).
    Returns the retry time to store: `default_retry_at` (today's schedule) unless ON shortens it for a CATALOG_QUOTE
    NO_USABLE_CONTRACTS answer between the open and open + N min. OFF reads nothing but the switch. Never raises for
    the switch's sake once the service started (an invalid value is refused at start)."""
    mode = open_set_aside_mode(environ)
    if mode == "OFF" or stage != "CATALOG_QUOTE" or not str(reason).startswith(NO_USABLE_CONTRACTS_PREFIX):
        return default_retry_at
    try:
        requested = _utc(requested_at)
        opened = _session_open(session_date, calendar)
        deadline = opened + timedelta(minutes=open_set_aside_minutes(environ))
        if not opened <= requested < deadline:
            return default_retry_at
        short = max(opened + timedelta(seconds=_OPEN_FLOOR_SECONDS), requested + timedelta(seconds=OPEN_SHORT_RETRY_SECONDS))
        if short >= default_retry_at:
            return default_retry_at
        _emit(OPEN_SET_ASIDE_EVENT, {
            "event": "OPEN_SHORT_RETRY", "mode": mode, "ticker": ticker, "reason": str(reason)[:_REASON_LENGTH],
            "requested_at": requested.isoformat(), "retry_at": short.isoformat(),
            "default_retry_at": _utc(default_retry_at).isoformat(), "set_aside_at": deadline.isoformat(),
            "action": "SHORT_RETRY" if mode == "ON" else "WOULD_SHORT_RETRY",
        })
        return short if mode == "ON" else default_retry_at
    except Exception:  # noqa: BLE001 - not proven: today's schedule
        return default_retry_at


def wake_dependents_cursor(
    cursor, *, revision_id, stage: str, completed_at: datetime, environ: Mapping[str, str] | None = None,
) -> int:
    """The lifecycle's hook after a preparation row completed (same transaction). ON: the revision's RETRY rows that wait
    on this stage's evidence are due at once; returns how many. RECORD: counts them (one line), changes nothing. OFF:
    nothing read. A failure here is the transaction's (the completion and the wake commit together)."""
    mode = open_set_aside_mode(environ)
    if mode == "OFF" or stage not in _DEPENDENCY_STAGES:
        return 0
    completed = _utc(completed_at)
    waiting_reason = f"{stage} evidence is unavailable"
    if mode == "RECORD":
        cursor.execute(
            "SELECT count(*) FROM rt.advanced_options_preparation_work "
            "WHERE revision_id=%s AND status='RETRY' AND retry_reason=%s AND next_retry_at>%s",
            (str(revision_id), waiting_reason, completed),
        )
        row = cursor.fetchone()
        count = 0 if row is None else int(row[0])
        if count:
            _emit(OPEN_SET_ASIDE_EVENT, {"event": "DEPENDENTS_WAKE", "mode": mode, "action": "WOULD_WAKE",
                                         "stage": stage, "rows": count, "at": completed.isoformat()})
        return 0
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET next_retry_at=%s,updated_at=clock_timestamp() "
        "WHERE revision_id=%s AND status='RETRY' AND retry_reason=%s AND next_retry_at>%s",
        (completed, str(revision_id), waiting_reason, completed),
    )
    count = max(0, int(cursor.rowcount or 0))
    if count:
        _emit(OPEN_SET_ASIDE_EVENT, {"event": "DEPENDENTS_WAKE", "mode": mode, "action": "WOKEN", "stage": stage,
                                     "rows": count, "at": completed.isoformat()})
    return count


def wake_dependents_after_completion(
    provider, *, revision_id, stage: str, completed_at: datetime, environ: Mapping[str, str] | None = None,
) -> int:
    """The lifecycle's hook after a completion committed: `wake_dependents_cursor` in its own (default isolation)
    transaction, so it never adds a read to the SERIALIZABLE completion. OFF (or another stage): nothing, no
    transaction. Never raises: a wake that fails leaves today's backoff (one line)."""
    try:
        if open_set_aside_mode(environ) == "OFF" or stage not in _DEPENDENCY_STAGES:
            return 0
        from .database_access_v2 import APP_ROLE

        with provider.transaction(APP_ROLE) as unit:
            return wake_dependents_cursor(unit.cursor, revision_id=revision_id, stage=stage,
                                          completed_at=completed_at, environ=environ)
    except Exception as error:  # noqa: BLE001 - the wake is a shortcut; the backoff still runs
        _emit(OPEN_SET_ASIDE_EVENT, {"event": "DEPENDENTS_WAKE", "action": "WAKE_FAILED", "stage": stage,
                                     "error": type(error).__name__})
        return 0


_OPEN_RECORDED: set[tuple[str, tuple[str, ...], str]] = set()


def open_set_aside_cursor(
    cursor,
    *,
    revision_id,
    session_date: date,
    underlyings: tuple[str, ...],
    checked_at: datetime,
    calendar=None,
    environ: Mapping[str, str] | None = None,
) -> tuple[str, ...]:
    """The lifecycle reconcile's hook (same transaction), with the session's eligible underlyings. Returns the names
    set aside for the day, which the session's list leaves out. OFF: () and nothing read. RECORD: the names an earlier
    ON set aside (never re-added) and a WOULD_SET_ASIDE line. ON: those plus the names set aside now (module doc)."""
    mode = open_set_aside_mode(environ)
    if mode == "OFF" or not underlyings:
        return ()
    checked = _utc(checked_at)
    # r207 iso2 (c): with (c) enabled (iso2 gate ON) the names set aside for the day include the other per-name
    # stages' rows (otherwise r208's statement exactly).
    stuck_on = _stuck_set_aside_enabled(environ)
    cursor.execute(
        (_STICKY_ANY_STAGE_SQL if stuck_on else
         "SELECT ticker FROM rt.advanced_options_preparation_work "
         "WHERE revision_id=%s AND stage='CATALOG_QUOTE' AND status='BLOCKED' AND blocked_reason LIKE %s"),
        (str(revision_id), SET_ASIDE_REASON_PREFIX + "%"),
    )
    sticky = {str(row[0]) for row in cursor.fetchall()}
    deadline = open_set_aside_deadline(session_date, calendar=calendar, environ=environ)
    if checked < deadline:
        return tuple(sorted(sticky))
    cursor.execute(
        "SELECT activated_session_binding_id FROM rt.advanced_options_preparation_sessions WHERE revision_id=%s",
        (str(revision_id),),
    )
    session = cursor.fetchone()
    if session is not None and session[0] is not None:
        return tuple(sorted(sticky))  # activated: the allocation is frozen, nothing changes any more
    if stuck_on:
        # Serialize against SESSION_ACTIVATION's claim. If it is already running, preserve r208 for this pass instead
        # of changing the session behind the claimed activation.
        cursor.execute(
            "SELECT status FROM rt.advanced_options_preparation_work "
            "WHERE revision_id=%s AND stage='SESSION_ACTIVATION' FOR UPDATE",
            (str(revision_id),),
        )
        activation = cursor.fetchone()
        if activation is not None and str(activation[0]) in {"RUNNING", "COMPLETE"}:
            _emit(OPEN_SET_ASIDE_EVENT, {
                "event": "ACTIVATION_RACE_WAIT",
                "mode": mode,
                "revision_id": str(revision_id),
                "status": str(activation[0]),
            })
            return tuple(sorted(sticky))
    remaining = sorted(set(underlyings) - sticky)
    if not remaining:
        if stuck_on and mode == "ON":
            _reallocate_without_cursor(cursor, revision_id=revision_id, names=sticky, checked=checked)
        return tuple(sorted(sticky))
    cursor.execute(
        "SELECT ticker,retry_reason FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND stage='CATALOG_QUOTE' AND status='RETRY' AND retry_reason LIKE %s "
        "AND ticker=ANY(%s) ORDER BY ticker",
        (str(revision_id), NO_USABLE_CONTRACTS_PREFIX + "%", remaining),
    )
    candidates = {str(row[0]): str(row[1]) for row in cursor.fetchall()}
    # r207 iso2 (c): a name stuck in another per-name stage for its own reason (module doc).
    stuck = (
        {name: row for name, row in _stuck_names_cursor(
            cursor,
            revision_id,
            remaining,
            failed_since=_session_open(session_date, calendar),
        ).items()
         if name not in candidates}
        if stuck_on else {}
    )
    if not candidates and not stuck:
        if stuck_on and mode == "ON":
            _reallocate_without_cursor(cursor, revision_id=revision_id, names=sticky, checked=checked)
        return tuple(sorted(sticky))
    names = tuple(sorted({*candidates, *stuck}))
    total = len(set(underlyings) | sticky)
    within = degrade_within_cap(len(names) + len(sticky), total)
    document = {
        "event": "OPEN_SET_ASIDE", "mode": mode, "revision_id": str(revision_id),
        "session_date": session_date.isoformat(), "checked_at": checked.isoformat(), "set_aside_at": deadline.isoformat(),
        "names": {name: (candidates[name] if name in candidates else _stuck_reason(stuck[name]))[:_REASON_LENGTH]
                  for name in names},
        "already_set_aside": sorted(sticky),
        "underlyings": total, "cap": maximum_degraded_underlyings(total), "within_cap": within,
        "action": ("SET_ASIDE" if mode == "ON" else "WOULD_SET_ASIDE") if within else "ABOVE_CAP_WAIT",
        # r207 iso2 (c): present only when a name stuck in another stage is named (the (a) line is unchanged).
        **({"stuck": {name: {"stage": stuck[name][0], "status": stuck[name][1], "reason": stuck[name][2][:_REASON_LENGTH],
                             "failure_streak": stuck[name][3]} for name in sorted(stuck)}} if stuck else {}),
    }
    key = (str(revision_id), names, str(document["action"]))
    if mode == "RECORD" or not within:
        if key not in _OPEN_RECORDED:
            if len(_OPEN_RECORDED) >= _KEPT:
                _OPEN_RECORDED.clear()
            _OPEN_RECORDED.add(key)
            _emit(OPEN_SET_ASIDE_EVENT, document)
        if stuck_on and mode == "ON":
            _reallocate_without_cursor(cursor, revision_id=revision_id, names=sticky, checked=checked)
        return tuple(sorted(sticky))
    catalog_names = tuple(sorted(candidates))
    now_aside: set[str] = set()
    if catalog_names:
        reasons = {name: (SET_ASIDE_REASON_PREFIX + candidates[name])[:_REASON_LENGTH] for name in catalog_names}
        cursor.execute(
            "UPDATE rt.advanced_options_preparation_work AS work SET status='BLOCKED',"
            "blocked_reason=reason.value,retry_reason=NULL,completed_at=%s,next_retry_at=%s,"
            "updated_at=clock_timestamp() "
            "FROM unnest(%s::text[],%s::text[]) AS reason(ticker,value) "
            "WHERE work.revision_id=%s AND work.stage='CATALOG_QUOTE' AND work.ticker=reason.ticker "
            "AND work.status='RETRY' AND work.retry_reason LIKE %s RETURNING work.ticker",
            (checked, checked, list(catalog_names), [reasons[name] for name in catalog_names], str(revision_id),
             NO_USABLE_CONTRACTS_PREFIX + "%"),
        )
        now_aside = {str(row[0]) for row in cursor.fetchall()}
    if stuck:
        # r207 iso2 (c): the stuck row itself becomes BLOCKED (durable), naming its stage and reason.
        cursor.execute(
            "UPDATE rt.advanced_options_preparation_work AS work SET status='BLOCKED',"
            "blocked_reason=reason.value,retry_reason=NULL,terminal_reason=NULL,completed_at=%s,next_retry_at=%s,"
            "updated_at=clock_timestamp() "
            "FROM unnest(%s::text[],%s::text[],%s::text[]) AS reason(ticker,stage,value) "
            "WHERE work.revision_id=%s AND work.ticker=reason.ticker AND work.stage=reason.stage "
            "AND work.status IN ('RETRY','FAILED') RETURNING work.ticker",
            (checked, checked, sorted(stuck), [stuck[name][0] for name in sorted(stuck)],
             [_stuck_blocked_reason(stuck[name]) for name in sorted(stuck)], str(revision_id)),
        )
        now_aside |= {str(row[0]) for row in cursor.fetchall()}
    if now_aside:
        # The allocation name waits on every listed name's catalog evidence: it is due now, without the set names.
        cursor.execute(
            "UPDATE rt.advanced_options_preparation_work SET next_retry_at=%s,updated_at=clock_timestamp() "
            "WHERE revision_id=%s AND status='RETRY' AND retry_reason=%s AND next_retry_at>%s",
            (checked, str(revision_id), "CATALOG_QUOTE evidence is unavailable", checked),
        )
        document["set_aside"] = sorted(now_aside)
        document["woken_rows"] = max(0, int(cursor.rowcount or 0))
        if stuck_on and mode == "ON":
            # r207 iso2 (c): an allocation computed with a name now set aside is recomputed (module doc).
            reallocated = _reallocate_without_cursor(
                cursor, revision_id=revision_id, names=sticky | now_aside, checked=checked)
            if reallocated:
                document["reallocated_rows"] = reallocated
        _emit(OPEN_SET_ASIDE_EVENT, document)
        for name in sorted(now_aside):
            reason = candidates[name] if name in candidates else _stuck_reason(stuck[name])
            _fault(kind=MEMBER_SET_ASIDE, severity="DEGRADED", recoverable=True, action="SET_ASIDE_FOR_SESSION",
                   service="options-lifecycle", key=f"open-set-aside|{name}",
                   message=(f"{name} set aside for the {session_date.isoformat()} Options session: "
                            f"{reason} at {checked.isoformat()}; the other names activate")[:300],
                   context={"ticker": name, "reason": reason[:_REASON_LENGTH],
                            "session_date": session_date.isoformat(), "set_aside_at": deadline.isoformat()})
    elif stuck_on and mode == "ON":
        _reallocate_without_cursor(cursor, revision_id=revision_id, names=sticky, checked=checked)
    return tuple(sorted(sticky | now_aside))


# ------------------------------------------------------------------------------- (c) r207 iso2: other stuck stages
_STUCK_STAGES = ("CATALOG_QUOTE", "REFERENCE_OI", "HISTORY")
_STICKY_ANY_STAGE_SQL = (
    "SELECT DISTINCT ticker FROM rt.advanced_options_preparation_work "
    "WHERE revision_id=%s AND stage IN ('CATALOG_QUOTE','REFERENCE_OI','HISTORY') "
    "AND status='BLOCKED' AND blocked_reason LIKE %s"
)
REALLOCATION_REASON = "MEMBER_SET_ASIDE_REALLOCATION"
STUCK_MINIMUM_FAILURE_STREAK = 2
OPEN_OWN_FAILURE_EVIDENCE_KEY = "open_set_aside_own_failure"
# Retry reasons that are not one ticker's own data: a wait on another row's evidence, the provider budget or window.
_NOT_OWN_REASON_MARKERS = (" evidence is unavailable", "PROVIDER_BUDGET_EXHAUSTED", "provider window is not open",
                           "desired snapshot is not materialized")
_TRANSPORT_REASON_MARKERS = ("TIMEOUT", "TIMED OUT", "CONNECTION RESET", "CONNECTION ABORTED", "RATE LIMIT")
_ERROR_TYPE_PREFIX = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*(?:Error|Exception):")
_HTTP_STATUS = re.compile(r"\bHTTP(?:Error)?[\s_:-]*[1-5]\d\d\b", re.IGNORECASE)
def _stuck_set_aside_enabled(environ: Mapping[str, str] | None) -> bool:
    """(c) is on only with the iso2 gate ON (r209 review fix: `options_iso2_mode`, i.e. REALTIME_V3_REFERENCE_SET_ASIDE
    not OFF AND REALTIME_V2_TICKER_SET_ASIDE=ON). RECORD is treated as OFF here: (c) decides a RETRY row is stuck from
    the durable own-failure count (`open_own_failure_evidence`), which is an extra evidence write on every Options
    preparation failure, so a preview could not keep r208's rows and SQL; OFF / RECORD run r208's statements of (a)
    exactly (no FOR UPDATE on SESSION_ACTIVATION, no reallocation, the CATALOG_QUOTE-only reads). Never raises."""
    try:
        from .advanced_options_reference_set_aside import options_iso2_mode

        return options_iso2_mode(environ) == "ON"
    except Exception:  # noqa: BLE001 - not proven: r208
        return False


def open_own_failure_tracking_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """r209 review fix: whether `fail_advanced_options_preparation_cursor` writes the own-failure count into the work
    row's evidence. Only when (c) can read it: REALTIME_V3_OPEN_SET_ASIDE not OFF and (c) enabled. Otherwise the
    failure statement is r208's (no evidence parameter). Never raises."""
    try:
        return open_set_aside_mode(environ) != "OFF" and _stuck_set_aside_enabled(environ)
    except Exception:  # noqa: BLE001
        return False


def _own_reason(status: str, reason: str) -> bool:
    """True for a failure of the name's own data (module doc); False for a wait on something else or an error type."""
    text = reason.strip()
    if not text:
        return False
    if status == "RETRY" and (
        text.startswith(NO_USABLE_CONTRACTS_PREFIX) or any(marker in text for marker in _NOT_OWN_REASON_MARKERS)
    ):
        return False
    # `_finish_claimed_preparation` (and the catalog's failure reason) store an unexpected exception as its bare type
    # name: an infrastructure error (a database or transport error), not the name's data.
    if text.isidentifier():
        return False
    upper = text.upper()
    if (
        _ERROR_TYPE_PREFIX.match(text)
        or _HTTP_STATUS.search(text)
        or any(marker in upper for marker in _TRANSPORT_REASON_MARKERS)
    ):
        return False
    return True


def open_own_failure_evidence(
    prior_evidence: Mapping[str, object] | None,
    *,
    session_date: date,
    stage: str,
    status: str,
    reason: str,
    failed_at: datetime,
    calendar=None,
) -> dict[str, object]:
    """Persist the consecutive count used by the open set-aside threshold in the work row's existing evidence JSON."""
    evidence = dict(prior_evidence or {})
    evidence.pop(OPEN_OWN_FAILURE_EVIDENCE_KEY, None)
    failed = _utc(failed_at)
    normalized = str(reason).strip()
    if status != "RETRY" or failed < _session_open(session_date, calendar) or not _own_reason(status, normalized):
        return evidence
    previous = (prior_evidence or {}).get(OPEN_OWN_FAILURE_EVIDENCE_KEY)
    same = (
        isinstance(previous, Mapping)
        and previous.get("session_date") == session_date.isoformat()
        and previous.get("stage") == str(stage)
        and previous.get("reason") == normalized
    )
    count = int(previous.get("count", 0)) + 1 if same else 1
    evidence[OPEN_OWN_FAILURE_EVIDENCE_KEY] = {
        "session_date": session_date.isoformat(),
        "stage": str(stage),
        "reason": normalized,
        "count": count,
        "failed_at": failed.isoformat(),
    }
    return evidence


def _stuck_names_cursor(cursor, revision_id, remaining, *, failed_since) -> dict[str, tuple[str, str, str, int]]:
    """{ticker: (stage, status, reason, failure_streak)} of the names in `remaining` whose earliest CATALOG_QUOTE /
    REFERENCE_OI / HISTORY row is FAILED, or RETRY at least STUCK_MINIMUM_FAILURE_STREAK times in a row, for the name's
    own reason (module doc)."""
    cursor.execute(
        "SELECT ticker,stage,status,coalesce(terminal_reason,retry_reason,''),failure_streak,evidence,updated_at "
        "FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND stage IN ('CATALOG_QUOTE','REFERENCE_OI','HISTORY') "
        "AND status IN ('RETRY','FAILED') AND ticker=ANY(%s) AND updated_at>=%s ORDER BY ticker,stage_order",
        (str(revision_id), list(remaining), failed_since),
    )
    stuck: dict[str, tuple[str, str, str, int]] = {}
    for row in cursor.fetchall():
        ticker, stage, status, reason, streak = str(row[0]), str(row[1]), str(row[2]), str(row[3] or ""), int(row[4] or 0)
        if ticker in stuck or stage not in _STUCK_STAGES:
            continue
        evidence = row[5] if len(row) > 5 and isinstance(row[5], Mapping) else {}
        observed_at = row[6] if len(row) > 6 else failed_since
        if observed_at is None or observed_at < failed_since:
            continue
        if not _own_reason(status, reason):
            continue
        durable = evidence.get(OPEN_OWN_FAILURE_EVIDENCE_KEY)
        since_open = (
            int(durable.get("count", 0))
            if (
                isinstance(durable, Mapping)
                and durable.get("session_date") == failed_since.date().isoformat()
                and durable.get("stage") == stage
                and durable.get("reason") == reason
            )
            else 0
        )
        if status == "RETRY" and since_open < STUCK_MINIMUM_FAILURE_STREAK:
            continue
        stuck[ticker] = (stage, status, reason, since_open or 1)
    return stuck


def _stuck_reason(row: tuple[str, str, str, int]) -> str:
    stage, status, reason, _streak = row
    return f"{stage}_UNAVAILABLE:{status}:{reason}"


def _stuck_blocked_reason(row: tuple[str, str, str, int]) -> str:
    """`MEMBER_SET_ASIDE:<STAGE>_UNAVAILABLE:<status>:<reason>` (160 characters; the window reads its first code)."""
    return (SET_ASIDE_REASON_PREFIX + _stuck_reason(row))[:_REASON_LENGTH]


def _reallocate_without_cursor(cursor, *, revision_id, names, checked: datetime) -> int:
    """(c) ON, before activation: when a completed CAPACITY_SHARDS allocation was computed with a name now set aside for
    the day, every CAPACITY_SHARDS row of the remaining names that is not running is due again (the allocation is
    recomputed without it). Returns the rows made due; 0 when there is nothing to redo."""
    names = sorted(str(name) for name in names)
    if not names:
        return 0
    cursor.execute(
        "SELECT count(*) FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND stage='CAPACITY_SHARDS' AND status='RUNNING'",
        (str(revision_id),),
    )
    running_row = cursor.fetchone()
    running = 0 if running_row is None else int(running_row[0] or 0)
    if running:
        cursor.execute(
            "UPDATE rt.advanced_options_preparation_work SET status='RETRY',next_retry_at=%s,"
            "retry_reason=%s,terminal_reason=NULL,blocked_reason=NULL,completed_at=NULL,updated_at=clock_timestamp() "
            "WHERE revision_id=%s AND stage='SESSION_ACTIVATION' AND status IN ('PENDING','RETRY')",
            (checked + timedelta(seconds=OPEN_SHORT_RETRY_SECONDS), REALLOCATION_REASON, str(revision_id)),
        )
        _emit(OPEN_SET_ASIDE_EVENT, {
            "event": "REALLOCATION_WAIT",
            "mode": "ON",
            "revision_id": str(revision_id),
            "set_aside": names,
            "running_rows": running,
            "at": checked.isoformat(),
        })
    cursor.execute(
        "SELECT count(*) FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND stage='CAPACITY_SHARDS' AND status='COMPLETE' "
        "AND evidence->'capture'->'configured_underlyings' ?| %s::text[]",
        (str(revision_id), names),
    )
    row = cursor.fetchone()
    if row is None or not int(row[0] or 0):
        return 0
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET status='RETRY',watermark='{}'::jsonb,evidence='{}'::jsonb,"
        "next_retry_at=%s,completed_at=NULL,terminal_reason=NULL,blocked_reason=NULL,retry_reason=%s,"
        "updated_at=clock_timestamp() "
        "WHERE revision_id=%s AND stage='CAPACITY_SHARDS' AND status IN ('COMPLETE','RETRY','PENDING') "
        "AND ticker<>ALL(%s::text[])",
        (checked, REALLOCATION_REASON, str(revision_id), names),
    )
    count = max(0, int(cursor.rowcount or 0))
    _emit(OPEN_SET_ASIDE_EVENT, {"event": "REALLOCATE", "mode": "ON", "revision_id": str(revision_id),
                                 "set_aside": names, "rows": count, "at": checked.isoformat()})
    _fault(kind=MEMBER_SET_ASIDE, severity="DEGRADED", recoverable=True, action="REALLOCATED_WITHOUT_SET_ASIDE",
           service="options-lifecycle", key="open-set-aside-reallocate|" + ",".join(names),
           message=(f"the Options allocation was computed with {','.join(names)} (set aside for the day): "
                    f"{count} CAPACITY_SHARDS rows are due again for the remaining names")[:300],
           context={"set_aside": names, "rows": count})
    return count


def session_set_aside_cursor(cursor, session_date: date) -> dict[str, list[str]]:
    """{ticker: reason codes} of the names (a) set aside for this session date (read by the window, ON only).
    r207 iso2 (c): with (c) enabled (`_stuck_set_aside_enabled`) also the names (c) set aside in another stage (their
    code is `<STAGE>_UNAVAILABLE`); otherwise r208's statement."""
    cursor.execute(
        "SELECT work.ticker,work.blocked_reason FROM rt.advanced_options_preparation_work AS work "
        "JOIN rt.advanced_options_preparation_sessions AS session USING(revision_id) "
        "WHERE session.session_date=%s AND session.expiration_state IS NULL AND "
        + ("work.stage IN ('CATALOG_QUOTE','REFERENCE_OI','HISTORY') " if _stuck_set_aside_enabled(None)
           else "work.stage='CATALOG_QUOTE' ")
        + "AND work.status='BLOCKED' AND work.blocked_reason LIKE %s ORDER BY work.ticker",
        (session_date, SET_ASIDE_REASON_PREFIX + "%"),
    )
    names: dict[str, list[str]] = {}
    for row in cursor.fetchall():
        reason = str(row[1])[len(SET_ASIDE_REASON_PREFIX):]
        names[str(row[0])] = sorted({MEMBER_SET_ASIDE_FOR_SESSION, reason.split(":", 1)[0] or reason})
    return names


# --------------------------------------------------------------------------------------------------- (b) the window
_FIRST_SEEN: dict[tuple[str, str], float] = {}   # (window, ticker) -> monotonic time the window first refused it
_DECIDED: dict[str, dict[str, object]] = {}       # window -> {"cutoff": iso, "names": {ticker: detail}} (ON only)
_RECORDED: set[str] = set()                       # windows whose line was printed
_CURRENT: list[str | None] = [None]               # the window whose attempt runs now (the loop sets it)
_LAST_ASIDE: set[str] = set()                     # names the last reported window set aside (MEMBER_RECOVERED)


def _bound() -> None:
    for store in (_DECIDED,):
        while len(store) > _KEPT:
            store.pop(next(iter(store)))
    if len(_FIRST_SEEN) > 16 * _KEPT:
        _FIRST_SEEN.clear()
    if len(_RECORDED) > 16 * _KEPT:
        _RECORDED.clear()


def begin_window_attempt(window_key) -> None:
    """The window loop names the window whose attempt starts (the rolling check reads its decision)."""
    _CURRENT[0] = None if window_key is None else str(window_key)


def window_block_facts(error, dependencies) -> dict[str, object] | None:
    """The facts of a rolling check blocked by OPTION_EVENT_UNDERLYING_NOT_ALIGNED, or None for any other block. Pure;
    never raises."""
    try:
        from .advanced_options_excluded_at_barrier import _barrier
        from .advanced_options_rolling_producer import AdvancedOptionsRollingPreflightBlocked
        from .advanced_options_rolling_state import RollingAvailability

        if not isinstance(error, AdvancedOptionsRollingPreflightBlocked):
            return None
        result = error.result
        if NOT_ALIGNED not in tuple(result.reason_codes):
            return None
        diagnostics = getattr(result, "excluded_by_underlying", None)
        if diagnostics is None:
            return None
        details = {str(ticker): dict(items) for ticker, items in tuple(getattr(diagnostics, "not_aligned", ()) or ())}
        if not details:
            return None
        others = set(getattr(diagnostics, "heads_reasons", ()) or ())
        cutoff = None
        for row in result.evidence:
            if row.member_kind == "MARKET_STATE_HEADS":
                cutoff = row.known_at
            if row.availability is RollingAvailability.READY:
                continue
            others.update(code for code in row.reason_codes if code != NOT_ALIGNED)
        skew_only = sorted(name for name, detail in details.items() if tuple(detail.get("conditions", ())) == (PRICE_SKEW,))
        underlyings = int(getattr(diagnostics, "underlyings", 0) or 0)
        return {
            "names": details,
            "skew_only": skew_only,
            "other_blockers": sorted(others),
            "barrier": _barrier(dependencies),
            "cutoff": None if cutoff is None else _utc(cutoff).isoformat(),
            "underlyings": underlyings,
            "preview": getattr(diagnostics, "set_aside_preview", None),
        }
    except Exception:  # noqa: BLE001 - not proven: the window defers as today
        return None


def observe_window_block(window_key, error, dependencies, *, clock=time.monotonic,
                         environ: Mapping[str, str] | None = None) -> dict[str, object] | None:
    """The window loop's hook for a blocked check (after the alignment RECORD line, before R102 / R105). OFF: None,
    nothing evaluated. RECORD / ON: notes when this window first refused each name; once the condition holds (module
    doc) prints the window's line once and, ON only, keeps the decision for the window's next attempt. Returns the
    line's document when the condition holds. Never raises (an invalid value is refused at service start)."""
    try:
        mode = window_set_aside_mode(environ)
        if mode == "OFF":
            return None
        facts = window_block_facts(error, dependencies)
        if facts is None:
            return None
        key = str(window_key)
        now = float(clock())
        names = sorted(facts["names"])
        for name in names:
            _FIRST_SEEN.setdefault((key, name), now)
        waited = {name: round(now - _FIRST_SEEN[(key, name)], 3) for name in names}
        wait = window_set_aside_wait_seconds(environ)
        underlyings = int(facts["underlyings"])
        if (
            facts["other_blockers"]
            or facts["barrier"] is None
            or facts["cutoff"] is None
            or list(facts["skew_only"]) != names
            or not underlyings
            or not degrade_within_cap(len(names), underlyings)
            or min(waited.values()) < wait
        ):
            _bound()
            return None
        document = {
            "event": WINDOW_SET_ASIDE_EVENT,
            "contract": "window-member-set-aside-v1",
            "mode": mode,
            "window_id": key,
            "cutoff": facts["cutoff"],
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "action": "SET_ASIDE" if mode == "ON" else "WOULD_SET_ASIDE",
            "reason_code": NOT_ALIGNED,
            "names": {
                name: {
                    "conditions": list(facts["names"][name].get("conditions", ())),
                    "option_market_time": facts["names"][name].get("option_market_time"),
                    "price_market_time": facts["names"][name].get("price_market_time"),
                    "option_minus_price_seconds": facts["names"][name].get("option_minus_price_seconds"),
                    "refused_for_seconds": waited[name],
                }
                for name in names
            },
            "wait_seconds": wait,
            "underlyings": underlyings,
            "cap": maximum_degraded_underlyings(underlyings),
            "barrier": facts["barrier"],
            # Whether the rolling check's tick step passes with the names on their own price clock (None: not judged).
            "tick_step_passes": facts["preview"],
        }
        if mode == "ON":
            _DECIDED[key] = {"cutoff": facts["cutoff"], "names": document["names"]}
        if key not in _RECORDED:
            _RECORDED.add(key)
            _emit(None, document)
        _bound()
        return document
    except Exception:  # noqa: BLE001 - a set-aside never fails the window
        return None


def window_set_aside_tickers(plan) -> tuple[str, ...]:
    """The rolling check's read (only when its tick step refused a name): the names this window's loop set aside, ON
    only, for the attempt running now and the same cutoff; () otherwise. Never raises."""
    try:
        if window_set_aside_mode() != "ON":
            return ()
        decided = _DECIDED.get(str(_CURRENT[0]))
        if not decided or decided.get("cutoff") != _utc(plan.known_at).isoformat():
            return ()
        return tuple(sorted(decided["names"]))
    except Exception:  # noqa: BLE001 - not proven: the check blocks as today
        return ()


def window_set_aside_preview_wanted() -> bool:
    """RECORD only: the rolling check previews whether its tick step passes with the refused names on their own price
    clock (diagnostics, never hashed). Never raises."""
    try:
        return window_set_aside_mode() == "RECORD"
    except Exception:  # noqa: BLE001
        return False


def is_not_aligned_member(member) -> bool:
    """A `degraded_underlyings` entry (ticker, out, contracts, ((reason, count), ...)) this rule set aside."""
    try:
        return NOT_ALIGNED in {str(reason) for reason, _count in member[3]}
    except Exception:  # noqa: BLE001
        return False


def not_aligned_names(rolling_state) -> tuple[str, ...]:
    """The tickers the rolling state set aside under this rule; () for every state of today."""
    return tuple(sorted(
        str(row[0]) for row in (getattr(rolling_state, "degraded_underlyings", ()) or ()) if is_not_aligned_member(row)
    ))


def report_window_set_aside(window_id, cutoff, rolling_state, *, cohort_id, provider=None, session_date=None,
                            environ: Mapping[str, str] | None = None) -> None:
    """The window's report after its rolling check passed (after R106's report). OFF: nothing. RECORD: nothing (the
    loop's line said it). ON: one MEMBER_SET_ASIDE fault for the names this window set aside, one MEMBER_RECOVERED for
    a name an earlier window set aside that this window takes again, and the names (a) set aside for the day added to
    this window's unavailable names for its Alerts read. Never raises."""
    try:
        if window_set_aside_mode(environ) != "ON":
            return
        names = set(not_aligned_names(rolling_state))
        cutoff_text = cutoff.isoformat() if hasattr(cutoff, "isoformat") else str(cutoff)
        if names:
            _fault(kind=MEMBER_SET_ASIDE, severity="DEGRADED", recoverable=True, action="UNAVAILABLE_FOR_WINDOW",
                   service="options-window", key="window-set-aside|" + ",".join(sorted(names)),
                   message=(f"window {window_id}: {','.join(sorted(names))} not aligned (option clock behind the price) "
                            f"- unavailable for this window, the other names complete")[:300],
                   context={"window_id": str(window_id), "cutoff": cutoff_text, "names": sorted(names)})
        tickers = {str(getattr(tick, "ticker", "") or "") for tick in getattr(rolling_state, "underlying_ticks", ())}
        back = sorted((_LAST_ASIDE - names) & tickers) if tickers else sorted(_LAST_ASIDE - names)
        for name in back:
            _fault(kind=MEMBER_RECOVERED, severity="RECOVERED", recoverable=True, action="AVAILABLE_AGAIN",
                   service="options-window", key=f"window-set-aside|{name}",
                   message=f"window {window_id}: {name} aligned again and included", context={
                       "window_id": str(window_id), "cutoff": cutoff_text, "ticker": name})
        _LAST_ASIDE.difference_update(back)
        _LAST_ASIDE.update(names)
        if provider is not None and session_date is not None and cohort_id is not None:
            from .advanced_options_underlying_degrade import _WINDOW_UNAVAILABLE, _window_key
            from .database_access_v2 import APP_ROLE

            with provider.transaction(APP_ROLE, read_only=True) as unit:
                day = session_set_aside_cursor(unit.cursor, session_date)
            day = {name: codes for name, codes in day.items() if name not in tickers}
            if day:
                window = _window_key(cohort_id, cutoff)
                merged = dict(_WINDOW_UNAVAILABLE.get(window, {}))
                for name, codes in day.items():
                    merged[name] = sorted(set(merged.get(name, ())) | set(codes))
                _WINDOW_UNAVAILABLE[window] = dict(sorted(merged.items()))
    except Exception:  # noqa: BLE001 - a report never fails the window
        return


__all__ = [
    "DEFAULT_OPEN_SET_ASIDE_MINUTES", "DEFAULT_WINDOW_SET_ASIDE_WAIT_SECONDS", "MEMBER_RECOVERED", "MEMBER_SET_ASIDE",
    "MEMBER_SET_ASIDE_FOR_SESSION", "NOT_ALIGNED", "OPEN_SET_ASIDE_EVENT", "OPEN_SET_ASIDE_MINUTES_SETTING",
    "OPEN_OWN_FAILURE_EVIDENCE_KEY", "OPEN_SET_ASIDE_SETTING", "open_own_failure_tracking_enabled", "OPEN_SHORT_RETRY_SECONDS", "PRICE_SKEW",
    "RULE_NOT_ALIGNED", "SET_ASIDE_REASON_PREFIX",
    "WINDOW_SET_ASIDE_EVENT", "WINDOW_SET_ASIDE_SETTING", "WINDOW_SET_ASIDE_WAIT_SETTING", "begin_window_attempt",
    "is_not_aligned_member", "not_aligned_names", "observe_window_block", "open_set_aside_cursor",
    "open_own_failure_evidence", "open_set_aside_deadline", "open_set_aside_minutes", "open_set_aside_mode",
    "open_short_retry_at",
    "report_window_set_aside", "session_set_aside_cursor", "validate_open_set_aside_settings",
    "wake_dependents_after_completion",
    "validate_window_set_aside_settings", "wake_dependents_cursor", "window_block_facts", "window_set_aside_mode",
    "window_set_aside_preview_wanted", "window_set_aside_tickers", "window_set_aside_wait_seconds",
]
