"""G106 DQ1 (Nov 21 2026): OS setup revalidation at the current cutoff, `REALTIME_V3_OS_SETUP_REVALIDATION` OFF / RECORD /
ON on the Options window.

The review (`docs/g106/G106_DETECTOR_QUALITY_REVIEW_20261121.md`, DQ1): `live_signals` keeps an OS1/OS2 signal alive for
its 30-minute validity, but nothing checks the stock against the signal's stop or target after the signal bar, so a
setup whose stop was already breached (or whose target was already consumed) can still be confirmed by an option
expression (RATIO, FLOW20 or STOCK_ONLY).

Policy `os_setup_revalidation_v2` (DQ1b, Nov 21: the two gaps of G106 matrix 13.2; pinned below). The observations
available at the decision (no read of its own: the window already loads both):
- the session's final RTH 5m bars that end after the signal bar and no later than the window's Equity cutoff
  (`signal.market_time < bar_end <= equity_cutoff`; never a bar the window could not see). The window loads the latest
  `LOADED_5M_BARS` (9 = 45 minutes) per underlying, so each window sees that span; earlier spans were seen by earlier
  windows (the first-invalid memory below);
- the underlying's price in the window's rolling state at the options cutoff (the spot the stock arm and the O1
  vertical use), with its market time (the snapshot tick's `market_time`, else the older tick's trade / quote
  `event_at`).
A setup is INVALID at this cutoff when any of these holds (reasons in this order):
- `OSP_SETUP_STOP_TOUCHED`: a later bar's low <= stop (bullish) / high >= stop (bearish);
- `OSP_SETUP_STOP_THROUGH_AT_CUTOFF`: the spot is at or through the stop;
- `OSP_SETUP_TARGET_REACHED`: a later bar's high >= target (bullish) / low <= target (bearish): the move is consumed;
- `OSP_SETUP_TARGET_THROUGH_AT_CUTOFF`: the spot is at or through the target;
- `OSP_SETUP_INVALIDATED_EARLIER` (v2): this process saw one of the four breaches above for the same `signal_id` at an
  earlier (or the same) cutoff of the session. The first breach is permanent for the session: a spot-only breach
  cannot become VALID again when the spot recovers, and a bar touch stays known after its bar leaves the 45-minute
  load. Only a new signal (a new `signal_id`) can re-enter;
- `OSP_SETUP_INSUFFICIENT_HISTORY` (v2; replaces v1's `OSP_SETUP_UNVERIFIED`): no breach, at least one 5m interval
  ended after the signal bar, the later bars are incomplete (MISSING: fewer later bars than the 5m intervals ended
  after the signal bar within the window's 45-minute load; or STALE: the newest later bar ends before the Equity
  cutoff, or there is none), and there is no FRESH spot (a spot whose market time is within `SPOT_MAX_AGE_SECONDS`
  before the options cutoff, and not after it: 300 s, the underlying snapshot binding's own maximum price age; the
  Nov 19-20 rolling-state spots were 61-294 s old at the cutoff). Missing stays missing; ON does not guess.
Record-only data flags: `BARS_MISSING` (fewer later bars than 5m intervals since the signal bar, uncapped, as v1),
`BARS_STALE`, `SPOT_UNAVAILABLE`, `SPOT_STALE` (v2: a spot without a fresh market time), `STOP_CLOSED_THROUGH` (a later
bar closed through the stop: the close-based variant, recorded so it can be compared offline), `MEMO_FULL` (v2: a
breach the memory could not keep because it holds `MEMO_BOUND` signals of this session).

The first-invalid memory (v2) lives in the window service's process: the service runs every window of a session in one
long-lived process (`run_advanced_options_v3_production --docker-service-kind WINDOW --continuous`), so the memory
spans the session's windows and their three native assemblies (preflight, input-ready preflight, cycle). It is keyed by
(session date, signal id), holds at most `MEMO_BOUND` signals per session, and is cleared when a check for another
session date arrives. **It is lost on a restart of the window service** (a deploy, a crash, a container restart):
after one, a spot-only breach seen before it, or a bar touch older than the 45-minute load, is no longer known, so
such a setup can look VALID again. Every window line's `setup.memo` block names the process start and when this
process's memory for the session began (`since`): a `since` after the session's first window shows that window's
lines were checked with a partial memory. A stored form (a table) would be a migration: the user's call.

Modes: OFF (default, unset, blank) = nothing computed, every line and identity as before. RECORD = every OS v2 line
gains a `setup` block and the window line a `setup` count; no decision changes. ON = an invalid setup gets no expression
at all (no RATIO / FLOW20 evaluation, no stock-only arm, no stored package kept): its outcome is UNMATCHED with the
setup reasons; a valid setup is decided exactly as OFF; the policy hash joins the v2 identity. Any other value: the
window service refuses to start.
"""
from __future__ import annotations

import json
import os
import sys
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum

from .contracts import canonical_sha256

OS_SETUP_REVALIDATION_SETTING = "REALTIME_V3_OS_SETUP_REVALIDATION"
OS_SETUP_REVALIDATION_SETTING_EVENT = "OS_SETUP_REVALIDATION_SETTING"
OS_SETUP_REVALIDATION_POLICY_VERSION = "os_setup_revalidation_v2"
OS_SETUP_IDENTITY_KEY = "OS_SETUP_REVALIDATION"
BAR_MINUTES = 5
LOADED_5M_BARS = 9  # = advanced_options_os_participation.EXTENDED_5M_BARS: the window's 5m load per underlying
SPOT_MAX_AGE_SECONDS = 300  # a fresh spot (= the underlying snapshot binding's MAXIMUM_PRICE_AGE_SECONDS)
MEMO_BOUND = 5000  # signals per session the first-invalid memory keeps

REASON_STOP_TOUCHED = "OSP_SETUP_STOP_TOUCHED"
REASON_STOP_THROUGH_AT_CUTOFF = "OSP_SETUP_STOP_THROUGH_AT_CUTOFF"
REASON_TARGET_REACHED = "OSP_SETUP_TARGET_REACHED"
REASON_TARGET_THROUGH_AT_CUTOFF = "OSP_SETUP_TARGET_THROUGH_AT_CUTOFF"
REASON_INVALIDATED_EARLIER = "OSP_SETUP_INVALIDATED_EARLIER"
REASON_INSUFFICIENT_HISTORY = "OSP_SETUP_INSUFFICIENT_HISTORY"
REASON_UNVERIFIED = "OSP_SETUP_UNVERIFIED"  # v1 only (Nov 23 RECORD lines); v2 reports INSUFFICIENT_HISTORY
REASON_CHECK_FAILED = "OSP_SETUP_CHECK_FAILED"
BREACH_REASONS = (REASON_STOP_TOUCHED, REASON_STOP_THROUGH_AT_CUTOFF, REASON_TARGET_REACHED,
                  REASON_TARGET_THROUGH_AT_CUTOFF)
INVALIDATION_REASONS = (*BREACH_REASONS, REASON_INVALIDATED_EARLIER, REASON_INSUFFICIENT_HISTORY,
                        REASON_CHECK_FAILED)
FLAG_BARS_MISSING = "BARS_MISSING"
FLAG_BARS_STALE = "BARS_STALE"
FLAG_SPOT_UNAVAILABLE = "SPOT_UNAVAILABLE"
FLAG_SPOT_STALE = "SPOT_STALE"
FLAG_STOP_CLOSED_THROUGH = "STOP_CLOSED_THROUGH"
FLAG_MEMO_FULL = "MEMO_FULL"

OS_SETUP_REVALIDATION_POLICY_DOCUMENT = {
    "version": OS_SETUP_REVALIDATION_POLICY_VERSION,
    "observations": {
        "bars": "final RTH 5m bars of the session, signal.market_time < bar_end <= the window's Equity cutoff; the "
                "window loads the latest 9 per underlying (45 minutes)",
        "spot": "the underlying's price in the window's rolling state at the options cutoff, with its market time",
        "reads": "none of its own: the window's loaded bars and rolling state only",
    },
    "stop": {"level": "signal.stop", "rule": "TOUCH", "permanent": True,
             "bar": "low <= stop (bullish) / high >= stop (bearish)", "spot": "(spot - stop) * direction <= 0"},
    "target": {"level": "signal.target", "rule": "TOUCH",
               "bar": "high >= target (bullish) / low <= target (bearish)", "spot": "(target - spot) * direction <= 0"},
    "first_invalidation": {
        "rule": "the first breach (stop touched / through, target reached / through) of a signal_id is permanent for "
                "the session: later checks at the same or a later cutoff are INVALID (INVALIDATED_EARLIER)",
        "memory": "PER_PROCESS: the window service process, keyed by (session date, signal id), cleared at a session "
                  "change",
        "bound_signals_per_session": MEMO_BOUND,
        "lost_on": "a restart of the window service (deploy, crash, container restart): a spot-only breach seen before "
                   "it, or a bar touch older than the 45-minute bar load, is then no longer known",
        "recorded": "the window line's setup.memo (process start, since, entries, bound, full)",
        "stored_form": "a table would be a migration: the user's call",
    },
    "insufficient_history": {
        "when": "no breach, at least one 5m interval ended after the signal bar, later bars MISSING or STALE, and no "
                "FRESH spot",
        "missing": "fewer later bars than the 5m intervals ended after the signal bar within the latest 9 (45 min) up "
                   "to the Equity cutoff",
        "stale": "the newest later bar ends before the Equity cutoff, or there is none",
        "fresh_spot": f"a spot with market time in [options cutoff - {SPOT_MAX_AGE_SECONDS} s, options cutoff] "
                      "(the underlying snapshot binding's own maximum price age; Nov 19-20 spots were 61-294 s old)",
        "valid": False,
    },
    "re_entry": "a new signal_id only",
    "reasons": list(INVALIDATION_REASONS),
    "record_only_flags": [FLAG_BARS_MISSING, FLAG_BARS_STALE, FLAG_SPOT_UNAVAILABLE, FLAG_SPOT_STALE,
                          FLAG_STOP_CLOSED_THROUGH, FLAG_MEMO_FULL],
    "applies_to": ["RATIO", "FLOW20", "STOCK_ONLY"],
}
OS_SETUP_REVALIDATION_POLICY_SHA256 = canonical_sha256(OS_SETUP_REVALIDATION_POLICY_DOCUMENT)


class OSSetupRevalidationMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def os_setup_revalidation_mode(environ: Mapping[str, str] | None = None) -> OSSetupRevalidationMode:
    """OFF / RECORD / ON from REALTIME_V3_OS_SETUP_REVALIDATION (unset or blank = OFF); any other value raises."""
    raw = (os.environ if environ is None else environ).get(OS_SETUP_REVALIDATION_SETTING, "")
    value = str(raw or "").strip().upper()
    if not value:
        return OSSetupRevalidationMode.OFF
    try:
        return OSSetupRevalidationMode(value)
    except ValueError:
        raise ValueError(f"{OS_SETUP_REVALIDATION_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def log_os_setup_revalidation_setting(mode: OSSetupRevalidationMode) -> None:
    """One start line on the window service (the operator's check right after the deploy). Never raises."""
    try:
        document = {"mode": mode.value, "setting": OS_SETUP_REVALIDATION_SETTING,
                    "policy": OS_SETUP_REVALIDATION_POLICY_VERSION,
                    "policy_sha256": OS_SETUP_REVALIDATION_POLICY_SHA256,
                    "memo": {"scope": "PER_PROCESS", "bound": MEMO_BOUND,
                             "process_started_at": FIRST_INVALID_MEMO.process_started_at.isoformat()}}
        print(f"{OS_SETUP_REVALIDATION_SETTING_EVENT} {json.dumps(document, sort_keys=True, separators=(',', ':'))}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001 - a log line never stops the service
        pass


@dataclass(frozen=True, slots=True)
class OSSetupCheck:
    """One signal's setup at one cutoff. `document` is the record block (never hashed)."""

    valid: bool
    reasons: tuple[str, ...]
    flags: tuple[str, ...]
    document: Mapping[str, object]


def _bar(item):
    return item[0] if isinstance(item, tuple) else item


def _decimal(value) -> Decimal | None:
    try:
        number = Decimal(str(value))
    except (ArithmeticError, ValueError, TypeError):
        return None
    return number if number.is_finite() and number > 0 else None


def spot_times_from_rolling_state(rolling_state) -> dict[str, datetime]:
    """The market time of the spot `spots_from_rolling_state` picks per underlying (same precedence: the snapshot
    tick's price, else the older tick's last trade, else its quote). No read: the window's rolling state."""
    times = {}
    for tick in getattr(rolling_state, "underlying_ticks", ()) or ():
        evidence = getattr(tick, "evidence", None)
        trade, quote = getattr(tick, "trade", None), getattr(tick, "quote", None)
        if _decimal(getattr(evidence, "price", None)) is not None:
            at = getattr(evidence, "market_time", None)
        elif trade is not None and _decimal(getattr(trade, "price", None)) is not None:
            at = getattr(trade, "event_at", None)
        elif quote is not None:
            at = getattr(quote, "event_at", None)
        else:
            at = None
        if isinstance(at, datetime):
            times[str(tick.ticker).strip().upper()] = at
    return times


def revalidate_setup(signal, bars: Sequence, *, equity_cutoff: datetime, spot,
                     mode: OSSetupRevalidationMode = OSSetupRevalidationMode.RECORD,
                     spot_time: datetime | None = None, options_cutoff: datetime | None = None) -> OSSetupCheck:
    """The setup of one live OS signal at this cutoff (pure; the first-invalid memory is `check_signals`'s). `bars`:
    (EquityBarRevision, created_at) pairs or bars, any interval / session (only the signal session's 5m bars after the
    signal bar and up to the Equity cutoff count); `spot`: the underlying's price at the options cutoff, or None;
    `spot_time`: its market time; `options_cutoff`: the window's cutoff (the spot's age is measured to it)."""
    direction = int(signal.direction)
    stop, target = Decimal(str(signal.stop)), Decimal(str(signal.target))
    market_time = signal.market_time
    session = getattr(signal, "session_date", None)
    options_cutoff = options_cutoff or equity_cutoff
    later: dict[datetime, object] = {}
    for item in bars or ():
        bar = _bar(item)
        if getattr(bar, "interval", "5m") != "5m":
            continue
        if session is not None and getattr(bar, "session_date", session) != session:
            continue
        if market_time < bar.bar_end <= equity_cutoff:
            later[bar.bar_end] = bar
    ordered = [later[key] for key in sorted(later)]
    interval = timedelta(minutes=BAR_MINUTES)
    expected = max(0, (equity_cutoff - market_time) // interval)
    expected_in_load = min(expected, LOADED_5M_BARS)
    load_start = equity_cutoff - expected_in_load * interval
    in_load = sum(1 for bar in ordered if bar.bar_end > load_start)
    missing = in_load < expected_in_load
    stale = expected > 0 and (not ordered or ordered[-1].bar_end < equity_cutoff)
    touched_at = closed_at = target_at = None
    for bar in ordered:
        low, high, close = Decimal(str(bar.low_price)), Decimal(str(bar.high_price)), Decimal(str(bar.close_price))
        if touched_at is None and (low <= stop if direction == 1 else high >= stop):
            touched_at = bar.bar_end
        if closed_at is None and (close - stop) * direction <= 0:
            closed_at = bar.bar_end
        if target_at is None and (high >= target if direction == 1 else low <= target):
            target_at = bar.bar_end
    price = _decimal(spot)
    age = None if price is None or spot_time is None else (options_cutoff - spot_time).total_seconds()
    fresh = age is not None and 0 <= age <= SPOT_MAX_AGE_SECONDS
    reasons, flags = [], []
    if touched_at is not None:
        reasons.append(REASON_STOP_TOUCHED)
    if price is not None and (price - stop) * direction <= 0:
        reasons.append(REASON_STOP_THROUGH_AT_CUTOFF)
    if target_at is not None:
        reasons.append(REASON_TARGET_REACHED)
    if price is not None and (target - price) * direction <= 0:
        reasons.append(REASON_TARGET_THROUGH_AT_CUTOFF)
    if not reasons and expected > 0 and (missing or stale) and not fresh:
        reasons.append(REASON_INSUFFICIENT_HISTORY)
    if len(ordered) < expected:
        flags.append(FLAG_BARS_MISSING)
    if stale:
        flags.append(FLAG_BARS_STALE)
    if price is None:
        flags.append(FLAG_SPOT_UNAVAILABLE)
    elif not fresh:
        flags.append(FLAG_SPOT_STALE)
    if closed_at is not None:
        flags.append(FLAG_STOP_CLOSED_THROUGH)
    stamp = lambda value: None if value is None else value.isoformat()  # noqa: E731
    document = {
        "mode": mode.value, "applied": mode is OSSetupRevalidationMode.ON,
        "policy": OS_SETUP_REVALIDATION_POLICY_VERSION, "policy_sha256": OS_SETUP_REVALIDATION_POLICY_SHA256,
        "valid": not reasons, "reasons": reasons, "flags": flags,
        "stop": str(stop), "target": str(target), "direction": direction,
        "equity_cutoff": stamp(equity_cutoff), "later_bars": len(ordered), "expected_bars": int(expected),
        "expected_in_load": int(expected_in_load), "later_bars_in_load": in_load,
        "last_bar_end": stamp(ordered[-1].bar_end) if ordered else None,
        "spot": None if price is None else str(price),
        "spot_market_time": stamp(spot_time) if price is not None else None,
        "spot_age_s": None if age is None else round(age, 3), "spot_fresh": fresh,
        "stop_touched_at": stamp(touched_at), "stop_closed_through_at": stamp(closed_at),
        "target_reached_at": stamp(target_at),
    }
    return OSSetupCheck(not reasons, tuple(reasons), tuple(flags), document)


def failed_check(error: BaseException, mode: OSSetupRevalidationMode) -> OSSetupCheck:
    """A check that raised: ON treats the setup as not validated (fail closed); RECORD only records it."""
    reasons = (REASON_CHECK_FAILED,)
    document = {"mode": mode.value, "applied": mode is OSSetupRevalidationMode.ON,
                "policy": OS_SETUP_REVALIDATION_POLICY_VERSION, "policy_sha256": OS_SETUP_REVALIDATION_POLICY_SHA256,
                "valid": False, "reasons": list(reasons), "flags": [],
                "error": f"{type(error).__name__}: {error}"[:160]}
    return OSSetupCheck(False, reasons, (), document)


class FirstInvalidMemo:
    """The first breach per (session date, signal id) in this process (bounded, cleared at a session change)."""

    def __init__(self, bound: int = MEMO_BOUND, clock=None):
        self.bound = bound
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.process_started_at = self.clock()
        self.session: date | None = None
        self.since: datetime | None = None
        self.entries: dict[str, tuple[datetime, tuple[str, ...]]] = {}
        self.full_skips = 0
        self._lock = threading.Lock()

    def clear(self) -> None:
        with self._lock:
            self.session, self.since, self.entries, self.full_skips = None, None, {}, 0

    def apply(self, session_date: date, signal_id: str, options_cutoff: datetime, check: OSSetupCheck) -> OSSetupCheck:
        """This check with the session's first breach applied: a breach is kept (its earliest cutoff); a check at the
        same or a later cutoff without one is INVALID with INVALIDATED_EARLIER. A failed check is returned as it is."""
        if REASON_CHECK_FAILED in check.reasons:
            return check
        breach = tuple(reason for reason in check.reasons if reason in BREACH_REASONS)
        flags = list(check.flags)
        with self._lock:
            if session_date != self.session:
                self.session, self.since, self.entries, self.full_skips = session_date, self.clock(), {}, 0
            entry = self.entries.get(signal_id)
            if breach and (entry is None or options_cutoff < entry[0]):
                if entry is None and len(self.entries) >= self.bound:
                    self.full_skips += 1
                    flags.append(FLAG_MEMO_FULL)
                else:
                    entry = self.entries[signal_id] = (options_cutoff, breach)
        if entry is None or entry[0] > options_cutoff:
            if flags == list(check.flags):
                return check
            return OSSetupCheck(check.valid, check.reasons, tuple(flags), {**check.document, "flags": flags})
        first = {"cutoff": entry[0].isoformat(), "reasons": list(entry[1])}
        if breach:
            return OSSetupCheck(False, check.reasons, tuple(flags),
                                {**check.document, "flags": flags, "first_invalid": first})
        reasons = (REASON_INVALIDATED_EARLIER, *check.reasons)
        return OSSetupCheck(False, reasons, tuple(flags), {**check.document, "valid": False, "reasons": list(reasons),
                                                           "flags": flags, "first_invalid": first})

    def state(self) -> dict:
        stamp = lambda value: None if value is None else value.isoformat()  # noqa: E731
        with self._lock:
            return {"scope": "PER_PROCESS", "process_started_at": stamp(self.process_started_at),
                    "session": None if self.session is None else str(self.session), "since": stamp(self.since),
                    "entries": len(self.entries), "bound": self.bound, "full_skips": self.full_skips}


FIRST_INVALID_MEMO = FirstInvalidMemo()


def check_signals(pairs: Sequence, bars_by_underlying: Mapping[str, Sequence], *, equity_cutoff: datetime,
                  spots: Mapping[str, object], mode: OSSetupRevalidationMode,
                  spot_times: Mapping[str, datetime] | None = None, options_cutoff: datetime | None = None,
                  session_date: date | None = None, memo: FirstInvalidMemo | None = None) -> dict[str, OSSetupCheck]:
    """Per signal id, its setup check (RECORD / ON) with the session's first breach applied; {} when OFF. Never raises
    (a failed check is recorded)."""
    if mode is OSSetupRevalidationMode.OFF:
        return {}
    memo = FIRST_INVALID_MEMO if memo is None else memo
    spot_times = spot_times or {}
    options_cutoff = options_cutoff or equity_cutoff
    checks = {}
    for signal, _first in pairs:
        try:
            ticker = str(signal.underlyer).strip().upper()
            check = revalidate_setup(
                signal, bars_by_underlying.get(signal.underlyer, ()), equity_cutoff=equity_cutoff,
                spot=spots.get(ticker), mode=mode, spot_time=spot_times.get(ticker), options_cutoff=options_cutoff)
            session = getattr(signal, "session_date", None) or session_date or options_cutoff.date()
            checks[str(signal.signal_id)] = memo.apply(session, str(signal.signal_id), options_cutoff, check)
        except Exception as error:  # noqa: BLE001 - the check never fails the window
            checks[str(signal.signal_id)] = failed_check(error, mode)
    return checks


def setup_invalid_outcome(view, check: OSSetupCheck, *, flow20=None):
    """ON: the outcome of a signal whose setup is invalid at this cutoff: no expression was evaluated (RATIO, FLOW20 or
    STOCK_ONLY), so nothing is confirmed or packageable; the reasons are the setup's."""
    from .advanced_options_os_participation import OSParticipationOutcome

    return OSParticipationOutcome(
        signal=view, confirmed_contract=None, alternative_contract=None, reasons=check.reasons,
        alternative_reasons=check.reasons, best=None, best_alternative=None, candidates=0, packageable=False,
        alternative_packageable=False, flow20=flow20)


def with_setup(outcome, check: OSSetupCheck | None, *, evaluated: bool):
    """The outcome with its setup block (record only, never compared). `confirmed_without_check`: v2's verdict when the
    expression was evaluated (RECORD always; ON for a valid setup); None when ON skipped it."""
    from dataclasses import replace

    if check is None:
        return outcome
    return replace(outcome, setup={
        **check.document,
        "confirmed_without_check": bool(outcome.confirmed) if evaluated else None,
        "packageable_without_check": bool(outcome.packageable) if evaluated else None,
    })


def setup_window_counts(outcomes: Sequence, mode: str) -> dict:
    """The window line's `setup` block from the outcomes' setup documents, plus the first-invalid memory's state."""
    from collections import Counter

    reasons, flags, counts = Counter(), Counter(), Counter()
    for outcome in outcomes:
        document = getattr(outcome, "setup", None)
        if not document:
            continue
        counts["checked"] += 1
        flags.update(document.get("flags") or ())
        if document.get("valid"):
            continue
        counts["invalid"] += 1
        reasons.update(document.get("reasons") or ())
        # RECORD: what ON would take away (v2's verdict without the check); ON: never evaluated, so None.
        counts["invalid_confirmed"] += document.get("confirmed_without_check") is True
        counts["invalid_packageable"] += document.get("packageable_without_check") is True
    return {"mode": mode, "applied": mode == "ON", "policy": OS_SETUP_REVALIDATION_POLICY_VERSION,
            "policy_sha256": OS_SETUP_REVALIDATION_POLICY_SHA256,
            **{key: counts[key] for key in ("checked", "invalid", "invalid_confirmed", "invalid_packageable")},
            "reasons": dict(sorted(reasons.items())), "flags": dict(sorted(flags.items())),
            "memo": FIRST_INVALID_MEMO.state()}


__all__ = [
    "BREACH_REASONS", "FIRST_INVALID_MEMO", "FLAG_BARS_MISSING", "FLAG_BARS_STALE", "FLAG_MEMO_FULL",
    "FLAG_SPOT_STALE", "FLAG_SPOT_UNAVAILABLE", "FLAG_STOP_CLOSED_THROUGH", "FirstInvalidMemo", "INVALIDATION_REASONS",
    "LOADED_5M_BARS", "MEMO_BOUND", "OSSetupCheck", "OSSetupRevalidationMode", "OS_SETUP_IDENTITY_KEY",
    "OS_SETUP_REVALIDATION_POLICY_DOCUMENT", "OS_SETUP_REVALIDATION_POLICY_SHA256",
    "OS_SETUP_REVALIDATION_POLICY_VERSION", "OS_SETUP_REVALIDATION_SETTING", "OS_SETUP_REVALIDATION_SETTING_EVENT",
    "REASON_CHECK_FAILED", "REASON_INSUFFICIENT_HISTORY", "REASON_INVALIDATED_EARLIER", "REASON_STOP_THROUGH_AT_CUTOFF",
    "REASON_STOP_TOUCHED", "REASON_TARGET_REACHED", "REASON_TARGET_THROUGH_AT_CUTOFF", "REASON_UNVERIFIED",
    "SPOT_MAX_AGE_SECONDS", "check_signals", "failed_check", "log_os_setup_revalidation_setting",
    "os_setup_revalidation_mode", "revalidate_setup", "setup_invalid_outcome", "setup_window_counts",
    "spot_times_from_rolling_state", "with_setup",
]
