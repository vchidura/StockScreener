"""G106 DQ1 (Nov 21 2026): OS setup revalidation at the current cutoff, `REALTIME_V3_OS_SETUP_REVALIDATION` OFF / RECORD /
ON on the Options window.

The review (`docs/g106/G106_DETECTOR_QUALITY_REVIEW_20261121.md`, DQ1): `live_signals` keeps an OS1/OS2 signal alive for
its 30-minute validity, but nothing checks the stock against the signal's stop or target after the signal bar, so a
setup whose stop was already breached (or whose target was already consumed) can still be confirmed by an option
expression (RATIO, FLOW20 or STOCK_ONLY).

Policy `os_setup_revalidation_v1` (pinned below). The observations available at the decision:
- the session's final RTH 5m bars that end after the signal bar and no later than the window's Equity cutoff
  (`signal.market_time < bar_end <= equity_cutoff`; never a bar the window could not see);
- the underlying's price in the window's rolling state at the options cutoff (the spot the stock arm and the O1
  vertical use).
A setup is INVALID at this cutoff when any of these holds (reasons in this order):
- `OSP_SETUP_STOP_TOUCHED`: a later bar's low <= stop (bullish) / high >= stop (bearish). A touch is permanent for the
  signal: recovering afterwards does not revive it; only a new signal (a new `signal_id`, from a later bar) can;
- `OSP_SETUP_STOP_THROUGH_AT_CUTOFF`: the spot is at or through the stop;
- `OSP_SETUP_TARGET_REACHED`: a later bar's high >= target (bullish) / low <= target (bearish): the move is consumed;
- `OSP_SETUP_TARGET_THROUGH_AT_CUTOFF`: the spot is at or through the target;
- `OSP_SETUP_UNVERIFIED`: at least one 5m interval ended after the signal bar but no later bar is available, and there
  is no spot: nothing at all was observed after the signal (missing stays missing; ON does not guess).
Record-only data flags: `BARS_MISSING` (fewer later bars than 5m intervals), `BARS_STALE` (the newest later bar ends
before the Equity cutoff), `SPOT_UNAVAILABLE`, `STOP_CLOSED_THROUGH` (a later bar closed through the stop: the
close-based variant, recorded so it can be compared offline).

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
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum

from .contracts import canonical_sha256

OS_SETUP_REVALIDATION_SETTING = "REALTIME_V3_OS_SETUP_REVALIDATION"
OS_SETUP_REVALIDATION_SETTING_EVENT = "OS_SETUP_REVALIDATION_SETTING"
OS_SETUP_REVALIDATION_POLICY_VERSION = "os_setup_revalidation_v1"
OS_SETUP_IDENTITY_KEY = "OS_SETUP_REVALIDATION"
BAR_MINUTES = 5

REASON_STOP_TOUCHED = "OSP_SETUP_STOP_TOUCHED"
REASON_STOP_THROUGH_AT_CUTOFF = "OSP_SETUP_STOP_THROUGH_AT_CUTOFF"
REASON_TARGET_REACHED = "OSP_SETUP_TARGET_REACHED"
REASON_TARGET_THROUGH_AT_CUTOFF = "OSP_SETUP_TARGET_THROUGH_AT_CUTOFF"
REASON_UNVERIFIED = "OSP_SETUP_UNVERIFIED"
REASON_CHECK_FAILED = "OSP_SETUP_CHECK_FAILED"
INVALIDATION_REASONS = (REASON_STOP_TOUCHED, REASON_STOP_THROUGH_AT_CUTOFF, REASON_TARGET_REACHED,
                        REASON_TARGET_THROUGH_AT_CUTOFF, REASON_UNVERIFIED, REASON_CHECK_FAILED)
FLAG_BARS_MISSING = "BARS_MISSING"
FLAG_BARS_STALE = "BARS_STALE"
FLAG_SPOT_UNAVAILABLE = "SPOT_UNAVAILABLE"
FLAG_STOP_CLOSED_THROUGH = "STOP_CLOSED_THROUGH"

OS_SETUP_REVALIDATION_POLICY_DOCUMENT = {
    "version": OS_SETUP_REVALIDATION_POLICY_VERSION,
    "observations": {
        "bars": "final RTH 5m bars of the session, signal.market_time < bar_end <= the window's Equity cutoff",
        "spot": "the underlying's price in the window's rolling state at the options cutoff",
    },
    "stop": {"level": "signal.stop", "rule": "TOUCH", "permanent": True,
             "bar": "low <= stop (bullish) / high >= stop (bearish)", "spot": "(spot - stop) * direction <= 0"},
    "target": {"level": "signal.target", "rule": "TOUCH",
               "bar": "high >= target (bullish) / low <= target (bearish)", "spot": "(target - spot) * direction <= 0"},
    "unverified": "no later bar although a 5m interval ended after the signal bar, and no spot",
    "re_entry": "a new signal_id only",
    "reasons": list(INVALIDATION_REASONS),
    "record_only_flags": [FLAG_BARS_MISSING, FLAG_BARS_STALE, FLAG_SPOT_UNAVAILABLE, FLAG_STOP_CLOSED_THROUGH],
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
                    "policy_sha256": OS_SETUP_REVALIDATION_POLICY_SHA256}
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


def revalidate_setup(signal, bars: Sequence, *, equity_cutoff: datetime, spot,
                     mode: OSSetupRevalidationMode = OSSetupRevalidationMode.RECORD) -> OSSetupCheck:
    """The setup of one live OS signal at this cutoff (pure). `bars`: (EquityBarRevision, created_at) pairs or bars,
    any interval / session (only the signal session's 5m bars after the signal bar and up to the Equity cutoff count);
    `spot`: the underlying's price at the options cutoff, or None."""
    direction = int(signal.direction)
    stop, target = Decimal(str(signal.stop)), Decimal(str(signal.target))
    market_time = signal.market_time
    session = getattr(signal, "session_date", None)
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
    expected = max(0, (equity_cutoff - market_time) // timedelta(minutes=BAR_MINUTES))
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
    reasons, flags = [], []
    if touched_at is not None:
        reasons.append(REASON_STOP_TOUCHED)
    if price is not None and (price - stop) * direction <= 0:
        reasons.append(REASON_STOP_THROUGH_AT_CUTOFF)
    if target_at is not None:
        reasons.append(REASON_TARGET_REACHED)
    if price is not None and (target - price) * direction <= 0:
        reasons.append(REASON_TARGET_THROUGH_AT_CUTOFF)
    if not reasons and expected > 0 and not ordered and price is None:
        reasons.append(REASON_UNVERIFIED)
    if len(ordered) < expected:
        flags.append(FLAG_BARS_MISSING)
    if expected > 0 and (not ordered or ordered[-1].bar_end < equity_cutoff):
        flags.append(FLAG_BARS_STALE)
    if price is None:
        flags.append(FLAG_SPOT_UNAVAILABLE)
    if closed_at is not None:
        flags.append(FLAG_STOP_CLOSED_THROUGH)
    stamp = lambda value: None if value is None else value.isoformat()  # noqa: E731
    document = {
        "mode": mode.value, "applied": mode is OSSetupRevalidationMode.ON,
        "policy": OS_SETUP_REVALIDATION_POLICY_VERSION, "policy_sha256": OS_SETUP_REVALIDATION_POLICY_SHA256,
        "valid": not reasons, "reasons": reasons, "flags": flags,
        "stop": str(stop), "target": str(target), "direction": direction,
        "equity_cutoff": stamp(equity_cutoff), "later_bars": len(ordered), "expected_bars": int(expected),
        "last_bar_end": stamp(ordered[-1].bar_end) if ordered else None,
        "spot": None if price is None else str(price),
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


def check_signals(pairs: Sequence, bars_by_underlying: Mapping[str, Sequence], *, equity_cutoff: datetime,
                  spots: Mapping[str, object], mode: OSSetupRevalidationMode) -> dict[str, OSSetupCheck]:
    """Per signal id, its setup check (RECORD / ON); {} when OFF. Never raises (a failed check is recorded)."""
    if mode is OSSetupRevalidationMode.OFF:
        return {}
    checks = {}
    for signal, _first in pairs:
        try:
            checks[str(signal.signal_id)] = revalidate_setup(
                signal, bars_by_underlying.get(signal.underlyer, ()), equity_cutoff=equity_cutoff,
                spot=spots.get(str(signal.underlyer).strip().upper()), mode=mode)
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
    """The window line's `setup` block from the outcomes' setup documents."""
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
            "reasons": dict(sorted(reasons.items())), "flags": dict(sorted(flags.items()))}


__all__ = [
    "FLAG_BARS_MISSING", "FLAG_BARS_STALE", "FLAG_SPOT_UNAVAILABLE", "FLAG_STOP_CLOSED_THROUGH",
    "INVALIDATION_REASONS", "OSSetupCheck", "OSSetupRevalidationMode", "OS_SETUP_IDENTITY_KEY",
    "OS_SETUP_REVALIDATION_POLICY_DOCUMENT", "OS_SETUP_REVALIDATION_POLICY_SHA256",
    "OS_SETUP_REVALIDATION_POLICY_VERSION", "OS_SETUP_REVALIDATION_SETTING", "OS_SETUP_REVALIDATION_SETTING_EVENT",
    "REASON_CHECK_FAILED", "REASON_STOP_THROUGH_AT_CUTOFF", "REASON_STOP_TOUCHED", "REASON_TARGET_REACHED",
    "REASON_TARGET_THROUGH_AT_CUTOFF", "REASON_UNVERIFIED", "check_signals", "failed_check", "setup_invalid_outcome", "with_setup",
    "log_os_setup_revalidation_setting", "os_setup_revalidation_mode", "revalidate_setup", "setup_window_counts",
]
