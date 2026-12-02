"""OS setup quality v1 in the Options window (G106 section 17, Nov 30 2026): the corrected OS1 / OS2 stock trigger.

User, Nov 30: correct the existing OS1 / OS2 rules and let them alert; no switch, because the rule as it was produced
no quality alerts (49 alerts Nov 11-27: option -26% at the close on average, 13 of 49 up; 1,191 signals in 105 name /
day / direction groups in six sessions).

The rule is `options/os_setup_quality.py` (`os_setup_quality_v1`): the live band on 5-minute closes, one setup per break
of the band, a direction re-armed only after three closes back inside, at most two setups a direction a session. Lab
test on 342 stocks, 2024-2025 (`scripts/os_setup_quality_study.py`, step 11): about an eighth of the old OS1 + OS2
signals (1.44 against 10.9 per stock session with one) with the same move after the signal. It has no edge of its own,
as the old rule had none; what it changes is how often and when a name is signalled.

What the window does with it (`apply_setup_rule`, called by the v2 input read):
- An OS1 signal goes on to the v2 confirmation only when its bar is a setup of the rule. OS2 signals are dropped: a
  pullback is now a return inside the band, and the break after it is the next setup, an OS1 signal. The kept signals
  are the stock detector's own (same schema and signal id). The rule's policy is part of the v2 policy document, so
  the v2 policy hash and the OS lane identities are new.
- It needs the session's 5-minute bars from the open (the v2 read keeps the last nine), so it makes one read of its
  own in a savepoint under its own statement timeout. A failed read raises into the v2 input read, which blocks the
  OS lanes for that window with a reason (fail closed), as any failed v2 input does.
- One `OS_SETUP_QUALITY_RECORD {json}` line per window: the names read, how many are outside their band on each side,
  the setups whose bar is the newest one (with the market-wide share and whether the signal was kept), and every
  setup of the session so far per name (`session`: [slot, side, number]), so the day's last line holds the day.
  Writing the line never raises.

Held gap (user, Nov 30: build it): a setup on the session's first 5-minute bar has no two-bar OS1 form, so the
window builds a one-bar OS1 signal for it (`held_gap_signals`; the signal schema accepts one bar for OS1 on 5m only).
It lives through the same 30-minute validity as any signal and is judged by the same confirmation.
"""
from __future__ import annotations

import json
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from typing import Mapping, Sequence

from options import os_setup_quality as rule

OS_SETUP_QUALITY_RECORD_EVENT = "OS_SETUP_QUALITY_RECORD"
RECORD_CONTRACT = "os-setup-quality-record-v2"
SESSION_5M_BARS = 84          # a full session is 78; the read is bounded
READ_TIMEOUT_MS = 2000
NEW_LISTED = 60
BAND_ATR = "0.5"              # as canonical_stock_bar_signal_v2
REASON_NO_BAND = "NO_15_DAILY_BARS"
REASON_NO_BARS = "NO_5M_BARS_TODAY"


def stock_rule_document() -> dict:
    """What the rule adds to the v2 policy document."""
    return {"sha256": rule.POLICY_SHA256, "kept": "OS1_SIGNALS_WHOSE_BAR_IS_A_SETUP",
            "dropped": "OS2_SIGNALS_AND_OS1_SIGNALS_THAT_ARE_NOT_A_SETUP",
            "first_bar_setup": "ONE_BAR_OS1_SIGNAL_BUILT_BY_THE_WINDOW_SAME_VALIDITY", **rule.POLICY_DOCUMENT}


# --- the rule on the window's signals, and the line (pure) ------------------------------------------------------------

def keep_setup_signals(signals: Mapping[str, Sequence], names: Mapping[str, Mapping]) -> dict[str, list]:
    """The stock detector's signals the rule keeps: OS1 signals at a setup's bar, in the setup's direction."""
    setups = set()
    for ticker, value in names.items():
        for item in rule.setups(value["closes"], value["slots"], value["prior_close"], value["threshold"]):
            setups.add((ticker, item.side, value["ends"][item.position]))
    kept = [(signal, first_window) for signal, first_window in signals.get("OS1", ())
            if (str(signal.underlyer), int(signal.direction), signal.market_time) in setups]
    return {"OS1": kept, "OS2": []}


def setup_quality_document(*, cutoff: datetime, names: Mapping[str, Mapping], missing: Mapping[str, str],
                           detected: Mapping[str, Sequence], kept: Mapping[str, Sequence]) -> dict:
    """The record line. `names[ticker]` = {prior_close, threshold, closes, slots, ends}; `missing[ticker]` = why a name
    has no band or no bars; `detected` / `kept` = the stock detector's live signals before and after the rule."""
    latest_slot = max((value["slots"][-1] for value in names.values()), default=None)
    sides = {ticker: rule.band_side(value["closes"][-1], value["prior_close"], value["threshold"])
             for ticker, value in names.items() if value["slots"][-1] == latest_slot}
    alive = {(str(signal.underlyer), int(signal.direction), signal.market_time) for signal, _ in kept.get("OS1", ())}
    held_gaps = sum(len(getattr(signal, "bars", ())) == 1 for signal, _ in kept.get("OS1", ()))
    session, new = {}, []
    for ticker in sorted(names):
        value = names[ticker]
        found = rule.setups(value["closes"], value["slots"], value["prior_close"], value["threshold"])
        if found:
            session[ticker] = [[item.slot, item.side, item.number] for item in found]
        for item in found:
            if item.position != len(value["closes"]) - 1 or item.slot != latest_slot:
                continue
            wide, share = rule.market_wide(sides, item.side)
            new.append({
                "underlyer": ticker, "side": item.side, "number": item.number, "gap": item.gap, "slot": item.slot,
                "bar_end": value["ends"][-1], "close": str(value["closes"][-1]), "prior_close": str(value["prior_close"]),
                "threshold": str(value["threshold"]), "market_wide": wide,
                "share_outside": None if share is None else round(share, 4),
                "signal": (ticker, item.side, value["ends"][-1]) in alive,
            })
    reasons = Counter(missing.values())
    return {
        "contract": RECORD_CONTRACT, "status": "APPLIED", "policy": rule.POLICY_VERSION,
        "policy_sha256": rule.POLICY_SHA256, "cutoff": cutoff,
        "names": len(names), "names_missing": dict(sorted(reasons.items())), "latest_slot": latest_slot,
        "outside_up": sum(value == 1 for value in sides.values()),
        "outside_down": sum(value == -1 for value in sides.values()),
        "names_at_latest_slot": len(sides),
        "session_setups": sum(len(value) for value in session.values()),
        "detected": {detector: len(detected.get(detector, ())) for detector in ("OS1", "OS2")},
        "kept": {detector: len(kept.get(detector, ())) for detector in ("OS1", "OS2")}, "held_gap_signals": held_gaps,
        "new": new[:NEW_LISTED], "new_count": len(new), "session": session,
    }


# --- the read and the window hook ------------------------------------------------------------------------------------

def _read_session_bars(cursor, plan, known_by):
    """Today's final live-observed 5-minute bars per underlying, oldest first (savepoint, own timeout, restored)."""
    from .equity_bar_repository import load_known_bar_revisions_cursor

    equity_cutoff = plan.equity_input_receipt.cutoff
    security_ids = dict(plan.enrollment.equity_plan.security_ids)
    underlyings = tuple(plan.control_plane.universe.option_underlyings)
    cursor.execute("SAVEPOINT os_setup_quality")
    try:
        cursor.execute("SHOW statement_timeout")
        row = cursor.fetchone()
        previous = next(iter(row.values())) if isinstance(row, Mapping) else row[0]
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{READ_TIMEOUT_MS}ms",))
        cursor.fetchone()
        cursor.execute(
            "SELECT instrument_id,security_id::text AS security_id FROM rt.instruments "
            "WHERE security_id=ANY(%s::uuid[]) AND contract_id IS NULL",
            ([str(security_ids[ticker]) for ticker in underlyings],),
        )
        by_security = {str(security_ids[ticker]): ticker for ticker in underlyings}
        instruments = {int(row["instrument_id"]): by_security[str(row["security_id"])] for row in cursor.fetchall()}
        loaded = load_known_bar_revisions_cursor(
            cursor, instrument_ids=tuple(instruments), interval="5m", basis="RAW_UNADJUSTED", known_by=known_by,
            start=datetime.combine(equity_cutoff.date(), datetime.min.time(), timezone.utc), end=equity_cutoff,
            scopes=("RTH",), latest=SESSION_5M_BARS,
        ) if instruments else {}
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(previous),))
        cursor.fetchone()
        cursor.execute("RELEASE SAVEPOINT os_setup_quality")
    except Exception:
        cursor.execute("ROLLBACK TO SAVEPOINT os_setup_quality")
        cursor.execute("RELEASE SAVEPOINT os_setup_quality")
        raise
    bars: dict[str, list] = {}
    for instrument_id, rows in loaded.items():
        for row in rows:
            if (row["availability_mode"] == "LIVE_OBSERVED" and row["is_final"]
                    and row["session_date"] == equity_cutoff.date()):
                bars.setdefault(instruments[instrument_id], []).append(
                    (row["bar_start"], row["bar_end"], row["close_price"], row))
    return underlyings, {ticker: sorted(rows, key=lambda item: item[0]) for ticker, rows in bars.items()}


def _session_names(cursor, plan, usable):
    """(names, missing) for the rule: every underlying's band and its 5-minute closes of the session so far."""
    from decimal import Decimal

    from options.calendar import OptionExchangeCalendar
    from options.stock_bar_detection import _atr14

    session_date = plan.control_plane.session_date
    opening = OptionExchangeCalendar().session_open(session_date)
    underlyings, bars = _read_session_bars(cursor, plan, max(value["known_by"] for value in usable))
    names, missing = {}, {}
    for ticker in underlyings:
        daily = ()
        for value in usable:
            daily = tuple(item for item in value["by_ticker"].get(ticker, ())
                          if item[0].interval == "1d" and item[0].session_date < session_date)
            if daily:
                break
        try:
            prior_close, atr, _ = _atr14(daily)
        except ValueError:
            missing[ticker] = REASON_NO_BAND
            continue
        rows = bars.get(ticker)
        if not rows:
            missing[ticker] = REASON_NO_BARS
            continue
        names[ticker] = {
            "prior_close": prior_close, "threshold": atr * Decimal(BAND_ATR),
            "closes": [Decimal(str(row[2])) for row in rows],
            "slots": [int((row[0] - opening).total_seconds() // 300) for row in rows],
            "ends": [row[1] for row in rows],
            "first_row": rows[0][3], "daily": daily,
        }
    return names, missing


def held_gap_signals(plan, names: Mapping[str, Mapping]) -> list:
    """A one-bar OS1 signal for every held-gap setup still inside its validity: (signal, first_window) pairs.

    A name whose first bar cannot make a valid signal (quality code, clocks) is skipped: no signal, as the detector."""
    from datetime import timedelta
    from decimal import Decimal
    from uuid import NAMESPACE_URL, uuid5

    from options.calendar import OptionExchangeCalendar
    from options.stock_bar_detection import (
        ADVANCED_OPTIONS_STOCK_BAR_SIGNAL_POLICY, ADVANCED_OPTIONS_STOCK_BAR_SIGNAL_POLICY_SHA256,
        CanonicalStockSignal, _atr14, _point,
    )

    from .advanced_options_native_loader import _equity_bar

    decision_at, equity_cutoff = plan.cutoff, plan.equity_input_receipt.cutoff
    session_date = plan.control_plane.session_date
    session_close = OptionExchangeCalendar().session_close(session_date)
    security_ids = dict(plan.enrollment.equity_plan.security_ids)
    validity = timedelta(seconds=ADVANCED_OPTIONS_STOCK_BAR_SIGNAL_POLICY["maximum_validity_seconds"])
    policy_sha256 = ADVANCED_OPTIONS_STOCK_BAR_SIGNAL_POLICY_SHA256
    out = []
    for ticker in sorted(names):
        value = names[ticker]
        found = rule.setups(value["closes"], value["slots"], value["prior_close"], value["threshold"])
        gap = next((item for item in found if item.gap), None)
        if gap is None:
            continue
        try:
            row = value["first_row"]
            point = _point(_equity_bar(row), row["created_at"])
            valid_until = min(point.bar_end + validity, session_close)
            if decision_at >= valid_until:
                continue
            prior_close, atr, window = _atr14(value["daily"])
            signal = CanonicalStockSignal(
                signal_id=uuid5(NAMESPACE_URL, ":".join((
                    "canonical-stock-signal", policy_sha256, "OS1", str(security_ids[ticker]),
                    session_date.isoformat(), str(gap.side), str(point.bar_revision_id)))),
                detector_id="OS1", policy_sha256=policy_sha256, security_id=security_ids[ticker], underlyer=ticker,
                direction=gap.side, interval="5m", session_date=session_date, prior_close=prior_close,
                prior_atr14=atr, threshold=atr * Decimal(BAND_ATR), trigger_price=point.close, stop=prior_close,
                target=point.close + gap.side * abs(point.close - prior_close),
                daily_bars=tuple(_point(item, created) for item, created in window), bars=(point,),
                market_time=point.bar_end, available_at=max(point.system_observed_at, point.created_at),
                received_at=decision_at, valid_until=valid_until)
        except Exception:  # noqa: BLE001 - one name's bar is that name's missing signal, never the window's
            continue
        out.append((signal, equity_cutoff - point.bar_end < timedelta(minutes=5)))
    return out


def apply_setup_rule(cursor, plan, captured, signals) -> dict[str, list]:
    """The window hook: the stock detector's live signals the rule keeps, and one record line.

    Raises when the session's bars cannot be read (the caller blocks the OS lanes for the window). Writing the line
    never raises."""
    started = time.perf_counter()
    usable = [value for value in captured.values() if value.get("by_ticker") is not None]
    if not usable:
        return {"OS1": [], "OS2": []}
    names, missing = _session_names(cursor, plan, usable)
    kept = keep_setup_signals(signals, names)
    kept["OS1"] = [*held_gap_signals(plan, names), *kept["OS1"]]
    try:
        document = setup_quality_document(cutoff=plan.cutoff, names=names, missing=missing, detected=signals, kept=kept)
        document["seconds"] = round(time.perf_counter() - started, 3)
        print(f"{OS_SETUP_QUALITY_RECORD_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)
    except Exception as error:  # noqa: BLE001 - the line is evidence only
        try:
            print(f"{OS_SETUP_QUALITY_RECORD_EVENT} " + json.dumps({
                "contract": RECORD_CONTRACT, "status": "LINE_FAILED", "reason": f"{type(error).__name__}: {error}"[:200],
            }, sort_keys=True), file=sys.stderr, flush=True)
        except Exception:  # noqa: BLE001
            pass
    return kept


__all__ = [
    "OS_SETUP_QUALITY_RECORD_EVENT", "apply_setup_rule", "held_gap_signals", "keep_setup_signals",
    "setup_quality_document",
    "stock_rule_document",
]
