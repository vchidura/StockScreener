"""G106 SP4a (Nov 22 2026): follow-up status of published OS1 / OS2 alerts, `REALTIME_V3_OS_ALERT_FOLLOW` on the Options
window.

Why (user, Nov 22; evidence `evidence/sp1-os-stock-history-20261121/RESULTS.md` SP1b / SP9): an OS alert is a stock
breakout (a 5m close beyond prior close +/- 0.5 ATR14). On 102 sessions 57% of such breakouts closed back inside the
level within 30 minutes and about 76% by the close, and nothing told the reader of the alert. The setup revalidation
(DQ1) decides only whether a signal still gets an option expression and stops at the signal's 30-minute validity; it
writes nothing on an alert that is already published.

What this does: each window, after the session alerts are written (same transaction), every OS1 / OS2 alert of the
session gets a `setup_follow` block in its stored projection, computed from the stock's final regular-hours 5m bars that
end after the signal bar and were known by the window's cutoff (no look-ahead). The API serves the stored projection as
it is, so the block reaches the portal with no API change.

Rule (policy `os_alert_follow_v1`), from the alert's own signal (`observation.signal`: direction, prior close,
threshold, stop, target, market time). level = prior close + direction x threshold; opposite = prior close - direction x
threshold; the stop is the prior close. Bars in time order; each event is recorded once, at the bar's end:
- `TARGET_REACHED`: the bar's high (bullish) / low (bearish) reached the target;
- `FADED`: the bar CLOSED back inside the level (the breakout failed);
- `STOPPED`: the bar touched the stop;
- `REVERSED`: the bar CLOSED beyond the opposite level.
Status = the latest event, else `ACTIVE`. `TARGET_REACHED` and `REVERSED` end the follow-up (nothing is added after
them). Within one bar the order is target, faded, stopped, reversed, so an adverse reading is never hidden by a target
touch of the same bar. Events already stored on the alert are kept as they are (a revised bar cannot remove one, and a
restart loses nothing: the stored block is the memory), so an alert never returns to `ACTIVE`.

A status describes the alert's setup. It is not a signal to trade the other way: after a failed breakout the price
path was a coin flip on the same history (SP1b, SP9).

| OFF (default, unset, blank) | nothing: no read, no line, no write |
| RECORD | the read and one `OS_ALERT_FOLLOW_RECORD` line per window (every followed alert, what changed); no write |
| ON | the same, and the `setup_follow` block is written on the alerts whose block changed |
Never fails the window: the work runs under a savepoint; an error rolls back to it and logs one
`OS_ALERT_FOLLOW_RECORD_FAILED` line. Any value but OFF, RECORD or ON stops the window service at start
(`scripts/run_advanced_options_v3_production.py`).
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time as day_time, timedelta, timezone
from decimal import Decimal
from enum import Enum

from .contracts import canonical_json, canonical_sha256

OS_ALERT_FOLLOW_SETTING = "REALTIME_V3_OS_ALERT_FOLLOW"
OS_ALERT_FOLLOW_RECORD_EVENT = "OS_ALERT_FOLLOW_RECORD"
OS_ALERT_FOLLOW_RECORD_FAILED_EVENT = "OS_ALERT_FOLLOW_RECORD_FAILED"
RECORD_CONTRACT = "os-alert-follow-record-v1"
FOLLOW_KEY = "setup_follow"
SESSION_ALERT_SCHEMA = "options-alert-session-v1"
LINE_BYTE_LIMIT = 15000
_LISTED = 40
_LOADED_5M_BARS = 80  # a regular session is 78

ACTIVE, FADED, STOPPED, REVERSED, TARGET_REACHED = "ACTIVE", "FADED", "STOPPED", "REVERSED", "TARGET_REACHED"
_ORDER = {TARGET_REACHED: 0, FADED: 1, STOPPED: 2, REVERSED: 3}
_TERMINAL = frozenset({TARGET_REACHED, REVERSED})

OS_ALERT_FOLLOW_POLICY_DOCUMENT = {
    "version": "os_alert_follow_v1",
    "design": "G106_STRATEGY_PLAN_SP4A_ALERT_FOLLOW_UP",
    "scope": "OS1_OS2_SESSION_ALERTS_AFTER_THE_SESSION_ALERT_WRITE",
    "bars": "FINAL_RTH_5M_RAW_AFTER_THE_SIGNAL_BAR_KNOWN_BY_THE_WINDOW_CUTOFF",
    "level": "PRIOR_CLOSE_PLUS_DIRECTION_TIMES_THRESHOLD",
    "events": {
        "TARGET_REACHED": "BAR_EXTREME_AT_OR_BEYOND_TARGET",
        "FADED": "BAR_CLOSE_BACK_INSIDE_THE_LEVEL",
        "STOPPED": "BAR_EXTREME_AT_OR_THROUGH_THE_STOP",
        "REVERSED": "BAR_CLOSE_BEYOND_THE_OPPOSITE_LEVEL",
    },
    "same_bar_order": ["TARGET_REACHED", "FADED", "STOPPED", "REVERSED"],
    "terminal": ["REVERSED", "TARGET_REACHED"],
    "stored_events": "KEPT_AS_STORED_NEVER_REMOVED",
    "meaning": "STATE_OF_THE_ALERTS_SETUP_NOT_A_REVERSAL_SIGNAL",
    "execution_permission": False,
}
OS_ALERT_FOLLOW_POLICY_SHA256 = canonical_sha256(OS_ALERT_FOLLOW_POLICY_DOCUMENT)


class OSAlertFollowMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def os_alert_follow_mode(environ: Mapping[str, str] | None = None) -> OSAlertFollowMode:
    """`REALTIME_V3_OS_ALERT_FOLLOW`; unset or blank is OFF. Anything but OFF, RECORD or ON (any case) raises."""
    raw = (os.environ if environ is None else environ).get(OS_ALERT_FOLLOW_SETTING)
    value = (raw or "").strip().upper() or OSAlertFollowMode.OFF.value
    try:
        return OSAlertFollowMode(value)
    except ValueError:
        raise ValueError(f"{OS_ALERT_FOLLOW_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


# --- the rule (pure) ------------------------------------------------------------------------------------------------------

def _moment(value) -> datetime:
    moment = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def _number(value) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


def _shown(value: Decimal) -> str:
    """A level for the stored block: at most 4 decimals, no trailing zeros (the rule itself uses the exact value)."""
    text = format(value.quantize(Decimal("0.0001")), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def follow_setup(signal: Mapping, bars: Sequence[Mapping], previous: Mapping | None, cutoff: datetime) -> dict:
    """The `setup_follow` block of one alert. `signal`: the alert's `observation.signal`; `bars`: {bar_end, high, low,
    close} of the signal's session (any order; only bars ending after the signal bar and by `cutoff` count);
    `previous`: the block stored on the alert, if any (its events are kept)."""
    direction = int(signal["direction"])
    if direction not in (-1, 1):
        raise ValueError("signal direction must be -1 or 1")
    prior_close, threshold = _number(signal["prior_close"]), _number(signal["threshold"])
    stop, target = _number(signal["stop"]), _number(signal["target"])
    level = prior_close + direction * threshold
    opposite = prior_close - direction * threshold
    signal_at = _moment(signal["market_time"])
    later = sorted((bar for bar in bars if signal_at < _moment(bar["bar_end"]) <= cutoff),
                   key=lambda bar: _moment(bar["bar_end"]))
    events = [dict(event) for event in ((previous or {}).get("events") or ())
              if isinstance(event, Mapping) and event.get("status") in _ORDER]
    have = {event["status"] for event in events}
    for bar in later:
        if have & _TERMINAL:
            break
        at = _moment(bar["bar_end"]).isoformat()
        high, low, close = _number(bar["high"]), _number(bar["low"]), _number(bar["close"])
        favourable, adverse = (high, low) if direction > 0 else (low, high)
        found = []
        if TARGET_REACHED not in have and direction * (favourable - target) >= 0:
            found.append((TARGET_REACHED, target))
        if FADED not in have and direction * (close - level) < 0:
            found.append((FADED, close))
        if STOPPED not in have and direction * (adverse - stop) <= 0:
            found.append((STOPPED, stop))
        if REVERSED not in have and direction * (close - opposite) < 0:
            found.append((REVERSED, close))
        for status, price in found:
            events.append({"status": status, "at": at, "price": str(price)})
            have.add(status)
    events.sort(key=lambda event: (event["at"], _ORDER[event["status"]]))
    return {
        "policy": OS_ALERT_FOLLOW_POLICY_DOCUMENT["version"],
        "policy_sha256": OS_ALERT_FOLLOW_POLICY_SHA256,
        "status": events[-1]["status"] if events else ACTIVE,
        "status_at": events[-1]["at"] if events else None,
        "first_change": {"status": events[0]["status"], "at": events[0]["at"]} if events else None,
        "events": events,
        "direction": direction,
        "level": _shown(level),
        "stop": _shown(stop),
        "target": _shown(target),
        "opposite_level": _shown(opposite),
        "signal_at": signal_at.isoformat(),
        "bars_followed": len(later),
        "last_bar_end": _moment(later[-1]["bar_end"]).isoformat() if later else (previous or {}).get("last_bar_end"),
        "last_close": str(_number(later[-1]["close"])) if later else (previous or {}).get("last_close"),
    }


# --- the window's step ------------------------------------------------------------------------------------------------------

_ALERTS_SQL = (
    "SELECT alert_id::text AS alert_id,projection FROM rt.alert_current WHERE cohort_id=%s AND alert_kind='OPTION' "
    "AND as_of>=%s AND as_of<%s AND projection_schema=%s AND projection->>'session_date'=%s "
    "AND projection->>'detector_id' IN ('OS1','OS2') ORDER BY alert_id FOR UPDATE"
)
_INSTRUMENTS_SQL = (
    "SELECT instrument_id,security_id::text AS security_id FROM rt.instruments WHERE security_id=ANY(%s::uuid[]) "
    "AND contract_id IS NULL"
)
_UPDATE_SQL = (
    "UPDATE rt.alert_current SET projection_sha256=%s,projection=%s,updated_at=clock_timestamp() WHERE alert_id=%s"
)


def _records(cursor) -> list[dict]:
    """Rows as dicts from a tuple cursor (the projection transaction's) or a dict cursor."""
    rows = cursor.fetchall()
    if not rows:
        return []
    if isinstance(rows[0], Mapping):
        return [dict(row) for row in rows]
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in rows]


def _json(value):
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stderr, flush=True)


def _session_bars(cursor, security_ids: Sequence[str], session: date, cutoff: datetime) -> dict[str, list[dict]]:
    """security id -> the session's final RTH 5m bars known by `cutoff` (newest revision per bar end)."""
    from .equity_bar_repository import load_known_bar_revisions_cursor

    cursor.execute(_INSTRUMENTS_SQL, (sorted(security_ids),))
    instruments = {int(row["instrument_id"]): str(row["security_id"]) for row in _records(cursor)}
    if not instruments:
        return {}
    loaded = load_known_bar_revisions_cursor(
        cursor, instrument_ids=sorted(instruments), interval="5m", basis="RAW_UNADJUSTED", known_by=cutoff,
        start=datetime.combine(session, day_time(0), timezone.utc), end=cutoff, scopes=("RTH",),
        latest=_LOADED_5M_BARS,
    )
    out: dict[str, list[dict]] = {}
    for instrument_id, rows in loaded.items():
        newest: dict[datetime, dict] = {}
        for row in rows:
            if not row.get("is_final") or row.get("session_date") != session or row["bar_end"] > cutoff:
                continue
            held = newest.get(row["bar_end"])
            if held is None or row["observed_at"] > held["observed_at"]:
                newest[row["bar_end"]] = row
        out[instruments[int(instrument_id)]] = [
            {"bar_end": row["bar_end"], "high": row["high_price"], "low": row["low_price"], "close": row["close_price"]}
            for _, row in sorted(newest.items())
        ]
    return out


def _comparable(block: Mapping | None) -> tuple:
    block = block or {}
    return (block.get("status"), json.dumps(block.get("events") or [], sort_keys=True), block.get("last_bar_end"),
            block.get("policy_sha256"))


def apply_os_alert_follow_cursor(cursor, *, cohort_id, session_date, cutoff: datetime) -> int:
    """The window's step, in the projection transaction after the session alert write. OFF: returns at once (no SQL).
    Returns the number of alerts written (ON). Never raises."""
    try:
        mode = os_alert_follow_mode()
    except ValueError:
        return 0  # the window service already refused to start with an invalid value
    if mode is OSAlertFollowMode.OFF:
        return 0
    started = time.monotonic()
    written = 0
    try:
        session = session_date if isinstance(session_date, date) else date.fromisoformat(str(session_date))
        day_start = datetime.combine(session, day_time(0), timezone.utc)
        cursor.execute("SAVEPOINT os_alert_follow")
        try:
            cursor.execute(_ALERTS_SQL, (str(cohort_id), day_start, day_start + timedelta(days=1), SESSION_ALERT_SCHEMA,
                                         session.isoformat()))
            alerts = [(row["alert_id"], dict(_json(row["projection"]))) for row in _records(cursor)]
            followable, skipped = [], Counter()
            for alert_id, projection in alerts:
                observation = projection.get("observation")
                signal = observation.get("signal") if isinstance(observation, Mapping) else None
                if not isinstance(signal, Mapping) or any(signal.get(key) in (None, "") for key in (
                        "direction", "prior_close", "threshold", "stop", "target", "market_time", "security_id")):
                    skipped["NO_SIGNAL_LEVELS"] += 1
                    continue
                followable.append((alert_id, projection, signal))
            bars = {} if not followable else _session_bars(
                cursor, sorted({str(signal["security_id"]) for _, _, signal in followable}), session, cutoff)
            rows, statuses, changes = [], Counter(), Counter()
            for alert_id, projection, signal in followable:
                name_bars = bars.get(str(signal["security_id"]))
                if name_bars is None:
                    skipped["NO_BARS"] += 1
                    continue
                previous = projection.get(FOLLOW_KEY) if isinstance(projection.get(FOLLOW_KEY), Mapping) else None
                block = follow_setup(signal, name_bars, previous, cutoff)
                block["checked_cutoff"] = cutoff.isoformat()
                statuses[block["status"]] += 1
                changed = _comparable(block) != _comparable(previous)
                status_changed = block["status"] != (previous or {}).get("status", ACTIVE)
                if status_changed:
                    changes[block["status"]] += 1
                if changed and mode is OSAlertFollowMode.ON:
                    projection[FOLLOW_KEY] = block
                    cursor.execute(_UPDATE_SQL, (canonical_sha256(projection), canonical_json(projection), alert_id))
                    written += 1
                rows.append({"alert_id": alert_id, "detector": projection.get("detector_id"),
                             "underlyer": projection.get("underlyer"), "direction": block["direction"],
                             "status": block["status"], "status_at": block["status_at"],
                             "status_changed": status_changed, "bars_followed": block["bars_followed"],
                             "last_close": block["last_close"], "level": block["level"]})
            cursor.execute("RELEASE SAVEPOINT os_alert_follow")
        except Exception:
            cursor.execute("ROLLBACK TO SAVEPOINT os_alert_follow")
            cursor.execute("RELEASE SAVEPOINT os_alert_follow")
            raise
        document = {
            "contract": RECORD_CONTRACT, "mode": mode.value, "applied": mode is OSAlertFollowMode.ON, "status": "OK",
            "cutoff": cutoff.isoformat(), "policy": OS_ALERT_FOLLOW_POLICY_DOCUMENT["version"],
            "policy_sha256": OS_ALERT_FOLLOW_POLICY_SHA256,
            "counts": {"os_alerts": len(alerts), "followed": len(rows), "written": written,
                       "by_status": dict(sorted(statuses.items())), "status_changes": dict(sorted(changes.items())),
                       "skipped": dict(sorted(skipped.items()))},
            "read_ms": int((time.monotonic() - started) * 1000),
            "alerts": sorted(rows, key=lambda row: (not row["status_changed"], row["alert_id"]))[:_LISTED],
            "lists_truncated": len(rows) > _LISTED,
        }
        while document["alerts"] and len(json.dumps(document, sort_keys=True, default=str)) > LINE_BYTE_LIMIT:
            document["alerts"] = document["alerts"][:-1]
            document["lists_truncated"] = True
        _print_line(OS_ALERT_FOLLOW_RECORD_EVENT, document)
        return written
    except Exception as error:  # noqa: BLE001 - the follow-up never fails the window
        try:
            _print_line(OS_ALERT_FOLLOW_RECORD_FAILED_EVENT, {
                "contract": RECORD_CONTRACT, "mode": mode.value, "status": "RECORD_FAILED", "cutoff": str(cutoff),
                "policy_sha256": OS_ALERT_FOLLOW_POLICY_SHA256, "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass
        return 0


__all__ = [
    "ACTIVE", "FADED", "FOLLOW_KEY", "OSAlertFollowMode", "OS_ALERT_FOLLOW_POLICY_DOCUMENT",
    "OS_ALERT_FOLLOW_POLICY_SHA256", "OS_ALERT_FOLLOW_RECORD_EVENT", "OS_ALERT_FOLLOW_RECORD_FAILED_EVENT",
    "OS_ALERT_FOLLOW_SETTING", "REVERSED", "STOPPED", "TARGET_REACHED", "apply_os_alert_follow_cursor", "follow_setup",
    "os_alert_follow_mode",
]
