"""G106 F0DTE management status (Nov 23 2026): the stop / target / time exit of published F0DTE alerts,
`REALTIME_V3_F0DTE_MANAGEMENT` on the Options window.

Why (user, Nov 23): every V3 option alert stores `management_status: UNAVAILABLE` and keeps its detection mark as its
`current_mark` (`advanced_options_projection._current_mark_row` builds the row with `management_status: None`; nothing
updates it after the trigger). An F0DTE alert carries its own management rule (`management_policy`,
f0dte_intraday_management_v1: entry = the ask at detection, mark = the NBBO midpoint, stop -35%, target +50%, hold at
most 45 minutes and never past 15 minutes before the close) and the portal's Management column reads
`management_status`, so the rule can be followed with what the window already has.

Rule (policy `f0dte_management_follow_v1`, hashed). Each window, for each F0DTE alert of the session:
- the mark: this window's cutoff mark of the alert's contract (the window's mark producer output, the same marks the
  O1 packages and the F0DTE outcome lines use; NBBO midpoint). It counts only when it is after the trigger, at or
  before the cutoff and at or before the exit deadline. No mark for the contract this window (one-sided quote, not
  watched) = no check this window (`marks_missing`), never a crossing;
- the crossing: the old rule `options/outcomes.py:detector_management_crossing` on the frozen package (entry net
  premium = the package's, i.e. the ask at detection; debit: stop = entry x (1 - stop_loss_fraction), target = entry x
  (1 + take_profit_fraction); mark >= target -> TARGET_MET, mark <= stop -> STOP_LOSS_HIT);
- MONITORING until the first crossing; the first crossing sticks (status, the mark's time, the mark, bid / ask, the
  threshold) and never flips back;
- the exit deadline = min(trigger + maximum_hold_seconds, session close - exit_before_close_minutes, the contract's
  expiry close), and never later than the deadline stored on the alert. A window at or past it checks its mark first
  (when the mark is not after the deadline) and then, without a crossing, the status is EXPIRED (at the deadline);
  the follow-up then closes (nothing changes afterwards). After a crossing the current mark is still refreshed until
  the deadline, then the follow-up closes with the crossing status;
- the window that published the alert (cutoff = trigger) only states MONITORING: its mark is the detection mark.
Resolution: one mark per window (5 minutes, early windows ~3-5 min). A touch of the stop or the target between two
window marks is missed; the status says what the window marks crossed, not every tick (`F0DTE_OUTCOME` lines use the
same marks).

Memory: ON stores the block (`management_follow`) on the alert, so a restart loses nothing and the first crossing is
read back; RECORD writes nothing, so it keeps the blocks in this process (reset each session; a restart starts from the
stored block, i.e. from MONITORING in RECORD).

| OFF (default, unset, blank) | nothing: marks are not kept, no SQL, no line, no write (byte for byte as before) |
| RECORD | the window keeps its cutoff marks in memory; after the session alert write (same transaction, under a
           savepoint) the session's F0DTE alerts are read and one `F0DTE_MANAGEMENT_RECORD` line per window lists the
           would-be statuses; nothing is written |
| ON | the same, and on each changed alert: `management_status` (MONITORING / TARGET_MET / STOP_LOSS_HIT / EXPIRED, the
       values of rt.option_package_mark_revisions' CHECK), a refreshed `current_mark` (this window's mark, the portal's
       Current price / Price P/L) and the block `management_follow` (crossing / expiry fields) |
Any other value stops the window service at start (`scripts/run_advanced_options_v3_production.py`). Never fails the
window: an error rolls back to the savepoint and logs one `F0DTE_MANAGEMENT_RECORD_FAILED` line.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time as day_time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import lru_cache

from .contracts import canonical_json, canonical_sha256

F0DTE_MANAGEMENT_SETTING = "REALTIME_V3_F0DTE_MANAGEMENT"
F0DTE_MANAGEMENT_RECORD_EVENT = "F0DTE_MANAGEMENT_RECORD"
F0DTE_MANAGEMENT_RECORD_FAILED_EVENT = "F0DTE_MANAGEMENT_RECORD_FAILED"
RECORD_CONTRACT = "f0dte-management-record-v1"
FOLLOW_KEY = "management_follow"
SESSION_ALERT_SCHEMA = "options-alert-session-v1"
F0DTE_DETECTOR_ID = "F0DTE"
F0DTE_EVALUATION_CONTRACT = "f0dte-evaluation-v1"
F0DTE_MANAGEMENT_POLICY_VERSION = "f0dte_intraday_management_v1"
LINE_BYTE_LIMIT = 15000
_LISTED = 40
_KEPT_CUTOFFS = 4

MONITORING, TARGET_MET, STOP_LOSS_HIT, EXPIRED = "MONITORING", "TARGET_MET", "STOP_LOSS_HIT", "EXPIRED"
# rt.option_package_mark_revisions_management_status_check (sql_v2/002_realtime_kept_tables.sql).
MANAGEMENT_STATUSES = (MONITORING, TARGET_MET, STOP_LOSS_HIT, EXPIRED)
_CROSSED = frozenset({TARGET_MET, STOP_LOSS_HIT})
OPEN, CLOSED = "OPEN", "CLOSED"

F0DTE_MANAGEMENT_POLICY_DOCUMENT = {
    "version": "f0dte_management_follow_v1",
    "design": "G106_F0DTE_MANAGEMENT_STATUS_NOV23",
    "scope": "F0DTE_SESSION_ALERTS_AFTER_THE_SESSION_ALERT_WRITE",
    "management_policy_version": F0DTE_MANAGEMENT_POLICY_VERSION,
    "mark": "THE_WINDOWS_CUTOFF_MARK_NBBO_MIDPOINT_AFTER_THE_TRIGGER_AND_BY_THE_EXIT_DEADLINE",
    "crossing": "options.outcomes.detector_management_crossing_ON_THE_FROZEN_PACKAGE",
    "entry": "PACKAGE_ENTRY_NET_PREMIUM_ASK_AT_DETECTION",
    "first_crossing": "STICKS_NEVER_FLIPS_BACK",
    "exit_deadline": "MIN_TRIGGER_PLUS_MAXIMUM_HOLD_CLOSE_MINUS_EXIT_BEFORE_CLOSE_EXPIRY_CLOSE_STORED_DEADLINE",
    "expired": "NO_CROSSING_BY_THE_EXIT_DEADLINE",
    "statuses": list(MANAGEMENT_STATUSES),
    "resolution": "ONE_MARK_PER_WINDOW_INTRA_WINDOW_TOUCHES_ARE_NOT_SEEN",
    "execution_permission": False,
}
F0DTE_MANAGEMENT_POLICY_SHA256 = canonical_sha256(F0DTE_MANAGEMENT_POLICY_DOCUMENT)


class F0DTEManagementMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def f0dte_management_mode(environ: Mapping[str, str] | None = None) -> F0DTEManagementMode:
    """`REALTIME_V3_F0DTE_MANAGEMENT`; unset or blank is OFF. Anything but OFF, RECORD or ON (any case) raises."""
    raw = (os.environ if environ is None else environ).get(F0DTE_MANAGEMENT_SETTING)
    value = (raw or "").strip().upper() or F0DTEManagementMode.OFF.value
    try:
        return F0DTEManagementMode(value)
    except ValueError:
        raise ValueError(f"{F0DTE_MANAGEMENT_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def prepare_f0dte_management(environ: Mapping[str, str] | None = None) -> F0DTEManagementMode:
    """The window service's start check (raises when invalid). RECORD / ON load the rule's modules here (a cold
    `options.outcomes` import is ~0.6 s), not in the first window's projection transaction. OFF loads nothing."""
    mode = f0dte_management_mode(environ)
    if mode is not F0DTEManagementMode.OFF:
        try:
            import options.outcomes  # noqa: F401

            _calendar()
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


# --- inputs -------------------------------------------------------------------------------------------------------------

def _moment(value) -> datetime | None:
    if value is None or value == "":
        return None
    moment = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def _number(value) -> Decimal | None:
    if value is None or value == "":
        return None
    number = value if isinstance(value, Decimal) else Decimal(str(value))
    return number if number.is_finite() else None


def _shown(value: Decimal | None, places: str = "0.0001") -> str | None:
    """A price for the stored block and the line: at most 4 decimals, no trailing zeros."""
    if value is None:
        return None
    text = format(value.quantize(Decimal(places)), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


@dataclass(frozen=True, slots=True)
class WindowMark:
    """One contract's cutoff mark of a window (the window's mark producer output)."""

    bid: Decimal
    ask: Decimal
    market_time: datetime
    observed_time: datetime | None = None

    @property
    def mid(self) -> Decimal:
        return (self.bid + self.ask) / 2


@dataclass(frozen=True, slots=True)
class ManagedAlert:
    """What the rule needs from one stored F0DTE alert."""

    alert_id: str
    contract_ticker: str
    underlyer: str
    instrument_id: int
    triggered_at: datetime
    entry_net_premium: Decimal  # signed, per package: a debit is negative (options/outcomes.py)
    capital_at_risk: Decimal
    multiplier: int
    management: Mapping
    exit_deadline: datetime
    deadline_reason: str


# --- the rule (pure) ----------------------------------------------------------------------------------------------------

def _levels(alert: ManagedAlert) -> tuple[Decimal, Decimal, Decimal]:
    """(entry, stop, target) per share: detector_management_crossing's own thresholds for a debit package."""
    entry = abs(alert.entry_net_premium) / Decimal(alert.multiplier)
    stop = entry * (Decimal(1) - Decimal(str(alert.management["stop_loss_fraction"])))
    target = entry * (Decimal(1) + Decimal(str(alert.management["take_profit_fraction"])))
    return entry, stop, target


def mark_use(alert: ManagedAlert, mark: WindowMark | None, *, cutoff: datetime) -> str | None:
    """None when the window's mark can be checked; else why not (pure)."""
    if mark is None:
        return "NO_MARK"
    if not (mark.ask > 0 and mark.bid >= 0 and mark.ask >= mark.bid):
        return "INVALID_QUOTE"
    if mark.market_time <= alert.triggered_at:
        return "MARK_AT_OR_BEFORE_TRIGGER"
    if mark.market_time > cutoff:
        return "MARK_AFTER_CUTOFF"
    if mark.market_time > alert.exit_deadline:
        return "MARK_AFTER_EXIT_DEADLINE"
    return None


def follow_management(alert: ManagedAlert, previous: Mapping | None, mark: WindowMark | None, *,
                      cutoff: datetime) -> dict:
    """The `management_follow` block of one alert after this window (pure). `previous`: the stored block (ON) or the
    process's block (RECORD), if any. A CLOSED block, or one already checked at this cutoff or a later one, comes back
    unchanged; a crossing in `previous` is kept as it is."""
    from options.outcomes import detector_management_crossing

    if previous and (previous.get("tracking") == CLOSED or (
            _moment(previous.get("checked_cutoff")) is not None and _moment(previous["checked_cutoff"]) >= cutoff)):
        return dict(previous)
    entry, stop, target = _levels(alert)
    block = {
        "policy": F0DTE_MANAGEMENT_POLICY_DOCUMENT["version"],
        "policy_sha256": F0DTE_MANAGEMENT_POLICY_SHA256,
        "management_policy_version": alert.management.get("policy_version"),
        "status": MONITORING, "status_at": None, "tracking": OPEN, "closed_at": None,
        "crossing": None, "expired": None,
        "entry": _shown(entry), "stop": _shown(stop), "target": _shown(target),
        "exit_deadline": alert.exit_deadline.isoformat(), "deadline_reason": alert.deadline_reason,
        "triggered_at": alert.triggered_at.isoformat(),
        "last_mark": None, "marks_checked": 0, "marks_missing": 0,
    }
    if previous:
        for key in ("status", "status_at", "crossing", "expired", "last_mark", "marks_checked", "marks_missing"):
            if key in previous:
                block[key] = previous[key]
        if block["status"] not in MANAGEMENT_STATUSES:
            block["status"] = MONITORING
    block["checked_cutoff"] = cutoff.isoformat()
    if cutoff <= alert.triggered_at:
        block["window"] = "TRIGGER_WINDOW"
        return block
    reason = mark_use(alert, mark, cutoff=cutoff)
    block["window"] = reason or "MARK_CHECKED"
    if reason is None:
        mid = mark.mid
        block["marks_checked"] = int(block["marks_checked"] or 0) + 1
        block["last_mark"] = {
            "market_time": mark.market_time.isoformat(), "cutoff": cutoff.isoformat(),
            "bid": _shown(mark.bid), "ask": _shown(mark.ask), "mid": _shown(mid),
            "return_mid": str(((mid - entry) / entry).quantize(Decimal("0.0001"))) if entry else None,
        }
        if block["status"] == MONITORING:
            crossed = detector_management_crossing(
                dict(alert.management), entry_net_premium=alert.entry_net_premium,
                current_net_premium=-(mid * alert.multiplier), multiplier=alert.multiplier)
            if crossed is not None:
                status, threshold = crossed
                block["status"], block["status_at"] = status, mark.market_time.isoformat()
                block["crossing"] = {
                    "status": status, "at": mark.market_time.isoformat(), "cutoff": cutoff.isoformat(),
                    "mark": _shown(mid), "bid": _shown(mark.bid), "ask": _shown(mark.ask),
                    "threshold": _shown(threshold),
                    "minutes_after_trigger": round((mark.market_time - alert.triggered_at).total_seconds() / 60, 1),
                }
    else:
        block["marks_missing"] = int(block["marks_missing"] or 0) + 1
    if cutoff >= alert.exit_deadline:
        if block["status"] == MONITORING:
            block["status"], block["status_at"] = EXPIRED, alert.exit_deadline.isoformat()
            block["expired"] = {"at": alert.exit_deadline.isoformat(), "cutoff": cutoff.isoformat(),
                                "reason": alert.deadline_reason, "last_mark": block["last_mark"]}
        block["tracking"], block["closed_at"] = CLOSED, cutoff.isoformat()
    return block


def refreshed_current_mark(alert: ManagedAlert, mark: WindowMark, previous: Mapping | None, *,
                           cutoff: datetime) -> dict:
    """The alert's `current_mark` from this window's mark, in the shape the projection seals
    (`advanced_options_projection._sealed_current_mark`): package convention of options/outcomes.py (gross P/L = entry
    net premium - exit net premium); the estimated cost is the stored mark's (the valuation policy's commission, which
    does not depend on the price), so net P/L stays comparable."""
    exit_net = -(mark.mid * alert.multiplier)
    gross = alert.entry_net_premium - exit_net
    previous = previous if isinstance(previous, Mapping) else {}
    cost = _number(previous.get("estimated_cost")) if previous.get("status") not in (None, "UNAVAILABLE") else None
    observed = mark.observed_time or mark.market_time
    net = None if cost is None else gross - cost
    return {
        "status": "FRESH",
        "reason": None,
        "market_time": mark.market_time.isoformat(),
        "observed_time": observed.isoformat(),
        "oldest_leg_market_time": mark.market_time.isoformat(),
        "age_seconds": max(0, int((cutoff - observed).total_seconds())),
        "signed_package_mark": str(exit_net),
        "package_price": str(abs(exit_net)),
        "gross_pnl": str(gross),
        "price_return": str(gross / alert.capital_at_risk),
        "estimated_cost": None if cost is None else str(cost),
        "net_pnl": None if net is None else str(net),
        "net_return": None if net is None else str(net / alert.capital_at_risk),
        "basis": "F0DTE_MANAGEMENT_WINDOW_MARK",
        "mark_source": "WINDOW_CUTOFF_NBBO_MIDPOINT",
        "price_return_basis": "GROSS_PNL_OVER_CAPITAL_AT_RISK",
        "net_return_basis": "UNAVAILABLE" if cost is None else "STORED_COMMISSION_ESTIMATE",
        "valuation_policy_sha256": previous.get("valuation_policy_sha256"),
        "source_snapshot_ids": [],
        "after_exit_deadline": mark.market_time > alert.exit_deadline,
        "slippage": "UNAVAILABLE",
        "execution_permission": False,
    }


# --- the window's marks (kept in memory; RECORD / ON only) -----------------------------------------------------------------

_MARKS: dict[str, dict[int, WindowMark]] = {}
_MARKS_LOCK = threading.Lock()


def remember_f0dte_management_marks(cutoff: datetime, marks: Sequence) -> None:
    """The window's cutoff marks (`RealtimeQuoteEvidence` rows: instrument_id, bid, ask, market_time, observed_time),
    kept for this cutoff's management step. OFF: returns at once (nothing kept). Never raises."""
    try:
        if f0dte_management_mode() is F0DTEManagementMode.OFF:
            return
        kept: dict[int, WindowMark] = {}
        for row in marks or ():
            try:
                kept[int(row.instrument_id)] = WindowMark(
                    bid=Decimal(str(row.bid)), ask=Decimal(str(row.ask)), market_time=_moment(row.market_time),
                    observed_time=_moment(getattr(row, "observed_time", None)))
            except (AttributeError, TypeError, ValueError, ArithmeticError):
                continue
        with _MARKS_LOCK:
            _MARKS[cutoff.isoformat()] = kept
            for key in sorted(_MARKS)[:-_KEPT_CUTOFFS]:
                _MARKS.pop(key, None)
    except Exception:  # noqa: BLE001 - never fails the window
        return


def _window_marks(cutoff: datetime) -> dict[int, WindowMark] | None:
    with _MARKS_LOCK:
        return _MARKS.get(cutoff.isoformat())


# RECORD's memory (ON reads the stored block first): alert id -> block, reset each session.
_BLOCKS: dict[str, dict] = {}
_BLOCKS_SESSION: list = [None]


@lru_cache(maxsize=1)
def _calendar():
    from options.calendar import OptionExchangeCalendar

    return OptionExchangeCalendar()


@lru_cache(maxsize=8)
def _close(day: date) -> datetime | None:
    try:
        return _calendar().session_close(day)
    except Exception:  # noqa: BLE001 - not a session (or no calendar): that bound is not used
        return None


def managed_alert(alert_id: str, projection: Mapping, *, session_close: datetime | None,
                  expiry_close: datetime | None = None) -> ManagedAlert | str:
    """The alert's rule inputs, or why it cannot be followed (a reason string)."""
    management = projection.get("management_policy")
    if not isinstance(management, Mapping) or management.get("policy_version") != F0DTE_MANAGEMENT_POLICY_VERSION:
        return "NO_MANAGEMENT_POLICY"
    if management.get("mark_basis") not in (None, "NBBO_MIDPOINT"):
        return "MARK_BASIS_UNSUPPORTED"
    observation = projection.get("observation") if isinstance(projection.get("observation"), Mapping) else {}
    package = projection.get("original_package") if isinstance(projection.get("original_package"), Mapping) else {}
    legs = package.get("legs") or ()
    if len(legs) != 1 or not isinstance(legs[0], Mapping):
        return "NOT_A_SINGLE_LEG_PACKAGE"
    leg = legs[0]
    try:
        instrument_id = int(observation["instrument_id"])
        triggered = _moment(projection["triggered_at"])
        entry = _number(package["net_premium"])
        capital = _number(package["capital_at_risk"])
        multiplier = int(leg["multiplier"])
        hold = int(management["maximum_hold_seconds"])
        before_close = int(management["exit_before_close_minutes"])
        fractions = (Decimal(str(management["stop_loss_fraction"])), Decimal(str(management["take_profit_fraction"])))
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return "MANAGEMENT_INPUTS_INCOMPLETE"
    if not (Decimal(0) < fractions[0] < Decimal(1) and fractions[1] > 0):
        return "MANAGEMENT_INPUTS_INCOMPLETE"
    if triggered is None or entry is None or capital is None or entry >= 0 or capital <= 0 or multiplier <= 0:
        return "MANAGEMENT_INPUTS_INCOMPLETE"
    if str(leg.get("side")) != "BUY":
        return "NOT_A_LONG_OPTION"
    bounds = [(triggered + timedelta(seconds=hold), "MAXIMUM_HOLD")]
    if session_close is not None:
        bounds.append((session_close - timedelta(minutes=before_close), "BEFORE_CLOSE"))
    if expiry_close is not None:
        bounds.append((expiry_close, "CONTRACT_EXPIRY"))
    stored = _moment(projection.get("exit_deadline"))
    if stored is not None:
        bounds.append((stored, "STORED_EXIT_DEADLINE"))
    deadline = min(moment for moment, _label in bounds)
    # Equal bounds name the rule rather than the copy stored on the alert.
    reason = next(label for moment, label in bounds if moment == deadline)
    return ManagedAlert(
        alert_id=alert_id, contract_ticker=str(leg.get("contract_ticker") or observation.get("contract_ticker")),
        underlyer=str(projection.get("underlyer") or ""), instrument_id=instrument_id, triggered_at=triggered,
        entry_net_premium=entry, capital_at_risk=capital, multiplier=multiplier, management=dict(management),
        exit_deadline=deadline, deadline_reason=reason)


# --- the window's step ------------------------------------------------------------------------------------------------------

_ALERTS_SQL = (
    "SELECT alert_id::text AS alert_id,projection FROM rt.alert_current WHERE cohort_id=%s AND alert_kind='OPTION' "
    "AND as_of>=%s AND as_of<%s AND projection_schema=%s AND projection->>'session_date'=%s "
    "AND projection->>'detector_id'=%s ORDER BY alert_id"
)
_ALERTS_FOR_UPDATE_SQL = _ALERTS_SQL + " FOR UPDATE"
_UPDATE_SQL = (
    "UPDATE rt.alert_current SET projection_sha256=%s,projection=%s,updated_at=clock_timestamp() WHERE alert_id=%s"
)


def _records(cursor) -> list[dict]:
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


def _comparable(block: Mapping | None) -> str:
    return canonical_json(dict(block or {}))


def apply_f0dte_management_cursor(cursor, *, cohort_id, session_date, cutoff: datetime,
                                  marks: Mapping[int, WindowMark] | None = None) -> int:
    """The window's step, in the projection transaction after the session alert write. OFF: returns at once (no SQL,
    no line). `marks`: this window's marks by instrument id (default: the ones the window kept for this cutoff).
    Returns the number of alerts written (ON). Never raises."""
    try:
        mode = f0dte_management_mode()
    except ValueError:
        return 0  # the window service already refused to start with an invalid value
    if mode is F0DTEManagementMode.OFF:
        return 0
    started = time.monotonic()
    written = 0
    try:
        session = session_date if isinstance(session_date, date) else date.fromisoformat(str(session_date))
        if _BLOCKS_SESSION[0] != session:
            _BLOCKS.clear()
            _BLOCKS_SESSION[0] = session
        window_marks = _window_marks(cutoff) if marks is None else dict(marks)
        day_start = datetime.combine(session, day_time(0), timezone.utc)
        session_close = _close(session)
        cursor.execute("SAVEPOINT f0dte_management")
        try:
            cursor.execute(_ALERTS_FOR_UPDATE_SQL if mode is F0DTEManagementMode.ON else _ALERTS_SQL,
                           (str(cohort_id), day_start, day_start + timedelta(days=1), SESSION_ALERT_SCHEMA,
                            session.isoformat(), F0DTE_DETECTOR_ID))
            alerts = [(row["alert_id"], dict(_json(row["projection"]))) for row in _records(cursor)]
            rows, statuses, changes, skipped, windows = [], Counter(), Counter(), Counter(), Counter()
            for alert_id, projection in alerts:
                package = projection.get("original_package") if isinstance(
                    projection.get("original_package"), Mapping) else {}
                expiry = package.get("expiration_date")
                try:
                    expiry_close = None if not expiry else _close(date.fromisoformat(str(expiry)[:10]))
                except ValueError:
                    expiry_close = None
                alert = managed_alert(alert_id, projection, session_close=session_close, expiry_close=expiry_close)
                if isinstance(alert, str):
                    skipped[alert] += 1
                    continue
                if alert.triggered_at > cutoff:  # a later window's alert (a rerun of an older window): not yet
                    skipped["TRIGGERED_AFTER_THE_CUTOFF"] += 1
                    continue
                stored = projection.get(FOLLOW_KEY) if isinstance(projection.get(FOLLOW_KEY), Mapping) else None
                previous = stored if stored is not None else _BLOCKS.get(alert_id)
                mark = None if window_marks is None else window_marks.get(alert.instrument_id)
                block = follow_management(alert, previous, mark, cutoff=cutoff)
                _BLOCKS[alert_id] = block
                statuses[block["status"]] += 1
                unchanged = previous is not None and _comparable(block) == _comparable(previous)
                if not unchanged:
                    windows[block.get("window") or "UNCHANGED"] += 1
                status_changed = block["status"] != (previous or {}).get("status", MONITORING)
                if status_changed:
                    changes[block["status"]] += 1
                # This window's mark was checked (a block returned unchanged from an earlier cutoff is not).
                fresh_mark = (mark is not None and block.get("window") == "MARK_CHECKED"
                              and block.get("checked_cutoff") == cutoff.isoformat())
                if mode is F0DTEManagementMode.ON and (
                        _comparable(block) != _comparable(stored)
                        or projection.get("management_status") != block["status"]):
                    projection[FOLLOW_KEY] = block
                    projection["management_status"] = block["status"]
                    if fresh_mark:
                        projection["current_mark"] = refreshed_current_mark(
                            alert, mark, projection.get("current_mark"), cutoff=cutoff)
                    cursor.execute(_UPDATE_SQL, (canonical_sha256(projection), canonical_json(projection), alert_id))
                    written += 1
                last = block.get("last_mark") or {}
                rows.append({
                    "alert_id": alert_id, "contract": alert.contract_ticker.removeprefix("O:"),
                    "underlyer": alert.underlyer, "triggered_at": alert.triggered_at.isoformat(),
                    "status": block["status"], "status_at": block["status_at"],
                    "status_changed": status_changed,
                    "tracking": block["tracking"], "window": None if unchanged else block.get("window"),
                    "entry": block["entry"], "stop": block["stop"], "target": block["target"],
                    "exit_deadline": block["exit_deadline"], "mark": last.get("mid"),
                    "mark_time": last.get("market_time"), "return_mid": last.get("return_mid"),
                    "marks_checked": block["marks_checked"], "marks_missing": block["marks_missing"],
                })
            cursor.execute("RELEASE SAVEPOINT f0dte_management")
        except Exception:
            cursor.execute("ROLLBACK TO SAVEPOINT f0dte_management")
            cursor.execute("RELEASE SAVEPOINT f0dte_management")
            raise
        document = {
            "contract": RECORD_CONTRACT, "mode": mode.value, "applied": mode is F0DTEManagementMode.ON,
            "status": "OK", "cutoff": cutoff.isoformat(), "policy": F0DTE_MANAGEMENT_POLICY_DOCUMENT["version"],
            "policy_sha256": F0DTE_MANAGEMENT_POLICY_SHA256,
            "marks": None if window_marks is None else len(window_marks),
            "marks_state": "KEPT" if window_marks is not None else "NOT_KEPT_FOR_THIS_CUTOFF",
            "counts": {"f0dte_alerts": len(alerts), "followed": len(rows), "written": written,
                       "by_status": dict(sorted(statuses.items())), "status_changes": dict(sorted(changes.items())),
                       "windows": dict(sorted(windows.items())), "skipped": dict(sorted(skipped.items())),
                       "open": sum(1 for row in rows if row["tracking"] == OPEN)},
            "read_ms": int((time.monotonic() - started) * 1000),
            "alerts": sorted(rows, key=lambda row: (row["tracking"] != OPEN, not row["status_changed"],
                                                    row["triggered_at"], row["alert_id"]))[:_LISTED],
            "lists_truncated": len(rows) > _LISTED,
            "execution_permission": False,
        }
        while document["alerts"] and len(json.dumps(document, sort_keys=True, default=str)) > LINE_BYTE_LIMIT:
            document["alerts"] = document["alerts"][:-1]
            document["lists_truncated"] = True
        _print_line(F0DTE_MANAGEMENT_RECORD_EVENT, document)
        return written
    except Exception as error:  # noqa: BLE001 - the management step never fails the window
        try:
            _print_line(F0DTE_MANAGEMENT_RECORD_FAILED_EVENT, {
                "contract": RECORD_CONTRACT, "mode": mode.value, "status": "RECORD_FAILED", "cutoff": str(cutoff),
                "policy_sha256": F0DTE_MANAGEMENT_POLICY_SHA256, "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass
        return 0


__all__ = [
    "CLOSED", "EXPIRED", "F0DTEManagementMode", "F0DTE_MANAGEMENT_POLICY_DOCUMENT", "F0DTE_MANAGEMENT_POLICY_SHA256",
    "F0DTE_MANAGEMENT_RECORD_EVENT", "F0DTE_MANAGEMENT_RECORD_FAILED_EVENT", "F0DTE_MANAGEMENT_SETTING", "FOLLOW_KEY",
    "MANAGEMENT_STATUSES", "MONITORING", "ManagedAlert", "OPEN", "STOP_LOSS_HIT", "TARGET_MET", "WindowMark",
    "apply_f0dte_management_cursor", "f0dte_management_mode", "follow_management", "managed_alert", "mark_use",
    "prepare_f0dte_management", "refreshed_current_mark", "remember_f0dte_management_marks",
]
