"""G106 RB5 (Nov 25 2026): contract activity as an OS participation input, in the Options window role.
Design: docs/g106/G106_REST_BREADTH_DESIGN_20261124.md.

OS participation v2 confirms a live stock signal on a contract of its underlying and type whose day volume is at least
3 x its open interest, with a print in the last 30 minutes. Until now its only input was the stream's individually
stored prints, so a contract whose trades are not streamed, or whose prints are below the storage floors, could not
confirm (Nov 24: 288 of 296 OS2 signals with candidates failed on the ratio; all 8 confirmations came from contracts
the stream no longer printed). The Options scheduler now writes contract activity rows for such contracts
(`options_rest_trades`, `rt.option_contract_activity`); this module turns them into the same `ContractParticipation`
rows the evaluation already takes.

What an activity row contributes
- `latest_print_at` = the newest eligible REST trade; `day_volume` = the chain snapshot's day volume (state SNAPSHOT
  only); `open_interest` = the chain's.
- It is direction-free: its 30-minute volume counts as unclassified, its ask and bid volume and premium are zero. So it
  can satisfy the participation ratio and the recency, never the ask-side alternative or FLOW20.
- A contract the stream also printed keeps the stream row's side volumes; the activity row replaces only the time,
  day volume and open interest, and only when its trade is newer than the stream's newest stored print.
- An alert needs a cutoff mark, which only bound contracts can have (their quotes are streamed). So the lanes
  evaluate on the stream rows plus the activity rows of BOUND contracts only. A broad contract outside the bound
  set is never given to the lanes: it could not be packaged, and with the expression refill ON its high ratio
  would use up the refill's tries ahead of a bound contract that can be.
- THE LIMIT, recorded every window: each live signal is also evaluated with the broad rows included. A signal that
  the lanes do not confirm but a broad contract would is listed under `needs_stream_promotion` (the contract, its
  ratio, its last trade age) and counted. Nothing acts on it: turning it into an alert needs the contract's quotes
  on the stream within the session, which the gateway cannot do yet (it subscribes once at connect; G106 RB6).

What a window may see (reproducible)
- Before its first assembly the window role SELECTS the batches: those visible then whose `committed_at` is at least
  5 seconds before the cutoff. The exact batch ids are stored once in `rt.option_activity_selections` (key: session,
  cohort, cutoff; an empty selection is stored too). `committed_at` is the scheduler's clock, not the database commit
  time, so a time rule alone is not reproducible: a batch still committing would be invisible to the first assembly
  and visible to a replay. Every assembly of the window, in any process, and every replay read the stored ids.
- No stored selection (the write failed, or the relation is missing): status NOT_PINNED and the activity is unused.
- The newest selected batch must have fetched within 15 minutes of the cutoff; otherwise the activity is STALE and
  unused. Both follow from the stored row, so they are the same on every read.
- ON: the selected batch ids' hash joins the lane's input identity.

`REALTIME_V3_OS_ACTIVITY_INPUT`, read by the window role (it only acts when REALTIME_V3_OS_PARTICIPATION is RECORD/ON):
| OFF (default, unset, blank) | nothing: no read, no line, the lanes exactly as before |
| RECORD | the read and, per live signal, the outcome with and without activity on one `OS_ACTIVITY_INPUT_RECORD` line
           per window; the lanes exactly as before |
| ON | the lanes evaluate on the merged rows; the same line. A read that fails or is stale leaves the lanes on the
       stream rows alone (today's behaviour) with the reason on the line; it never blocks a lane |
Anything else stops the window service at start.
"""
from __future__ import annotations

import json
import os
import sys
import time
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Callable, Mapping

from .contracts import canonical_sha256

OS_ACTIVITY_INPUT_SETTING = "REALTIME_V3_OS_ACTIVITY_INPUT"
OS_ACTIVITY_INPUT_SETTING_EVENT = "OS_ACTIVITY_INPUT_SETTING"
OS_ACTIVITY_INPUT_RECORD_EVENT = "OS_ACTIVITY_INPUT_RECORD"
VERSION = "os-activity-input-v2"
CONSUMER = "OS_ACTIVITY_INPUT"
PIN_TIMEOUT_MS = 3_000
READ_TIMEOUT_MS = 3_000
LINE_BYTE_LIMIT = 15_000
LISTED = 30

POLICY: dict[str, object] = {
    "version": VERSION,
    "freeze_margin_seconds": 5,
    "maximum_batch_age_seconds": 900,
    "selection": "the batch ids chosen at the window's first assembly, stored in rt.option_activity_selections and "
                 "read back by every later assembly and replay; no stored selection = unused",
    "row": {
        "latest_print_at": "newest eligible REST trade at or before the cutoff",
        "day_volume": "chain snapshot day volume, state SNAPSHOT only",
        "open_interest": "chain snapshot open interest",
        "side": "30-minute REST volume counts as unclassified; ask and bid volume and premium are zero",
    },
    "merge": "a stream row keeps its side volumes; the activity row's time, day volume and open interest replace the "
             "stream row's only when the activity trade is newer",
    "unavailable": "STALE or failed read: the stream rows alone, the reason on the line",
}
POLICY_SHA256 = canonical_sha256(POLICY)
_MARGIN = timedelta(seconds=int(POLICY["freeze_margin_seconds"]))
_MAXIMUM_AGE = timedelta(seconds=int(POLICY["maximum_batch_age_seconds"]))

_SELECTION_SQL = (
    "SELECT batch_ids::text[] AS batch_ids,newest_sequence,newest_fetch_to,freeze_at,selected_at "
    "FROM rt.option_activity_selections WHERE session_date=%s AND cohort_id=%s AND cutoff=%s AND consumer=%s"
)
# The selection: every batch visible now with committed_at at or before the freeze time. ON CONFLICT DO NOTHING: when
# two processes select for one window, the first stored row is the window's selection for both.
_PIN_SQL = (
    "INSERT INTO rt.option_activity_selections (session_date,cohort_id,cutoff,consumer,batch_ids,newest_sequence,"
    "newest_fetch_to,freeze_at,policy_sha256,selected_at) "
    "SELECT %(session)s,%(cohort)s,%(cutoff)s,%(consumer)s,"
    "coalesce(array_agg(batch_id ORDER BY batch_sequence),ARRAY[]::uuid[]),max(batch_sequence),"
    "(array_agg(fetch_to ORDER BY batch_sequence DESC))[1],%(freeze)s,%(policy)s,clock_timestamp() "
    "FROM rt.option_rest_trade_batches WHERE session_date=%(session)s AND committed_at<=%(freeze)s "
    "ON CONFLICT (session_date,cohort_id,cutoff,consumer) DO NOTHING"
)
_ROWS_SQL = (
    "SELECT DISTINCT ON (activity.contract_ticker) activity.contract_ticker,activity.underlying,"
    "activity.contract_type,activity.batch_sequence,activity.coverage_state,activity.latest_trade_at,"
    "activity.window_30m_volume,activity.window_30m_premium,activity.day_volume,activity.day_volume_state,"
    "activity.open_interest,activity.sources,activity.capabilities "
    "FROM rt.option_contract_activity AS activity "
    "WHERE activity.session_date=%s AND activity.batch_id=ANY(%s::uuid[]) AND activity.underlying=ANY(%s) "
    "ORDER BY activity.contract_ticker,activity.batch_sequence DESC"
)
_ROW_COLUMNS = ("contract_ticker", "underlying", "contract_type", "batch_sequence", "coverage_state",
                "latest_trade_at", "window_30m_volume", "window_30m_premium", "day_volume", "day_volume_state",
                "open_interest", "sources", "capabilities")


class OSActivityInputMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def os_activity_input_mode(environ: Mapping[str, str] | None = None) -> OSActivityInputMode:
    """`REALTIME_V3_OS_ACTIVITY_INPUT`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    raw = (os.environ if environ is None else environ).get(OS_ACTIVITY_INPUT_SETTING)
    value = (raw or "").strip().upper() or OSActivityInputMode.OFF.value
    try:
        return OSActivityInputMode(value)
    except ValueError:
        raise ValueError(f"{OS_ACTIVITY_INPUT_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def _emit(event: str, document: Mapping[str, object]) -> None:
    text = json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))
    if len(event) + 1 + len(text.encode("utf-8")) > LINE_BYTE_LIMIT:
        trimmed = {key: value for key, value in document.items()
                   if key not in ("signals", "needs_stream_promotion")}
        trimmed["truncated"] = True
        text = json.dumps(trimmed, sort_keys=True, default=str, separators=(",", ":"))
    print(f"{event} {text}", file=sys.stderr, flush=True)


def log_os_activity_input_setting(mode: OSActivityInputMode, emit: Callable = _emit) -> None:
    if mode is not OSActivityInputMode.OFF:
        emit(OS_ACTIVITY_INPUT_SETTING_EVENT, {"mode": mode.value, "setting": OS_ACTIVITY_INPUT_SETTING,
                                               "version": VERSION, "policy": POLICY, "policy_sha256": POLICY_SHA256})


# ---- the read ---------------------------------------------------------------------------------------------------------

@dataclass(slots=True)
class ActivityRead:
    status: str = "OK"
    rows: dict = field(default_factory=dict)        # contract ticker -> plain activity row
    manifest: dict = field(default_factory=dict)
    error: str | None = None
    ms: float = 0.0

    @property
    def usable(self) -> bool:
        return self.status == "OK"

    @property
    def identity(self) -> tuple:
        return ("OS_ACTIVITY_INPUT", POLICY_SHA256, self.manifest.get("sha256"))


def _first(row, name, index):
    return row[name] if isinstance(row, Mapping) else row[index]


def pin_activity_selection(provider, *, session_date, cohort_id, cutoff: datetime,
                           environ: Mapping[str, str] | None = None) -> str:
    """Store the window's batch selection once, in its own short transaction, before the window's first read-only
    assembly. OFF: nothing. A window that already has a selection keeps it. Never raises: without a stored selection
    the read reports NOT_PINNED and the activity is unused. Returns what happened (for tests and the record)."""
    try:
        if os_activity_input_mode(environ) is OSActivityInputMode.OFF:
            return "OFF"
    except ValueError:
        return "OFF"
    try:
        from .database_access_v2 import APP_ROLE

        with provider.transaction(APP_ROLE) as unit:
            cursor = unit.cursor
            cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{PIN_TIMEOUT_MS}ms",))
            cursor.fetchone()
            cursor.execute(_SELECTION_SQL, (session_date, str(cohort_id), cutoff, CONSUMER))
            if cursor.fetchone() is not None:
                return "KEPT"
            cursor.execute(_PIN_SQL, {"session": session_date, "cohort": str(cohort_id), "cutoff": cutoff,
                                      "consumer": CONSUMER, "freeze": cutoff - _MARGIN, "policy": POLICY_SHA256})
            return "PINNED" if cursor.rowcount else "KEPT"
    except Exception as error:  # noqa: BLE001 - the selection never fails a window
        _PIN_FAILURE.update(key=(str(cohort_id), cutoff.isoformat()),
                            error=f"{type(error).__name__}: {str(error).splitlines()[0] if str(error) else ''}"[:160])
        return f"FAILED:{type(error).__name__}"


_PIN_FAILURE: dict = {"key": None, "error": None}


def pin_window_selection(provider, plan, environ: Mapping[str, str] | None = None) -> str:
    """`pin_activity_selection` for a native input plan (the loader calls it before each assembly)."""
    try:
        return pin_activity_selection(provider, session_date=plan.control_plane.session_date,
                                      cohort_id=plan.control_plane.cohort_id, cutoff=plan.cutoff, environ=environ)
    except Exception as error:  # noqa: BLE001
        return f"FAILED:{type(error).__name__}"


def read_activity_cursor(cursor, *, session_date, cutoff: datetime, underlyings, cohort_id=None) -> ActivityRead:
    """The activity rows of the window's STORED batch selection, for these underlyings, in a savepoint under its own
    statement timeout (restored). No stored selection: NOT_PINNED. Never raises: a failure is a status."""
    started = time.perf_counter()
    read = ActivityRead()
    freeze = cutoff - _MARGIN
    try:
        cursor.execute("SAVEPOINT os_activity_input")
    except Exception as error:  # noqa: BLE001
        read.status, read.error = f"READ_FAILED:{type(error).__name__}", str(error)[:160]
        return read
    try:
        cursor.execute("SHOW statement_timeout")
        row = cursor.fetchone()
        previous = next(iter(row.values())) if isinstance(row, Mapping) else row[0]
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{READ_TIMEOUT_MS}ms",))
        cursor.fetchone()
        cursor.execute(_SELECTION_SQL, (session_date, None if cohort_id is None else str(cohort_id), cutoff,
                                        CONSUMER))
        head = cursor.fetchone()
        pinned = head is not None
        ids = [str(value) for value in (_first(head, "batch_ids", 0) or ())] if pinned else []
        batches = len(ids)
        newest = _first(head, "newest_sequence", 1) if pinned else None
        fetched_to = _first(head, "newest_fetch_to", 2) if pinned else None
        selected_at = _first(head, "selected_at", 4) if pinned else None
        fetched = []
        if batches and fetched_to is not None and cutoff - fetched_to <= _MAXIMUM_AGE:
            cursor.execute(_ROWS_SQL, (session_date, ids, sorted(underlyings)))
            fetched = cursor.fetchall()
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(previous),))
        cursor.fetchone()
        cursor.execute("RELEASE SAVEPOINT os_activity_input")
    except Exception as error:  # noqa: BLE001 - a failed read is a status on the line, never a failed window
        try:
            cursor.execute("ROLLBACK TO SAVEPOINT os_activity_input")
            cursor.execute("RELEASE SAVEPOINT os_activity_input")
        except Exception:  # noqa: BLE001
            pass
        read.status = f"READ_FAILED:{type(error).__name__}"
        read.error = str(error).splitlines()[0][:160] if str(error) else None
        read.ms = round((time.perf_counter() - started) * 1000, 1)
        return read
    read.manifest = {
        "batches": batches, "newest_sequence": newest,
        "newest_fetch_to": None if fetched_to is None else fetched_to.isoformat(),
        "freeze_at": freeze.isoformat(), "pinned": pinned,
        "selected_at": None if selected_at is None else selected_at.isoformat(),
        # The stored selection names the set: the hash is over the exact batch ids.
        "sha256": canonical_sha256({"session_date": session_date, "batch_ids": ids}),
    }
    if not pinned:
        read.status = "NOT_PINNED"
        if _PIN_FAILURE["key"] == (str(cohort_id), cutoff.isoformat()):
            read.error = _PIN_FAILURE["error"]
    elif not batches:
        read.status = "NO_BATCH"
    elif fetched_to is None or cutoff - fetched_to > _MAXIMUM_AGE:
        read.status = "STALE"
    for raw in fetched:
        values = dict(raw) if isinstance(raw, Mapping) else dict(zip(_ROW_COLUMNS, raw))
        read.rows[str(values["contract_ticker"])] = values
    read.ms = round((time.perf_counter() - started) * 1000, 1)
    return read


# ---- rows and the merge (pure) ----------------------------------------------------------------------------------------

def participation_from_activity(row: Mapping, cutoff: datetime):
    """An activity row as a `ContractParticipation`, or (None, reason) when it cannot stand as one."""
    from .advanced_options_os_participation import ContractParticipation

    latest = row.get("latest_trade_at")
    if latest is None:
        return None, "NO_TRADE"
    if latest > cutoff:
        return None, "TRADE_AFTER_CUTOFF"
    if row.get("day_volume_state") != "SNAPSHOT" or row.get("day_volume") is None:
        return None, "DAY_VOLUME_UNKNOWN"
    kind = str(row.get("contract_type") or "").lower()
    if kind not in ("call", "put"):
        return None, "TYPE_UNKNOWN"
    volume = int(row.get("window_30m_volume") or 0)
    premium = Decimal(str(row.get("window_30m_premium") or 0))
    open_interest = row.get("open_interest")
    return ContractParticipation(
        contract_ticker=str(row["contract_ticker"]), underlyer=str(row["underlying"]),
        call_put="C" if kind == "call" else "P", latest_print_at=latest, day_volume=int(row["day_volume"]),
        open_interest=None if open_interest is None else int(open_interest),
        flow_volume=volume, ask_volume=0, bid_volume=0, inside_volume=0, complex_volume=0,
        unclassified_volume=volume, flow_premium=premium, ask_premium=Decimal(0), bid_premium=Decimal(0),
    ), None


def merge_participation(stream: Mapping[str, object], activity_rows: Mapping[str, Mapping], cutoff: datetime
                        ) -> tuple[dict, dict[str, str], dict[str, int]]:
    """(merged rows, how each changed contract was merged, why activity rows were left out)."""
    merged = dict(stream)
    how: dict[str, str] = {}
    skipped: dict[str, int] = {}
    for ticker, row in sorted(activity_rows.items()):
        built, reason = participation_from_activity(row, cutoff)
        if built is None:
            skipped[reason] = skipped.get(reason, 0) + 1
            continue
        known = stream.get(ticker)
        if known is None:
            merged[ticker], how[ticker] = built, "ACTIVITY"
        elif built.latest_print_at > known.latest_print_at:
            # The stream's stored prints keep their side evidence; the newer time, day volume and open interest are
            # the activity row's.
            merged[ticker] = replace(
                known, latest_print_at=built.latest_print_at, day_volume=built.day_volume,
                open_interest=built.open_interest if built.open_interest is not None else known.open_interest)
            how[ticker] = "STREAM_REFRESHED"
        else:
            skipped["STREAM_NEWER"] = skipped.get("STREAM_NEWER", 0) + 1
    return merged, how, skipped


# ---- the window's state and the hook ----------------------------------------------------------------------------------

_WINDOW: dict = {"key": None, "read": None, "document": None}


def _window_read(cursor, plan, underlyings) -> ActivityRead:
    key = (str(plan.control_plane.cohort_id), plan.cutoff.isoformat(), tuple(sorted(underlyings)))
    if _WINDOW["key"] != key:
        _WINDOW.update(key=key, read=read_activity_cursor(
            cursor, session_date=plan.control_plane.session_date, cutoff=plan.cutoff, underlyings=underlyings,
            cohort_id=plan.control_plane.cohort_id),
            document=None)
    return _WINDOW["read"]


def apply_os_activity_input(cursor, plan, participation: Mapping[str, object], signals: Mapping[str, list], *,
                            evaluate: Callable[[object, Mapping[str, object]], object],
                            is_bound: Callable[[str], bool] = lambda ticker: True,
                            environ: Mapping[str, str] | None = None):
    """The hook in the OS participation assembly. Returns (the rows the lanes evaluate on, the identity to add or None).
    OFF: (participation, None) and nothing else. RECORD: (participation, None) after the read and the comparison.
    ON: (merged, identity) when the activity is usable, else (participation, None). `evaluate(signal_view, rows)` is the
    lane's own evaluation; it is run with and without activity for the record. `is_bound(ticker)`: the contract is in
    the window's bound set (it can have a cutoff mark); only such activity rows reach the lanes, the others are
    evaluated for the `needs_stream_promotion` record alone. Never raises."""
    try:
        mode = os_activity_input_mode(environ)
    except ValueError:
        return participation, None  # the window service refused an invalid value at start
    if mode is OSActivityInputMode.OFF:
        return participation, None
    try:
        live = [pair for detector in sorted(signals) for pair in signals[detector]]
        underlyings = sorted({signal.underlyer for signal, _first_window in live})
        if not underlyings:
            _WINDOW.update(key=(str(plan.control_plane.cohort_id), plan.cutoff.isoformat(), ()), read=None,
                           document={"mode": mode.value, "status": "NO_LIVE_SIGNAL", "applied": False})
            return participation, None
        read = _window_read(cursor, plan, underlyings)
        bound_rows = {ticker: row for ticker, row in read.rows.items() if is_bound(ticker)}
        merged, how, skipped = (merge_participation(participation, bound_rows, plan.cutoff) if read.usable
                                else (dict(participation), {}, {}))
        # With the broad rows as well: for the record of what only a stream promotion could turn into an alert.
        everything, how_all, _skipped_all = (merge_participation(participation, read.rows, plan.cutoff)
                                             if read.usable and len(bound_rows) != len(read.rows)
                                             else (merged, how, {}))
        applied = mode is OSActivityInputMode.ON and read.usable
        compared, gained, changed, promotion, promotion_count = [], 0, 0, [], 0
        from .advanced_options_os_participation import signal_view

        for signal, first_window in live:
            view = signal_view(signal, first_window)
            before, after = evaluate(view, participation), evaluate(view, merged)
            if everything is not merged and not after.confirmed:
                broad = evaluate(view, everything)
                best = broad.best or {}
                if broad.confirmed or (not broad.reasons and best.get("contract")):
                    promotion_count += 1
                    if len(promotion) < LISTED:
                        promotion.append({
                            "detector": signal.detector_id, "underlyer": signal.underlyer,
                            "direction": int(signal.direction), "signal_id": str(signal.signal_id),
                            "contract": best.get("contract"), "ratio": best.get("ratio"),
                            "open_interest": best.get("open_interest"), "day_volume": best.get("day_volume"),
                            "last_trade_age_s": best.get("last_print_age_s"),
                            "lane_reasons": list(after.reasons), "reason": "NOT_BOUND_NO_CUTOFF_MARK",
                        })
            if before.confirmed_contract != after.confirmed_contract:
                changed += 1
                gained += int(after.confirmed and not before.confirmed)
            if len(compared) < LISTED and (before.confirmed_contract != after.confirmed_contract
                                           or before.candidates != after.candidates):
                compared.append({
                    "detector": signal.detector_id, "underlyer": signal.underlyer, "direction": int(signal.direction),
                    "signal_id": str(signal.signal_id),
                    "stream": {"contract": before.confirmed_contract, "candidates": before.candidates,
                               "reasons": list(before.reasons), "packageable": before.packageable},
                    "merged": {"contract": after.confirmed_contract, "candidates": after.candidates,
                               "reasons": list(after.reasons), "packageable": after.packageable,
                               "how": how.get(after.confirmed_contract or "")},
                })
        _WINDOW["document"] = {
            "mode": mode.value, "status": read.status, "applied": applied, "version": VERSION,
            "policy_sha256": POLICY_SHA256, "manifest": read.manifest, "read_ms": read.ms, "error": read.error,
            "underlyings": underlyings, "live_signals": len(live), "activity_rows": len(read.rows),
            "activity_rows_bound": len(bound_rows), "activity_rows_not_bound": len(read.rows) - len(bound_rows),
            "stream_rows": len(participation),
            "merged": {"activity_only": sum(1 for value in how.values() if value == "ACTIVITY"),
                       "stream_refreshed": sum(1 for value in how.values() if value == "STREAM_REFRESHED")},
            "skipped": dict(sorted(skipped.items())),
            "signals_changed": changed, "confirmations_gained": gained, "signals": compared,
            # The recorded limit: confirmed only by a contract outside the bound set; no alert without its quotes
            # on the stream.
            "needs_stream_promotion_count": promotion_count, "needs_stream_promotion": promotion,
        }
        return (merged, read.identity) if applied else (participation, None)
    except Exception as error:  # noqa: BLE001 - the activity input never fails an assembly
        _WINDOW["document"] = {"mode": mode.value, "status": f"FAILED:{type(error).__name__}", "applied": False,
                               "error": str(error)[:200]}
        return participation, None


def record_os_activity_input(*, cutoff: datetime, window_id: str | None = None,
                             environ: Mapping[str, str] | None = None, emit: Callable = _emit) -> dict | None:
    """After the window's run: OFF -> None at once. RECORD / ON -> one OS_ACTIVITY_INPUT_RECORD line for this cutoff
    (status NO_ASSEMBLY when nothing was kept). Never raises."""
    try:
        if os_activity_input_mode(environ) is OSActivityInputMode.OFF:
            return None
    except Exception:  # noqa: BLE001
        return None
    try:
        document = None
        if _WINDOW["key"] is not None and _WINDOW["key"][1] == cutoff.isoformat():
            document = _WINDOW["document"]
        _WINDOW.update(key=None, read=None, document=None)
        document = dict(document or {"status": "NO_ASSEMBLY", "applied": False})
        document.update(cutoff=cutoff.isoformat(), window_id=window_id, contract=VERSION)
        emit(OS_ACTIVITY_INPUT_RECORD_EVENT, document)
        return {"status": document.get("status"), "applied": document.get("applied"),
                "confirmations_gained": document.get("confirmations_gained"),
                "needs_stream_promotion": document.get("needs_stream_promotion_count")}
    except Exception:  # noqa: BLE001
        return {"status": "RECORD_FAILED"}


__all__ = [
    "ActivityRead", "OSActivityInputMode", "OS_ACTIVITY_INPUT_RECORD_EVENT", "OS_ACTIVITY_INPUT_SETTING", "POLICY",
    "POLICY_SHA256", "apply_os_activity_input", "log_os_activity_input_setting", "merge_participation",
    "os_activity_input_mode", "participation_from_activity", "pin_activity_selection", "pin_window_selection",
    "read_activity_cursor", "record_os_activity_input",
]
