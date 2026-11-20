"""G106 D12 V-SKEW (W1-D, Nov 19 2026 night): 25-delta put/call skew per name at constant maturities against the
name's own history, RECORD only, in the Options scheduler.

Per window and name, from the window's newest COMPLETE chain capture (the AL10 / levels / U-SCAN rule, that capture's
rows only, G102 R55): skew = 25-delta put IV minus 25-delta call IV at 7 and 30 calendar days. One model throughout, the
A2 IV summary's (`options_iv_summary_read`): our IV and delta (`local_iv`, `local_delta`, solved at capture), per listed
expiry the existing analytics (`chain_analysis.analyze_expirations`, IV comparability policy, 25-delta IV linear in
delta between the two comparable contracts bracketing +/-0.25, gap <= 0.15), and the constant maturity by total-variance
interpolation (`interpolate_total_variance`) between the two listed expiries (1+ day) bracketing the tenor. The review's
matched rule (docs/g106/G106_DETECTOR_QUALITY_REVIEW_20261118.md, V-TERM / V-SKEW):
- matched deltas: both sides at 25 delta of the same model; matched maturities: only expiries where BOTH 25-delta IVs
  exist are interpolation points, so put and call come from the same two expiries;
- interpolation only, never extrapolation (flat extrapolation is off): a tenor outside the matched expiries is
  UNAVAILABLE with the reason, and an unavailable tenor never enters a percentile or an extreme.
Only contracts with 0.0999 <= |local delta| <= 0.4001 and an expiry after the session are read: a bracketing pair with
a gap <= 0.15 around 0.25 lies inside that band, so the 25-delta IVs equal the full chain's (a contract whose delta is
exactly +/-0.25 to the last bit next to a neighbour outside the band is the only theoretical difference).

History: the same computation over the daily close snapshots (`rt.option_breadth_daily`, G106 H1, final capture rows;
from Nov 9; at most `HISTORY_MAX_SESSIONS` before the session), loaded once per session in the first window (bounded
retries) and logged once as `OPTIONS_VSKEW_HISTORY`. Each tenor reports the percentile of the window's skew among the
name's history (mid-rank: below + half of equal, over n), n and the first session (`since`), the history's min / median /
max, and `extreme` HIGH (percentile >= 90) or LOW (<= 10) only with at least `MIN_HISTORY_SESSIONS` sessions (else the
reason HISTORY_SHORT:n). History values are closing skews, the window's are intraday: a time-of-day difference the
percentile does not remove. No event calendar is applied (an earnings premium reads as skew).

`REALTIME_V3_OPTIONS_VSKEW`, read by the Options scheduler at start:
| OFF (default, unset, blank) | nothing: no SQL, no line, no key in the cycle result, the cycle call unchanged |
| RECORD | after each window's chain capture (after U-SCAN when both are on): one short read-only transaction (statement
           timeout 20 s; the first window of a session also reads the history), one `OPTIONS_VSKEW_RECORD` line per
           window (< 15,000 bytes) and, once per session, one `OPTIONS_VSKEW_HISTORY` line; nothing is written |
Anything else (any case accepted for the two) and the scheduler refuses to start. Recording never fails the window or
the cycle: a failure logs `OPTIONS_VSKEW_RECORD_FAILED {reason}` and one DEGRADED fault.
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from statistics import median
from typing import Callable, Mapping, Sequence

from .advanced_options_levels import (
    FAULT_SERVICE,
    _breadth_complete,
    _failure_reason,
    _moment,
    _print_line,
)
from .advanced_options_slot_rotation import CAPTURES_SQL
from .fault_journal import emit_fault

VSKEW_SETTING = "REALTIME_V3_OPTIONS_VSKEW"
VSKEW_SETTING_EVENT = "OPTIONS_VSKEW_SETTING"
VSKEW_RECORD_EVENT = "OPTIONS_VSKEW_RECORD"
VSKEW_HISTORY_EVENT = "OPTIONS_VSKEW_HISTORY"
VSKEW_RECORD_FAILED_EVENT = "OPTIONS_VSKEW_RECORD_FAILED"
VERSION = "options-vskew-record-v1"
TENOR_DAYS = (7, 30)
DELTA_BAND = (0.0999, 0.4001)
HIGH_PERCENTILE = 90.0
LOW_PERCENTILE = 10.0
MIN_HISTORY_SESSIONS = 5
HISTORY_MAX_SESSIONS = 20
HISTORY_MAXIMUM_ATTEMPTS = 3
STATEMENT_TIMEOUT = "20s"
_YEAR_DAYS = 365.0

READ_COLUMNS = (
    "underlying", "contract_type", "expiration_date", "strike_price", "local_iv", "local_delta", "spot",
    "underlying_price", "risk_free_rate", "dividend_yield", "observed_at",
)
_PAIRS = "(underlying,observed_at) IN (SELECT * FROM unnest(%(names)s::text[],%(observed)s::timestamptz[]))"
_BAND = "expiration_date>session_date AND abs(local_delta) BETWEEN %(low)s AND %(high)s"
CURRENT_SQL = (
    f"SELECT {','.join(READ_COLUMNS)} FROM rt.option_breadth_current WHERE session_date=%(session)s AND {_PAIRS} "
    f"AND {_BAND} ORDER BY underlying,expiration_date,strike_price"
)
HISTORY_SESSIONS_SQL = (
    "SELECT DISTINCT session_date FROM rt.option_breadth_daily WHERE session_date<%s "
    "ORDER BY session_date DESC LIMIT %s"
)
HISTORY_SQL = (
    f"SELECT session_date,{','.join(READ_COLUMNS)} FROM rt.option_breadth_daily "
    f"WHERE session_date=ANY(%(sessions)s) AND final_capture AND {_BAND} "
    "ORDER BY session_date,underlying,expiration_date,strike_price"
)
POLICY = {
    "version": VERSION, "applied": False, "tenor_days": list(TENOR_DAYS),
    "skew": "25-delta put IV - 25-delta call IV (local IV and delta, analyze_expirations, gap <= 0.15)",
    "maturity": "total-variance interpolation between the two matched listed expiries (1+ day); no extrapolation",
    "matched": "an expiry is a point only with both 25-delta IVs", "delta_band": list(DELTA_BAND),
    "history": {"table": "rt.option_breadth_daily", "rows": "final_capture", "max_sessions": HISTORY_MAX_SESSIONS,
                "min_sessions_for_extreme": MIN_HISTORY_SESSIONS},
    "percentile": "mid-rank: (below + equal/2) / n x 100", "extreme": {"HIGH": HIGH_PERCENTILE, "LOW": LOW_PERCENTILE},
}


# ---- the switch -------------------------------------------------------------------------------------------------------

class VskewMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_vskew_mode(raw: object) -> VskewMode:
    if isinstance(raw, VskewMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{VSKEW_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or VskewMode.OFF.value
    try:
        return VskewMode(value)
    except ValueError:
        raise ValueError(f"{VSKEW_SETTING} must be OFF or RECORD, not {raw!r}") from None


def vskew_mode(environ: Mapping[str, str] | None = None) -> VskewMode:
    """`REALTIME_V3_OPTIONS_VSKEW`; unset or blank is OFF. Anything but OFF or RECORD raises."""
    return parse_vskew_mode((os.environ if environ is None else environ).get(VSKEW_SETTING))


# ---- the skew of one capture (pure) -----------------------------------------------------------------------------------

def _round(value, digits=4):
    return None if value is None else round(float(value), digits)


def _day(value) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def skew_document(rows: Sequence[Mapping[str, object]], *, observed_at: datetime) -> dict:
    """The 7 / 30 day skew of one capture's band rows (each a mapping with READ_COLUMNS). Pure; raises only on a
    programming error (the caller turns that into the name's failed entry)."""
    from .options_iv_summary_read import _analytics, _inputs, interpolate_total_variance, year_fraction

    observed_at = _moment(observed_at)
    spot_value = next((row["spot"] for row in rows if row.get("spot")), None)
    if spot_value is None:
        spot_value = next((row["underlying_price"] for row in rows if row.get("underlying_price")), None)
    if not rows:
        return {"available": False, "reason": "NO_BAND_ROWS", "rows": 0}
    if spot_value is None or not Decimal(str(spot_value)) > 0:
        return {"available": False, "reason": "SPOT_UNAVAILABLE", "rows": len(rows)}
    spot = Decimal(str(spot_value))
    live = []
    for row in rows:
        expiry = _day(row["expiration_date"])
        years = year_fraction(expiry, observed_at)
        if years is not None:
            live.append({**row, "expiration_date": expiry, "_years": years})
    analytics = _analytics(_inputs(live, spot=spot, observed_at=observed_at, provider=False, carry=(0.0, 0.0)))
    years_by_expiry = {row["expiration_date"]: float(row["_years"]) for row in live}
    expiries = []
    for expiry in sorted(years_by_expiry):
        if (expiry - observed_at.date()).days < 1:
            continue
        item = analytics.get(expiry)
        put = None if item is None else item.put_25_delta_iv
        call = None if item is None else item.call_25_delta_iv
        expiries.append((expiry, years_by_expiry[expiry], put, call))
    matched = [(years, put, call, expiry) for expiry, years, put, call in expiries
               if put is not None and call is not None]
    tenors = {}
    for days in TENOR_DAYS:
        target = days / _YEAR_DAYS
        put = interpolate_total_variance([(years, value, expiry) for years, value, _call, expiry in matched], target,
                                         flat_days=0)
        call = interpolate_total_variance([(years, value, expiry) for years, _put, value, expiry in matched], target,
                                          flat_days=0)
        if put["iv"] is None or call["iv"] is None:
            reasons = list(dict.fromkeys(put["reasons"] + call["reasons"])) or ["UNAVAILABLE"]
            tenors[str(days)] = {"skew": None, "reason": "NO_MATCHED_EXPIRIES" if not matched else reasons[0],
                                 "bracket": put["bracket"]}
            continue
        bracket = put["bracket"]
        skipped = 0
        if len(bracket) == 2:
            low, high = date.fromisoformat(bracket[0]), date.fromisoformat(bracket[1])
            skipped = sum(1 for expiry, *_rest in expiries if low < expiry < high)
        tenors[str(days)] = {
            "skew": _round(put["iv"] - call["iv"]), "put": _round(put["iv"]), "call": _round(call["iv"]),
            "method": put["method"], "bracket": bracket, "skipped": skipped,
            "quality": list(dict.fromkeys(put["reasons"] + call["reasons"])),
        }
    return {
        "available": any(entry["skew"] is not None for entry in tenors.values()), "reason": None,
        "rows": len(rows), "spot": format(spot.normalize(), "f"), "expiries": len(expiries), "matched": len(matched),
        "tenors": tenors,
    }


def percentile(value: float, history: Sequence[float]) -> float | None:
    """Mid-rank percentile of `value` among `history` (0..100), None without history."""
    if not history:
        return None
    below = sum(1 for item in history if item < value)
    equal = sum(1 for item in history if item == value)
    return round(100.0 * (below + 0.5 * equal) / len(history), 1)


def compare(entry: Mapping[str, object], history: Sequence[tuple[date, float]] | None, *, state: str) -> dict:
    """A tenor entry with its history comparison (n, since, percentile, range, extreme)."""
    out = dict(entry)
    if entry.get("skew") is None:
        return out
    if history is None:
        out.update({"n": 0, "pct": None, "extreme": None, "history": state})
        return out
    values = [value for _session, value in history]
    out["n"] = len(values)
    out["since"] = None if not history else str(min(session for session, _value in history))
    out["pct"] = percentile(float(entry["skew"]), values)
    out["range"] = None if not values else [_round(min(values)), _round(median(values)), _round(max(values))]
    if len(values) < MIN_HISTORY_SESSIONS:
        out["extreme"], out["extreme_reason"] = None, f"HISTORY_SHORT:{len(values)}"
    elif out["pct"] >= HIGH_PERCENTILE:
        out["extreme"] = "HIGH"
    elif out["pct"] <= LOW_PERCENTILE:
        out["extreme"] = "LOW"
    else:
        out["extreme"] = None
    return out


# ---- reads ------------------------------------------------------------------------------------------------------------

def _value(row, index: int, name: str):
    return row[name] if isinstance(row, Mapping) else row[index]


@dataclass
class VskewRead:
    captures: dict
    complete: dict
    rows: dict = field(default_factory=dict)
    seconds: float = 0.0
    state: str = "READ"


@dataclass
class VskewHistory:
    session: date
    state: str = "NOT_LOADED"
    sessions: list = field(default_factory=list)
    values: dict = field(default_factory=dict)  # name -> tenor -> [(session, skew)]
    failed: dict = field(default_factory=dict)
    rows: int = 0
    attempts: int = 0
    read_seconds: float | None = None
    compute_seconds: float | None = None
    error: str | None = None


def read_current_cursor(cursor, *, session_date: date, equity_cutoff: datetime) -> VskewRead:
    """The window's captures and, for the COMPLETE names, their band rows."""
    started = time.monotonic()
    cursor.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
    cursor.execute(CAPTURES_SQL, (session_date, equity_cutoff))
    captures: dict[str, tuple[str, datetime | None]] = {}
    for row in cursor.fetchall():
        underlying = str(_value(row, 0, "underlying")).strip().upper()
        if underlying not in captures:  # newest first
            captures[underlying] = (str(_value(row, 1, "state")), _moment(_value(row, 2, "observed_at")))
    complete = {name: observed for name, (state, observed) in captures.items()
                if state == "COMPLETE" and observed is not None}
    read = VskewRead(captures=captures, complete=complete)
    if complete:
        names = sorted(complete)
        cursor.execute(CURRENT_SQL, {"session": session_date, "names": names,
                                     "observed": [complete[name] for name in names],
                                     "low": DELTA_BAND[0], "high": DELTA_BAND[1]})
        for values in cursor.fetchall():
            item = dict(values) if isinstance(values, Mapping) else dict(zip(READ_COLUMNS, values))
            name = str(item.get("underlying") or "").strip().upper()
            if name in complete and _moment(item.get("observed_at")) == complete[name]:
                read.rows.setdefault(name, []).append(item)
    read.seconds = round(time.monotonic() - started, 3)
    return read


def read_history_cursor(cursor, *, session_date: date) -> tuple[list[date], dict, int, float]:
    """The sessions before `session_date` in the daily table (newest HISTORY_MAX_SESSIONS) and their band rows grouped
    by (session, name)."""
    started = time.monotonic()
    cursor.execute(HISTORY_SESSIONS_SQL, (session_date, HISTORY_MAX_SESSIONS))
    sessions = sorted(_day(_value(row, 0, "session_date")) for row in cursor.fetchall())
    groups: dict[tuple[date, str], list[dict]] = {}
    count = 0
    if sessions:
        cursor.execute(HISTORY_SQL, {"sessions": sessions, "low": DELTA_BAND[0], "high": DELTA_BAND[1]})
        names = ("session_date",) + READ_COLUMNS
        for values in cursor.fetchall():
            item = dict(values) if isinstance(values, Mapping) else dict(zip(names, values))
            groups.setdefault((_day(item.pop("session_date")), str(item["underlying"]).strip().upper()), []).append(item)
            count += 1
    return sessions, groups, count, round(time.monotonic() - started, 3)


def history_values(groups: Mapping[tuple[date, str], list], *, skew=skew_document) -> tuple[dict, dict]:
    """name -> tenor -> [(session, skew)] (available tenors only) and the (session, name) groups that failed."""
    values: dict[str, dict[str, list]] = {}
    failed: dict[str, str] = {}
    for (session, name), rows in sorted(groups.items()):
        try:
            observed = max(_moment(row["observed_at"]) for row in rows)
            document = skew(rows, observed_at=observed)
        except Exception as error:  # noqa: BLE001 - this session of this name only
            failed[f"{session}:{name}"] = f"{type(error).__name__}: {error}"[:120]
            continue
        for days, entry in (document.get("tenors") or {}).items():
            if entry.get("skew") is not None:
                values.setdefault(name, {}).setdefault(days, []).append((session, float(entry["skew"])))
    return values, failed


# ---- the recorder -----------------------------------------------------------------------------------------------------

class VskewRecorder:
    """The scheduler's V-SKEW recorder: one per process; it keeps the session's history only."""

    def __init__(
        self,
        mode: VskewMode | str,
        *,
        emit: Callable[[str, Mapping[str, object]], None] = _print_line,
        fault: Callable[..., object] = emit_fault,
        skew: Callable[..., dict] = skew_document,
    ) -> None:
        self.mode = parse_vskew_mode(mode)
        self._emit, self._fault, self._skew = emit, fault, skew
        self._history: VskewHistory | None = None

    def start(self) -> None:
        """The start line (RECORD only). Never raises."""
        if self.mode is VskewMode.OFF:
            return
        try:
            # The IV summary's modules load here, not in the first window (as the regime and V-TERM lanes do).
            from options.analytics import chain_analysis  # noqa: F401
            from options.domain import ContractType  # noqa: F401

            from . import advanced_options_projection, options_iv_summary_read  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
        self._safe_emit(VSKEW_SETTING_EVENT, {"mode": self.mode.value, "setting": VSKEW_SETTING, "version": VERSION,
                                              "applied": False, "policy": POLICY})

    def record_window(
        self,
        provider,
        *,
        session_date: date,
        equity_cutoff: datetime,
        window_id: str | None,
        breadth: Mapping[str, object] | None = None,
    ) -> dict[str, object] | None:
        """OFF: None and nothing else. RECORD: the window's skews, logged; a short summary for the cycle result. Never
        raises."""
        if self.mode is VskewMode.OFF:
            return None
        started = time.monotonic()
        try:
            return self._record(provider, session_date=session_date, equity_cutoff=_moment(equity_cutoff),
                                window_id=window_id, breadth=breadth, started=started)
        except Exception as error:  # noqa: BLE001 - recording never fails the cycle
            reason = _failure_reason(error)
            detail = f"{type(error).__name__}: {error}"[:300]
            self._failed(reason, detail, session_date=session_date, equity_cutoff=equity_cutoff, window_id=window_id)
            return {"status": "FAILED", "mode": self.mode.value, "reason": reason,
                    "seconds": round(time.monotonic() - started, 3)}

    def _history_due(self, session_date: date) -> bool:
        if self._history is None or self._history.session != session_date:
            self._history = VskewHistory(session=session_date)
        history = self._history
        return history.state != "LOADED" and history.attempts < HISTORY_MAXIMUM_ATTEMPTS

    def _record(self, provider, *, session_date, equity_cutoff, window_id, breadth, started):
        from .database_access_v2 import APP_ROLE

        load_history = self._history_due(session_date)
        history = self._history
        groups = None
        attempted = False
        hint = _breadth_complete(breadth)
        if hint is not None and not hint:
            # The capture summary already says no name is COMPLETE this window: nothing to read (history waits too).
            read = VskewRead(captures={}, complete={}, state="SKIPPED_NO_COMPLETE_CAPTURE")
        else:
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                read = read_current_cursor(unit.cursor, session_date=session_date, equity_cutoff=equity_cutoff)
                if load_history:
                    attempted = True
                    history.attempts += 1
                    unit.cursor.execute("SAVEPOINT vskew_history")
                    try:
                        sessions, groups, count, seconds = read_history_cursor(unit.cursor, session_date=session_date)
                        unit.cursor.execute("RELEASE SAVEPOINT vskew_history")
                        history.sessions, history.rows, history.read_seconds = sessions, count, seconds
                    except Exception as error:  # noqa: BLE001 - the window is still recorded, without percentiles
                        unit.cursor.execute("ROLLBACK TO SAVEPOINT vskew_history")
                        history.state = "FAILED"
                        history.error = f"{type(error).__name__}: {error}"[:200]
                        groups = None
        if groups is not None:
            history_started = time.monotonic()
            try:
                history.values, history.failed = history_values(groups, skew=self._skew)
            except Exception as error:  # noqa: BLE001 - the window is still recorded, without percentiles
                history.values, history.state = {}, "FAILED"
                history.error = f"COMPUTE: {type(error).__name__}: {error}"[:200]
            else:
                history.state, history.error = "LOADED", None
            history.compute_seconds = round(time.monotonic() - history_started, 3)
            if history.state == "LOADED":
                self._emit_history(session_date, equity_cutoff)
        if attempted and history.state == "FAILED":
            self._safe_fault(
                kind="OPTIONS_VSKEW_HISTORY_UNAVAILABLE", severity="DEGRADED", recoverable=True,
                action="RETRY_NEXT_WINDOW" if history.attempts < HISTORY_MAXIMUM_ATTEMPTS else "NO_PERCENTILES",
                service=FAULT_SERVICE, key="history",
                message=f"options V-SKEW history read failed at {equity_cutoff}: {history.error}"[:300],
                context={"session": str(session_date), "attempt": history.attempts},
            )

        compute_started = time.monotonic()
        names = sorted(set(read.captures) | set(_breadth_names(breadth)))
        per_name: dict[str, dict] = {}
        unavailable: dict[str, str] = {}
        failed: dict[str, str] = {}
        extremes = []
        coverage = {str(days): {"available": 0, "unavailable": 0} for days in TENOR_DAYS}
        loaded = history.state == "LOADED"
        for name in names:
            if name not in read.complete:
                captured = read.captures.get(name)
                unavailable[name] = "NOT_CAPTURED" if captured is None else str(captured[0])
                continue
            rows = read.rows.get(name) or []
            if not rows:
                unavailable[name] = "NO_BAND_ROWS"
                continue
            try:
                document = self._skew(rows, observed_at=read.complete[name])
            except Exception as error:  # noqa: BLE001 - this name only
                failed[name] = f"COMPUTE: {type(error).__name__}: {error}"[:200]
                continue
            if not document.get("tenors"):
                unavailable[name] = str(document.get("reason") or "UNAVAILABLE")
                continue
            entry = {"observed_at": read.complete[name].isoformat(), "spot": document.get("spot"),
                     "rows": document.get("rows"), "expiries": document.get("expiries"),
                     "matched": document.get("matched")}
            for days, tenor in document["tenors"].items():
                past = (history.values.get(name) or {}).get(days, []) if loaded else None
                compared = compare(tenor, past, state=history.state)
                entry[days] = compared
                coverage[days]["available" if tenor.get("skew") is not None else "unavailable"] += 1
                if compared.get("extreme"):
                    extremes.append([name, int(days), compared["skew"], compared["pct"], compared["n"],
                                     compared["extreme"]])
            per_name[name] = entry
        for name in sorted(unavailable) + sorted(failed):
            for days in coverage:
                coverage[days]["unavailable"] += 1
        document = {
            "mode": self.mode.value, "session": str(session_date),
            "equity_cutoff": None if equity_cutoff is None else equity_cutoff.isoformat(), "window_id": window_id,
            "version": VERSION, "applied": False, "execution_permission": False, "read": read.state,
            "captures": len(read.captures), "complete": len(read.complete), "recorded": len(per_name),
            "coverage": coverage, "unavailable": unavailable, "failed": failed, "extremes": extremes,
            "history": {"state": history.state, "sessions": len(history.sessions),
                        "first": None if not history.sessions else str(history.sessions[0]),
                        "last": None if not history.sessions else str(history.sessions[-1]),
                        "attempts": history.attempts, "error": history.error},
            "names": per_name,
            "read_seconds": read.seconds,
            "history_read_seconds": history.read_seconds if load_history else None,
            "history_compute_seconds": history.compute_seconds if groups is not None else None,
            "compute_seconds": round(time.monotonic() - compute_started, 3),
            "seconds": round(time.monotonic() - started, 3),
        }
        self._emit(VSKEW_RECORD_EVENT, document)
        if failed:
            self._safe_fault(
                kind="OPTIONS_VSKEW_NAME_FAILED", severity="DEGRADED", recoverable=True, action="SKIP_NAME",
                service=FAULT_SERVICE, key="names",
                message=f"options V-SKEW failed for {sorted(failed)} at {document['equity_cutoff']}"[:300],
                context={"names": sorted(failed), "equity_cutoff": document["equity_cutoff"]},
            )
        return {"status": "RECORDED", "mode": self.mode.value, "applied": False, "complete": len(read.complete),
                "recorded": len(per_name), "available_7d": coverage["7"]["available"],
                "available_30d": coverage["30"]["available"], "extremes": len(extremes),
                "history_sessions": len(history.sessions) if loaded else 0, "seconds": document["seconds"]}

    def _emit_history(self, session_date, equity_cutoff) -> None:
        history = self._history
        self._safe_emit(VSKEW_HISTORY_EVENT, {
            "mode": self.mode.value, "session": str(session_date),
            "equity_cutoff": None if equity_cutoff is None else equity_cutoff.isoformat(), "version": VERSION,
            # Per name and tenor one value per entry of `sessions` (null: that session had no matched tenor or no row).
            "sessions": [str(item) for item in history.sessions], "rows": history.rows,
            "names": {name: {days: [dict(items).get(session) for session in history.sessions]
                             for days, items in sorted(tenors.items())}
                      for name, tenors in sorted(history.values.items())},
            "failed": history.failed, "read_seconds": history.read_seconds,
            "compute_seconds": history.compute_seconds,
        })

    def _failed(self, reason, detail, *, session_date, equity_cutoff, window_id) -> None:
        cutoff = _moment(equity_cutoff)
        self._safe_emit(VSKEW_RECORD_FAILED_EVENT, {
            "mode": self.mode.value, "reason": reason, "error": detail, "session": str(session_date),
            "equity_cutoff": None if cutoff is None else cutoff.isoformat(), "window_id": window_id,
            "applied": False,
        })
        self._safe_fault(
            kind="OPTIONS_VSKEW_RECORD_FAILED", severity="DEGRADED", recoverable=True, action="SKIP_WINDOW",
            service=FAULT_SERVICE, key=reason,
            message=f"options V-SKEW record failed at {equity_cutoff}: {detail}"[:300],
            context={"reason": reason, "session": str(session_date), "equity_cutoff": str(equity_cutoff)},
        )

    def _safe_emit(self, event, document) -> None:
        try:
            self._emit(event, document)
        except Exception:  # noqa: BLE001
            pass

    def _safe_fault(self, **kwargs) -> None:
        try:
            self._fault(**kwargs)
        except Exception:  # noqa: BLE001
            pass


def _breadth_names(breadth) -> set[str]:
    if not isinstance(breadth, Mapping) or isinstance(breadth.get("status"), str):
        return set()
    return {str(name) for name, value in breadth.items() if isinstance(value, Mapping)}


def start_vskew(mode: VskewMode | str | None = None, **kwargs) -> VskewRecorder | None:
    """The scheduler's start: None for OFF (nothing is logged, nothing runs); otherwise the recorder, after its start
    line."""
    mode = vskew_mode() if mode is None else parse_vskew_mode(mode)
    if mode is VskewMode.OFF:
        return None
    recorder = VskewRecorder(mode, **kwargs)
    recorder.start()
    return recorder
