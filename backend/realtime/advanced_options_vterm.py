"""G106 D11 V-TERM (Nov 18 night; input fixed Nov 19 night, W1-A): term-structure inversion as a RECORD observation lane
on the Options window.

What it observes: per Options underlying of the window, the 7-day and 30-day ATM implied volatility of the name's newest
COMPLETE full-chain capture, computed exactly as the A2 IV summary does (`options_iv_summary_read`: our IV on the quote
midpoint, ATM IV per listed expiry from `chain_analysis.analyze_expirations`, tenors by total-variance interpolation
between the two listed expiries, at least one day out, that bracket them). ratio = ATM IV 7d / ATM IV 30d; the name is
INVERTED when ratio > 1.3 (front fear above the back month: NVDA Nov 16 0.948 / 0.640 = 1.48, Nov 12 1.50; SPY Nov 16
1.11). Observation first (matrix D11): nothing reads these lines, no alert, no write.

Input (vterm-record-v2, W1-A). v1 took the newest `observed_at` group of `rt.option_breadth_current` at or before the
window's cutoff. That table keeps only each contract's newest row, and the scheduler captures the next Equity cutoff's
chain while the window still runs, so by the time of the read the window's own capture was mostly replaced: v1 read the
rows the newest capture had left behind (contracts that left the band, 2-112 of them, up to 11,305 s old) and 48% of the
name-windows on Nov 19 had no 7d/30d (EOD_O1_F0DTE.md 6d). v2 picks the capture from `rt.option_breadth_captures`:
- the name's newest COMPLETE capture in the read's snapshot (a capture's rows and its captures row commit together). Its
  rows are the only full chain still stored; they must all be there (rows at its `observed_at` == its `contracts`);
- fresh: observed at most `MAX_CAPTURE_AGE_SECONDS` (600 s) before the window's cutoff. Captures run every ~5 min (Nov
  19: gap median 300 s, max 368 s), so 600 s admits the window's own capture or, when that one failed, the one before
  it, and never one two captures back;
- observed at most `MAX_AFTER_CUTOFF_SECONDS` (300 s, one capture interval) after the cutoff. The window reads ~2-3 min
  after its cutoff, when the next Equity cutoff's capture has often landed (Nov 19: 574 of 1,216 name-windows, 61-218 s
  after the cutoff); that capture is used and labelled (`after_cutoff`, negative `age_s`), never hidden, so a reader
  that wants strictly at-cutoff evidence drops those names. A later one (a late window) is not this window's.
Nothing partial or extrapolated becomes a ratio: a partial capture, a tenor outside the listed expiries or one only
reachable by flat extrapolation is its own UNAVAILABLE reason, and its IV is not reported.

`REALTIME_V3_VTERM` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no SQL, no line (byte for byte as before) |
| RECORD | after the window's run, one REPEATABLE READ READ ONLY transaction (statement timeout <= 2 s): the captures of the
           window's names, then each name's capture rows, sorted, until 2 s have passed (the rest: TIME_BUDGET); one
           `VTERM_RECORD {json}` line per window. Any failure is one `VTERM_RECORD_FAILED {json}` line; it never raises
           into the window |
Anything else and the window service refuses to start (never silently OFF).

Per name: status, and when a capture was chosen its observed_at, Equity cutoff, `age_s` (cutoff - observed_at; negative
= observed after the cutoff), `after_cutoff`, contracts; with rows, atm_iv_7d / atm_iv_30d, their method
(TOTAL_VARIANCE_INTERPOLATION or EXACT_EXPIRY), bracket and quality reasons, ratio, inverted. Status is OK or one
UNAVAILABLE reason:
| NO_CHAIN_CAPTURE | the name has no chain capture this session |
| PARTIAL_CAPTURE | no COMPLETE capture and the newest is PARTIAL, or a newer PARTIAL capture replaced part of the newest
                    COMPLETE capture's rows |
| FAILED_CAPTURE | no COMPLETE capture; the newest FAILED |
| STALE_CAPTURE | the newest COMPLETE capture is older than 600 s at the cutoff |
| CAPTURE_AFTER_WINDOW | the newest COMPLETE capture was observed more than 300 s after the cutoff |
| CAPTURE_ROWS_INCOMPLETE | fewer stored rows at the capture's observed_at than it wrote (and no newer partial capture) |
| EMPTY_CAPTURE | a COMPLETE capture with no contracts |
| SPOT_UNAVAILABLE, NO_PRICED_CONTRACTS | as in the A2 summary |
| TENOR_UNAVAILABLE:7|30 | no listed, priced expiry brackets the tenor and none is within 5 days of it |
| TENOR_EXTRAPOLATED:7|30 | the tenor would only come from a flat extrapolation (A2's FLAT_EXTRAPOLATION): excluded |
| TIME_BUDGET | the 2 s budget was spent before this name |
| READ:<error>, COMPUTE:<error> | this name's read (savepoint) or computation failed; the other names still read |
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Callable, Mapping, Sequence

UTC = timezone.utc

VTERM_SETTING = "REALTIME_V3_VTERM"
VTERM_RECORD_EVENT = "VTERM_RECORD"
VTERM_RECORD_FAILED_EVENT = "VTERM_RECORD_FAILED"
VTERM_CONTRACT = "vterm-record-v2"
VTERM_INVERSION_RATIO = 1.3
FRONT_TENOR_DAYS = 7
BACK_TENOR_DAYS = 30
READ_BUDGET_SECONDS = 2.0
STATEMENT_TIMEOUT_MS = 2000
LINE_BYTE_LIMIT = 15000
MAX_CAPTURE_AGE_SECONDS = 600.0
MAX_AFTER_CUTOFF_SECONDS = 300.0
CAPTURE_RULE = "NEWEST_COMPLETE_CAPTURE"

# Per name: its newest capture that is not COMPLETE and its newest COMPLETE one (at most two rows per name).
CAPTURES_SQL = (
    "SELECT DISTINCT ON (underlying,state='COMPLETE') underlying,state,equity_cutoff,observed_at,contracts "
    "FROM rt.option_breadth_captures WHERE session_date=%s AND underlying=ANY(%s) "
    "ORDER BY underlying,state='COMPLETE',observed_at DESC"
)
# The columns the A2 computation of the ATM IV reads (`options_iv_summary_read._inputs`, provider values not needed).
ROW_NAMES = (
    "contract_type", "expiration_date", "strike_price", "day_volume", "open_interest", "local_iv", "local_delta",
    "spot", "underlying_price", "risk_free_rate", "dividend_yield",
)
ROWS_SQL = (
    "SELECT " + ",".join(ROW_NAMES) + " FROM rt.option_breadth_current "
    "WHERE session_date=%s AND underlying=%s AND observed_at=%s"
)


class VTermMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def vterm_mode(environ: Mapping[str, str] | None = None) -> VTermMode:
    """`REALTIME_V3_VTERM`; unset or blank is OFF. Anything but OFF or RECORD raises."""
    raw = (os.environ if environ is None else environ).get(VTERM_SETTING)
    value = (raw or "").strip().upper() or VTermMode.OFF.value
    try:
        return VTermMode(value)
    except ValueError:
        raise ValueError(f"{VTERM_SETTING} must be OFF or RECORD, not {raw!r}") from None


def prepare_vterm(environ: Mapping[str, str] | None = None) -> VTermMode:
    """The window service's start check (raises when invalid); RECORD loads the computation's modules here."""
    mode = vterm_mode(environ)
    if mode is VTermMode.RECORD:
        try:
            from options.analytics import chain_analysis  # noqa: F401

            from . import advanced_options_projection, options_iv_summary_read  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


# ---- helpers ----------------------------------------------------------------------------------------------------------

def _value(row, index: int, name: str):
    return row[name] if isinstance(row, Mapping) else row[index]


def _moment(value) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _iso(value) -> str | None:
    moment = _moment(value)
    return None if moment is None else moment.isoformat()


# ---- the term of one capture (A2's numbers, only the expiries the two tenors need) -------------------------------------

def term_from_rows(rows: Sequence[Mapping], *, observed_at: datetime,
                   tenors: Sequence[int] = (FRONT_TENOR_DAYS, BACK_TENOR_DAYS)) -> dict:
    """The ATM IV at each tenor from one capture's rows (each a mapping with ROW_NAMES), equal to the A2 summary's
    (`options_iv_summary_read.compute_iv_summary` tenors: atm_iv, atm_method, atm_bracket and its ATM reasons) for the
    same rows. Per listed expiry the ATM IV only depends on that expiry's contracts, and the interpolation only uses the
    nearest expiry with an ATM IV on each side of the tenor, so only those expiries are computed (nearest first). Pure."""
    from .options_iv_summary_read import _analytics, _inputs, interpolate_total_variance, year_fraction

    if not rows:
        return {"status": "EMPTY_CAPTURE"}
    spot_value = next((row["spot"] for row in rows if row.get("spot")), None)
    if spot_value is None:
        spot_value = next((row["underlying_price"] for row in rows if row.get("underlying_price")), None)
    if spot_value is None or not Decimal(str(spot_value)) > 0:
        return {"status": "SPOT_UNAVAILABLE"}
    spot = Decimal(str(spot_value))
    by_expiry: dict[date, list[dict]] = {}
    years_of: dict[date, float] = {}
    priced = 0
    for row in rows:
        expiry = row["expiration_date"]
        if expiry not in years_of:
            years_of[expiry] = year_fraction(expiry, observed_at)
        years = years_of[expiry]
        if years is None:
            continue
        if (row.get("local_iv") is not None and row.get("local_delta") is not None and float(row["local_iv"]) > 0
                and row.get("risk_free_rate") is not None and row.get("dividend_yield") is not None):
            priced += 1
        if (expiry - observed_at.date()).days >= 1:  # A2: the same-day expiry is not in the tenors
            by_expiry.setdefault(expiry, []).append(dict(row, _years=years))
    if not priced:
        return {"status": "NO_PRICED_CONTRACTS"}
    expiries = sorted(by_expiry, key=lambda expiry: years_of[expiry])
    atm_cache: dict[date, float | None] = {}

    def atm(expiry: date) -> float | None:
        if expiry not in atm_cache:
            inputs = _inputs(by_expiry[expiry], spot=spot, observed_at=observed_at, provider=False, carry=(0.0, 0.0))
            item = _analytics(inputs).get(expiry)
            atm_cache[expiry] = None if item is None else item.atm_iv
        return atm_cache[expiry]

    def usable(expiry: date) -> bool:
        value = atm(expiry)
        return value is not None and value > 0

    result: dict[str, object] = {"status": "OK", "priced_contracts": priced, "term_expiries": len(expiries)}
    for days in tenors:
        target = days / 365.0
        below = next((e for e in reversed(expiries) if years_of[e] < target + 1e-12 and usable(e)), None)
        above = next((e for e in expiries if years_of[e] >= target + 1e-12 and usable(e)), None)
        points = [(years_of[e], atm(e), e) for e in (below, above) if e is not None]
        found = interpolate_total_variance(points, target)
        result[f"tenor_{days}"] = {
            "iv": found["iv"], "method": found["method"], "bracket": found["bracket"],
            "reasons": [f"ATM:{reason}" for reason in found["reasons"]],
        }
    result["expiries_computed"] = len(atm_cache)
    return result


def _round(value, digits=6):
    return None if value is None else round(float(value), digits)


def term_status(term: Mapping[str, object], *, threshold: float = VTERM_INVERSION_RATIO) -> dict:
    """The per-name fields from `term_from_rows` (pure): a ratio only from two interpolated (or exact) tenors."""
    if term.get("status") != "OK":
        return {"status": term.get("status"), "inverted": False}
    front, back = term[f"tenor_{FRONT_TENOR_DAYS}"], term[f"tenor_{BACK_TENOR_DAYS}"]
    fields: dict[str, object] = {"priced_contracts": term.get("priced_contracts")}
    missing, extrapolated = [], []
    for days, tenor in ((FRONT_TENOR_DAYS, front), (BACK_TENOR_DAYS, back)):
        method = tenor["method"]
        if tenor["iv"] is None or not float(tenor["iv"]) > 0:
            missing.append(str(days))
        elif method == "FLAT_EXTRAPOLATION":
            extrapolated.append(str(days))
        usable = tenor["iv"] is not None and method != "FLAT_EXTRAPOLATION"
        suffix = "7d" if days == FRONT_TENOR_DAYS else "30d"
        fields.update({
            f"atm_iv_{suffix}": _round(tenor["iv"]) if usable else None,
            f"method_{suffix}": method, f"bracket_{suffix}": list(tenor["bracket"]),
            f"quality_{suffix}": list(tenor["reasons"]),
        })
    if missing:
        return {**fields, "status": "TENOR_UNAVAILABLE:" + "|".join(missing), "ratio": None, "inverted": False}
    if extrapolated:
        return {**fields, "status": "TENOR_EXTRAPOLATED:" + "|".join(extrapolated), "ratio": None, "inverted": False}
    ratio = float(front["iv"]) / float(back["iv"])
    return {**fields, "status": "OK", "ratio": round(ratio, 4), "inverted": ratio > threshold}


# ---- the capture of each name --------------------------------------------------------------------------------------

def choose_capture(newest: Mapping | None, complete: Mapping | None, *, cutoff: datetime) -> dict:
    """Which capture a name reads (pure). `newest`: its newest capture that is not COMPLETE (or None); `complete`: its
    newest COMPLETE capture (or None); each a mapping with state, equity_cutoff, observed_at, contracts. Returns the
    capture fields and either `status` (an UNAVAILABLE reason, nothing to read) or `read: True`."""
    if complete is None:
        if newest is None:
            return {"status": "NO_CHAIN_CAPTURE"}
        return {"status": "PARTIAL_CAPTURE" if newest.get("state") == "PARTIAL" else "FAILED_CAPTURE",
                "capture_state": newest.get("state"), "observed_at": _iso(newest.get("observed_at"))}
    observed = _moment(complete.get("observed_at"))
    age = round((cutoff - observed).total_seconds(), 1)
    fields = {
        "observed_at": observed.isoformat(), "capture_equity_cutoff": _iso(complete.get("equity_cutoff")),
        "age_s": age, "after_cutoff": age < 0, "contracts": int(complete.get("contracts") or 0),
    }
    newer = None if newest is None else _moment(newest.get("observed_at"))
    if newer is not None and newer > observed:
        fields["newer_capture_state"] = newest.get("state")
    if age > MAX_CAPTURE_AGE_SECONDS:
        return {**fields, "status": "STALE_CAPTURE"}
    if -age > MAX_AFTER_CUTOFF_SECONDS:
        return {**fields, "status": "CAPTURE_AFTER_WINDOW"}
    if not fields["contracts"]:
        return {**fields, "status": "EMPTY_CAPTURE"}
    return {**fields, "read": True}


def read_captures_cursor(cursor, *, session_date: date, names: Sequence[str]) -> dict[str, tuple]:
    """Per name: (newest not-COMPLETE capture, newest COMPLETE capture), each a dict or None."""
    cursor.execute(CAPTURES_SQL, (session_date, list(names)))
    found: dict[str, list] = {}
    for row in cursor.fetchall():
        name = str(_value(row, 0, "underlying")).strip().upper()
        item = {"state": str(_value(row, 1, "state")), "equity_cutoff": _value(row, 2, "equity_cutoff"),
                "observed_at": _value(row, 3, "observed_at"), "contracts": _value(row, 4, "contracts")}
        pair = found.setdefault(name, [None, None])
        pair[1 if item["state"] == "COMPLETE" else 0] = item
    return {name: tuple(pair) for name, pair in found.items()}


def read_term_cursor(cursor, *, session_date: date, cutoff: datetime, underlyings: Sequence[str],
                     clock: Callable[[], float] = time.monotonic, budget_seconds: float = READ_BUDGET_SECONDS,
                     compute: Callable[..., dict] = term_from_rows) -> dict[str, dict]:
    """Per name (sorted, de-duplicated): its entry. The captures of every name in one statement, then per name the rows
    of its chosen capture (savepoint: one name's failure is that name's only); names left when the budget is spent say
    TIME_BUDGET. Every statement may use what is left of the budget (at least 100 ms, at most 2 s)."""
    names = sorted({str(name).strip().upper() for name in underlyings if name and str(name).strip()})
    started = clock()
    result: dict[str, dict] = {}
    if not names:
        return result

    def timeout() -> bool:
        remaining = budget_seconds - (clock() - started)
        if remaining <= 0:
            return False
        cursor.execute(f"SET LOCAL statement_timeout = '{int(max(100, min(STATEMENT_TIMEOUT_MS, remaining * 1000)))}ms'")
        return True

    if not timeout():
        return {name: {"underlyer": name, "status": "TIME_BUDGET", "inverted": False} for name in names}
    captures = read_captures_cursor(cursor, session_date=session_date, names=names)
    for name in names:
        newest, complete = captures.get(name, (None, None))
        chosen = choose_capture(newest, complete, cutoff=cutoff)
        reads = chosen.pop("read", False)
        entry = {"underlyer": name, **chosen}
        if not reads:
            result[name] = {**entry, "inverted": False}
            continue
        if not timeout():
            result[name] = {**entry, "status": "TIME_BUDGET", "inverted": False}
            continue
        cursor.execute("SAVEPOINT vterm_name")
        try:
            cursor.execute(ROWS_SQL, (session_date, name, complete["observed_at"]))
            rows = [dict(item) if isinstance(item, Mapping) else dict(zip(ROW_NAMES, item))
                    for item in cursor.fetchall()]
            cursor.execute("RELEASE SAVEPOINT vterm_name")
        except Exception as error:  # noqa: BLE001 - this name only
            cursor.execute("ROLLBACK TO SAVEPOINT vterm_name")
            result[name] = {**entry, "status": f"READ:{type(error).__name__}"[:80], "inverted": False}
            continue
        entry["rows"] = len(rows)
        if len(rows) != entry["contracts"]:
            reason = "PARTIAL_CAPTURE" if entry.get("newer_capture_state") == "PARTIAL" else "CAPTURE_ROWS_INCOMPLETE"
            result[name] = {**entry, "status": reason, "inverted": False}
            continue
        try:
            term = compute(rows, observed_at=_moment(complete["observed_at"]))
        except Exception as error:  # noqa: BLE001 - this name only
            result[name] = {**entry, "status": f"COMPUTE:{type(error).__name__}"[:80], "inverted": False}
            continue
        result[name] = {**entry, **term_status(term)}
    return result


# ---- the window's line ----------------------------------------------------------------------------------------------

def vterm_document(entries: Mapping[str, Mapping], *, session_date: date, cutoff: datetime, window_id: str | None,
                   read_at: datetime | None, read_seconds: float, seconds: float,
                   threshold: float = VTERM_INVERSION_RATIO) -> dict:
    """The window's VTERM_RECORD document (pure)."""
    names = [dict(entries[name]) for name in sorted(entries)]
    reasons = Counter(entry["status"] for entry in names if entry["status"] != "OK")
    ratios = [entry for entry in names if entry.get("ratio") is not None]
    return {
        "contract": VTERM_CONTRACT, "mode": VTermMode.RECORD.value, "applied": False, "execution_permission": False,
        "session": str(session_date), "cutoff": cutoff.isoformat(), "window_id": window_id,
        "read_at": _iso(read_at), "capture_rule": CAPTURE_RULE,
        "max_capture_age_s": MAX_CAPTURE_AGE_SECONDS, "max_after_cutoff_s": MAX_AFTER_CUTOFF_SECONDS,
        "front_days": FRONT_TENOR_DAYS, "back_days": BACK_TENOR_DAYS, "threshold": threshold,
        "underlyings": len(names), "available": len(ratios),
        "available_after_cutoff": sum(1 for entry in ratios if entry.get("after_cutoff")),
        "inverted": sorted(entry["underlyer"] for entry in names if entry.get("inverted")),
        "max_ratio": None if not ratios else max(entry["ratio"] for entry in ratios),
        "unavailable": dict(sorted(reasons.items())),
        "budget_exhausted": "TIME_BUDGET" in reasons,
        "read_seconds": round(read_seconds, 3), "seconds": round(seconds, 3),
        "names": names,
    }


def render_vterm_line(event: str, document: Mapping[str, object], limit: int = LINE_BYTE_LIMIT) -> str:
    """`EVENT {json}` under `limit` bytes: the per-name list is cut (marked `truncated`) until it fits."""
    text = json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))
    if len(event) + 1 + len(text.encode("utf-8")) <= limit:
        return f"{event} {text}"
    trimmed = dict(document)
    names = list(trimmed.get("names") or [])
    while names:
        names = names[: len(names) // 2]
        trimmed["names"] = names
        trimmed["truncated"] = True
        text = json.dumps(trimmed, sort_keys=True, default=str, separators=(",", ":"))
        if len(event) + 1 + len(text.encode("utf-8")) <= limit:
            return f"{event} {text}"
    trimmed.pop("names", None)
    trimmed["truncated"] = True
    return f"{event} {json.dumps(trimmed, sort_keys=True, default=str, separators=(',', ':'))}"


def _emit(event: str, document: Mapping[str, object]) -> None:
    print(render_vterm_line(event, document), file=sys.stderr, flush=True)


def record_vterm(provider, *, session_date: date, cutoff: datetime, underlyings: Sequence[str],
                 window_id: str | None = None, emit: Callable[[str, Mapping], None] = _emit,
                 read: Callable[..., dict] | None = None,
                 clock: Callable[[], float] = time.monotonic,
                 wall_clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> dict | None:
    """After the window's run (`build_and_run_p8_serial_window`). OFF: None and nothing else. Never raises."""
    started = clock()
    try:
        if vterm_mode() is VTermMode.OFF:
            return None
    except Exception:  # noqa: BLE001 - the service refuses to start on an invalid value; never fail a window here
        return None
    head = {"contract": VTERM_CONTRACT, "mode": VTermMode.RECORD.value, "applied": False,
            "session": str(session_date), "cutoff": cutoff.isoformat() if cutoff is not None else None,
            "window_id": window_id}
    try:
        from .database_access_v2 import APP_ROLE

        read = read_term_cursor if read is None else read
        read_at = wall_clock()
        read_started = clock()
        with provider.transaction(APP_ROLE, read_only=True, isolation_level="REPEATABLE READ") as unit:
            entries = read(unit.cursor, session_date=session_date, cutoff=cutoff, underlyings=underlyings,
                           clock=clock)
        read_seconds = clock() - read_started
        document = vterm_document(entries, session_date=session_date, cutoff=cutoff, window_id=window_id,
                                  read_at=read_at, read_seconds=read_seconds, seconds=clock() - started)
        emit(VTERM_RECORD_EVENT, document)
        return {"status": "RECORDED", "available": document["available"], "inverted": document["inverted"]}
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        try:
            emit(VTERM_RECORD_FAILED_EVENT, {**head, "status": "RECORD_FAILED",
                                             "reason": f"{type(error).__name__}: {error}"[:200],
                                             "seconds": round(clock() - started, 3)})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "CAPTURES_SQL", "MAX_AFTER_CUTOFF_SECONDS", "MAX_CAPTURE_AGE_SECONDS", "ROWS_SQL", "VTERM_CONTRACT",
    "VTERM_INVERSION_RATIO", "VTERM_RECORD_EVENT", "VTERM_RECORD_FAILED_EVENT", "VTERM_SETTING", "VTermMode",
    "choose_capture", "prepare_vterm", "read_captures_cursor", "read_term_cursor", "record_vterm",
    "render_vterm_line", "term_from_rows", "term_status", "vterm_document", "vterm_mode",
]
