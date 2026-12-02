"""Index noise band, record only (G106 section 17, Nov 30 2026): the evidence line for a possible index 0DTE lane.

Why: user, Nov 30: build the record-only line. On 5-minute bars of 2024-2025 (step 12,
`scripts/index_noise_band_study.py`) the half-hour noise-band trigger held to the close gave QQQ +0.03% / +0.10% and
SPY -0.06% / +0.11% on the ETF (t 1.0 and 0.6): it did not pass the rule set before the run, so nothing alerts on it.
What the lab cannot say is what the same-day option did, because no option prices exist for those years. This line
records exactly that, live: at each signal the near-the-money same-day call or put with its cutoff mark, and the same
contract's mark at every later window of the session. The dealer gamma sign is on the scheduler's
`OPTIONS_REGIME_RECORD` line of the same window and is joined by time.

The rule (`index_noise_band_record_v1`, the lab's CHECK30 form, unchanged):
- for the 5-minute bar ending at clock time t, sigma(t) = the mean of |close(t) / session open - 1| at that clock time
  over the prior 14 full sessions (78 bars; half days are left out);
- upper = max(open, prior close) x (1 + sigma(t)), lower = min(open, prior close) x (1 - sigma(t));
- the signal is the first bar ending on a half hour, from 10:00, whose close is above the upper band (long) or below
  the lower band (short); one a session; none in the last 30 minutes.
After Zarattini, Aziz, Barbon (2024), "Beat the Market: An Effective Intraday Momentum Strategy for S&P500 ETF (SPY)".

`REALTIME_V3_INDEX_NOISE_BAND` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, no line |
| RECORD | one `INDEX_NOISE_BAND_RECORD {json}` line per window; nothing else changes |
ON is not offered: this is evidence, never an alert, a package or an order. Any other value writes one line saying so
and does nothing. The line is computed after the OS lanes' inputs; it never raises and never blocks a lane.

Reads (both in a savepoint under their own statement timeout, restored): the 5-minute bars of the prior sessions once
per process and session (they do not change inside a session; a failed read is tried again at the next window), and
today's bars of the two names at each window. Every statement of the line runs inside one outer savepoint, so a
failed statement is rolled back there and the window's transaction stays usable.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Callable, Mapping, Sequence

from .contracts import canonical_sha256

INDEX_NOISE_BAND_SETTING = "REALTIME_V3_INDEX_NOISE_BAND"
INDEX_NOISE_BAND_RECORD_EVENT = "INDEX_NOISE_BAND_RECORD"
RECORD_CONTRACT = "index-noise-band-record-v1"
POLICY_VERSION = "index_noise_band_record_v1"
INDEX_NAMES = ("QQQ", "SPY")
LOOKBACK_SESSIONS = 14
FULL_SESSION_BARS = 78
CHECK_EVERY_BARS = 6        # a bar ending on the half hour
FIRST_CHECK_SLOT = 5        # the bar ending 10:00
NO_ENTRY_LAST_BARS = 6      # no signal in the last 30 minutes
HISTORY_CALENDAR_DAYS = 28
HISTORY_TIMEOUT_MS = 8000
SESSION_TIMEOUT_MS = 2000
OPTIONS_LISTED = 2
BAR = timedelta(minutes=5)

POLICY_DOCUMENT = {
    "version": POLICY_VERSION, "applied": False, "names": list(INDEX_NAMES), "interval": "5m",
    "lookback_full_sessions": LOOKBACK_SESSIONS, "full_session_bars": FULL_SESSION_BARS,
    "check_every_bars": CHECK_EVERY_BARS, "first_check_slot": FIRST_CHECK_SLOT,
    "no_entry_last_bars": NO_ENTRY_LAST_BARS,
    "band": "max(open, prior close) x (1 + sigma) / min(open, prior close) x (1 - sigma); sigma = mean abs(close / open - 1) at the slot",
    "option": "the watched same-day contracts of the signal's side nearest the signal close, with the cutoff mark",
    "evidence": "step 12, Nov 30 2026: QQQ +0.028% / +0.098% (t 1.0), SPY -0.055% / +0.111% (t 0.6); not passed",
}
POLICY_SHA256 = canonical_sha256(POLICY_DOCUMENT)

_HISTORY: dict[tuple[date, str], dict] = {}


def mode(environ: Mapping[str, str] | None = None) -> str:
    """OFF or RECORD; anything else raises ValueError."""
    value = ((os.environ if environ is None else environ).get(INDEX_NOISE_BAND_SETTING) or "").strip().upper() or "OFF"
    if value not in ("OFF", "RECORD"):
        raise ValueError(f"{INDEX_NOISE_BAND_SETTING} must be OFF or RECORD, not {value!r}")
    return value


# ---- the rule (pure) --------------------------------------------------------------------------------------------------

def session_moves(bars: Sequence[tuple]) -> list[float] | None:
    """`bars` = [(bar_start, open, close)] of one session, oldest first. The 78 values |close / open - 1|, or None
    when the session is not a full regular one (78 bars, five minutes apart)."""
    if len(bars) != FULL_SESSION_BARS:
        return None
    if any(later[0] - earlier[0] != BAR for earlier, later in zip(bars, bars[1:])):
        return None
    opened = float(bars[0][1])
    if not opened > 0:
        return None
    return [abs(float(bar[2]) / opened - 1) for bar in bars]


def sigma_by_slot(history: Sequence[Sequence[float]]) -> list[float] | None:
    """The mean move per slot over the last 14 full sessions, or None with fewer."""
    if len(history) < LOOKBACK_SESSIONS:
        return None
    recent = history[-LOOKBACK_SESSIONS:]
    return [sum(item[slot] for item in recent) / LOOKBACK_SESSIONS for slot in range(FULL_SESSION_BARS)]


def band(opened: float, prior_close: float, sigma: float) -> tuple[float, float]:
    return max(opened, prior_close) * (1 + sigma), min(opened, prior_close) * (1 - sigma)


def band_signal(opened: float, prior_close: float, closes: Mapping[int, float], sigma: Sequence[float]) -> dict | None:
    """The session's signal from the closes known so far ({slot: close}), or None. A check time whose bar is missing
    is skipped (it can still be the signal at a later window, once the bar is there)."""
    for slot in range(FIRST_CHECK_SLOT, FULL_SESSION_BARS - NO_ENTRY_LAST_BARS, CHECK_EVERY_BARS):
        close = closes.get(slot)
        if close is None:
            continue
        upper, lower = band(opened, prior_close, sigma[slot])
        side = 1 if close > upper else -1 if close < lower else 0
        if side:
            return {"slot": slot, "side": side, "close": close, "upper": upper, "lower": lower}
    return None


def nearest_same_day(contracts: Sequence, *, name: str, side: int, session_date: date, price: float,
                     count: int = OPTIONS_LISTED) -> list:
    """The watched same-day contracts of the signal's side (calls for a long signal), nearest the price first."""
    wanted = "C" if side == 1 else "P"
    rows = [row for row in contracts
            if str(row.underlying).upper() == name and row.expiration == session_date and str(row.call_put) == wanted]
    rows.sort(key=lambda row: (abs(float(row.strike) - price), str(row.contract_ticker)))
    return rows[:count]


# ---- the reads --------------------------------------------------------------------------------------------------------

def _read(cursor, instrument_ids, *, known_by, start, end, latest, timeout_ms):
    from .equity_bar_repository import load_known_bar_revisions_cursor

    cursor.execute("SAVEPOINT index_noise_band")
    try:
        cursor.execute("SHOW statement_timeout")
        row = cursor.fetchone()
        previous = next(iter(row.values())) if isinstance(row, Mapping) else row[0]
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{timeout_ms}ms",))
        cursor.fetchone()
        loaded = load_known_bar_revisions_cursor(
            cursor, instrument_ids=tuple(instrument_ids), interval="5m", basis="RAW_UNADJUSTED", known_by=known_by,
            start=start, end=end, scopes=("RTH",), latest=latest)
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(previous),))
        cursor.fetchone()
        cursor.execute("RELEASE SAVEPOINT index_noise_band")
    except Exception:
        cursor.execute("ROLLBACK TO SAVEPOINT index_noise_band")
        cursor.execute("RELEASE SAVEPOINT index_noise_band")
        raise
    return loaded


def _instruments(cursor, plan, names) -> dict[int, str]:
    security_ids = dict(plan.enrollment.equity_plan.security_ids)
    wanted = {str(security_ids[name]): name for name in names if name in security_ids}
    if not wanted:
        return {}
    cursor.execute(
        "SELECT instrument_id,security_id::text AS security_id FROM rt.instruments "
        "WHERE security_id=ANY(%s::uuid[]) AND contract_id IS NULL", (list(wanted),))
    return {int(row["instrument_id"]): wanted[str(row["security_id"])] for row in cursor.fetchall()}


def history_from_rows(rows: Sequence[Mapping], session_date: date) -> dict:
    """{sigma, prior_close, full_sessions, last_session} from the final 5-minute bars before `session_date`."""
    by_session: dict[date, list] = {}
    for row in rows:
        if row["is_final"] and row["session_date"] < session_date:
            by_session.setdefault(row["session_date"], []).append((row["bar_start"], row["open_price"], row["close_price"]))
    moves, prior_close, last_session = [], None, None
    for day in sorted(by_session):
        bars = sorted(by_session[day], key=lambda item: item[0])
        found = session_moves(bars)
        if found is not None:
            moves.append(found)
        prior_close, last_session = float(bars[-1][2]), day
    return {"sigma": sigma_by_slot(moves), "prior_close": prior_close, "full_sessions": len(moves),
            "last_session": last_session}


def _history(cursor, plan, instruments: Mapping[int, str], known_by, opening: datetime) -> None:
    session_date = plan.control_plane.session_date
    for key in [key for key in _HISTORY if key[0] != session_date]:
        del _HISTORY[key]
    need = {instrument_id: name for instrument_id, name in instruments.items() if (session_date, name) not in _HISTORY}
    if not need:
        return
    start = datetime.combine(session_date - timedelta(days=HISTORY_CALENDAR_DAYS), datetime.min.time(), timezone.utc)
    loaded = _read(cursor, need, known_by=known_by, start=start, end=opening, latest=None,
                   timeout_ms=HISTORY_TIMEOUT_MS)
    for instrument_id, name in need.items():
        _HISTORY[(session_date, name)] = history_from_rows(loaded.get(instrument_id, ()), session_date)


# ---- the line ---------------------------------------------------------------------------------------------------------

def _text(value) -> str | None:
    return None if value is None else str(value)


def _option_entry(row, mark) -> dict:
    entry = {"contract": str(row.contract_ticker), "strike": _text(Decimal(row.strike)), "marked": mark is not None}
    if mark is not None:
        entry.update(bid=_text(mark.bid), ask=_text(mark.ask), mark=_text(mark.mark),
                     quote_time=mark.market_time.isoformat())
    return entry


def name_entry(name: str, *, history: Mapping | None, today: Sequence[Mapping], opening: datetime,
               session_date: date, contracts: Sequence, marked: Callable[[str], object]) -> dict:
    """One name's part of the line: the band now, the session's signal and the same-day option's cutoff mark."""
    if history is None:
        return {"status": "NO_HISTORY"}
    entry: dict = {"full_sessions": history["full_sessions"], "last_session": _text(history["last_session"])}
    if history["sigma"] is None or history["prior_close"] is None:
        return {**entry, "status": "HISTORY_SHORT"}
    bars = {}
    for row in today:
        if row["is_final"] and row["availability_mode"] == "LIVE_OBSERVED" and row["session_date"] == session_date:
            bars[int((row["bar_start"] - opening).total_seconds() // 300)] = row
    if 0 not in bars:
        return {**entry, "status": "NO_OPENING_BAR", "bars": len(bars)}
    opened, prior_close, sigma = float(bars[0]["open_price"]), history["prior_close"], history["sigma"]
    closes = {slot: float(row["close_price"]) for slot, row in bars.items() if 0 <= slot < FULL_SESSION_BARS}
    latest = max(closes)
    upper, lower = band(opened, prior_close, sigma[latest])
    entry.update(status="OK", bars=len(closes), slot=latest, open=opened, prior_close=prior_close,
                 close=closes[latest], sigma=round(sigma[latest], 6), upper=round(upper, 4), lower=round(lower, 4))
    signal = band_signal(opened, prior_close, closes, sigma)
    if signal is None:
        entry["signal"] = None
        return entry
    signal_end = opening + BAR * (signal["slot"] + 1)
    entry["signal"] = {"slot": signal["slot"], "bar_end": signal_end.isoformat(), "side": signal["side"],
                       "close": signal["close"], "upper": round(signal["upper"], 4), "lower": round(signal["lower"], 4),
                       "new": signal["slot"] == latest,
                       "move_since": round(signal["side"] * (closes[latest] / signal["close"] - 1) * 100, 4)}
    wanted = "C" if signal["side"] == 1 else "P"
    entry["same_day_watched"] = sum(1 for row in contracts if str(row.underlying).upper() == name
                                    and row.expiration == session_date and str(row.call_put) == wanted)
    entry["options"] = [
        _option_entry(row, marked(str(row.contract_ticker)))
        for row in nearest_same_day(contracts, name=name, side=signal["side"], session_date=session_date,
                                    price=signal["close"])]
    return entry


def record_index_noise_band(cursor, plan, captured, vertical, marked: Callable[[str], object],
                            environ: Mapping[str, str] | None = None) -> dict | None:
    """The window hook. OFF: returns None at once. RECORD: one line; returns its document. Never raises."""
    try:
        if mode(environ) == "OFF":
            return None
    except ValueError as error:
        return _emit({"contract": RECORD_CONTRACT, "status": "INVALID_SETTING", "reason": str(error)[:200]})
    started = time.perf_counter()
    document: dict = {"contract": RECORD_CONTRACT, "mode": "RECORD", "applied": False, "policy": POLICY_VERSION,
                      "policy_sha256": POLICY_SHA256, "status": "OK", "names": {}}
    guarded = False
    try:
        from options.calendar import OptionExchangeCalendar

        # Every statement of this line runs inside one savepoint: a failed one is rolled back here and cannot leave
        # the window's transaction aborted for the lanes that follow.
        cursor.execute("SAVEPOINT index_noise_band_line")
        guarded = True

        session_date = plan.control_plane.session_date
        opening = OptionExchangeCalendar().session_open(session_date)
        equity_cutoff = plan.equity_input_receipt.cutoff
        known = [value["known_by"] for value in (captured or {}).values() if value.get("known_by") is not None]
        known_by = max(known) if known else plan.cutoff
        document.update(cutoff=plan.cutoff.isoformat(), equity_cutoff=equity_cutoff.isoformat(),
                        session=str(session_date))
        instruments = _instruments(cursor, plan, INDEX_NAMES)
        try:
            _history(cursor, plan, instruments, known_by, opening)
        except Exception as error:  # noqa: BLE001 - tried again at the next window
            document["history_read"] = f"FAILED:{type(error).__name__}"
        today = _read(cursor, instruments, known_by=known_by,
                      start=datetime.combine(session_date, datetime.min.time(), timezone.utc), end=equity_cutoff,
                      latest=FULL_SESSION_BARS + 6, timeout_ms=SESSION_TIMEOUT_MS) if instruments else {}
        by_name = {name: today.get(instrument_id, ()) for instrument_id, name in instruments.items()}
        contracts = tuple(getattr(vertical, "contracts", ()) or ())
        document["option_inputs"] = "OK" if vertical is not None else "NONE"
        for name in INDEX_NAMES:
            if name not in by_name:
                document["names"][name] = {"status": "NOT_IN_UNIVERSE"}
                continue
            document["names"][name] = name_entry(
                name, history=_HISTORY.get((session_date, name)), today=by_name[name], opening=opening,
                session_date=session_date, contracts=contracts, marked=marked)
        cursor.execute("RELEASE SAVEPOINT index_noise_band_line")
    except Exception as error:  # noqa: BLE001 - evidence only
        document["status"] = "FAILED"
        document["reason"] = f"{type(error).__name__}: {error}"[:200]
        if guarded:
            try:
                cursor.execute("ROLLBACK TO SAVEPOINT index_noise_band_line")
                cursor.execute("RELEASE SAVEPOINT index_noise_band_line")
            except Exception:  # noqa: BLE001
                document["savepoint"] = "ROLLBACK_FAILED"
    document["seconds"] = round(time.perf_counter() - started, 3)
    return _emit(document)


def _emit(document: dict) -> dict:
    try:
        print(f"{INDEX_NOISE_BAND_RECORD_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001
        pass
    return document


__all__ = [
    "INDEX_NOISE_BAND_RECORD_EVENT", "INDEX_NOISE_BAND_SETTING", "POLICY_SHA256", "POLICY_VERSION", "band",
    "band_signal", "history_from_rows", "mode", "name_entry", "nearest_same_day", "record_index_noise_band",
    "session_moves", "sigma_by_slot",
]
