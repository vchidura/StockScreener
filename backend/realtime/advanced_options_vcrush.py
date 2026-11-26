"""G106 V-CRUSH (Nov 23 2026): volatility-crush setups per Options underlying, RECORD only, in the Options scheduler.

What it observes (user, Nov 23: "volume > 5x average, IV percentile > 90", built as a strategy detector, record-only
first): a name whose implied volatility is extreme against its realized volatility and against its own recent history,
with an option-volume surge, the setup a premium seller fades (credit vertical / iron condor around the expected move),
typically before an event. A year of IV history does not exist (the daily close snapshots `rt.option_breadth_daily`
start Nov 9), so v1 measures IV against realized volatility and against the history that exists, and says how much:
- IV: the ATM implied volatility at 7 and 30 calendar days of the window's newest COMPLETE chain capture, computed
  exactly as V-TERM / the A2 IV summary (`advanced_options_vterm.term_from_rows`: our IV on the quote midpoint, ATM IV
  per listed expiry from `chain_analysis.analyze_expirations`, total-variance interpolation between the two listed
  expiries bracketing the tenor, never extrapolation). Only rows within `atm_strike_band` of spot and 1..45 DTE are
  read: ATM IV depends only on the two strikes bracketing the forward of each expiry (comparability is per row), so the
  value equals the full chain's whenever a strike on each side lies in the band (else ATM_IV_INSUFFICIENT, visible);
- realized: HV20 / HV30 (close-to-close, annualized) from the session's Options reference state
  (`rt.advanced_options_reference_state_members`, HISTORICAL_VOLATILITY; the same facts the package evidence binds);
- richness: per tenor min(IV / HV20, IV / HV30); the name's rich tenor is the one with the larger value (an event
  shows in the 7-day tenor first: NVDA Nov 17, the session before its earnings, 7d IV 0.996 = 1.69x HV20, 30d 1.13x);
- own history: the mid-rank percentile of the rich tenor's IV among the same tenor's closing IVs of the name's previous
  sessions (`rt.option_breadth_daily`, final capture, the same band and computation; at most `history_max_sessions`).
  `history_n` says how many sessions the percentile uses; under `full_history_sessions` (20) the name carries the flag
  IV_PERCENTILE_HISTORY_SHORT, and under `min_history_sessions` (5) there is no percentile (reason
  VCRUSH_IV_PERCENTILE_UNAVAILABLE);
- volume: the capture's total day volume (all its contracts) against the name's average daily total over the same
  history sessions, scaled to the session time elapsed at the window's cutoff (floored at `min_elapsed_fraction`: the
  U-shaped intraday volume would otherwise make every early window a surge);
- market: a single stock is rich only if its richness is at least `idiosyncratic_ratio` times SPY's at the same tenor
  (a market-wide IV spike is not a crush setup on one name; Nov 20's close had every name rich, SPY 1.69x on 7d);
- event: the name's earnings dates from the E-EARN calendar (`ref.market_event_revisions`, coverage
  `ref.market_event_coverage`), next / last date and days to it, as fields (a crush play is typically around an event).
Verdict per name: CRUSH_SETUP (every condition), RICH_IV (rich, high percentile, idiosyncratic; only the volume
condition missing) or NONE, with the reasons. Strategy expression (a candidate structure, never a package): an iron
condor on the event expiry (the first listed expiry after the next earnings date within `event_lookahead_days`)
or else the listed expiry nearest `structure_target_dte`: short strikes at the first listed strikes beyond spot +/- the
expected move (ATM IV of that expiry x sqrt(T) x spot), wings at least `wing_fraction` x the move further out, priced
at the natural (short bid - long ask) from the same capture. The O3 locator does not fit here: it runs on the window's
watched contracts and needs an O1 activity source on a leg; this reads the captured chain.

`REALTIME_V3_VCRUSH`, read by the Options scheduler at start:
| OFF (default, unset, blank) | nothing: no SQL, no line, no key in the cycle result, the cycle call unchanged |
| RECORD | after each window's chain capture (after the other RECORD lanes): one short read-only transaction (statement
           timeout 20 s; the first window of a session also reads the session context: history, HV, earnings), one
           `OPTIONS_VCRUSH_RECORD` line per window (< 15,000 bytes) and once per session one `OPTIONS_VCRUSH_HISTORY`
           line; nothing is written, nothing reads it |
ON is refused (no consumer exists), like any other value: the scheduler refuses to start. Recording never fails the
window or the cycle: an error logs `OPTIONS_VCRUSH_RECORD_FAILED {reason}` and one DEGRADED fault.
"""
from __future__ import annotations

import math
import os
import time
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from statistics import mean, median
from typing import Callable, Mapping, Sequence

from .advanced_options_levels import (
    FAULT_SERVICE,
    _breadth_complete,
    _failure_reason,
    _moment,
    _print_line,
    record_parts,
)
from .advanced_options_slot_rotation import CAPTURES_SQL
from .contracts import canonical_sha256
from .fault_journal import emit_fault

VCRUSH_SETTING = "REALTIME_V3_VCRUSH"
VCRUSH_SETTING_EVENT = "OPTIONS_VCRUSH_SETTING"
VCRUSH_RECORD_EVENT = "OPTIONS_VCRUSH_RECORD"
VCRUSH_HISTORY_EVENT = "OPTIONS_VCRUSH_HISTORY"
VCRUSH_RECORD_FAILED_EVENT = "OPTIONS_VCRUSH_RECORD_FAILED"
VERSION = "options-vcrush-record-v1"
STATEMENT_TIMEOUT = "20s"
CONTEXT_MAXIMUM_ATTEMPTS = 3

CRUSH_SETUP, RICH_IV, NONE = "CRUSH_SETUP", "RICH_IV", "NONE"
HISTORY_SHORT_FLAG = "IV_PERCENTILE_HISTORY_SHORT"
_VOLUME_REASONS = frozenset({"VCRUSH_VOLUME_BELOW", "VCRUSH_VOLUME_UNAVAILABLE"})


@dataclass(frozen=True)
class VcrushPolicy:
    """The lane's thresholds; each value's reason is in DESIGN.md (strategy-detectors-20261123) and `POLICY_REASONS`."""

    version: str = VERSION
    tenor_days: tuple = (7, 30)
    atm_strike_band: float = 0.03
    max_dte: int = 45
    rich_ratio: float = 1.5
    high_percentile: float = 90.0
    min_history_sessions: int = 5
    full_history_sessions: int = 20
    history_max_sessions: int = 20
    volume_surge_ratio: float = 5.0
    min_elapsed_fraction: float = 0.25
    idiosyncratic_ratio: float = 1.2
    market_name: str = "SPY"
    index_names: tuple = ("IWM", "QQQ", "SPY")
    event_lookahead_days: int = 21
    event_lookback_days: int = 3
    structure_target_dte: int = 30
    structure_min_dte: int = 1
    wing_fraction: float = 0.5
    structure_band_cap: float = 0.6
    max_structure_names: int = 4
    applied: bool = False
    execution_permission: bool = False


POLICY_REASONS = {
    "atm_strike_band": "ATM IV needs only the two strikes bracketing each expiry's forward; 3% holds a strike on each "
                       "side for every Options name (widest step ~2.5% of spot) and cuts the read ~6x vs 25%",
    "max_dte": "the 30-day tenor's upper bracket is a listed expiry <= 37 days out for every name; 45 bounds the read",
    "rich_ratio": "IV/HV ran 0.6-1.2 on Nov 9-19 for the 16 names (variance premium); 1.5 is well outside that and "
                  "below NVDA's pre-earnings 7d 1.69 (Nov 17)",
    "high_percentile": "the user's spec (IV percentile > 90)",
    "min_history_sessions": "as V-SKEW: fewer than 5 sessions make a percentile meaningless",
    "full_history_sessions": "the brief: mark IV_PERCENTILE_HISTORY_SHORT under 20 sessions (one trading month)",
    "volume_surge_ratio": "the user's spec (volume > 5x average)",
    "min_elapsed_fraction": "intraday volume is U-shaped; a linear clock would make every early window a surge",
    "idiosyncratic_ratio": "a crush play is name-specific; Nov 20's close had every name rich (SPY 1.69x on 7d)",
    "event_lookahead_days": "an event within three weeks is inside the front monthly a seller would use",
    "wing_fraction": "wings half an expected move beyond the shorts keep the max loss bounded and the credit material",
}


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    document = {**asdict(VcrushPolicy()), "reasons": POLICY_REASONS,
                "iv": "A2 ATM IV (local IV, analyze_expirations), total-variance interpolation, no extrapolation",
                "hv": "reference state HISTORICAL_VOLATILITY HV20 / HV30 (close-to-close, annualized)",
                "history": "rt.option_breadth_daily final capture, same band and computation (closing IVs)",
                "percentile": "mid-rank: (below + equal/2) / n x 100",
                "verdicts": {CRUSH_SETUP: "every condition", RICH_IV: "every condition but the volume", NONE: "else"}}
    return document, canonical_sha256(document)


# ---- the switch ------------------------------------------------------------------------------------------------------

class VcrushMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_vcrush_mode(raw: object) -> VcrushMode:
    if isinstance(raw, VcrushMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{VCRUSH_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or VcrushMode.OFF.value
    if value == "ON":
        raise ValueError(f"{VCRUSH_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: V-CRUSH is a "
                         "record-only strategy detector, nothing acts on it)")
    try:
        return VcrushMode(value)
    except ValueError:
        raise ValueError(f"{VCRUSH_SETTING} must be OFF or RECORD, not {raw!r}") from None


def vcrush_mode(environ: Mapping[str, str] | None = None) -> VcrushMode:
    """`REALTIME_V3_VCRUSH`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_vcrush_mode((os.environ if environ is None else environ).get(VCRUSH_SETTING))


# ---- SQL -------------------------------------------------------------------------------------------------------------

READ_COLUMNS = (
    "underlying", "contract_ticker", "contract_type", "expiration_date", "strike_price", "day_volume", "open_interest",
    "bid", "ask", "local_iv", "local_delta", "spot", "underlying_price", "risk_free_rate", "dividend_yield",
    "observed_at",
)
_PAIRS = "(underlying,observed_at) IN (SELECT * FROM unnest(%(names)s::text[],%(observed)s::timestamptz[]))"
_ATM_BAND = ("expiration_date>session_date AND expiration_date<=session_date+%(max_dte)s "
             "AND abs(strike_price/NULLIF(COALESCE(spot,underlying_price),0)-1)<=%(band)s")
CURRENT_SQL = (
    f"SELECT {','.join(READ_COLUMNS)} FROM rt.option_breadth_current WHERE session_date=%(session)s AND {_PAIRS} "
    f"AND {_ATM_BAND} ORDER BY underlying,expiration_date,strike_price,contract_type"
)
VOLUME_SQL = (
    "SELECT underlying,sum(day_volume) AS volume,count(*) AS contracts,count(day_volume) AS known "
    f"FROM rt.option_breadth_current WHERE session_date=%(session)s AND {_PAIRS} GROUP BY underlying"
)
STRUCTURE_SQL = (
    f"SELECT {','.join(READ_COLUMNS)} FROM rt.option_breadth_current WHERE session_date=%(session)s "
    "AND underlying=%(name)s AND observed_at=%(observed)s AND expiration_date=%(expiry)s "
    "AND abs(strike_price/NULLIF(COALESCE(spot,underlying_price),0)-1)<=%(band)s ORDER BY strike_price,contract_type"
)
HISTORY_SESSIONS_SQL = (
    "SELECT DISTINCT session_date FROM rt.option_breadth_daily WHERE session_date<%s "
    "ORDER BY session_date DESC LIMIT %s"
)
HISTORY_SQL = (
    f"SELECT session_date,{','.join(READ_COLUMNS)} FROM rt.option_breadth_daily "
    f"WHERE session_date=ANY(%(sessions)s) AND final_capture AND underlying=ANY(%(names)s) AND {_ATM_BAND} "
    "ORDER BY session_date,underlying,expiration_date,strike_price,contract_type"
)
HISTORY_VOLUME_SQL = (
    "SELECT session_date,underlying,sum(day_volume) AS volume FROM rt.option_breadth_daily "
    "WHERE session_date=ANY(%(sessions)s) AND final_capture AND underlying=ANY(%(names)s) "
    "GROUP BY session_date,underlying"
)
# HV20 / HV30 come from the previous sessions' final daily bars (`market_cutoff` = the previous close), so the session's
# newest reference state carries the same values as its first (one distinct value per name and session, Nov 9-20); the
# state is built ~2-3 minutes after the first Equity cutoff, so it is read without a known_at bound, and again on each
# window until it exists.
HV_SQL = (
    "SELECT member_key,member_document->>'annualized_volatility' AS hv,member_document->>'market_cutoff' AS cutoff "
    "FROM rt.advanced_options_reference_state_members WHERE member_kind='HISTORICAL_VOLATILITY' AND state_id=("
    "SELECT state_id FROM rt.advanced_options_reference_states WHERE session_date=%s "
    "ORDER BY known_at DESC LIMIT 1)"
)
SECURITIES_SQL = (
    "SELECT DISTINCT ON (ticker) ticker,security_id::text AS security_id FROM ref.security_revisions "
    "WHERE ticker=ANY(%s) AND effective_from<=%s AND observed_at<=%s AND (effective_to IS NULL OR effective_to>%s) "
    "ORDER BY ticker,effective_from DESC,observed_at DESC"
)
EARNINGS_COVERAGE_SQL = (
    "SELECT security_id::text AS security_id,max(window_end) AS covered_through FROM ref.market_event_coverage "
    "WHERE security_id=ANY(%s::uuid[]) AND event_type='EARNINGS' AND verdict IN ('COVERED','KNOWN_NO_EVENT') "
    "AND checked_at<=%s AND valid_until>%s GROUP BY 1"
)
EARNINGS_SQL = (
    "SELECT DISTINCT ON (source,event_key) security_id::text AS security_id,event_date,status "
    "FROM ref.market_event_revisions AS event WHERE security_id=ANY(%s::uuid[]) AND event_type='EARNINGS' "
    "AND event_date BETWEEN %s AND %s AND observed_at<=%s AND received_at<=%s AND valid_until>%s "
    "AND NOT EXISTS (SELECT 1 FROM ref.market_event_revisions AS newer "
    "WHERE newer.supersedes_revision_id=event.revision_id AND newer.observed_at<=%s) "
    "ORDER BY source,event_key,observed_at DESC,revision_id"
)


# ---- helpers ---------------------------------------------------------------------------------------------------------

def _value(row, index: int, name: str):
    return row[name] if isinstance(row, Mapping) else row[index]


def _records(cursor, names: Sequence[str]) -> list[dict]:
    return [dict(row) if isinstance(row, Mapping) else dict(zip(names, row)) for row in cursor.fetchall()]


def _day(value) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _round(value, digits=4):
    return None if value is None else round(float(value), digits)


def percentile(value: float, history: Sequence[float]) -> float | None:
    """Mid-rank percentile of `value` among `history` (0..100), None without history (V-SKEW's)."""
    if not history:
        return None
    below = sum(1 for item in history if item < value)
    equal = sum(1 for item in history if item == value)
    return round(100.0 * (below + 0.5 * equal) / len(history), 1)


def session_fraction(cutoff: datetime, session_open: datetime, session_close: datetime) -> float:
    """The share of the regular session elapsed at `cutoff` (0..1)."""
    total = (session_close - session_open).total_seconds()
    if total <= 0:
        return 1.0
    return min(max((cutoff - session_open).total_seconds() / total, 0.0), 1.0)


@lru_cache(maxsize=8)
def _session_bounds(session_date: date) -> tuple[datetime, datetime]:
    from options.calendar import OptionExchangeCalendar

    calendar = OptionExchangeCalendar()
    return calendar.session_open(session_date), calendar.session_close(session_date)


# ---- the IV of one capture (V-TERM's computation on the band rows) ---------------------------------------------------

def term_ivs(rows: Sequence[Mapping], *, observed_at: datetime, tenors: Sequence[int]) -> dict:
    """{"status", "iv": {"7": x|None, ...}, "method": {...}, "reasons": {...}} from one capture's band rows (pure)."""
    from .advanced_options_vterm import term_from_rows

    term = term_from_rows([{**row, "expiration_date": _day(row["expiration_date"])} for row in rows],
                          observed_at=_moment(observed_at), tenors=tuple(tenors))
    if term.get("status") != "OK":
        return {"status": str(term.get("status")), "iv": {}, "method": {}}
    ivs, methods = {}, {}
    for days in tenors:
        tenor = term.get(f"tenor_{days}") or {}
        method = tenor.get("method")
        usable = tenor.get("iv") is not None and float(tenor["iv"]) > 0 and method != "FLAT_EXTRAPOLATION"
        ivs[str(days)] = float(tenor["iv"]) if usable else None
        methods[str(days)] = method
    return {"status": "OK", "iv": ivs, "method": methods}


# ---- the session context (once per session) --------------------------------------------------------------------------

@dataclass
class VcrushContext:
    session: date
    state: str = "NOT_LOADED"
    attempts: int = 0
    sessions: list = field(default_factory=list)
    iv: dict = field(default_factory=dict)  # name -> tenor -> [(session, iv)]
    volume: dict = field(default_factory=dict)  # name -> [(session, total day volume)]
    hv: dict = field(default_factory=dict)  # name -> {"20": x, "30": y}
    hv_cutoff: str | None = None
    earnings: dict = field(default_factory=dict)  # name -> {"covered": bool, "dates": [...]}
    failed: dict = field(default_factory=dict)
    rows: int = 0
    read_seconds: float | None = None
    compute_seconds: float | None = None
    error: str | None = None


def read_context_cursor(cursor, *, session_date: date, names: Sequence[str], known_by: datetime,
                        policy_value: VcrushPolicy) -> tuple[list, dict, dict, dict, dict, int]:
    """(sessions, history band rows by (session, name), history volumes, HV, earnings, row count)."""
    names = sorted(names)
    cursor.execute(HISTORY_SESSIONS_SQL, (session_date, policy_value.history_max_sessions))
    sessions = sorted(_day(_value(row, 0, "session_date")) for row in cursor.fetchall())
    groups: dict[tuple[date, str], list[dict]] = {}
    volumes: dict[str, list] = {}
    count = 0
    if sessions and names:
        parameters = {"sessions": sessions, "names": names, "max_dte": policy_value.max_dte,
                      "band": policy_value.atm_strike_band}
        cursor.execute(HISTORY_SQL, parameters)
        for item in _records(cursor, ("session_date",) + READ_COLUMNS):
            key = (_day(item.pop("session_date")), str(item["underlying"]).strip().upper())
            groups.setdefault(key, []).append(item)
            count += 1
        cursor.execute(HISTORY_VOLUME_SQL, parameters)
        for item in _records(cursor, ("session_date", "underlying", "volume")):
            if item["volume"] is not None:
                volumes.setdefault(str(item["underlying"]).strip().upper(), []).append(
                    (_day(item["session_date"]), int(item["volume"])))
    hv, hv_cutoff = read_hv_cursor(cursor, session_date=session_date)
    earnings: dict[str, dict] = {}
    cursor.execute(SECURITIES_SQL, (names, known_by, known_by, known_by))
    securities = {str(item["security_id"]): str(item["ticker"]).strip().upper()
                  for item in _records(cursor, ("ticker", "security_id"))}
    if securities:
        ids = sorted(securities)
        cursor.execute(EARNINGS_COVERAGE_SQL, (ids, known_by, known_by))
        for item in _records(cursor, ("security_id", "covered_through")):
            earnings[securities[str(item["security_id"])]] = {"covered": True, "covered_through": str(
                item["covered_through"])[:10] if item["covered_through"] is not None else None, "dates": []}
        cursor.execute(EARNINGS_SQL, (ids, session_date - timedelta(days=policy_value.event_lookback_days),
                                      session_date + timedelta(days=policy_value.event_lookahead_days),
                                      known_by, known_by, known_by, known_by))
        for item in _records(cursor, ("security_id", "event_date", "status")):
            name = securities.get(str(item["security_id"]))
            if name is None:
                continue
            entry = earnings.setdefault(name, {"covered": False, "covered_through": None, "dates": []})
            entry["dates"].append(str(_day(item["event_date"])))
        for entry in earnings.values():
            entry["dates"] = sorted(set(entry["dates"]))
    return sessions, groups, volumes, hv, {"earnings": earnings, "hv_cutoff": hv_cutoff}, count


def read_hv_cursor(cursor, *, session_date: date) -> tuple[dict, str | None]:
    """name -> {"20": hv, "30": hv} of the session's newest reference state, and the bars' market cutoff."""
    hv: dict[str, dict] = {}
    hv_cutoff = None
    cursor.execute(HV_SQL, (session_date,))
    for item in _records(cursor, ("member_key", "hv", "cutoff")):
        name, _, window = str(item["member_key"]).partition(":HV")
        if item["hv"] is not None and window in ("20", "30"):
            hv.setdefault(name.strip().upper(), {})[window] = float(item["hv"])
            hv_cutoff = hv_cutoff or item["cutoff"]
    return hv, hv_cutoff


def history_ivs(groups: Mapping[tuple[date, str], list], *, tenors: Sequence[int]) -> tuple[dict, dict]:
    """name -> tenor -> [(session, iv)] (available only) and the (session, name) groups that failed."""
    values: dict[str, dict[str, list]] = {}
    failed: dict[str, str] = {}
    for (session, name), rows in sorted(groups.items()):
        try:
            observed = max(_moment(row["observed_at"]) for row in rows)
            term = term_ivs(rows, observed_at=observed, tenors=tenors)
        except Exception as error:  # noqa: BLE001 - this session of this name only
            failed[f"{session}:{name}"] = f"{type(error).__name__}: {error}"[:120]
            continue
        for days, value in term.get("iv", {}).items():
            if value is not None:
                values.setdefault(name, {}).setdefault(days, []).append((session, value))
    return values, failed


# ---- the event -------------------------------------------------------------------------------------------------------

def event_fields(entry: Mapping | None, session_date: date) -> dict:
    """The E-EARN fields of a name: coverage, the next date on/after the session, the last one before it, days."""
    if not entry:
        return {"earnings": "NOT_COVERED", "next_earnings": None, "days_to_earnings": None, "last_earnings": None}
    dates = [date.fromisoformat(item) for item in entry.get("dates") or ()]
    upcoming = [item for item in dates if item >= session_date]
    past = [item for item in dates if item < session_date]
    following = min(upcoming) if upcoming else None
    return {
        "earnings": "COVERED" if entry.get("covered") else "DATES_WITHOUT_COVERAGE",
        "next_earnings": None if following is None else str(following),
        "days_to_earnings": None if following is None else (following - session_date).days,
        "last_earnings": None if not past else str(max(past)),
    }


# ---- the candidate structure (iron condor around the expected move) --------------------------------------------------

def _expiry_atm(rows: Sequence[Mapping], expiry: date, observed_at: datetime) -> tuple[float | None, float | None]:
    """(ATM IV, years) of one expiry from its rows (A2's computation)."""
    from .options_iv_summary_read import _analytics, _inputs, year_fraction

    years = year_fraction(expiry, observed_at)
    mine = [{**row, "expiration_date": expiry, "_years": years} for row in rows
            if _day(row["expiration_date"]) == expiry]
    spot_value = next((row["spot"] for row in mine if row.get("spot")), None) or next(
        (row["underlying_price"] for row in mine if row.get("underlying_price")), None)
    if not mine or years is None or spot_value is None:
        return None, years
    item = _analytics(_inputs(mine, spot=Decimal(str(spot_value)), observed_at=observed_at, provider=False,
                              carry=(0.0, 0.0))).get(expiry)
    return (None if item is None or item.atm_iv is None else float(item.atm_iv)), years


def choose_expiry(expiries: Sequence[date], *, session_date: date, next_earnings: str | None,
                  policy_value: VcrushPolicy) -> tuple[date | None, str]:
    """The structure's expiry: the first listed one after the next earnings date within the lookahead (EVENT; strictly
    after it, since the calendar does not say before or after the open), else the one nearest `structure_target_dte`
    (TARGET_DTE); at least `structure_min_dte` days out."""
    listed = sorted(item for item in expiries if (item - session_date).days >= policy_value.structure_min_dte)
    if not listed:
        return None, "NO_EXPIRY"
    if next_earnings is not None:
        event = date.fromisoformat(next_earnings)
        if (event - session_date).days <= policy_value.event_lookahead_days:
            after = [item for item in listed if item > event]
            if after:
                return after[0], "EVENT"
    target = session_date + timedelta(days=policy_value.structure_target_dte)
    return min(listed, key=lambda item: (abs((item - target).days), item)), "TARGET_DTE"


def condor(rows: Sequence[Mapping], *, spot: float, move: float, wing_fraction: float) -> dict:
    """The iron condor around +/- `move` from one expiry's rows (contract_type, strike_price, bid, ask,
    contract_ticker): shorts at the first listed strikes beyond the move, wings at least `wing_fraction` x move further
    out; natural credit (short bid - long ask). Pure."""
    calls = sorted((row for row in rows if str(row["contract_type"]).lower().startswith("c")),
                   key=lambda row: float(row["strike_price"]))
    puts = sorted((row for row in rows if str(row["contract_type"]).lower().startswith("p")),
                  key=lambda row: -float(row["strike_price"]))
    wing = wing_fraction * move

    def side(listed, sign):
        short = next((row for row in listed if sign * (float(row["strike_price"]) - spot) >= move), None)
        if short is None:
            return None, "SHORT_STRIKE_OUTSIDE_READ"
        long = next((row for row in listed
                     if sign * (float(row["strike_price"]) - float(short["strike_price"])) >= wing), None)
        if long is None:
            return None, "WING_STRIKE_OUTSIDE_READ"
        bid, ask = short.get("bid"), long.get("ask")
        if bid is None or ask is None or not float(bid) > 0:
            return None, "NO_QUOTE"
        width = abs(float(long["strike_price"]) - float(short["strike_price"]))
        credit = float(bid) - float(ask)
        return {"short": short["contract_ticker"], "long": long["contract_ticker"],
                "short_strike": float(short["strike_price"]), "long_strike": float(long["strike_price"]),
                "width": round(width, 4), "credit": round(credit, 4),
                "short_delta": _round(short.get("local_delta"), 3)}, None

    call_side, call_reason = side(calls, 1)
    put_side, put_reason = side(puts, -1)
    if call_side is None or put_side is None:
        return {"status": "UNAVAILABLE", "reason": call_reason or put_reason}
    credit = call_side["credit"] + put_side["credit"]
    width = max(call_side["width"], put_side["width"])
    return {
        "status": "OK" if credit > 0 else "NO_NATURAL_CREDIT", "kind": "IRON_CONDOR", "call": call_side,
        "put": put_side, "credit": round(credit, 4), "max_loss": round(width - credit, 4),
        "credit_to_width": round(credit / width, 4) if width else None,
        "breakevens": [round(put_side["short_strike"] - credit, 4), round(call_side["short_strike"] + credit, 4)],
        "price_basis": "NATURAL_FROM_CAPTURE",
    }


# ---- the per-name evaluation (pure) ----------------------------------------------------------------------------------

def evaluate_name(name: str, *, ivs: Mapping, volume: int | None, elapsed: float, context: VcrushContext,
                  market: Mapping[str, float] | None, policy_value: VcrushPolicy, session_date: date) -> dict:
    """The name's metrics, verdict and reasons (the structure is added by the caller). `market`: SPY's richness per
    tenor (None when SPY has none)."""
    hv = context.hv.get(name) or {}
    hv20, hv30 = hv.get("20"), hv.get("30")
    entry: dict[str, object] = {"underlyer": name, "hv20": _round(hv20), "hv30": _round(hv30)}
    reasons: list[str] = []
    flags: list[str] = []
    richness: dict[str, float] = {}
    for days in (str(item) for item in policy_value.tenor_days):
        iv = ivs.get(days)
        entry[f"iv{days}"] = _round(iv)
        if iv is None or not hv20 or not hv30:
            continue
        r20, r30 = iv / hv20, iv / hv30
        entry[f"iv{days}_hv20"], entry[f"iv{days}_hv30"] = round(r20, 3), round(r30, 3)
        richness[days] = min(r20, r30)
    if not hv20 or not hv30:
        reasons.append("VCRUSH_HV_UNAVAILABLE")
    if not ivs or all(value is None for value in ivs.values()):
        reasons.append("VCRUSH_IV_UNAVAILABLE")
    tenor = None if not richness else max(richness, key=lambda key: (richness[key], -int(key)))
    rich = None if tenor is None else richness[tenor]
    entry.update({"tenor": None if tenor is None else int(tenor), "richness": _round(rich, 3)})
    if rich is not None and rich < policy_value.rich_ratio:
        reasons.append("VCRUSH_IV_NOT_RICH")
    # Own history: the rich tenor's closing IVs of the previous sessions.
    history = [] if tenor is None else [value for _session, value in (context.iv.get(name) or {}).get(tenor, [])]
    entry["history_n"] = len(history)
    entry["history_since"] = None if tenor is None or not history else str(
        min(session for session, _value in context.iv[name][tenor]))
    if len(history) < policy_value.full_history_sessions:
        flags.append(HISTORY_SHORT_FLAG)
    pct = None
    if tenor is not None and len(history) >= policy_value.min_history_sessions:
        pct = percentile(float(ivs[tenor]), history)
        entry["history_range"] = [_round(min(history)), _round(median(history)), _round(max(history))]
    entry["iv_pct"] = pct
    if tenor is not None:
        if pct is None:
            reasons.append("VCRUSH_IV_PERCENTILE_UNAVAILABLE")
        elif pct < policy_value.high_percentile:
            reasons.append("VCRUSH_IV_PERCENTILE_BELOW")
    # Market: a single stock must be richer than SPY by the idiosyncratic ratio; an index ETF's richness is the market's
    # own (flagged, not a reason).
    if name in policy_value.index_names:
        flags.append("MARKET_INDEX")
    elif rich is not None:
        spy = None if not market else market.get(tenor)
        entry["vs_market"] = None if not spy else round(rich / spy, 3)
        if spy and rich / spy < policy_value.idiosyncratic_ratio:
            reasons.append("VCRUSH_MARKET_WIDE")
    # Volume against the history's average daily total, scaled to the elapsed session.
    volumes = [value for _session, value in context.volume.get(name, [])]
    average = mean(volumes) if volumes else None
    scaled = None if not average else average * max(elapsed, policy_value.min_elapsed_fraction)
    ratio = None if volume is None or not scaled else volume / scaled
    entry.update({"volume": volume, "volume_avg": None if average is None else int(round(average)),
                  "volume_n": len(volumes), "volume_ratio": _round(ratio, 3)})
    if ratio is None:
        reasons.append("VCRUSH_VOLUME_UNAVAILABLE")
    elif ratio < policy_value.volume_surge_ratio:
        reasons.append("VCRUSH_VOLUME_BELOW")
    entry.update(event_fields(context.earnings.get(name), session_date))
    if not reasons:
        verdict = CRUSH_SETUP
    elif rich is not None and set(reasons) <= _VOLUME_REASONS:
        verdict = RICH_IV
    else:
        verdict = NONE
    entry.update({"verdict": verdict, "reasons": reasons, "flags": flags})
    return entry


_VERDICT_ORDER = {CRUSH_SETUP: 0, RICH_IV: 1, NONE: 2}


# ---- reads -----------------------------------------------------------------------------------------------------------

@dataclass
class VcrushRead:
    captures: dict
    complete: dict
    rows: dict = field(default_factory=dict)
    volume: dict = field(default_factory=dict)
    seconds: float = 0.0
    state: str = "READ"


def read_current_cursor(cursor, *, session_date: date, equity_cutoff: datetime,
                        policy_value: VcrushPolicy) -> VcrushRead:
    """The window's captures and, for the COMPLETE names, the ATM band rows and the capture's total day volume."""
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
    read = VcrushRead(captures=captures, complete=complete)
    if complete:
        names = sorted(complete)
        parameters = {"session": session_date, "names": names, "observed": [complete[name] for name in names],
                      "max_dte": policy_value.max_dte, "band": policy_value.atm_strike_band}
        cursor.execute(CURRENT_SQL, parameters)
        for item in _records(cursor, READ_COLUMNS):
            name = str(item.get("underlying") or "").strip().upper()
            if name in complete and _moment(item.get("observed_at")) == complete[name]:
                read.rows.setdefault(name, []).append(item)
        cursor.execute(VOLUME_SQL, parameters)
        for item in _records(cursor, ("underlying", "volume", "contracts", "known")):
            if item["volume"] is not None:
                read.volume[str(item["underlying"]).strip().upper()] = int(item["volume"])
    read.seconds = round(time.monotonic() - started, 3)
    return read


def read_structure_cursor(cursor, *, session_date: date, name: str, observed_at: datetime, expiry: date,
                          band: float) -> list[dict]:
    cursor.execute(STRUCTURE_SQL, {"session": session_date, "name": name, "observed": observed_at, "expiry": expiry,
                                   "band": band})
    return _records(cursor, READ_COLUMNS)


# ---- the recorder ----------------------------------------------------------------------------------------------------

class VcrushRecorder:
    """The scheduler's V-CRUSH recorder: one per process; it keeps the session's context only."""

    def __init__(
        self,
        mode: VcrushMode | str,
        *,
        emit: Callable[[str, Mapping[str, object]], None] = _print_line,
        fault: Callable[..., object] = emit_fault,
        policy_value: VcrushPolicy | None = None,
        bounds: Callable[[date], tuple[datetime, datetime]] = _session_bounds,
    ) -> None:
        self.mode = parse_vcrush_mode(mode)
        self._emit, self._fault = emit, fault
        self._policy = policy_value or VcrushPolicy()
        self._bounds = bounds
        self._context: VcrushContext | None = None
        # G106 I-LEVEL (Nov 23): None unless the I-LEVEL recorder attached itself; then it receives each recorded
        # window's equity cutoff and name entries (nothing else changes).
        self._observer = None

    def attach_observer(self, observer: Callable[..., object]) -> None:
        """G106 I-LEVEL: `observer(equity_cutoff, names)` after each recorded window (never fails it)."""
        self._observer = observer

    def start(self) -> None:
        """The start line (RECORD only). Never raises."""
        if self.mode is VcrushMode.OFF:
            return
        try:
            from options.analytics import chain_analysis  # noqa: F401

            from . import advanced_options_projection, advanced_options_vterm, options_iv_summary_read  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
        try:
            document, sha = policy()
            line = {"mode": self.mode.value, "setting": VCRUSH_SETTING, "version": VERSION, "applied": False,
                    "policy": document, "policy_sha256": sha}
        except Exception as error:  # noqa: BLE001
            line = {"mode": self.mode.value, "setting": VCRUSH_SETTING, "version": VERSION, "applied": False,
                    "policy": None, "policy_error": f"{type(error).__name__}: {error}"[:200]}
        self._safe_emit(VCRUSH_SETTING_EVENT, line)

    def record_window(
        self,
        provider,
        *,
        session_date: date,
        equity_cutoff: datetime,
        window_id: str | None,
        breadth: Mapping[str, object] | None = None,
    ) -> dict[str, object] | None:
        """OFF: None and nothing else. RECORD: the window's names, logged; a short summary for the cycle result. Never
        raises."""
        if self.mode is VcrushMode.OFF:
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

    def _context_due(self, session_date: date) -> bool:
        if self._context is None or self._context.session != session_date:
            self._context = VcrushContext(session=session_date)
        context = self._context
        return context.state != "LOADED" and context.attempts < CONTEXT_MAXIMUM_ATTEMPTS

    def _record(self, provider, *, session_date, equity_cutoff, window_id, breadth, started):
        from .database_access_v2 import APP_ROLE

        policy_value = self._policy
        _document, sha = policy()
        load_context = self._context_due(session_date)
        context = self._context
        tenors = tuple(policy_value.tenor_days)
        groups = None
        structure_rows: dict[str, list] = {}
        hint = _breadth_complete(breadth)
        names_hint = sorted(_breadth_names(breadth))
        if hint is not None and not hint:
            read = VcrushRead(captures={}, complete={}, state="SKIPPED_NO_COMPLETE_CAPTURE")
            plan: list = []
        else:
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                read = read_current_cursor(unit.cursor, session_date=session_date, equity_cutoff=equity_cutoff,
                                           policy_value=policy_value)
                if load_context:
                    context.attempts += 1
                    unit.cursor.execute("SAVEPOINT vcrush_context")
                    try:
                        context_started = time.monotonic()
                        names = sorted(set(read.captures) | set(names_hint))
                        sessions, groups, volumes, hv, extra, count = read_context_cursor(
                            unit.cursor, session_date=session_date, names=names, known_by=equity_cutoff,
                            policy_value=policy_value)
                        unit.cursor.execute("RELEASE SAVEPOINT vcrush_context")
                        context.sessions, context.volume, context.hv, context.rows = sessions, volumes, hv, count
                        context.earnings, context.hv_cutoff = extra["earnings"], extra["hv_cutoff"]
                        context.read_seconds = round(time.monotonic() - context_started, 3)
                    except Exception as error:  # noqa: BLE001 - the window is still recorded, without context
                        unit.cursor.execute("ROLLBACK TO SAVEPOINT vcrush_context")
                        context.state = "FAILED"
                        context.error = f"{type(error).__name__}: {error}"[:200]
                        groups = None
                if groups is not None:
                    compute_started = time.monotonic()
                    try:
                        context.iv, context.failed = history_ivs(groups, tenors=tenors)
                    except Exception as error:  # noqa: BLE001
                        context.iv, context.state = {}, "FAILED"
                        context.error = f"COMPUTE: {type(error).__name__}: {error}"[:200]
                    else:
                        context.state, context.error = "LOADED", None
                    context.compute_seconds = round(time.monotonic() - compute_started, 3)
                if context.state == "LOADED" and not context.hv:
                    # The session's reference state did not exist yet when the context was read: once per window.
                    unit.cursor.execute("SAVEPOINT vcrush_hv")
                    try:
                        context.hv, context.hv_cutoff = read_hv_cursor(unit.cursor, session_date=session_date)
                        unit.cursor.execute("RELEASE SAVEPOINT vcrush_hv")
                    except Exception:  # noqa: BLE001 - the window is still recorded, without HV
                        unit.cursor.execute("ROLLBACK TO SAVEPOINT vcrush_hv")
                # The names, then the structures of the rich ones (one small read each, bounded).
                plan = self._evaluate(read, session_date=session_date, equity_cutoff=equity_cutoff, tenors=tenors,
                                      names_hint=names_hint)
                rich = [entry for entry in plan if entry.get("verdict") in (CRUSH_SETUP, RICH_IV)
                        and entry.get("_expiry")]
                rich.sort(key=lambda entry: (_VERDICT_ORDER[entry["verdict"]], -(entry.get("richness") or 0.0)))
                for entry in rich[policy_value.max_structure_names:]:
                    entry["structure"] = {"status": "UNAVAILABLE", "reason": "STRUCTURE_CAP"}
                for entry in rich[: policy_value.max_structure_names]:
                    unit.cursor.execute("SAVEPOINT vcrush_structure")
                    try:
                        structure_rows[entry["underlyer"]] = read_structure_cursor(
                            unit.cursor, session_date=session_date, name=entry["underlyer"],
                            observed_at=read.complete[entry["underlyer"]], expiry=entry["_expiry"],
                            band=entry["_band"])
                        unit.cursor.execute("RELEASE SAVEPOINT vcrush_structure")
                    except Exception as error:  # noqa: BLE001 - this name's structure only
                        unit.cursor.execute("ROLLBACK TO SAVEPOINT vcrush_structure")
                        entry["structure"] = {"status": "UNAVAILABLE",
                                              "reason": f"READ:{type(error).__name__}"[:80]}
        if load_context and context.state == "LOADED":
            self._emit_history(session_date, equity_cutoff)
        if load_context and context.state == "FAILED":
            self._safe_fault(
                kind="OPTIONS_VCRUSH_CONTEXT_UNAVAILABLE", severity="DEGRADED", recoverable=True,
                action="RETRY_NEXT_WINDOW" if context.attempts < CONTEXT_MAXIMUM_ATTEMPTS else "NO_CONTEXT",
                service=FAULT_SERVICE, key="context",
                message=f"options V-CRUSH session context read failed at {equity_cutoff}: {context.error}"[:300],
                context={"session": str(session_date), "attempt": context.attempts},
            )
        compute_started = time.monotonic()
        for entry in plan:
            name = entry["underlyer"]
            if name in structure_rows and "structure" not in entry:
                try:
                    entry["structure"] = {**condor(structure_rows[name], spot=entry["_spot"], move=entry["_move"],
                                                   wing_fraction=policy_value.wing_fraction),
                                          "expiry": str(entry["_expiry"]), "expiry_rule": entry["_expiry_rule"],
                                          "expected_move": round(entry["_move"], 4),
                                          "expiry_atm_iv": _round(entry["_expiry_iv"])}
                except Exception as error:  # noqa: BLE001
                    entry["structure"] = {"status": "UNAVAILABLE", "reason": f"COMPUTE:{type(error).__name__}"[:80]}
            for key in [key for key in entry if key.startswith("_")]:
                entry.pop(key)
        names_out = sorted(plan, key=lambda item: (_VERDICT_ORDER.get(item.get("verdict"), 3),
                                                   -(item.get("richness") or 0.0), item["underlyer"]))
        unavailable = {entry["underlyer"]: entry["status"] for entry in names_out if entry.get("status") != "OK"}
        verdicts = {key: sorted(entry["underlyer"] for entry in names_out if entry.get("verdict") == key)
                    for key in (CRUSH_SETUP, RICH_IV)}
        document = {
            "mode": self.mode.value, "session": str(session_date),
            "equity_cutoff": None if equity_cutoff is None else equity_cutoff.isoformat(), "window_id": window_id,
            "version": VERSION, "policy_sha256": sha, "applied": False, "execution_permission": False,
            "read": read.state, "captures": len(read.captures), "complete": len(read.complete),
            "crush_setup": verdicts[CRUSH_SETUP], "rich_iv": verdicts[RICH_IV], "unavailable": unavailable,
            "market": self._market_summary(names_out),
            "context": {"state": context.state, "sessions": len(context.sessions),
                        "first": None if not context.sessions else str(context.sessions[0]),
                        "last": None if not context.sessions else str(context.sessions[-1]),
                        "hv_names": len(context.hv), "hv_cutoff": context.hv_cutoff, "attempts": context.attempts,
                        "error": context.error},
            "names": [entry for entry in names_out if entry.get("status") == "OK"],
            "read_seconds": read.seconds,
            "context_read_seconds": context.read_seconds if load_context else None,
            "context_compute_seconds": context.compute_seconds if load_context else None,
            "compute_seconds": round(time.monotonic() - compute_started, 3),
            "seconds": round(time.monotonic() - started, 3),
        }
        # Nov 25 (log-line bounds): `names` in numbered parts, nothing cut (at 25 names every line was `truncated`).
        for part in record_parts(document, "names", event=VCRUSH_RECORD_EVENT):
            self._emit(VCRUSH_RECORD_EVENT, part)
        if self._observer is not None:
            try:
                self._observer(equity_cutoff, document["names"])
            except Exception:  # noqa: BLE001 - an observer never fails the line or the cycle
                pass
        return {"status": "RECORDED", "mode": self.mode.value, "applied": False, "complete": len(read.complete),
                "crush_setup": len(verdicts[CRUSH_SETUP]), "rich_iv": len(verdicts[RICH_IV]),
                "context": context.state, "seconds": document["seconds"]}

    def _evaluate(self, read: VcrushRead, *, session_date, equity_cutoff, tenors, names_hint) -> list[dict]:
        """Per name the evaluation (pure on the read and the context), with the structure plan of rich names."""
        policy_value, context = self._policy, self._context
        session_open, session_close = self._bounds(session_date)
        elapsed = session_fraction(equity_cutoff, session_open, session_close)
        names = sorted(set(read.captures) | set(names_hint))
        ivs: dict[str, dict] = {}
        out: list[dict] = []
        for name in names:
            if name not in read.complete:
                captured = read.captures.get(name)
                out.append({"underlyer": name, "status": "NOT_CAPTURED" if captured is None else str(captured[0])})
                continue
            rows = read.rows.get(name) or []
            if not rows:
                out.append({"underlyer": name, "status": "NO_BAND_ROWS"})
                continue
            try:
                term = term_ivs(rows, observed_at=read.complete[name], tenors=tenors)
            except Exception as error:  # noqa: BLE001 - this name only
                out.append({"underlyer": name, "status": f"COMPUTE:{type(error).__name__}"[:80]})
                continue
            if term["status"] != "OK":
                out.append({"underlyer": name, "status": term["status"]})
                continue
            ivs[name] = term
        market = None
        spy = ivs.get(policy_value.market_name)
        if spy is not None:
            hv = context.hv.get(policy_value.market_name) or {}
            if hv.get("20") and hv.get("30"):
                market = {days: min(value / hv["20"], value / hv["30"]) for days, value in spy["iv"].items()
                          if value is not None}
        for name, term in sorted(ivs.items()):
            entry = evaluate_name(name, ivs=term["iv"], volume=read.volume.get(name), elapsed=elapsed,
                                  context=context, market=market, policy_value=policy_value,
                                  session_date=session_date)
            entry.update({"status": "OK", "observed_at": read.complete[name].isoformat(),
                          "methods": term["method"], "elapsed": round(elapsed, 3)})
            if entry["verdict"] in (CRUSH_SETUP, RICH_IV):
                self._plan_structure(entry, read.rows[name], read.complete[name], session_date)
            out.append(entry)
        return out

    def _plan_structure(self, entry: dict, rows: list, observed_at: datetime, session_date: date) -> None:
        policy_value = self._policy
        expiries = sorted({_day(row["expiration_date"]) for row in rows})
        expiry, rule = choose_expiry(expiries, session_date=session_date, next_earnings=entry.get("next_earnings"),
                                     policy_value=policy_value)
        if expiry is None:
            entry["structure"] = {"status": "UNAVAILABLE", "reason": rule}
            return
        atm, years = _expiry_atm(rows, expiry, observed_at)
        spot_value = next((row["spot"] for row in rows if row.get("spot")), None) or next(
            (row["underlying_price"] for row in rows if row.get("underlying_price")), None)
        if atm is None or not years or spot_value is None:
            entry["structure"] = {"status": "UNAVAILABLE", "reason": "EXPIRY_ATM_IV_UNAVAILABLE",
                                  "expiry": str(expiry)}
            return
        spot = float(spot_value)
        move = spot * atm * math.sqrt(years)
        band = min((move * (1.0 + policy_value.wing_fraction)) / spot * 1.5 + 0.01, policy_value.structure_band_cap)
        entry.update({"_expiry": expiry, "_expiry_rule": rule, "_expiry_iv": atm, "_spot": spot, "_move": move,
                      "_band": band})

    def _market_summary(self, names: Sequence[dict]) -> dict:
        policy_value = self._policy
        spy = next((entry for entry in names if entry["underlyer"] == policy_value.market_name
                    and entry.get("status") == "OK"), None)
        rich = [entry for entry in names if entry.get("status") == "OK" and (entry.get("richness") or 0)
                >= policy_value.rich_ratio]
        available = [entry for entry in names if entry.get("status") == "OK" and entry.get("richness") is not None]
        return {"name": policy_value.market_name,
                "richness": None if spy is None else spy.get("richness"),
                "tenor": None if spy is None else spy.get("tenor"),
                "rich_names": len(rich), "available": len(available)}

    def _emit_history(self, session_date, equity_cutoff) -> None:
        context = self._context
        self._safe_emit(VCRUSH_HISTORY_EVENT, {
            "mode": self.mode.value, "session": str(session_date),
            "equity_cutoff": None if equity_cutoff is None else equity_cutoff.isoformat(), "version": VERSION,
            "sessions": [str(item) for item in context.sessions], "rows": context.rows,
            "iv": {name: {days: [dict(items).get(session) and round(dict(items)[session], 4)
                                 for session in context.sessions]
                          for days, items in sorted(tenors.items())}
                   for name, tenors in sorted(context.iv.items())},
            "volume": {name: [dict(items).get(session) for session in context.sessions]
                       for name, items in sorted(context.volume.items())},
            "hv": {name: {key: _round(value) for key, value in sorted(values.items())}
                   for name, values in sorted(context.hv.items())},
            "hv_cutoff": context.hv_cutoff,
            "earnings": {name: event_fields(entry, session_date) for name, entry in sorted(context.earnings.items())},
            "failed": context.failed, "read_seconds": context.read_seconds,
            "compute_seconds": context.compute_seconds,
        })

    def _failed(self, reason, detail, *, session_date, equity_cutoff, window_id) -> None:
        cutoff = _moment(equity_cutoff)
        self._safe_emit(VCRUSH_RECORD_FAILED_EVENT, {
            "mode": self.mode.value, "reason": reason, "error": detail, "session": str(session_date),
            "equity_cutoff": None if cutoff is None else cutoff.isoformat(), "window_id": window_id,
            "applied": False,
        })
        self._safe_fault(
            kind="OPTIONS_VCRUSH_RECORD_FAILED", severity="DEGRADED", recoverable=True, action="SKIP_WINDOW",
            service=FAULT_SERVICE, key=reason,
            message=f"options V-CRUSH record failed at {equity_cutoff}: {detail}"[:300],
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


def start_vcrush(mode: VcrushMode | str | None = None, **kwargs) -> VcrushRecorder | None:
    """The scheduler's start: None for OFF (nothing is logged, nothing runs); otherwise the recorder, after its start
    line."""
    mode = vcrush_mode() if mode is None else parse_vcrush_mode(mode)
    if mode is VcrushMode.OFF:
        return None
    recorder = VcrushRecorder(mode, **kwargs)
    recorder.start()
    return recorder


__all__ = [
    "CRUSH_SETUP", "HISTORY_SHORT_FLAG", "NONE", "POLICY_REASONS", "RICH_IV", "VCRUSH_HISTORY_EVENT",
    "VCRUSH_RECORD_EVENT", "VCRUSH_RECORD_FAILED_EVENT", "VCRUSH_SETTING", "VCRUSH_SETTING_EVENT", "VcrushContext",
    "VcrushMode", "VcrushPolicy", "VcrushRead", "VcrushRecorder", "choose_expiry", "condor", "evaluate_name",
    "event_fields", "history_ivs", "parse_vcrush_mode", "percentile", "policy", "read_context_cursor",
    "read_current_cursor", "session_fraction", "start_vcrush", "term_ivs", "vcrush_mode",
]
