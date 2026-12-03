#!/usr/bin/env python3
"""G106 W4 (r204, Dec 2 2026): Options alert outcomes as daily evidence - a light, read-only after-close job.

Why (WORK_ITEMS W4): no outcome rows exist in the database and every ON decision so far used rough mark-to-close
estimates. The valuation method already exists (`realtime/options_alert_outcomes.py`, G106 W1-C: entry = the alert's
original package marks, t0 = max(triggered_at, package market time), +15 / +30 / +60 min, exit deadline and close,
MAE / MFE, every missing value with its reason). This job runs it once per session from the stored rows only, inside
an existing container, and adds what W1 / W6 / W8 decisions need:

1. the RB1 chain history `rt.option_breadth_observations` as CHAIN quotes (the W1-C reader saw only the newest row per
   contract in `option_breadth_current` / `_daily`, i.e. the last capture of the day): ~5-minute resolution for the
   25 Options names. A row is stored only when the contract's day block changed, so its quote holds at `observed_at`
   and is never carried forward to a later capture;
2. the X5 REST cutoff quotes `rt.option_rest_cutoff_quotes` (status OK) as FILE quotes, ref `X5@HH:MM:SS`, valid at
   the window cutoff;
3. each alert's mark source: STREAMED (every leg carries the canonical package mark built from the streamed facts at
   the cutoff), REST_CUTOFF (W1 / RB10 flagged a leg `mark_source=REST_CUTOFF`), else OTHER;
4. the underlying's moves matching each outcome (1m RTH RAW_UNADJUSTED head bars at t0 and at the option quote time of
   each horizon / exit / close; max up / down and the direction-signed favourable / adverse move until the path end);
5. the OS setup follow-up and F0DTE management statuses already stored on the alert;
6. one `lane` record per lane and per lane x mark source.

Output: one JSONL file per session - a `session` record, one `alert` record per alert (the W1-C outcome record plus the
fields above), then the `lane` records - and a short text summary. Deterministic: the same stored rows give the same
bytes (no run clock in the file). Nothing is written to any database; no table, no migration.

Run after the close, as a second process inside the API container (its read-only DSN file; stdin, nothing installed):

    MSYS_NO_PATHCONV=1 docker exec -i <api container> python -B - --dsn-file /run/secrets/realtime_v2_api_dsn \
        [--session YYYY-MM-DD] < backend/realtime/options_alert_outcomes_daily.py > options-alert-outcomes-<day>.jsonl

stdout = the JSONL (or `--out-dir DIR` writes `options-alert-outcomes-<session>.jsonl` + `.summary.txt`); stderr = the
summary and one `OPTIONS_ALERT_OUTCOMES_RUN` line (time, rows, peak RSS). Exit 0 = report written; 1 = a budget was
exceeded or a read failed (only the `session` record is written, `complete: false`); 2 = no alerts / no DSN.
Budget: every read is capped at --max-rows (+1 detects the overflow), all reads within --max-seconds, each statement
under --statement-timeout-ms, one READ ONLY REPEATABLE READ transaction as the API role (SET LOCAL ROLE).
`--combine FILE...` (no database) pools saved session files into lane records over all of them (multi-session gates).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone


def _backend_on_path():
    """stdin runs (`python -B - < this file`) start outside the package: put the image's backend on the path."""
    try:
        import realtime  # noqa: F401
    except ImportError:
        for candidate in (os.getcwd(), "/backend", "/app"):
            if os.path.isdir(os.path.join(candidate, "realtime")):
                sys.path.insert(0, candidate)
                break


_backend_on_path()

from realtime import options_alert_outcomes as oao  # noqa: E402
from realtime.equity_bar_repository import load_bar_range_cursor  # noqa: E402

UTC = timezone.utc
TAG = "OPTIONS_ALERT_OUTCOMES"
REPORT_SCHEMA = "options_alert_outcomes_daily_v1"
X5_ORIGIN = "X5"
MARK_STREAMED, MARK_REST_CUTOFF, MARK_OTHER = "STREAMED", "REST_CUTOFF", "OTHER"
OUTCOME_NAMES = ("+15", "+30", "+60", "exit", "close")

DAILY_DOCUMENT = {
    "version": "options_alert_outcomes_daily_v1",
    "design": "G106_W4_ALERT_OUTCOMES_20261202",
    "method": "options_alert_outcomes_v1 (W1-C) records, default OutcomePolicy",
    "alerts": "RT_ALERT_CURRENT_OPTION_ALERTS_OF_THE_SESSION_ALL_LANES",
    "chain": "RT_OPTION_BREADTH_OBSERVATIONS_HISTORY_PLUS_DAILY_ROW_VALID_AT_OBSERVED_AT",
    "file": "RT_OPTION_REST_CUTOFF_QUOTES_STATUS_OK_VALID_AT_CUTOFF_REF_X5",
    "mark_source": {"REST_CUTOFF": "ANY_LEG_FLAGGED_REST_CUTOFF",
                    "STREAMED": "EVERY_LEG_ADVANCED_CANONICAL_PACKAGE", "OTHER": "ELSE"},
    "underlying": "1M_RTH_RAW_UNADJUSTED_HEAD_BAR_CLOSE_AT_OR_BEFORE_THE_OPTION_QUOTE_TIME",
    "underlying_max_age_seconds": 120,
    "underlying_excursion": "BARS_AFTER_THE_T0_BAR_UNTIL_THE_OUTCOME_PATH_END",
    "direction": "ALERT_DIRECTION_ELSE_FIRST_BOUGHT_LEG_TYPE",
    "missing": "REPORTED_WITH_REASON_NEVER_ESTIMATED",
    "execution_permission": False,
}
DAILY_SHA256 = hashlib.sha256(json.dumps(DAILY_DOCUMENT, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
UNDERLYING_MAX_AGE = timedelta(seconds=DAILY_DOCUMENT["underlying_max_age_seconds"])


# --- reads (SELECT only, each with a row cap) -------------------------------------------------------------------------

ALERTS_SQL = """
SELECT alert_id::text AS alert_id, event_id::text AS event_id, alert_kind, lifecycle, as_of, valid_until,
       projection - 'observation' AS projection,
       jsonb_build_object(
           'signal_id', projection #>> '{observation,signal,signal_id}',
           'signal_market_time', projection #>> '{observation,signal,market_time}',
           'episode_id', projection #>> '{observation,episode_id}',
           'activity_episode_id', projection #>> '{observation,activity_episode_id}',
           'contract_ticker', projection #>> '{observation,contract_ticker}',
           'window_start', projection #>> '{observation,window_start}') AS signal_ids
FROM rt.alert_current
WHERE alert_kind = 'OPTION' AND projection->>'session_date' = %(session)s
ORDER BY projection->>'triggered_at', alert_id
LIMIT %(limit)s
"""
CONTRACTS_SQL = """
SELECT c.contract_id, c.contract_ticker, c.underlying_security_id::text AS underlying_security_id, i.instrument_id
FROM ref.option_contracts AS c
LEFT JOIN rt.instruments AS i ON i.contract_id = c.contract_id
WHERE c.contract_id = ANY(%(contract_ids)s::bigint[]) OR c.contract_ticker = ANY(%(tickers)s::text[])
ORDER BY c.contract_id
LIMIT %(limit)s
"""
PACKAGES_SQL = """
SELECT candidate_id::text AS candidate_id, exit_deadline
FROM rt.option_packages
WHERE candidate_id = ANY(%(candidate_ids)s::uuid[])
ORDER BY candidate_id
LIMIT %(limit)s
"""
MARKS_SQL = """
SELECT evidence_id::text AS evidence_id, instrument_id, contract_id, market_time, bid, ask, mark
FROM rt.option_mark_evidence
WHERE instrument_id = ANY(%(instrument_ids)s::bigint[]) AND provider_tier = 'MASSIVE_ADVANCED'
  AND market_time >= %(start)s AND market_time <= %(end)s
ORDER BY instrument_id, market_time, evidence_id
LIMIT %(limit)s
"""
OBSERVATIONS_SQL = """
SELECT session_date, contract_ticker, bid, ask, quote_at, equity_cutoff, observed_at
FROM rt.option_breadth_observations
WHERE session_date = %(session)s AND contract_ticker = ANY(%(tickers)s::text[])
ORDER BY contract_ticker, observed_at
LIMIT %(limit)s
"""
DAILY_ROWS_SQL = """
SELECT session_date, contract_ticker, bid, ask, quote_at, equity_cutoff, observed_at
FROM rt.option_breadth_daily
WHERE session_date = %(session)s AND contract_ticker = ANY(%(tickers)s::text[])
ORDER BY contract_ticker, observed_at
LIMIT %(limit)s
"""
X5_SQL = """
SELECT contract_ticker, cutoff, quote_at, bid, ask, quote_id::text AS quote_id
FROM rt.option_rest_cutoff_quotes
WHERE session_date = %(session)s AND contract_ticker = ANY(%(tickers)s::text[]) AND status = 'OK'
ORDER BY contract_ticker, cutoff, quote_id
LIMIT %(limit)s
"""
UNDERLYINGS_SQL = """
SELECT instrument_id, security_id::text AS security_id
FROM rt.instruments
WHERE security_id = ANY(%(security_ids)s::uuid[]) AND contract_id IS NULL
ORDER BY instrument_id
LIMIT %(limit)s
"""
# The underlyings' 1m bars come from the bar repository (`equity_bar_repository.load_bar_range_cursor`: the final RTH
# head bars of [open, close)); its statement has no LIMIT, the bound is the bars of a session (<= 390 per name) and the
# row cap is checked on the result.
READ_SQL = (ALERTS_SQL, CONTRACTS_SQL, PACKAGES_SQL, MARKS_SQL, OBSERVATIONS_SQL, DAILY_ROWS_SQL, X5_SQL,
            UNDERLYINGS_SQL)


class BudgetExceeded(RuntimeError):
    pass


class Reader:
    """The job's reads on one cursor: each capped at `max_rows` (LIMIT max_rows + 1 detects an overflow), all of them
    within `max_seconds`, `sleep_ms` between reads. The cursor's transaction is the caller's (read-only)."""

    def __init__(self, cursor, *, max_rows: int = 50_000, max_seconds: float = 120.0, sleep_ms: int = 0,
                 clock=time.monotonic, sleep=time.sleep):
        if max_rows < 1 or max_seconds <= 0 or sleep_ms < 0:
            raise ValueError("row cap, time budget and sleep must be positive")
        self._cursor, self._max_rows, self._sleep_ms = cursor, int(max_rows), int(sleep_ms)
        self._clock, self._sleep = clock, sleep
        self._deadline = clock() + float(max_seconds)
        self.counts: dict[str, int] = {}
        self.exceeded: str | None = None

    def rows(self, name: str, statement: str, params: Mapping) -> list[dict]:
        if self._clock() > self._deadline:
            self.exceeded = f"TIME_BUDGET_BEFORE_{name.upper()}"
            raise BudgetExceeded(self.exceeded)
        self._cursor.execute(statement, {**params, "limit": self._max_rows + 1})
        fetched = self._cursor.fetchall()
        names = None
        rows = []
        for row in fetched:
            if isinstance(row, Mapping):
                rows.append(dict(row))
            else:
                names = names or [column[0] for column in self._cursor.description]
                rows.append(dict(zip(names, row)))
        return self._counted(name, rows)

    def call(self, name: str, load, count) -> object:
        """A read through a repository function (its own statement): the time budget before, the row cap after."""
        if self._clock() > self._deadline:
            self.exceeded = f"TIME_BUDGET_BEFORE_{name.upper()}"
            raise BudgetExceeded(self.exceeded)
        result = load(self._cursor)
        self._counted(name, range(count(result)))
        return result

    def _counted(self, name: str, rows):
        self.counts[name] = len(rows)
        if len(rows) > self._max_rows:
            self.exceeded = f"ROW_BUDGET_{name.upper()}"
            raise BudgetExceeded(self.exceeded)
        if self._sleep_ms:
            self._sleep(self._sleep_ms / 1000.0)
        return rows


@dataclass
class DailyInputs:
    alerts: list = field(default_factory=list)          # oao.OptionAlert
    unparsed: list = field(default_factory=list)        # {alert_id, reason}
    quotes: list = field(default_factory=list)          # oao.Quote
    rows_by_alert: dict = field(default_factory=dict)   # alert_id -> its alert_current row (no observation)
    bars_by_ticker: dict = field(default_factory=dict)  # contract ticker -> its underlying's 1m bars (sorted)
    counts: dict = field(default_factory=dict)
    exceeded: str | None = None


def _projection(row: Mapping) -> dict:
    value = row.get("projection")
    return dict(json.loads(value) if isinstance(value, (str, bytes)) else (value or {}))


def _legs(projection: Mapping) -> list[Mapping]:
    package = projection.get("original_package") if isinstance(projection.get("original_package"), Mapping) else {}
    return [leg for leg in (package.get("legs") or []) if isinstance(leg, Mapping)]


def x5_quotes_from_rows(rows: Iterable[Mapping], tickers: set[str] | None = None) -> list:
    """X5 REST cutoff quotes as FILE quotes valid at the window cutoff (the REST quote is the NBBO prevailing then)."""
    quotes = []
    for row in rows:
        cutoff = oao.parse_ts(row["cutoff"])
        quotes.extend(oao.file_quotes_from_rows([{
            "contract_ticker": row["contract_ticker"], "valid_at": cutoff, "quote_at": row.get("quote_at"),
            "bid": row.get("bid"), "ask": row.get("ask"), "ref": f"{X5_ORIGIN}@{cutoff:%H:%M:%S}"}],
            origin=X5_ORIGIN, tickers=tickers))
    return quotes


# --- r206 D7 (W4 short-leg marks): the OS debit vertical's v2 spreads next to their long leg, as SHADOW rows -----------
OS_VERTICAL_LINE_EVENT = "OS_DEBIT_VERTICAL_RECORD"
OS_VERTICAL_LIFECYCLE = "SHADOW_OS_DEBIT_VERTICAL"


def os_vertical_documents(lines: Iterable[str]) -> list[dict]:
    """The `OS_DEBIT_VERTICAL_RECORD` documents of window log lines (timestamp prefixes allowed; other lines and
    unparseable ones skipped), deduplicated by (cutoff, detector), the executor's line (with statuses) kept."""
    marker = OS_VERTICAL_LINE_EVENT + " {"
    found: dict[tuple, dict] = {}
    for line in lines:
        at = line.find(marker)
        if at < 0:
            continue
        try:
            document = json.loads(line[at + len(OS_VERTICAL_LINE_EVENT) + 1:])
        except ValueError:
            continue
        key = (document.get("cutoff"), document.get("detector"))
        if key not in found or (document.get("by_status") and not found[key].get("by_status")):
            found[key] = document
    return [found[key] for key in sorted(found, key=lambda item: (str(item[0]), str(item[1])))]


def _os_vertical_row(document: Mapping, item: Mapping, session: date, *, spread: bool) -> dict:
    vertical = item["v2"]["vertical"]
    legs = vertical["legs"]
    status = str(item.get("status") or "")
    detector = f"{document['detector']}_DV{'' if spread else '_LONG'}{'' if status == 'SELECTED' else '_OBS'}"
    expiration = vertical.get("expiration")

    def leg(index: int, side: str, raw: Mapping) -> dict:
        return {"leg_index": index, "side": side, "ratio": 1, "multiplier": vertical.get("multiplier") or 100,
                "contract_ticker": raw["contract"], "strike": raw.get("strike"), "expiration_date": expiration,
                "model_mark": raw["mark"], "mark_source": raw.get("source"), "mark_age_s": raw.get("age_s"),
                "entry_bid": raw.get("bid"), "entry_ask": raw.get("ask"), "entry_market_time": raw.get("market_time")}

    package_legs = [leg(0, "BUY", legs["long"])] + ([leg(1, "SELL", legs["short"])] if spread else [])
    multiplier = float(vertical.get("multiplier") or 100)
    capital = (float(vertical["net_debit"]) if spread else float(legs["long"]["mark"])) * multiplier
    call = str(vertical.get("structure", "")).startswith("CALL")
    market_time = max(str(raw["market_time"]) for raw in (legs["long"], legs["short"]))
    key = f"{session.isoformat()}:{document['detector']}:{item['signal_id']}:{legs['long']['contract']}:" \
          f"{legs['short']['contract']}:{'SPREAD' if spread else 'LONG'}"
    from uuid import NAMESPACE_URL, uuid5

    return {
        "alert_id": str(uuid5(NAMESPACE_URL, f"stockscreener:os-debit-vertical-shadow:{key}")),
        "event_id": item.get("event_id"), "alert_kind": "OPTION", "lifecycle": OS_VERTICAL_LIFECYCLE,
        "as_of": document.get("cutoff"), "valid_until": None,
        "signal_ids": {"signal_id": item.get("signal_id")},
        "projection": {
            "session_date": session.isoformat(), "detector_id": detector, "underlyer": item.get("underlyer"),
            "direction": item.get("direction"), "triggered_at": document.get("cutoff"), "exit_deadline": None,
            "first_selected_at": document.get("cutoff"), "os_status": status,
            "original_package": {
                "structure_type": vertical.get("structure") if spread else ("LONG_CALL" if call else "LONG_PUT"),
                "capital_at_risk": round(capital, 6), "market_data_time": market_time, "status": "SHADOW",
                "legs": package_legs,
            },
        },
    }


def os_vertical_shadow_rows(lines: Iterable[str], session: date) -> list[dict]:
    """rt.alert_current-shaped SHADOW rows from the window log's OS_DEBIT_VERTICAL_RECORD lines (D7 RECORD, v2 block):
    for each (lane, OS signal) its FIRST window with a built v2 vertical gives two rows with the same entry: the spread
    (lane `<detector>_DV_SHADOW`: BUY the long, SELL the short, each at its v2 entry mark, mark source per leg) and its
    long leg alone (`<detector>_DV_LONG_SHADOW`). `_OBS` is added when the OS invocation was an OBSERVATION (no OS
    package: the v1 rule had no 1 s mark for the contract). Both exit at the session close; W1-C values +15 / +30 / +60
    and the close for both, so the spread and the single contract are scored on one entry."""
    rows, seen = [], set()
    for document in os_vertical_documents(lines):
        if str(document.get("cutoff") or "")[:10] != session.isoformat():
            continue
        for item in document.get("items") or ():
            vertical = (item.get("v2") or {}).get("vertical") if isinstance(item.get("v2"), Mapping) else None
            if not isinstance(vertical, Mapping) or not isinstance(vertical.get("legs"), Mapping):
                continue
            key = (document.get("detector"), item.get("signal_id"))
            if key in seen:
                continue
            seen.add(key)
            rows.append(_os_vertical_row(document, item, session, spread=True))
            rows.append(_os_vertical_row(document, item, session, spread=False))
    return rows


def read_os_vertical_lines(paths: Sequence[str]) -> tuple[list[str], str]:
    """The lines of window logs (plain or .gz) and their combined sha256 (for `alerts_source`)."""
    import gzip

    digest, lines = hashlib.sha256(), []
    for path in paths:
        with open(path, "rb") as handle:
            raw = handle.read()
        digest.update(raw)
        text = gzip.decompress(raw) if path.endswith(".gz") else raw
        lines.extend(text.decode("utf-8", errors="replace").splitlines())
    return lines, digest.hexdigest()


@dataclass(frozen=True)
class Bar:
    start: datetime
    end: datetime
    high: float
    low: float
    close: float


def bars_from_rows(rows: Iterable[Mapping]) -> dict[int, list[Bar]]:
    out: dict[int, list[Bar]] = defaultdict(list)
    for row in rows:
        try:
            bar = Bar(oao.parse_ts(row["bar_start"]), oao.parse_ts(row["bar_end"]), float(row["high_price"]),
                      float(row["low_price"]), float(row["close_price"]))
        except (TypeError, ValueError, KeyError):
            continue
        out[int(row["instrument_id"])].append(bar)
    for bars in out.values():
        bars.sort(key=lambda bar: (bar.end, bar.start))
    return dict(out)


def read_daily_inputs(cursor, session: date, clock: oao.SessionClock, *, max_rows: int = 50_000,
                      max_seconds: float = 120.0, sleep_ms: int = 0, reader: Reader | None = None,
                      alert_rows: Sequence[Mapping] | None = None) -> DailyInputs:
    """The session's OPTION alerts (every lane) and, for their legs: journal marks, chain history and daily rows, X5
    quotes, and the underlyings' 1m bars. SELECTs only; on a budget overflow `exceeded` names it and reading stops.
    `alert_rows` (rt.alert_current-shaped rows, e.g. the O1 shadow packages of `scripts/o1_shadow_alerts.py`) replace
    the alert read; their legs are marked from the same stored quotes."""
    reader = reader or Reader(cursor, max_rows=max_rows, max_seconds=max_seconds, sleep_ms=sleep_ms)
    out = DailyInputs()
    try:
        if alert_rows is None:
            rows = reader.rows("alerts", ALERTS_SQL, {"session": session.isoformat()})
        else:
            rows = [dict(row) for row in alert_rows if row.get("alert_kind") in (None, "", "OPTION")]
            reader.counts["alerts_file"] = len(rows)
        projections = {}
        for row in rows:
            projection = _projection(row)
            if str(projection.get("session_date")) != session.isoformat():
                continue
            projections[str(row["alert_id"])] = projection
            out.rows_by_alert[str(row["alert_id"])] = {**row, "projection": projection}
        contract_ids = sorted({int(leg["contract_id"]) for projection in projections.values()
                               for leg in _legs(projection) if leg.get("contract_id") not in (None, "")})
        leg_tickers = sorted({str(leg["contract_ticker"]).upper() for projection in projections.values()
                              for leg in _legs(projection) if leg.get("contract_ticker")})
        contracts = reader.rows("contracts", CONTRACTS_SQL, {"contract_ids": contract_ids, "tickers": leg_tickers}) \
            if contract_ids or leg_tickers else []
        ticker_by_contract = {int(r["contract_id"]): str(r["contract_ticker"]).upper() for r in contracts}
        candidates = sorted({str(p["candidate_id"]) for p in projections.values() if p.get("candidate_id")})
        packages = reader.rows("packages", PACKAGES_SQL, {"candidate_ids": candidates}) if candidates else []
        exit_by_candidate = {str(r["candidate_id"]): oao.parse_ts(r["exit_deadline"]) for r in packages
                             if r.get("exit_deadline")}
        for alert_id, row in sorted(out.rows_by_alert.items()):
            projection = row["projection"]
            try:
                alert = oao.alert_from_projection(
                    alert_id=alert_id, event_id=row.get("event_id"), lifecycle=row.get("lifecycle"),
                    projection=projection, ticker_by_contract=ticker_by_contract,
                    package_exit_deadline=exit_by_candidate.get(str(projection.get("candidate_id"))))
            except (ValueError, TypeError, KeyError) as error:
                out.unparsed.append({"alert_id": alert_id, "lane": projection.get("detector_id"),
                                     "reason": f"{type(error).__name__}: {error}"[:200]})
                continue
            ids = row.get("signal_ids")
            ids = json.loads(ids) if isinstance(ids, (str, bytes)) else ids
            out.alerts.append(replace(alert, signal=oao.signal_identity(alert.detector, ids or {})))
        wanted = oao.alert_tickers(out.alerts)
        tickers = sorted(wanted)
        instrument_ids = sorted({int(r["instrument_id"]) for r in contracts if r.get("instrument_id") is not None
                                 and str(r["contract_ticker"]).upper() in wanted})
        if instrument_ids:
            marks = reader.rows("marks", MARKS_SQL, {"instrument_ids": instrument_ids,
                                                     "start": clock.open_at - timedelta(minutes=30),
                                                     "end": clock.close_at + timedelta(minutes=30)})
            out.quotes += oao.mark_quotes_from_rows(marks, ticker_by_contract=ticker_by_contract, tickers=wanted)
        if tickers:
            for name, statement in (("breadth_history", OBSERVATIONS_SQL), ("breadth_last", DAILY_ROWS_SQL)):
                chain = reader.rows(name, statement, {"session": session, "tickers": tickers})
                out.quotes += oao.chain_quotes_from_rows(chain, origin=name, tickers=wanted, session_date=session)
            x5 = reader.rows("x5_quotes", X5_SQL, {"session": session, "tickers": tickers})
            out.quotes += x5_quotes_from_rows(x5, tickers=wanted)
        security_by_ticker = {str(r["contract_ticker"]).upper(): str(r["underlying_security_id"]) for r in contracts
                              if r.get("underlying_security_id") and str(r["contract_ticker"]).upper() in wanted}
        if security_by_ticker:
            underlyings = reader.rows("underlyings", UNDERLYINGS_SQL,
                                      {"security_ids": sorted(set(security_by_ticker.values()))})
            instrument_by_security = {str(r["security_id"]): int(r["instrument_id"]) for r in underlyings}
            loaded = reader.call("bars_1m", lambda cursor: load_bar_range_cursor(
                cursor, instrument_ids=sorted(set(instrument_by_security.values())), interval="1m",
                basis="RAW_UNADJUSTED", start=clock.open_at, end=clock.close_at, scope="RTH"),
                lambda result: sum(len(items) for items in result.values())) if instrument_by_security else {}
            bars = bars_from_rows(row for items in loaded.values() for row in items)
            out.bars_by_ticker = {ticker: bars.get(instrument_by_security.get(security), [])
                                  for ticker, security in security_by_ticker.items()}
    except BudgetExceeded:
        pass
    out.counts.update(reader.counts)
    out.exceeded = reader.exceeded
    return out


# --- the additions to each W1-C record --------------------------------------------------------------------------------

def mark_source_class(projection: Mapping) -> tuple[str, list[str]]:
    """(class, the legs' raw mark sources). REST_CUTOFF when any leg names REST_CUTOFF in its mark source / class /
    basis (W1 RB10 flags a leg priced from the X5 quote that way); STREAMED when every leg carries the canonical
    package mark built from the streamed contract facts at the cutoff; else OTHER."""
    legs = _legs(projection)
    raw = sorted({str(leg.get("mark_source") or "NONE") for leg in legs})
    for leg in legs:
        for key in ("mark_source", "mark_class", "leg_mark_source", "leg_market_data_basis"):
            if "REST_CUTOFF" in str(leg.get(key) or "").upper():
                return MARK_REST_CUTOFF, raw
    if legs and all(leg.get("mark_source") == "ADVANCED_CANONICAL_PACKAGE" for leg in legs):
        return MARK_STREAMED, raw
    return MARK_OTHER, raw


def direction_of(record: Mapping) -> tuple[int, str]:
    if record.get("direction") in (-1, 1):
        return int(record["direction"]), "ALERT"
    for leg in record.get("legs") or ():
        if leg.get("side") == "BUY" and leg.get("contract_type") in ("CALL", "PUT"):
            return (1 if leg["contract_type"] == "CALL" else -1), "FIRST_BOUGHT_LEG_TYPE"
    return 0, "UNKNOWN"


def price_at(bars: Sequence[Bar], at: datetime, max_age: timedelta = UNDERLYING_MAX_AGE) -> tuple[Bar | None, str]:
    found = None
    for bar in bars:
        if bar.end > at:
            break
        found = bar
    if found is None:
        return None, "NO_BAR_AT_OR_BEFORE"
    if at - found.end > max_age:
        return None, "BAR_OLDER_THAN_MAX_AGE"
    return found, ""


def _pct(value: float) -> float:
    return round(value, 4)


def underlying_block(record: Mapping, bars: Sequence[Bar] | None, close_at: datetime) -> dict:
    """The underlying at t0 and at each outcome's option quote time (its target when the outcome is missing), with
    the move from t0 (raw and direction-signed), and its max up / down until the record's path end."""
    direction, basis = direction_of(record)
    out = {"direction": direction, "direction_basis": basis}
    if not bars:
        return {**out, "status": "MISSING", "reason": "NO_UNDERLYING_BARS"}
    t0 = oao.parse_ts(record["t0"])
    entry, reason = price_at(bars, t0)
    if entry is None:
        return {**out, "status": "MISSING", "reason": f"T0_{reason}"}
    out.update({"status": "OK", "t0_price": entry.close, "t0_bar_end": oao._iso(entry.end)})
    points = {}
    for name in OUTCOME_NAMES:
        outcome = record["horizons"].get(name) if name.startswith("+") else record.get(name)
        if not outcome:
            continue
        ok = outcome.get("status") == "OK" and outcome.get("at")
        at = oao.parse_ts(outcome["at"] if ok else outcome.get("target"))
        point = {"basis": "OPTION_QUOTE_TIME" if ok else "TARGET", "at": oao._iso(at)}
        if at is None or at > close_at:
            points[name] = {**point, "status": "MISSING", "reason": "AFTER_CLOSE"}
            continue
        bar, why = price_at(bars, at)
        if bar is None:
            points[name] = {**point, "status": "MISSING", "reason": why}
            continue
        move = (bar.close - entry.close) / entry.close * 100.0
        points[name] = {**point, "status": "OK", "price": bar.close, "bar_end": oao._iso(bar.end),
                        "move_pct": _pct(move), "signed_move_pct": _pct(move * direction) if direction else None}
    out["at"] = points
    end = oao.parse_ts((record.get("excursion") or {}).get("end")) or close_at
    later = [bar for bar in bars if bar.start >= entry.end and bar.end <= min(end, close_at)]
    if later:
        high = max(later, key=lambda bar: (bar.high, -bar.end.timestamp()))
        low = min(later, key=lambda bar: (bar.low, bar.end.timestamp()))
        up = (high.high - entry.close) / entry.close * 100.0
        down = (low.low - entry.close) / entry.close * 100.0
        excursion = {"end": oao._iso(min(end, close_at)), "bars": len(later), "max_up_pct": _pct(up),
                     "max_up_at": oao._iso(high.end), "max_down_pct": _pct(down), "max_down_at": oao._iso(low.end)}
        if direction:
            favourable, adverse = (up, down) if direction > 0 else (-down, -up)
            excursion.update({"favourable_pct": _pct(favourable), "adverse_pct": _pct(adverse)})
        out["excursion"] = excursion
    else:
        out["excursion"] = {"end": oao._iso(min(end, close_at)), "bars": 0, "reason": "NO_BAR_AFTER_T0"}
    return out


def _follow(projection: Mapping) -> dict:
    out = {}
    setup = projection.get("setup_follow")
    if isinstance(setup, Mapping):
        out["setup_follow"] = {"status": setup.get("status"), "status_at": setup.get("status_at"),
                               "first_change": setup.get("first_change")}
    management = projection.get("management_follow")
    if isinstance(management, Mapping):
        crossing = management.get("crossing") if isinstance(management.get("crossing"), Mapping) else {}
        out["management_follow"] = {"status": management.get("status"), "status_at": management.get("status_at"),
                                    "crossing_minutes": crossing.get("minutes_after_trigger"),
                                    "deadline_reason": management.get("deadline_reason")}
    return out


def lane_of(record: Mapping, row: Mapping | None) -> str:
    """The detector; `<detector>_SHADOW` for a package that was never published (lifecycle SHADOW_*, the O1 shadow
    rows), so shadow outcomes never mix with published alerts in the lane records."""
    shadow = str((row or {}).get("lifecycle") or "").upper().startswith("SHADOW")
    return f"{record['detector']}_SHADOW" if shadow else str(record["detector"])


def daily_record(record: Mapping, row: Mapping | None, bars: Sequence[Bar] | None, close_at: datetime) -> dict:
    projection = (row or {}).get("projection") or {}
    source, raw = mark_source_class(projection)
    return {
        "record": "alert", **record, "lane": lane_of(record, row), "mark_source": source, "leg_mark_sources": raw,
        "as_of": oao._iso(oao.parse_ts((row or {}).get("as_of"))),
        "valid_until": oao._iso(oao.parse_ts((row or {}).get("valid_until"))),
        "first_selected_at": projection.get("first_selected_at"), "follow": _follow(projection),
        "underlying": underlying_block(record, bars, close_at),
    }


# --- lane summaries and the session record ----------------------------------------------------------------------------

def stats(values: Iterable[float | None]) -> dict:
    present = sorted(float(value) for value in values if value is not None)
    if not present:
        return {"n": 0}
    middle = len(present) // 2
    median = present[middle] if len(present) % 2 else (present[middle - 1] + present[middle]) / 2.0
    return {"n": len(present), "mean": round(sum(present) / len(present), 2), "median": round(median, 2),
            "win": round(sum(1 for value in present if value > 0) / len(present), 4),
            "min": round(present[0], 2), "max": round(present[-1], 2)}


def _outcome(record: Mapping, name: str) -> Mapping:
    return (record.get("horizons") or {}).get(name) or {} if name.startswith("+") else record.get(name) or {}


def lane_records(records: Sequence[Mapping], session: str) -> list[dict]:
    """One `lane` record per lane (mark source ALL) and per lane x mark source when the lane has more than one."""
    groups: dict[tuple[str, str], list[Mapping]] = defaultdict(list)
    for record in records:
        groups[(record["lane"], "ALL")].append(record)
        groups[(record["lane"], record["mark_source"])].append(record)
    out = []
    for (lane, source), members in sorted(groups.items()):
        if source != "ALL" and len(members) == len(groups[(lane, "ALL")]):
            continue
        outcomes = {}
        for name in OUTCOME_NAMES:
            picked = [_outcome(record, name) for record in members]
            under = [((record.get("underlying") or {}).get("at") or {}).get(name) or {} for record in members]
            outcomes[name] = {
                "ok": sum(1 for item in picked if item.get("status") == "OK"),
                "missing": dict(sorted(Counter(item.get("reason") or "NONE" for item in picked
                                               if item.get("status") != "OK").items())),
                "sources": dict(sorted(Counter(item.get("source") for item in picked
                                               if item.get("status") == "OK").items())),
                "return_mid_pct": stats(item.get("return_mid_pct") for item in picked),
                "return_cons_pct": stats(item.get("return_cons_pct") for item in picked),
                "underlying_signed_move_pct": stats(point.get("signed_move_pct") for point in under),
            }
        excursions = [record.get("excursion") or {} for record in members]
        under_excursions = [((record.get("underlying") or {}).get("excursion") or {}) for record in members]
        follow = Counter()
        for record in members:
            for key, block in (record.get("follow") or {}).items():
                follow[f"{key}:{block.get('status')}"] += 1
        out.append({
            "record": "lane", "session": session, "lane": lane, "mark_source": source, "alerts": len(members),
            "structures": dict(sorted(Counter(record["structure"] for record in members).items())),
            "sides": dict(sorted(Counter(record["side"] for record in members).items())),
            "outcomes": outcomes,
            "excursion": {"mae_pct": stats(item.get("mae_pct") for item in excursions),
                          "mfe_pct": stats(item.get("mfe_pct") for item in excursions),
                          "missing": dict(sorted(Counter(item.get("reason") for item in excursions
                                                         if item.get("reason")).items()))},
            "underlying_excursion": {"favourable_pct": stats(item.get("favourable_pct") for item in under_excursions),
                                     "adverse_pct": stats(item.get("adverse_pct") for item in under_excursions)},
            "follow_status": dict(sorted(follow.items())),
        })
    return out


def source_resolution(quotes: Sequence) -> dict:
    """Per source (X5 apart from other FILE quotes): contracts, quotes and the median / p90 gap between one contract's
    successive quotes, in seconds."""
    series: dict[tuple[str, str], list[datetime]] = defaultdict(list)
    for quote in quotes:
        source = X5_ORIGIN if quote.source == oao.SOURCE_FILE and str(quote.ref).startswith(X5_ORIGIN) else quote.source
        series[(source, quote.contract_ticker)].append(quote.valid_at)
    out: dict[str, dict] = {}
    for (source, _), times in sorted(series.items()):
        entry = out.setdefault(source, {"contracts": 0, "quotes": 0, "_gaps": []})
        ordered = sorted(set(times))
        entry["contracts"] += 1
        entry["quotes"] += len(ordered)
        entry["_gaps"].extend((later - earlier).total_seconds() for earlier, later in zip(ordered, ordered[1:]))
    for entry in out.values():
        gaps = sorted(entry.pop("_gaps"))
        entry["gap_median_s"] = round(gaps[len(gaps) // 2], 1) if gaps else None
        entry["gap_p90_s"] = round(gaps[min(len(gaps) - 1, int(len(gaps) * 0.9))], 1) if gaps else None
    return out


def daily_report(session: date, clock: oao.SessionClock, inputs: DailyInputs, *, close_basis: str,
                 policy: oao.OutcomePolicy | None = None, budget: Mapping | None = None,
                 alerts_source: str = "DATABASE") -> list[dict]:
    """The file's records: `session`, then the `alert` records (W1-C order: t0, lane, alert id), then the `lane`
    records. With a budget overflow only the `session` record (complete false): a partial read is not evidence."""
    policy = policy or oao.OutcomePolicy()
    book = oao.QuoteBook(inputs.quotes)
    header = {
        "record": "session", "schema": REPORT_SCHEMA, "outcome_schema": oao.SCHEMA, "session": session.isoformat(),
        "open": oao._iso(clock.open_at), "close": oao._iso(clock.close_at), "close_basis": close_basis,
        "policy": policy.identity(), "policy_sha256": policy.sha256, "daily": DAILY_DOCUMENT,
        "daily_sha256": DAILY_SHA256, "alerts_source": alerts_source, "reads": dict(sorted(inputs.counts.items())),
        "budget": dict(budget or {}, exceeded=inputs.exceeded), "complete": inputs.exceeded is None,
    }
    if inputs.exceeded is not None:
        return [{**header, "alerts": None, "reason": f"BUDGET_EXCEEDED:{inputs.exceeded}"}]
    outcomes = oao.compute_outcomes(inputs.alerts, book, clock, policy)
    records = [daily_record(record, inputs.rows_by_alert.get(record["alert_id"]),
                            inputs.bars_by_ticker.get(record["legs"][0]["contract_ticker"]) if record["legs"] else None,
                            clock.close_at) for record in outcomes]
    header.update({
        "alerts": len(records), "unparsed_alerts": sorted(inputs.unparsed, key=lambda item: item["alert_id"]),
        "lanes": dict(sorted(Counter(record["lane"] for record in records).items())),
        "mark_sources": dict(sorted(Counter(f"{record['lane']}:{record['mark_source']}"
                                            for record in records).items())),
        "quote_counts": book.counts(), "source_resolution": source_resolution(inputs.quotes),
    })
    return [header, *records, *lane_records(records, session.isoformat())]


def _fmt(stat: Mapping, win: bool = True) -> str:
    if not stat.get("n"):
        return "-"
    return f"{stat['mean']:+.1f}% (med {stat['median']:+.1f}" + (f", win {stat['win']:.0%}" if win else "") \
        + f", n {stat['n']})"


def text_summary(records: Sequence[Mapping]) -> str:
    header = records[0]
    if not header.get("complete"):
        return f"{TAG} session {header['session']} INCOMPLETE {header.get('reason')} reads {header['reads']}"
    lines = [f"{TAG} session {header['session']} close {header['close']} ({header['close_basis']}): "
             f"{header['alerts']} alerts {header['lanes']}, mark sources {header['mark_sources']}"
             + (f", unparsed {len(header['unparsed_alerts'])}" if header["unparsed_alerts"] else ""),
             "  quotes " + ", ".join(f"{source} {item['quotes']} on {item['contracts']} contracts (gap median "
                                     f"{item['gap_median_s']} s)"
                                     for source, item in header["source_resolution"].items())]
    for record in records:
        if record.get("record") != "lane":
            continue
        out = record["outcomes"]
        lines.append(f"  {record['lane']} [{record['mark_source']}] {record['alerts']} alerts | "
                     + " | ".join(f"{name} {_fmt(out[name]['return_mid_pct'])}"
                                  + (f" und {out[name]['underlying_signed_move_pct']['mean']:+.2f}%"
                                     if out[name]["underlying_signed_move_pct"].get("n") else "")
                                  + (f" missing {sum(out[name]['missing'].values())}" if out[name]["missing"] else "")
                                  for name in OUTCOME_NAMES)
                     + f" | MAE {_fmt(record['excursion']['mae_pct'], win=False)} MFE "
                       f"{_fmt(record['excursion']['mfe_pct'], win=False)}"
                     + (f" | follow {record['follow_status']}" if record["follow_status"] else ""))
    return "\n".join(lines)


def dump_jsonl(records: Sequence[Mapping]) -> str:
    return "".join(json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
                   for record in records)


# --- r206 row 6: gamma context / F0DTE label columns from the window's own lines (labels only, never a gate) ----------
# The labels are what the Options window logged at the alert's cutoff (`OPTIONS_ALERT_CONTEXT_RECORD`, REALTIME_V3_
# OPTIONS_ALERT_CONTEXT for O1 / OS, REALTIME_V3_F0DTE_GAMMA_LABELS for F0DTE): the capture they used is replaced in
# rt.option_breadth_current by later captures, so the after-close job takes the lines rather than recomputing. Join:
# the alert's event id = the line's key (O1, F0DTE WOULD_ALERT) or its detail.event_id (OS). Without --context-lines
# nothing here runs (the file is byte for byte as before).

CONTEXT_EVENT = "OPTIONS_ALERT_CONTEXT_RECORD"
GAMMA_CONTEXT_KEYS = ("gex_sign", "regime_at_spot", "flip_side", "room_to_wall_pct", "dex_tilt_in_direction",
                      "zero_dte_share", "wall", "wall_strike")
GAMMA_LABEL_KEYS = ("pin_strike", "pin_source", "pin_share", "pin_distance_pct", "pin_distance_atr", "pin_in_direction",
                    "strike_to_pin_pct", "strike_to_pin_atr", "zero_dte_peak_distance_pct", "zero_dte_peak_distance_atr",
                    "flip_distance_pct", "flip_distance_atr", "flip_in_direction", "minutes_to_close", "atr14")
GAMMA_SPLITS = ("gex_sign", "flip_side", "pin_in_direction", "pin_distance_atr_bucket", "flip_distance_atr_bucket",
                "minutes_to_close_bucket")


def read_context_lines(paths: Sequence[str]) -> dict[str, dict]:
    """event id -> the first (earliest cutoff) context line of that event, from saved window logs (any prefix before
    the event name, e.g. docker timestamps, is ignored; unreadable lines are skipped)."""
    out: dict[str, dict] = {}
    for path in paths:
        with open(path, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                position = line.find(CONTEXT_EVENT + " {")
                if position < 0:
                    continue
                try:
                    document = json.loads(line[position + len(CONTEXT_EVENT) + 1:])
                except ValueError:
                    continue
                keys = {str(document.get("key") or "")}
                event_id = (document.get("detail") or {}).get("event_id")
                if event_id:
                    keys.add(str(event_id))
                for key in keys - {""}:
                    known = out.get(key)
                    if known is None or str(document.get("cutoff")) < str(known.get("cutoff")):
                        out[key] = document
    return out


def _bucket(value, edges: Sequence[float], unit: str) -> str | None:
    if value is None:
        return None
    size = abs(float(value))
    low = 0.0
    for edge in edges:
        if size < edge:
            return f"[{low:g},{edge:g}){unit}"
        low = edge
    return f">={low:g}{unit}"


def gamma_columns(document: Mapping | None) -> dict:
    """The context line's labels as flat columns (`available` false with a reason when there is no line)."""
    if document is None:
        return {"available": False, "reason": "NO_CONTEXT_LINE"}
    context = document.get("context") or {}
    labels = document.get("labels") or {}
    capture = document.get("capture") or {}
    out = {"available": bool(document.get("available")), "reason": document.get("reason"),
           "detector": document.get("detector"), "kind": document.get("kind"), "line_cutoff": document.get("cutoff"),
           "capture_age_s": capture.get("age_at_cutoff_s"), "labels": bool(labels)}
    out.update({key: context.get(key) for key in GAMMA_CONTEXT_KEYS})
    out.update({key: labels.get(key) for key in GAMMA_LABEL_KEYS})
    out["pin_distance_atr_bucket"] = _bucket(labels.get("pin_distance_atr"), (0.25, 0.5, 1.0), "ATR")
    out["flip_distance_atr_bucket"] = _bucket(labels.get("flip_distance_atr"), (0.25, 0.5, 1.0), "ATR")
    minutes = labels.get("minutes_to_close")
    out["minutes_to_close_bucket"] = _bucket(minutes, (60, 120, 240), "min")
    return out


def gamma_lane_records(records: Sequence[Mapping], span: str) -> list[dict]:
    """Per lane and label value: the +30 / exit / close mid returns (labels only: no rule reads them)."""
    groups: dict[tuple[str, str, str], list[Mapping]] = defaultdict(list)
    for record in records:
        gamma = record.get("gamma")
        if record.get("record") != "alert" or not isinstance(gamma, Mapping) or not gamma.get("available"):
            continue
        for split in GAMMA_SPLITS:
            groups[(str(record["lane"]), split, str(gamma.get(split)))].append(record)
    return [{"record": "gamma_lane", "span": span, "lane": lane, "label": split, "value": value,
             "alerts": len(members), "gate": False,
             **{f"{name}_return_mid_pct": stats(_outcome(record, name).get("return_mid_pct") for record in members)
                for name in ("+30", "exit", "close")}}
            for (lane, split, value), members in sorted(groups.items())]


def with_gamma_columns(records: Sequence[Mapping], contexts: Mapping[str, Mapping]) -> list[dict]:
    """The session file with a `gamma` block on each alert record and `gamma_lane` records at the end."""
    out, matched = [], 0
    for record in records:
        record = dict(record)
        if record.get("record") == "alert":
            document = contexts.get(str(record.get("event_id") or ""))
            matched += int(document is not None)
            record["gamma"] = gamma_columns(document)
        out.append(record)
    if out and out[0].get("record") == "session":
        out[0] = {**out[0], "gamma_context": {"lines": len(contexts), "matched_alerts": matched}}
    span = str(out[0].get("session") or out[0].get("span")) if out else ""
    return out + gamma_lane_records(out, span)


def gamma_lanes_from_files(paths: Sequence[str]) -> list[dict]:
    """--combine: the gamma lane records over the session files' alert records that carry a `gamma` block ([] when
    none does: the combined file is then as before)."""
    records, sessions = [], []
    for path in sorted(paths):
        with open(path, encoding="utf-8") as handle:
            lines = [json.loads(line) for line in handle if line.strip()]
        header = next((line for line in lines if line.get("record") == "session"), None)
        if header is None or not header.get("complete"):
            continue
        sessions.append(header["session"])
        records.extend(line for line in lines if line.get("record") == "alert" and "gamma" in line)
    if not records:
        return []
    return gamma_lane_records(records, f"{min(sessions)}..{max(sessions)}")


# --- the run (inside a container: stdin, its read-only DSN file) ------------------------------------------------------

def session_clock(session: date, *, close: datetime | None, use_calendar: bool) -> tuple[oao.SessionClock, str]:
    calendar = None
    if use_calendar:
        try:
            from options.calendar import OptionExchangeCalendar

            calendar = OptionExchangeCalendar()
        except Exception:  # noqa: BLE001 - no exchange_calendars here: regular hours, said in the file
            calendar = None
    clock = oao.session_clock(session, calendar, close_override=close)
    basis = ("ARGUMENT" if close is not None else "XNYS_CALENDAR" if calendar is not None
             else "REGULAR_HOURS_NO_CALENDAR")
    return clock, basis


def _peak_rss_mb():
    try:
        import resource

        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)  # Linux: KiB
    except Exception:  # noqa: BLE001 - not on this platform
        return None


def open_read_only(dsn: str, *, role: str | None, statement_timeout_ms: int, dbname: str | None = None):
    """One connection, one READ ONLY REPEATABLE READ transaction, the role assumed (SET LOCAL ROLE), the statement
    timeout set, read-only checked before the first read. `dbname` replaces the DSN's database (rehearsals on a copy
    server that holds several sessions). The DSN is never printed."""
    import psycopg2
    from psycopg2 import sql
    from psycopg2.extras import RealDictCursor

    extra = {"dbname": dbname} if dbname else {}
    connection = psycopg2.connect(dsn, connect_timeout=10, application_name="options-alert-outcomes-daily", **extra)
    connection.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
    cursor = connection.cursor(cursor_factory=RealDictCursor)
    if role:
        cursor.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
    cursor.execute("SELECT set_config('statement_timeout', %s, true) AS timeout", (f"{int(statement_timeout_ms)}ms",))
    cursor.execute("SELECT current_setting('transaction_read_only') AS ro")
    if cursor.fetchone()["ro"] != "on":
        connection.rollback()
        connection.close()
        raise RuntimeError("the transaction is not read-only; nothing was read")
    return connection, cursor


def combine_files(paths: Sequence[str]) -> list[dict]:
    """Pool the `alert` records of several session files (no database): a `combined` record and the lane records over
    all of them, for gates that need n across sessions (W6: >= 5 sessions, n >= 30). A file whose `session` record is
    incomplete is listed and left out."""
    records, sessions, incomplete = [], [], []
    for path in sorted(paths):
        with open(path, encoding="utf-8") as handle:
            lines = [json.loads(line) for line in handle if line.strip()]
        header = next((line for line in lines if line.get("record") == "session"), None)
        if header is None or not header.get("complete"):
            incomplete.append(header["session"] if header else os.path.basename(path))
            continue
        sessions.append(header["session"])
        records.extend(line for line in lines if line.get("record") == "alert")
    span = f"{min(sessions)}..{max(sessions)}" if sessions else "NONE"
    lanes = lane_records(records, span)
    groups: dict[tuple[str, str], set] = defaultdict(set)
    for record in records:
        groups[(record["lane"], "ALL")].add(record["session_date"])
        groups[(record["lane"], record["mark_source"])].add(record["session_date"])
    for lane in lanes:
        lane["sessions"] = len(groups[(lane["lane"], lane["mark_source"])])
    header = {"record": "combined", "schema": REPORT_SCHEMA, "daily_sha256": DAILY_SHA256, "span": span,
              "sessions": sorted(sessions), "incomplete": sorted(incomplete), "alerts": len(records),
              "lanes": dict(sorted(Counter(record["lane"] for record in records).items())),
              "policies": sorted({record.get("policy_sha256") for record in records if record.get("policy_sha256")})}
    return [header, *lanes]


def combined_summary(records: Sequence[Mapping]) -> str:
    header = records[0]
    lines = [f"{TAG}_COMBINED {header['span']}: {len(header['sessions'])} sessions, {header['alerts']} alerts "
             f"{header['lanes']}" + (f", left out (incomplete) {header['incomplete']}" if header["incomplete"] else "")]
    for record in records[1:]:
        out = record["outcomes"]
        lines.append(f"  {record['lane']} [{record['mark_source']}] {record['alerts']} alerts in {record['sessions']} "
                     "sessions | " + " | ".join(f"{name} {_fmt(out[name]['return_mid_pct'])}" for name in OUTCOME_NAMES)
                     + f" | MAE {_fmt(record['excursion']['mae_pct'], win=False)} MFE "
                       f"{_fmt(record['excursion']['mfe_pct'], win=False)}")
    return "\n".join(lines)


def _write_outputs(out_dir: str | None, stem_name: str, body: str, summary: str) -> None:
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
        stem = os.path.join(out_dir, stem_name)
        for suffix, text in ((".jsonl", body), (".summary.txt", summary + "\n")):
            with open(stem + suffix + ".tmp", "w", encoding="utf-8", newline="\n") as handle:
                handle.write(text)
            os.replace(stem + suffix + ".tmp", stem + suffix)
    else:
        sys.stdout.write(body)
        sys.stdout.flush()
    print(summary, file=sys.stderr)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--combine", nargs="+", metavar="JSONL",
                        help="no database: pool these session files into lane records over all of them")
    parser.add_argument("--context-lines", nargs="+", metavar="LOG",
                        help="r206: saved Options window logs; their OPTIONS_ALERT_CONTEXT_RECORD lines become each "
                             "alert's `gamma` columns (labels only) plus gamma_lane records")
    parser.add_argument("--annotate", metavar="JSONL",
                        help="no database: add the --context-lines columns to a saved session file (-gamma.jsonl)")
    parser.add_argument("--session", type=date.fromisoformat, help="XNYS session (default: today in New York)")
    parser.add_argument("--dsn-file", help="the container's DSN file, e.g. /run/secrets/realtime_v2_api_dsn")
    parser.add_argument("--dsn-env", default="REALTIME_V2_API_DSN")
    parser.add_argument("--dbname", help="replace the DSN's database name (rehearsal copies only)")
    parser.add_argument("--role", default="stocks_realtime_v2_api",
                        help="role assumed in the transaction ('' = none); stocks_realtime_v2_app with the app DSN")
    parser.add_argument("--close", type=oao.parse_ts, help="session close override (ISO, timezone-aware)")
    parser.add_argument("--no-calendar", action="store_true", help="09:30-16:00 New York (no exchange calendar)")
    parser.add_argument("--statement-timeout-ms", type=int, default=10_000)
    parser.add_argument("--max-rows", type=int, default=50_000, help="row cap per read (default 50,000)")
    parser.add_argument("--max-seconds", type=float, default=120.0, help="time budget for all reads (default 120)")
    parser.add_argument("--sleep-ms", type=int, default=50, help="pause between reads (default 50)")
    parser.add_argument("--alerts-file", help="alert rows (JSONL, rt.alert_current shape, e.g. the output of "
                                              "scripts/o1_shadow_alerts.py) instead of the session's stored alerts; "
                                              "quotes still from the DB")
    parser.add_argument("--os-vertical-lines", nargs="+", metavar="LOG",
                        help="r206 D7: Options window logs (plain or .gz) whose OS_DEBIT_VERTICAL_RECORD v2 spreads, "
                             "each with its long leg alone, are valued instead of the stored alerts (SHADOW lanes "
                             "<detector>_DV / _DV_LONG); quotes still from the DB")
    parser.add_argument("--out-dir", help="write options-alert-outcomes-<session>.jsonl / .summary.txt here")
    args = parser.parse_args(argv)
    from zoneinfo import ZoneInfo

    if args.annotate:  # r206 row 6: no database
        with open(args.annotate, encoding="utf-8") as handle:
            saved = [json.loads(line) for line in handle if line.strip()]
        annotated = with_gamma_columns(saved, read_context_lines(args.context_lines or ()))
        stem = os.path.basename(args.annotate).rsplit(".", 1)[0] + "-gamma"
        _write_outputs(args.out_dir, stem, dump_jsonl(annotated),
                       f"{TAG}_GAMMA {json.dumps(annotated[0].get('gamma_context'), sort_keys=True)}")
        return 0
    if args.combine:
        combined = combine_files(args.combine)
        summary = combined_summary(combined)
        combined += gamma_lanes_from_files(args.combine)  # r206: [] unless the files carry gamma columns
        _write_outputs(args.out_dir, "options-alert-outcomes-combined", dump_jsonl(combined), summary)
        return 0 if combined[0]["alerts"] else 2
    started = time.monotonic()
    session = args.session or datetime.now(ZoneInfo(oao.EXCHANGE_TIME_ZONE)).date()
    if args.dsn_file:
        with open(args.dsn_file, encoding="utf-8") as handle:
            dsn = handle.read().strip()
    else:
        dsn = os.environ.get(args.dsn_env, "").strip()
    if not dsn:
        print(f"{TAG}_FAILED " + json.dumps({"reason": "no DSN", "dsn_file": args.dsn_file, "dsn_env": args.dsn_env}),
              file=sys.stderr)
        return 2
    clock, close_basis = session_clock(session, close=args.close, use_calendar=not args.no_calendar)
    budget = {"max_rows_per_read": args.max_rows, "max_seconds": args.max_seconds,
              "statement_timeout_ms": args.statement_timeout_ms}
    file_rows, alerts_source, stem = None, "DATABASE", f"options-alert-outcomes-{session.isoformat()}"
    if args.alerts_file:
        with open(args.alerts_file, "rb") as handle:
            raw = handle.read()
        file_rows = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]
        name = os.path.basename(args.alerts_file)
        alerts_source = f"FILE:{name}:sha256={hashlib.sha256(raw).hexdigest()}"
        stem += "-" + name.split(".", 1)[0]
    elif args.os_vertical_lines:  # r206 D7
        lines, digest = read_os_vertical_lines(args.os_vertical_lines)
        file_rows = os_vertical_shadow_rows(lines, session)
        alerts_source = f"OS_VERTICAL_LINES:{len(args.os_vertical_lines)}:sha256={digest}"
        stem += "-os-vertical"
    try:
        connection, cursor = open_read_only(dsn, role=args.role or None, statement_timeout_ms=args.statement_timeout_ms,
                                            dbname=args.dbname)
        try:
            inputs = read_daily_inputs(cursor, session, clock, max_rows=args.max_rows, max_seconds=args.max_seconds,
                                       sleep_ms=args.sleep_ms, alert_rows=file_rows)
        finally:
            connection.rollback()
            connection.close()
    except Exception as error:  # noqa: BLE001 - one line; never the DSN or a traceback with parameters
        print(f"{TAG}_FAILED " + json.dumps({"session": session.isoformat(),
                                              "reason": f"{type(error).__name__}: {error}"[:300]}), file=sys.stderr)
        return 1
    records = daily_report(session, clock, inputs, close_basis=close_basis, budget=budget, alerts_source=alerts_source)
    if args.context_lines and records[0].get("complete"):  # r206 row 6: labels as columns (nothing without the flag)
        records = with_gamma_columns(records, read_context_lines(args.context_lines))
    _write_outputs(args.out_dir, stem, dump_jsonl(records), text_summary(records))
    print(f"{TAG}_RUN " + json.dumps({"session": session.isoformat(), "alerts": records[0].get("alerts"),
                                       "complete": records[0]["complete"], "reads": records[0]["reads"],
                                       "seconds": round(time.monotonic() - started, 2), "peak_rss_mb": _peak_rss_mb()},
                                      sort_keys=True), file=sys.stderr)
    if not records[0]["complete"]:
        return 1
    return 0 if records[0]["alerts"] else 2


__all__ = [
    "gamma_columns", "gamma_lane_records", "gamma_lanes_from_files", "read_context_lines", "with_gamma_columns",
    "BudgetExceeded", "DAILY_DOCUMENT", "DAILY_SHA256", "DailyInputs", "MARK_OTHER", "MARK_REST_CUTOFF",
    "MARK_STREAMED", "READ_SQL", "REPORT_SCHEMA", "Reader", "bars_from_rows", "combine_files", "combined_summary",
    "daily_record", "daily_report", "direction_of", "dump_jsonl", "lane_of", "lane_records", "main",
    "mark_source_class",
    "open_read_only", "os_vertical_documents", "os_vertical_shadow_rows", "price_at", "read_os_vertical_lines",
    "read_daily_inputs", "session_clock", "source_resolution", "stats", "text_summary", "underlying_block",
    "x5_quotes_from_rows",
]


if __name__ == "__main__":
    raise SystemExit(main())
