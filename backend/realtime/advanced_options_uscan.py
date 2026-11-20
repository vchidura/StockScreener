"""G106 D17 U-SCAN (W1-D, Nov 19 2026 night): unusual-activity observations over the whole captured chain, RECORD only,
in the Options scheduler.

The review's "observations first" for O1 activity (docs/g106/G106_DETECTOR_QUALITY_REVIEW_20261118.md): volume over
prior open interest measures turnover, not who opened or which side, so it is recorded as an observation, never as a
direction or an alert. The V4 stream watches 384 contracts; the chain capture of every window covers ~20k contracts on
16 names. AL10 phase 1 (`advanced_options_slot_rotation`, RECORD) already reads that chain for 5-minute bursts; this lane
reads the same captures (same COMPLETE rule: the window's newest capture per name, its rows only, G102 R55) for the
day-level unusual-activity rule of the Options Screener's built-in screens.

Policy (`policy()`, hashed as `policy_sha256`):
- unusual: prior open interest >= 500 and day volume >= 3 x prior open interest (exact integer comparison), then the
  screen's tier minimums (`options/policies/option_screens_v1.json`, unusual-activity-calls / -puts v1: day volume and day
  premium per tier). A name the screen does not tier gets the flow policy's default tier (CORE_MEGA_CAP, O-3, Nov 15),
  named `tier_source` DEFAULT, instead of the screen's EXCLUDE (7 of the 16 names);
- day premium = day volume x quote midpoint x 100 (an estimate at the current mid). A row without a midpoint cannot be
  held to the premium minimum: it is counted UNAVAILABLE (`no_quote`), not rejected;
- same-day expiries (DTE 0) are reported separately (`zero_dte`): volume over prior open interest on an expiring contract
  is high by construction, so they are never ranked with the rest. DTE 3-4 are kept (the screen's flow-lane exclusion is
  not an activity rule);
- rank: day premium desc, volume / OI desc, ticker. Listed: the overall top 20, each name's top 3 and every flagged
  contract; counts cover all of them;
- promotion flag (would-promote, never acted): not in the watched set and tradable on AL10's filters
  (options-slot-rotation-v1: DTE 1-45, |delta| .25-.70, prior OI >= 100, volume >= 500, bid > 0, spread <= 10% of mid,
  mid >= .25, quote age <= 60 s at the capture); round-robin across names by premium rank, <= 2 per name, <= 8 per
  window (AL10's swap budgets); `streak` = consecutive windows the contract has been an observation (in memory, reset
  each session; the review asks for persistence before any rotation).

Per name the line separates UNAVAILABLE (no COMPLETE capture this window, or its rows are gone), ZERO (read, nothing
passes) and OBSERVED, with the funnel: rows -> volume and OI known -> prior OI >= 500 -> unusual (DTE 0 apart) ->
no_quote (unavailable) / below_tier (rejected) -> observed -> outside the watched set -> flagged (per name
unusual = zero_dte + no_quote + below_tier + observed; contracts - known = rows without volume or open interest).

Read: one short read-only transaction (statement timeout 20 s) on the pool's second connection: the window's captures,
the funnel counts aggregated in the database, and only the unusual rows (OI >= 500 and volume >= 3 x OI; a few hundred
of ~20k). AL10's full-row read costs 0.6-1.3 s per window (Nov 19); this one is a few tens of milliseconds.

`REALTIME_V3_OPTIONS_USCAN`, read by the Options scheduler at start:
| OFF (default, unset, blank) | nothing: no SQL, no line, no key in the cycle result, the cycle call unchanged |
| RECORD | after each window's chain capture (after the other RECORD lanes): one `OPTIONS_USCAN_RECORD` line per window
           (bounded, < 15,000 bytes); nothing is written, subscribed or applied, nothing reads it |
ON is refused (observations only: nothing exists to act on), like any other value: the scheduler refuses to start.
Recording never fails the window or the cycle: any error logs `OPTIONS_USCAN_RECORD_FAILED {reason}` and one DEGRADED
fault.
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from enum import Enum
from functools import lru_cache
from typing import Callable, Collection, Mapping

from .advanced_options_levels import (
    FAULT_SERVICE,
    _breadth_complete,
    _failure_reason,
    _moment,
    _print_line,
)
from .advanced_options_slot_rotation import (
    CAPTURES_SQL,
    POLICY as ROTATION_POLICY,
    ROW_COLUMNS,
    WINDOW_SECONDS,
    evaluate_row,
)
from .contracts import canonical_sha256
from .fault_journal import emit_fault

USCAN_SETTING = "REALTIME_V3_OPTIONS_USCAN"
USCAN_SETTING_EVENT = "OPTIONS_USCAN_SETTING"
USCAN_RECORD_EVENT = "OPTIONS_USCAN_RECORD"
USCAN_RECORD_FAILED_EVENT = "OPTIONS_USCAN_RECORD_FAILED"
VERSION = "options-uscan-record-v1"
STATEMENT_TIMEOUT = "20s"
MIN_PRIOR_OI = 500
MIN_VOLUME_OI_RATIO = 3
TOP_OVERALL = 20
TOP_PER_NAME = 3
TOP_ZERO_DTE = 5
PROMOTION_PER_NAME = 2
PROMOTION_POOL = 8
SCREEN_IDS = {"call": "unusual-activity-calls", "put": "unusual-activity-puts"}
# The flow policy's tier for an underlying it does not list (`advanced_options_flow_policy.DEFAULT_FLOW_UNDERLYING_TIER`).
DEFAULT_TIER = "CORE_MEGA_CAP"
COLUMNS = ("contract", "dte", "volume", "oi", "vol_oi", "premium", "mid", "delta", "spread", "quote_age", "watched",
           "promote", "why", "streak", "rank", "name_rank")

_PAIRS = "(underlying,observed_at) IN (SELECT * FROM unnest(%(names)s::text[],%(observed)s::timestamptz[]))"
_UNUSUAL = "open_interest>=%(min_oi)s AND day_volume>=%(ratio)s*open_interest"
FUNNEL_SQL = (
    "SELECT underlying,count(*) AS contracts,"
    "count(*) FILTER (WHERE day_volume IS NOT NULL AND open_interest IS NOT NULL) AS known,"
    "count(*) FILTER (WHERE open_interest>=%(min_oi)s) AS oi_ok,"
    f"count(*) FILTER (WHERE {_UNUSUAL}) AS unusual "
    f"FROM rt.option_breadth_current WHERE session_date=%(session)s AND {_PAIRS} "
    "GROUP BY underlying ORDER BY underlying"
)
ROWS_SQL = (
    f"SELECT {','.join(ROW_COLUMNS)} FROM rt.option_breadth_current WHERE session_date=%(session)s AND {_PAIRS} "
    f"AND {_UNUSUAL} ORDER BY underlying,contract_ticker"
)


# ---- the switch -------------------------------------------------------------------------------------------------------

class UscanMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_uscan_mode(raw: object) -> UscanMode:
    if isinstance(raw, UscanMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{USCAN_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or UscanMode.OFF.value
    if value == "ON":
        raise ValueError(f"{USCAN_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: U-SCAN is an "
                         "observation lane, nothing acts on it)")
    try:
        return UscanMode(value)
    except ValueError:
        raise ValueError(f"{USCAN_SETTING} must be OFF or RECORD, not {raw!r}") from None


def uscan_mode(environ: Mapping[str, str] | None = None) -> UscanMode:
    """`REALTIME_V3_OPTIONS_USCAN`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_uscan_mode((os.environ if environ is None else environ).get(USCAN_SETTING))


# ---- the policy -------------------------------------------------------------------------------------------------------

@lru_cache(maxsize=1)
def tier_parameters() -> dict:
    """The screens' tier map and minimums per contract type (unusual-activity-calls / -puts), with their hashes."""
    from options.screens import builtin_screens

    screens = builtin_screens()
    found = {}
    for kind, screen_id in SCREEN_IDS.items():
        screen = screens[screen_id]
        parameters = screen.parameters
        found[kind] = {
            "screen": screen_id, "version": screen.version, "sha256": screen.sha256,
            "tiers": dict(sorted(parameters.underlying_tiers.items())),
            "values": {tier: {"min_volume": int(values["minimum_day_volume"]),
                              "min_premium": float(values["minimum_day_premium"])}
                       for tier, values in sorted(parameters.values.items())},
        }
    return found


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    """The lane's policy document and its hash (the screens' values are part of it)."""
    document = {
        "version": VERSION,
        "applied": False,
        "rule": {
            "min_prior_oi": MIN_PRIOR_OI, "min_volume_oi_ratio": MIN_VOLUME_OI_RATIO,
            "ratio": "day_volume >= 3 x prior open_interest (exact integers)",
            "day_premium": "day_volume x quote midpoint x 100 USD; no midpoint = UNAVAILABLE (no_quote), not rejected",
            "tiers": tier_parameters(), "untiered": f"DEFAULT tier {DEFAULT_TIER} (flow policy O-3)",
            "zero_dte": "reported separately, never ranked with the rest", "dte_3_4": "kept",
        },
        "rank": ["day_premium desc", "vol_oi desc", "contract asc"],
        "caps": {"overall": TOP_OVERALL, "per_name": TOP_PER_NAME, "zero_dte": TOP_ZERO_DTE},
        "promotion": {
            "acted": False, "eligible": "not watched and AL10 tradable", "tradable": ROTATION_POLICY["tradable"],
            "order": "round-robin across names by premium rank", "per_name": PROMOTION_PER_NAME,
            "pool": PROMOTION_POOL,
        },
        "capture": "the window's newest capture per name, read only when COMPLETE; that capture's rows only (R55)",
        "columns": list(COLUMNS),
    }
    return document, canonical_sha256(document)


def tier_for(underlying: str, kind: str) -> tuple[str, str, dict]:
    """(tier, source, minimums) for a name and contract type ("call" / "put")."""
    parameters = tier_parameters()["call" if str(kind).lower().startswith("c") else "put"]
    tier = parameters["tiers"].get(underlying)
    source = "SCREEN"
    if tier is None:
        tier, source = DEFAULT_TIER, "DEFAULT"
    return tier, source, parameters["values"][tier]


# ---- the pure scan ----------------------------------------------------------------------------------------------------

def _rounded(value, digits):
    return None if value is None else round(float(value), digits)


def observe_row(row: Mapping[str, object], *, session_date: date, equity_cutoff: datetime) -> dict:
    """One unusual row (prior OI >= 500, volume >= 3 x OI): AL10's row evaluation plus the day premium, the quote age
    and the tier check. `stage` is OBSERVED, NO_QUOTE (unavailable), BELOW_TIER_VOLUME or BELOW_TIER_PREMIUM (rejected);
    a same-day contract's stage is ZERO_DTE when it passes, else ZERO_DTE_ + the stage (reported apart, never ranked)."""
    evaluated = evaluate_row(row, None, session_date=session_date, session_open=equity_cutoff,
                             equity_cutoff=equity_cutoff)
    vol, oi, mid = evaluated["vol"], evaluated["oi"], evaluated["mid"]
    observed, quote_at = _moment(row.get("observed_at")), _moment(row.get("quote_at"))
    age = (observed - quote_at).total_seconds() if observed is not None and quote_at is not None else None
    premium = None if mid is None or vol is None else vol * mid * 100.0
    tier, source, minimums = tier_for(evaluated["u"], evaluated["type"])
    dte = evaluated["dte"]
    if premium is None:
        stage = "NO_QUOTE"
    elif vol < minimums["min_volume"]:
        stage = "BELOW_TIER_VOLUME"
    elif premium < minimums["min_premium"]:
        stage = "BELOW_TIER_PREMIUM"
    else:
        stage = "OBSERVED"
    if dte == 0:
        stage = "ZERO_DTE" if stage == "OBSERVED" else f"ZERO_DTE_{stage}"
    return {
        "contract": evaluated["c"], "underlying": evaluated["u"], "type": evaluated["type"], "dte": dte,
        "volume": vol, "oi": oi, "vol_oi": None if not oi or vol is None else vol / oi, "premium": premium,
        "mid": mid, "delta": evaluated["delta"], "spread": evaluated["spread"], "quote_age": age,
        "tradable": evaluated["tradable"], "reasons": list(evaluated["reasons"]), "tier": tier, "tier_source": source,
        "stage": stage,
    }


def _rank_key(item: Mapping[str, object]) -> tuple:
    return (-(item["premium"] or 0.0), -(item["vol_oi"] or 0.0), str(item["contract"]))


def promotion(observations: list[dict], watched: Collection[str]) -> None:
    """Sets `promote` and `why` on each (main) observation: would-promote, round-robin across names by premium rank,
    at most PROMOTION_PER_NAME per name and PROMOTION_POOL per window. Never acted on."""
    by_name: dict[str, list[dict]] = {}
    for item in observations:
        item["promote"] = False
        if item["contract"] in watched:
            item["why"] = "WATCHED"
        elif not item["tradable"]:
            item["why"] = (item["reasons"] or ["NOT_TRADABLE"])[0]
        else:
            item["why"] = None
            by_name.setdefault(item["underlying"], []).append(item)
    taken = 0
    for depth in range(PROMOTION_PER_NAME):
        layer = sorted((items[depth] for items in by_name.values() if len(items) > depth), key=_rank_key)
        for item in layer:
            if taken >= PROMOTION_POOL:
                item["why"] = "POOL_FULL"
                continue
            item["promote"] = True
            taken += 1
    for items in by_name.values():
        for item in items[PROMOTION_PER_NAME:]:
            item["why"] = "NAME_CAP"


def _row_values(item: Mapping[str, object]) -> list:
    return [
        item["contract"], item["dte"], item["volume"], item["oi"], _rounded(item["vol_oi"], 2),
        None if item["premium"] is None else int(round(item["premium"])), _rounded(item["mid"], 4),
        _rounded(item["delta"], 3), _rounded(item["spread"], 4), _rounded(item["quote_age"], 1),
        item.get("watched", False), item.get("promote", False), item.get("why"), item.get("streak"),
        item.get("rank"), item.get("name_rank"),
    ]


@dataclass
class UscanRead:
    captures: dict
    complete: dict
    funnel: dict = field(default_factory=dict)
    rows: list = field(default_factory=list)
    seconds: float = 0.0
    state: str = "READ"


def scan_window(read: UscanRead, *, session_date: date, equity_cutoff: datetime, watched: Collection[str],
                names: Collection[str] = (), streaks: dict | None = None) -> dict:
    """The window's document body from the read (pure apart from updating `streaks`, contract -> (cutoff, count))."""
    watched = frozenset(str(item) for item in watched or ())
    items = [observe_row(row, session_date=session_date, equity_cutoff=equity_cutoff) for row in read.rows]
    for item in items:
        item["watched"] = item["contract"] in watched
    main = sorted((item for item in items if item["stage"] == "OBSERVED"), key=_rank_key)
    zero = sorted((item for item in items if item["stage"] == "ZERO_DTE"), key=_rank_key)
    for rank, item in enumerate(main, start=1):
        item["rank"] = rank
    name_seen: dict[str, int] = {}
    for item in main:
        name_seen[item["underlying"]] = name_seen.get(item["underlying"], 0) + 1
        item["name_rank"] = name_seen[item["underlying"]]
    for rank, item in enumerate(zero, start=1):
        item["rank"], item["why"] = rank, "ZERO_DTE"  # never a promotion candidate
    promotion(main, watched)
    if streaks is not None:
        previous_cutoff = equity_cutoff - timedelta(seconds=WINDOW_SECONDS)
        for item in main:
            last = streaks.get(item["contract"])
            if last is not None and last[0] == equity_cutoff:
                count = last[1]  # the same window again (a repeated cycle): unchanged
            elif last is not None and last[0] == previous_cutoff:
                count = last[1] + 1
            else:
                count = 1
            streaks[item["contract"]] = (equity_cutoff, count)
            item["streak"] = count
    listed = [item for item in main if item["rank"] <= TOP_OVERALL or item["name_rank"] <= TOP_PER_NAME
              or item["promote"]]

    every = sorted(set(names) | set(read.captures) | set(read.funnel))
    per_name: dict[str, dict] = {}
    unavailable: dict[str, str] = {}
    zero_names: list[str] = []
    for name in every:
        captured = read.captures.get(name)
        if name not in read.complete:
            unavailable[name] = "NOT_CAPTURED" if captured is None else str(captured[0])
            per_name[name] = {"status": "UNAVAILABLE", "reason": unavailable[name]}
            continue
        counts = read.funnel.get(name)
        if not counts or not counts.get("contracts"):
            unavailable[name] = "CAPTURE_ROWS_MISSING"
            per_name[name] = {"status": "UNAVAILABLE", "reason": unavailable[name]}
            continue
        mine = [item for item in items if item["underlying"] == name]
        observed = [item for item in main if item["underlying"] == name]
        tier, source, _minimums = tier_for(name, "call")
        entry = {
            **counts,
            # unusual = zero_dte + no_quote + below_tier + observed
            "zero_dte": sum(1 for item in mine if item["stage"].startswith("ZERO_DTE")),
            "no_quote": sum(1 for item in mine if item["stage"] == "NO_QUOTE"),
            "below_tier": sum(1 for item in mine if item["stage"].startswith("BELOW_TIER")),
            "observed": len(observed),
            "zero_dte_observed": sum(1 for item in zero if item["underlying"] == name),
            "outside": sum(1 for item in observed if not item["watched"]),
            "promote": sum(1 for item in observed if item["promote"]),
            "new": sum(1 for item in observed if item.get("streak") == 1),
            "tier": tier,
        }
        if source == "DEFAULT":
            entry["tier_default"] = True
        entry["status"] = "OBSERVED" if observed else "ZERO"
        if not observed:
            zero_names.append(name)
        per_name[name] = entry
    totals = {
        "contracts": sum(entry.get("contracts", 0) for entry in per_name.values()),
        "unusual": sum(entry.get("unusual", 0) for entry in per_name.values()),
        "zero_dte": sum(1 for item in items if item["stage"].startswith("ZERO_DTE")),
        "no_quote": sum(1 for item in items if item["stage"] == "NO_QUOTE"),
        "below_tier": sum(1 for item in items if item["stage"].startswith("BELOW_TIER")),
        "observed": len(main), "zero_dte_observed": len(zero),
        "outside_watched": sum(1 for item in main if not item["watched"]),
        "watched": sum(1 for item in main if item["watched"]),
        "promote": sum(1 for item in main if item["promote"]),
        "new": sum(1 for item in main if item.get("streak") == 1),
        "names_observed": sum(1 for entry in per_name.values() if entry["status"] == "OBSERVED"),
        "names_zero": len(zero_names), "names_unavailable": len(unavailable),
    }
    return {
        "captures": len(read.captures), "complete": len(read.complete), "totals": totals, "names": per_name,
        "unavailable": unavailable, "zero": zero_names, "columns": list(COLUMNS),
        "observations": [_row_values(item) for item in listed],
        "zero_dte": [_row_values(item) for item in zero[:TOP_ZERO_DTE]],
    }


# ---- the window's read (one short read-only transaction) --------------------------------------------------------------

def _value(row, index: int, name: str):
    return row[name] if isinstance(row, Mapping) else row[index]


def read_uscan_cursor(cursor, *, session_date: date, equity_cutoff: datetime) -> UscanRead:
    """The window's captures, then, for the COMPLETE names, the funnel counts and the unusual rows."""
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
    read = UscanRead(captures=captures, complete=complete)
    if complete:
        names = sorted(complete)
        parameters = {"session": session_date, "names": names, "observed": [complete[name] for name in names],
                      "min_oi": MIN_PRIOR_OI, "ratio": MIN_VOLUME_OI_RATIO}
        cursor.execute(FUNNEL_SQL, parameters)
        for row in cursor.fetchall():
            name = str(_value(row, 0, "underlying")).strip().upper()
            read.funnel[name] = {key: int(_value(row, index, key) or 0)
                                 for index, key in enumerate(("contracts", "known", "oi_ok", "unusual"), start=1)}
        cursor.execute(ROWS_SQL, parameters)
        for values in cursor.fetchall():
            item = dict(values) if isinstance(values, Mapping) else dict(zip(ROW_COLUMNS, values))
            name = str(item.get("underlying") or "").strip().upper()
            if name in complete and _moment(item.get("observed_at")) == complete[name]:
                read.rows.append(item)
    read.seconds = round(time.monotonic() - started, 3)
    return read


# ---- the recorder -----------------------------------------------------------------------------------------------------

class UscanRecorder:
    """The scheduler's U-SCAN recorder: one per process; it keeps only the observation streaks of the session."""

    def __init__(
        self,
        mode: UscanMode | str,
        *,
        emit: Callable[[str, Mapping[str, object]], None] = _print_line,
        fault: Callable[..., object] = emit_fault,
    ) -> None:
        self.mode = parse_uscan_mode(mode)
        self._emit, self._fault = emit, fault
        self._session: date | None = None
        self._streaks: dict[str, tuple[datetime, int]] = {}

    def start(self) -> None:
        """The start line (RECORD only). Never raises."""
        if self.mode is UscanMode.OFF:
            return
        try:
            document, sha = policy()
            line = {"mode": self.mode.value, "setting": USCAN_SETTING, "version": VERSION, "applied": False,
                    "policy": document, "policy_sha256": sha}
        except Exception as error:  # noqa: BLE001 - the windows then fail alone and say why
            line = {"mode": self.mode.value, "setting": USCAN_SETTING, "version": VERSION, "applied": False,
                    "policy": None, "policy_error": f"{type(error).__name__}: {error}"[:200]}
        self._safe_emit(USCAN_SETTING_EVENT, line)

    def record_window(
        self,
        provider,
        *,
        session_date: date,
        equity_cutoff: datetime,
        window_id: str | None,
        watched: Collection[str] = (),
        breadth: Mapping[str, object] | None = None,
    ) -> dict[str, object] | None:
        """OFF: None and nothing else. RECORD: the window's observations, logged; a short summary for the cycle
        result. Never raises."""
        if self.mode is UscanMode.OFF:
            return None
        started = time.monotonic()
        try:
            return self._record(provider, session_date=session_date, equity_cutoff=_moment(equity_cutoff),
                                window_id=window_id, watched=watched, breadth=breadth, started=started)
        except Exception as error:  # noqa: BLE001 - recording never fails the cycle
            reason = _failure_reason(error)
            detail = f"{type(error).__name__}: {error}"[:300]
            self._failed(reason, detail, session_date=session_date, equity_cutoff=equity_cutoff, window_id=window_id)
            return {"status": "FAILED", "mode": self.mode.value, "reason": reason,
                    "seconds": round(time.monotonic() - started, 3)}

    def _record(self, provider, *, session_date, equity_cutoff, window_id, watched, breadth, started):
        from .database_access_v2 import APP_ROLE

        _document, sha = policy()
        if self._session != session_date:
            self._session, self._streaks = session_date, {}
        hint = _breadth_complete(breadth)
        if hint is not None and not hint:
            # The capture summary already says no name is COMPLETE this window: nothing to read.
            read = UscanRead(captures={}, complete={}, state="SKIPPED_NO_COMPLETE_CAPTURE")
        else:
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                read = read_uscan_cursor(unit.cursor, session_date=session_date, equity_cutoff=equity_cutoff)
        compute_started = time.monotonic()
        names = set()
        if isinstance(breadth, Mapping) and not isinstance(breadth.get("status"), str):
            names = {str(name) for name, value in breadth.items() if isinstance(value, Mapping)}
        body = scan_window(read, session_date=session_date, equity_cutoff=equity_cutoff, watched=watched,
                           names=names, streaks=self._streaks)
        document = {
            "mode": self.mode.value, "session": str(session_date),
            "equity_cutoff": None if equity_cutoff is None else equity_cutoff.isoformat(), "window_id": window_id,
            "version": VERSION, "policy_sha256": sha, "applied": False, "execution_permission": False,
            "read": read.state, "watched_set": len(set(watched or ())), **body,
            "read_seconds": read.seconds, "compute_seconds": round(time.monotonic() - compute_started, 3),
            "seconds": round(time.monotonic() - started, 3),
        }
        self._emit(USCAN_RECORD_EVENT, document)
        totals = body["totals"]
        return {"status": "RECORDED", "mode": self.mode.value, "applied": False, "complete": body["complete"],
                "observed": totals["observed"], "outside_watched": totals["outside_watched"],
                "promote": totals["promote"], "zero_dte": totals["zero_dte_observed"],
                "seconds": document["seconds"]}

    def _failed(self, reason, detail, *, session_date, equity_cutoff, window_id) -> None:
        cutoff = _moment(equity_cutoff)
        self._safe_emit(USCAN_RECORD_FAILED_EVENT, {
            "mode": self.mode.value, "reason": reason, "error": detail, "session": str(session_date),
            "equity_cutoff": None if cutoff is None else cutoff.isoformat(), "window_id": window_id,
            "applied": False,
        })
        self._safe_fault(
            kind="OPTIONS_USCAN_RECORD_FAILED", severity="DEGRADED", recoverable=True, action="SKIP_WINDOW",
            service=FAULT_SERVICE, key=reason,
            message=f"options U-SCAN record failed at {equity_cutoff}: {detail}"[:300],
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


def start_uscan(mode: UscanMode | str | None = None, **kwargs) -> UscanRecorder | None:
    """The scheduler's start: None for OFF (nothing is logged, nothing runs); otherwise the recorder, after its start
    line."""
    mode = uscan_mode() if mode is None else parse_uscan_mode(mode)
    if mode is UscanMode.OFF:
        return None
    recorder = UscanRecorder(mode, **kwargs)
    recorder.start()
    return recorder
