"""G106 DQ2 + DQ3 step 3 (Nov 21 2026): `REALTIME_V3_OS_EXPRESSION_CATALOG` OFF / RECORD on the Options window.

RECORD: per OS lane-window, one `OS_EXPRESSION_CATALOG_RECORD` line: for every live OS signal (DQ1-valid when DQ1 is on)
the chain arm's choice (the DQ2 catalog from `rt.option_breadth_current` + the DQ3 v2 ranking) and the same ranking on
the window's watched contracts, beside today's RATIO contract. Nothing decides on it: lanes, packages, alerts and
identities are exactly as OFF. OFF (default, unset, blank): nothing is read or logged. Any other value: the window
service refuses to start. Design: `docs/g106/G106_DQ2_DQ3_DESIGN_20261121.md`; pure functions:
`advanced_options_os_expression_catalog.py`.

The read: one SELECT per window over the (underlying, call / put) pairs of the live OS signals (each its own strike band
around its spot, expirations from the session date to the catalog's maximum DTE), at most `READ_ROW_LIMIT` rows, in a
savepoint under its own `statement_timeout` (`READ_TIMEOUT_MS`, restored after). It never raises: a failed or timed-out
read is a status on the line. The window assembles its native inputs up to three times (preflight, input-ready
preflight, cycle) and has two OS lanes; the rows, catalogs and rankings are cached per (cohort, cutoff), and a later
lane or assembly reads only pairs not read yet, so a window pays for each pair once. Cutoff-safe: rows observed
after the cutoff (a later capture replaced them in the current table) are counted as `after_cutoff` and never used.
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import timedelta
from enum import Enum

from .advanced_options_os_expression_catalog import (
    CATALOG_POLICY_VERSION, RANKING_POLICY_VERSION, CatalogPolicy, RankingPolicy, expression_catalog,
    rank_expressions, row_from_breadth,
)

OS_EXPRESSION_CATALOG_SETTING = "REALTIME_V3_OS_EXPRESSION_CATALOG"
OS_EXPRESSION_CATALOG_SETTING_EVENT = "OS_EXPRESSION_CATALOG_SETTING"
OS_EXPRESSION_CATALOG_RECORD_EVENT = "OS_EXPRESSION_CATALOG_RECORD"
READ_ROW_LIMIT = 20_000
READ_TIMEOUT_MS = 2_000
MAX_LINE_BYTES = 15_000
CATALOG_POLICY = CatalogPolicy()
RANKING_POLICY = RankingPolicy()
_CATALOG_SQL = (
    "SELECT row.contract_ticker,row.underlying,row.contract_type,row.expiration_date,row.strike_price,row.bid,row.ask,"
    "row.quote_at,row.observed_at,row.open_interest,row.day_volume,row.implied_volatility,row.delta,row.local_iv,"
    "row.local_delta,row.spot,row.underlying_price "
    "FROM unnest(%s::text[],%s::text[],%s::numeric[],%s::numeric[]) AS band(underlying,contract_type,low,high) "
    "JOIN rt.option_breadth_current AS row ON row.session_date=%s AND row.underlying=band.underlying "
    "AND row.expiration_date BETWEEN %s AND %s AND row.strike_price BETWEEN band.low AND band.high "
    "AND row.contract_type=band.contract_type "
    "ORDER BY row.underlying,row.contract_ticker LIMIT %s"
)


class OSExpressionCatalogMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def os_expression_catalog_mode(environ: Mapping[str, str] | None = None) -> OSExpressionCatalogMode:
    """OFF / RECORD from REALTIME_V3_OS_EXPRESSION_CATALOG (unset or blank = OFF); any other value raises (ON is not
    built)."""
    raw = (os.environ if environ is None else environ).get(OS_EXPRESSION_CATALOG_SETTING, "")
    value = str(raw or "").strip().upper()
    if not value:
        return OSExpressionCatalogMode.OFF
    try:
        return OSExpressionCatalogMode(value)
    except ValueError:
        raise ValueError(f"{OS_EXPRESSION_CATALOG_SETTING} must be OFF or RECORD, not {raw!r}") from None


def log_os_expression_catalog_setting(mode: OSExpressionCatalogMode) -> None:
    """One start line on the window service. Never raises."""
    try:
        document = {"mode": mode.value, "setting": OS_EXPRESSION_CATALOG_SETTING,
                    "catalog_policy": CATALOG_POLICY_VERSION, "catalog_policy_sha256": CATALOG_POLICY.sha256,
                    "ranking_policy": RANKING_POLICY_VERSION, "ranking_policy_sha256": RANKING_POLICY.sha256,
                    "read_row_limit": READ_ROW_LIMIT, "read_timeout_ms": READ_TIMEOUT_MS}
        print(f"{OS_EXPRESSION_CATALOG_SETTING_EVENT} {json.dumps(document, sort_keys=True, separators=(',', ':'))}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001
        pass


def _first_value(row):
    if row is None:
        return None
    if isinstance(row, Mapping):
        return next(iter(row.values()), None)
    return row[0]


def read_catalog_rows(cursor, *, session_date, cutoff, pairs: Mapping[tuple[str, str], float],
                      policy: CatalogPolicy = CATALOG_POLICY, limit: int = READ_ROW_LIMIT,
                      timeout_ms: int = READ_TIMEOUT_MS) -> dict:
    """The chain rows of the (underlying, 'call' / 'put') pairs with a spot (each within its strike band, expirations
    session date to +max DTE), in a savepoint under its own statement timeout (restored). Never raises."""
    started = time.perf_counter()
    bands = sorted((str(name).upper(), str(kind), float(spot)) for (name, kind), spot in pairs.items()
                   if spot and float(spot) > 0)
    result = {"status": "OK", "ms": 0.0, "rows": {}, "row_count": 0, "truncated": False, "error": None,
              "pairs": [f"{name}:{kind}" for name, kind, _ in bands]}
    if not bands:
        result["status"] = "NO_UNDERLYINGS"
        return result
    params = ([name for name, _, _ in bands], [kind for _, kind, _ in bands],
              [spot * (1 - policy.strike_band) for _, _, spot in bands],
              [spot * (1 + policy.strike_band) for _, _, spot in bands], session_date, session_date,
              session_date + timedelta(days=policy.maximum_dte), int(limit))
    try:
        cursor.execute("SAVEPOINT os_expression_catalog")
    except Exception as error:  # noqa: BLE001
        result.update(status=f"READ_FAILED:{type(error).__name__}", error=str(error)[:160])
        return result
    try:
        cursor.execute("SHOW statement_timeout")
        previous = _first_value(cursor.fetchone())
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{int(timeout_ms)}ms",))
        cursor.fetchone()
        cursor.execute(_CATALOG_SQL, params)
        fetched = cursor.fetchall()
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(previous),))
        cursor.fetchone()
        cursor.execute("RELEASE SAVEPOINT os_expression_catalog")
    except Exception as error:  # noqa: BLE001 - a failed read is a status on the line, never a failed window
        try:
            cursor.execute("ROLLBACK TO SAVEPOINT os_expression_catalog")
            cursor.execute("RELEASE SAVEPOINT os_expression_catalog")
        except Exception:  # noqa: BLE001
            pass
        result.update(status=f"READ_FAILED:{type(error).__name__}", error=str(error).splitlines()[0][:160]
                      if str(error) else None, ms=round((time.perf_counter() - started) * 1000, 1))
        return result
    rows: dict[str, list] = {}
    for raw in fetched:
        parsed = row_from_breadth(dict(raw) if isinstance(raw, Mapping) else dict(zip(_COLUMNS, raw)))
        if parsed is not None:
            rows.setdefault(parsed.underlying, []).append(parsed)
    result.update(rows=rows, row_count=len(fetched), truncated=len(fetched) >= int(limit),
                  ms=round((time.perf_counter() - started) * 1000, 1))
    return result


_COLUMNS = ("contract_ticker", "underlying", "contract_type", "expiration_date", "strike_price", "bid", "ask",
            "quote_at", "observed_at", "open_interest", "day_volume", "implied_volatility", "delta", "local_iv",
            "local_delta", "spot", "underlying_price")

# One window at a time per process: the rows, catalogs and rankings of the current window, shared by its lanes and
# assemblies. `pairs` = the (underlying, type) pairs read so far.
_WINDOW = {"key": None, "rows": {}, "pairs": set(), "catalogs": {}, "ranks": {}}


def _window_read(cursor, key, *, session_date, cutoff, pairs: Mapping[tuple[str, str], float]) -> dict:
    """This lane's read: only the pairs this window has not read yet (none when cached)."""
    if _WINDOW["key"] != key:
        _WINDOW.update(key=key, rows={}, pairs=set(), catalogs={}, ranks={})
    missing = {pair: spot for pair, spot in pairs.items() if pair not in _WINDOW["pairs"]}
    if not missing:
        return {"status": "CACHED", "ms": 0.0, "row_count": 0, "truncated": False, "error": None, "pairs": []}
    read = read_catalog_rows(cursor, session_date=session_date, cutoff=cutoff, pairs=missing)
    if read["status"] in ("OK", "NO_UNDERLYINGS"):
        _WINDOW["pairs"].update(missing)
        for name, rows in read["rows"].items():
            _WINDOW["rows"].setdefault(name, []).extend(rows)
        for name, _kind in missing:
            _WINDOW["catalogs"].pop(name, None)  # rebuilt with the added rows
            for rank_key in [k for k in _WINDOW["ranks"] if k[2] == name]:
                _WINDOW["ranks"].pop(rank_key)
    return read


def _brief(item: Mapping | None) -> dict | None:
    if not item:
        return None
    scenarios = item.get("scenarios") or {}
    return {key: item.get(key) for key in ("contract", "tier", "cost_pct", "cost_bucket", "delta", "dte", "bid", "ask",
                                           "quote_age_s", "lost")} | {
        "target_pct": scenarios.get("TARGET"), "flat_pct": scenarios.get("FLAT")}


def _arm(result: Mapping) -> dict:
    return {"status": result["status"], "contract": result["contract"], "suitable": result["suitable"],
            "tiers": result["tiers"], "reasons": result["reasons"], "chosen": _brief(result["chosen"]),
            "ranked": [_brief(item) for item in result["ranked"][:3]]}


def _copy_arm(arm: Mapping) -> dict:
    """A cached arm for one line (the line's bound may drop `ranked` without touching the cache)."""
    return {**arm, "ranked": list(arm.get("ranked") or ())}


def _signal_spot(signal, spots: Mapping[str, float]) -> float | None:
    spot = spots.get(str(signal.underlyer).upper())
    if spot:
        return float(spot)
    try:
        return float(signal.bars[-1].close)
    except Exception:  # noqa: BLE001
        return None


def window_after_cutoff(cutoff) -> dict:
    """The window so far (every pair read by any lane): rows read, rows a later capture superseded (observed after the
    cutoff: never used), usable rows, and the underlyings left with an empty catalog only because of that."""
    summary = Counter()
    newest_age = []
    for name, rows in _WINDOW["rows"].items():
        if name not in _WINDOW["catalogs"]:
            _WINDOW["catalogs"][name] = expression_catalog(name, rows, cutoff=cutoff, policy=CATALOG_POLICY)
        catalog = _WINDOW["catalogs"][name]
        summary["underlyings"] += 1
        summary["rows_read"] += len(rows)
        summary["rows_after_cutoff"] += catalog.after_cutoff
        summary["rows_usable"] += catalog.stages["total"]
        summary["catalogs_empty_after_cutoff"] += catalog.stages["total"] == 0 and catalog.after_cutoff > 0
        if catalog.newest_observed_at is not None:
            newest_age.append((cutoff - catalog.newest_observed_at).total_seconds())
    return {"pairs_read": len(_WINDOW["pairs"]), **{key: int(summary[key]) for key in (
        "underlyings", "rows_read", "rows_after_cutoff", "rows_usable", "catalogs_empty_after_cutoff")},
        "newest_capture_age_s_max": round(max(newest_age), 1) if newest_age else None}


def expression_catalog_lane(cursor, plan, detector: str, live: Sequence, outcomes: Sequence, vertical) -> dict:
    """The record document of one OS lane-window (pure apart from the one cached read). Never raises."""
    started = time.perf_counter()
    try:
        cutoff = plan.cutoff
        spots_in = {str(k).upper(): float(v) for k, v in (getattr(vertical, "spots", None) or {}).items() if v}
        by_id = {str(signal.signal_id): signal for signal, _first in live}
        valid_ids = {o.signal.signal_id for o in outcomes
                     if not (getattr(o, "setup", None) and not o.setup.get("valid"))}
        spots = {name: spot for name, spot in ((str(s.underlyer).upper(), _signal_spot(s, spots_in))
                                               for s in by_id.values()) if spot}
        pairs = {(str(s.underlyer).upper(), "call" if int(s.direction) == 1 else "put"): spots[str(s.underlyer).upper()]
                 for sid, s in by_id.items() if sid in valid_ids and str(s.underlyer).upper() in spots}
        key = (str(plan.control_plane.cohort_id), cutoff.isoformat())
        read = _window_read(cursor, key, session_date=plan.control_plane.session_date, cutoff=cutoff, pairs=pairs)
        watched = set(getattr(vertical, "by_ticker", None) or ())
        signals, catalogs, counts = [], {}, Counter()
        for outcome in outcomes:
            signal = by_id.get(outcome.signal.signal_id)
            if signal is None:
                continue
            name = str(signal.underlyer).upper()
            setup = getattr(outcome, "setup", None)
            entry = {"signal_id": outcome.signal.signal_id, "underlyer": name, "direction": int(signal.direction),
                     "ratio_contract": outcome.confirmed_contract,
                     "setup_valid": None if not setup else bool(setup.get("valid"))}
            counts["signals"] += 1
            if setup and not setup.get("valid"):
                entry["skipped"] = "SETUP_INVALID"
                counts["skipped_setup_invalid"] += 1
                signals.append(entry)
                continue
            if name not in _WINDOW["catalogs"]:
                _WINDOW["catalogs"][name] = expression_catalog(name, _WINDOW["rows"].get(name, ()), cutoff=cutoff,
                                                               spot=spots.get(name), policy=CATALOG_POLICY)
            catalog = _WINDOW["catalogs"][name]
            catalogs[name] = catalog.record()
            rank_key = (entry["signal_id"], int(signal.direction), name)
            if rank_key not in _WINDOW["ranks"]:
                stop, target = float(signal.stop), float(signal.target)
                spot = spots.get(name) or float(signal.trigger_price)
                common = dict(spot=spot, target=target, stop=stop, cutoff=cutoff, policy=RANKING_POLICY)
                _WINDOW["ranks"][rank_key] = (
                    _arm(rank_expressions(int(signal.direction), catalog.rows, **common)),
                    _arm(rank_expressions(int(signal.direction),
                                          [row for row in catalog.rows if row.contract_ticker in watched], **common)))
            entry["chain_v2"], entry["watched_v2"] = (_copy_arm(arm) for arm in _WINDOW["ranks"][rank_key])
            counts["chain_chose"] += entry["chain_v2"]["contract"] is not None
            counts["watched_chose"] += entry["watched_v2"]["contract"] is not None
            counts["ratio_confirmed"] += outcome.confirmed_contract is not None
            counts["chain_same_as_ratio"] += bool(outcome.confirmed_contract) and (
                entry["chain_v2"]["contract"] == outcome.confirmed_contract)
            signals.append(entry)
            if catalog.stages["total"] == 0 and catalog.after_cutoff:
                counts["catalogs_empty_after_cutoff"] += 1
        document = {
            "contract": "os-expression-catalog-record-v1", "mode": OSExpressionCatalogMode.RECORD.value,
            "applied": False, "detector": detector, "cutoff": cutoff.isoformat(),
            "catalog_policy": CATALOG_POLICY_VERSION, "catalog_policy_sha256": CATALOG_POLICY.sha256,
            "ranking_policy": RANKING_POLICY_VERSION, "ranking_policy_sha256": RANKING_POLICY.sha256,
            "read": {key: read[key] for key in ("status", "ms", "row_count", "truncated", "error", "pairs")},
            "window": window_after_cutoff(cutoff),
            "catalogs": catalogs, "counts": dict(counts), "signals": signals,
            "build_ms": round((time.perf_counter() - started) * 1000, 1),
        }
        return bounded_document(document)
    except Exception as error:  # noqa: BLE001 - the record never fails the window
        return {"contract": "os-expression-catalog-record-v1", "mode": "RECORD", "applied": False,
                "detector": detector, "status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200],
                "build_ms": round((time.perf_counter() - started) * 1000, 1)}


def _size(document) -> int:
    return len(json.dumps(document, sort_keys=True, default=str))


def bounded_document(document: dict, limit: int = MAX_LINE_BYTES) -> dict:
    """At most `limit` bytes: the ranked lists go first, then the trailing signals (counted)."""
    if _size(document) <= limit:
        return document
    for entry in document.get("signals", ()):
        for arm in ("chain_v2", "watched_v2"):
            if isinstance(entry.get(arm), dict):
                entry[arm]["ranked"] = []
    document["ranked_dropped"] = True
    kept = list(document.get("signals", ()))
    total = len(kept)
    document["signals_truncated"] = 0
    while kept and _size({**document, "signals": kept, "signals_truncated": total - len(kept)}) > limit:
        kept.pop()
    document["signals_truncated"] = total - len(kept)
    document["signals"] = kept
    return document


def log_os_expression_catalog(record) -> None:
    """One OS_EXPRESSION_CATALOG_RECORD line for a lane record carrying a document. Never raises."""
    document = getattr(record, "expression_catalog", None)
    if not document:
        return
    try:
        print(f"{OS_EXPRESSION_CATALOG_RECORD_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001
        pass


__all__ = [
    "MAX_LINE_BYTES", "OSExpressionCatalogMode", "OS_EXPRESSION_CATALOG_RECORD_EVENT", "OS_EXPRESSION_CATALOG_SETTING",
    "OS_EXPRESSION_CATALOG_SETTING_EVENT", "READ_ROW_LIMIT", "READ_TIMEOUT_MS", "bounded_document",
    "expression_catalog_lane", "log_os_expression_catalog", "log_os_expression_catalog_setting",
    "os_expression_catalog_mode", "read_catalog_rows",
]
