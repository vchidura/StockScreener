"""G106 item 5 (Nov 23 2026): the day volume and open interest of each alert leg, `REALTIME_V3_ALERT_LEG_MARKET_DATA` on
the Options window.

Why (user, Nov 23): the Options Alerts page shows Volume and OI as "Unavailable" on V3 alerts. The page reads them per
package leg (`original_package.legs[].day_volume` / `.open_interest`, `frontend/src/pages/optionsAlertPresentation.ts`
`optionLegMarketValues`: a non-negative integer, else "Unavailable"; meaning: the contract's day volume and open
interest in the original snapshot at detection). The window builds those legs from the package (`_alert_run_row`),
which carries the contract and its entry mark only. The API fills the two values at read time from the alert's own flow
events (`portal_compatibility_repository._advanced_source_facts`, R33), so an alert without a stored flow event of its
contract (F0DTE, OS1 / OS2, O3, a debit vertical's second leg) stays "Unavailable".

What this does (ON): when the window builds its ALERTS page, every alert row first triggered in this window gets, on each
leg, the values the window already holds for that contract at this cutoff (`AdvancedOptionsPageSource.contract_facts`,
loaded once per window for the Flow and Screener pages; no read is added):
- `day_volume`: the contract's session volume in this window's rolling checkpoint (`contract_volumes`), only when its
  volume baseline is complete (SESSION_COMPLETE / SNAPSHOT_RECONCILED, `option_flow.volume.COMPLETE_BASELINES`); a
  WARMING / INCOMPLETE count is a lower bound, so it is left out (the Screener shows it with its baseline label);
- `open_interest`: the contract's prior-settlement open interest in the session's reference state (AVAILABLE only);
- `volume_baseline` and `leg_market_data_basis` (`WINDOW_CUTOFF_CONTRACT_FACTS`): provenance, not read by the page.
A value the leg already carries is never replaced. A leg whose contract has no fact this window (not a watched
contract, or no rolling checkpoint) keeps no value and is counted. The fields are added to the alert row's copy of the
legs (a projection document): the package object, its ids and hashes, the evaluation and its payload are not touched.
The session alert keeps the first trigger's `original_package`, so the values stay those of the detection window.

| OFF (default, unset, blank) | nothing: no line, the rows as before (byte for byte) |
| ON | the fields above, and one `ALERT_LEG_MARKET_DATA_RECORD` line per window that has alert rows (counts, the legs
       left without a value: at most 20 listed) |
Anything else (any case) stops the window service at start (`scripts/run_advanced_options_v3_production.py`). Never
fails the window: the legs are changed only after every value is computed, and an error logs one
`ALERT_LEG_MARKET_DATA_FAILED` line and leaves the rows as they were.
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime
from enum import Enum

ALERT_LEG_MARKET_DATA_SETTING = "REALTIME_V3_ALERT_LEG_MARKET_DATA"
ALERT_LEG_MARKET_DATA_RECORD_EVENT = "ALERT_LEG_MARKET_DATA_RECORD"
ALERT_LEG_MARKET_DATA_FAILED_EVENT = "ALERT_LEG_MARKET_DATA_FAILED"
RECORD_CONTRACT = "alert-leg-market-data-v1"
LEG_MARKET_DATA_BASIS = "WINDOW_CUTOFF_CONTRACT_FACTS"
COMPLETE_BASELINE_KINDS = frozenset({"SESSION_COMPLETE", "SNAPSHOT_RECONCILED"})
NO_CONTRACT_FACTS = "NO_CONTRACT_FACTS"
VOLUME_BASELINE_INCOMPLETE = "VOLUME_BASELINE_INCOMPLETE"
OPEN_INTEREST_UNAVAILABLE = "OPEN_INTEREST_UNAVAILABLE"
_LISTED = 20
LINE_BYTE_LIMIT = 15000


class AlertLegMarketDataMode(str, Enum):
    OFF = "OFF"
    ON = "ON"


def alert_leg_market_data_mode(environ: Mapping[str, str] | None = None) -> AlertLegMarketDataMode:
    """`REALTIME_V3_ALERT_LEG_MARKET_DATA`; unset or blank is OFF. Anything but OFF or ON (any case) raises."""
    raw = (os.environ if environ is None else environ).get(ALERT_LEG_MARKET_DATA_SETTING)
    value = (raw or "").strip().upper() or AlertLegMarketDataMode.OFF.value
    try:
        return AlertLegMarketDataMode(value)
    except ValueError:
        raise ValueError(f"{ALERT_LEG_MARKET_DATA_SETTING} must be OFF or ON, not {raw!r}") from None


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str, separators=(',', ':'))}", file=sys.stderr,
          flush=True)


def prepare_alert_leg_market_data(environ: Mapping[str, str] | None = None) -> AlertLegMarketDataMode:
    """The window service's start check (raises when invalid). It logs nothing: it also runs in the health check; the
    first window with alert rows logs the ON line."""
    return alert_leg_market_data_mode(environ)


# --- the rule (pure) --------------------------------------------------------------------------------------------------

def _count(value) -> int | None:
    """A non-negative whole count, else None (never a guess)."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    if number < 0 or number != value and str(number) != str(value).strip():
        return None
    return number


def leg_market_data_updates(run_rows: Sequence[Mapping], facts_by_contract: Mapping[int, Mapping]) -> tuple[list, dict]:
    """The fields to add to each leg (a list of (leg, fields)) and the counts. Pure: nothing is changed here."""
    updates: list[tuple[dict, dict]] = []
    counts = Counter()
    missing: list[dict] = []
    for row in run_rows:
        package = row.get("original_package") if isinstance(row, Mapping) else None
        legs = package.get("legs") if isinstance(package, Mapping) else None
        if not legs:
            continue
        counts["rows"] += 1
        for leg in legs:
            if not isinstance(leg, dict):
                continue
            counts["legs"] += 1
            try:
                contract_id = int(leg.get("contract_id"))
            except (TypeError, ValueError):
                contract_id = None
            fact = None if contract_id is None else facts_by_contract.get(contract_id)
            reasons = []
            fields: dict[str, object] = {}
            if fact is None:
                reasons.append(NO_CONTRACT_FACTS)
            else:
                baseline = None if fact.get("baseline_kind") is None else str(fact["baseline_kind"])
                fields["volume_baseline"] = baseline
                fields["leg_market_data_basis"] = LEG_MARKET_DATA_BASIS
                volume = _count(fact.get("day_volume"))
                if leg.get("day_volume") is None:
                    if baseline in COMPLETE_BASELINE_KINDS and volume is not None:
                        fields["day_volume"] = volume
                    else:
                        reasons.append(VOLUME_BASELINE_INCOMPLETE)
                interest = _count(fact.get("open_interest"))
                if leg.get("open_interest") is None:
                    if interest is not None:
                        fields["open_interest"] = interest
                    else:
                        reasons.append(OPEN_INTEREST_UNAVAILABLE)
            if "day_volume" in fields:
                counts["day_volume"] += 1
            if "open_interest" in fields:
                counts["open_interest"] += 1
            for reason in reasons:
                counts[reason] += 1
            if reasons:
                counts["legs_with_a_missing_value"] += 1
            if reasons and len(missing) < _LISTED:
                missing.append({"contract": leg.get("contract_ticker"), "detector": row.get("detector_id"),
                                "reasons": reasons})
            if fields:
                updates.append((leg, fields))
    return updates, {"counts": dict(sorted(counts.items())), "missing": missing}


def apply_alert_leg_market_data(run_rows: Sequence[Mapping], facts_by_contract: Mapping[int, Mapping], *,
                                cutoff: datetime, environ: Mapping[str, str] | None = None,
                                emit=_print_line) -> dict | None:
    """The window's step on its ALERTS rows (`_build_advanced_options_page_payloads`). OFF: None at once (nothing
    read, changed or logged). ON: the legs get their values, one line when there are alert rows. Never raises."""
    try:
        mode = alert_leg_market_data_mode(environ)
    except ValueError:
        return None  # the window service already refused to start with an invalid value
    if mode is AlertLegMarketDataMode.OFF:
        return None
    started = time.monotonic()
    try:
        # Everything is computed first; the legs change only when nothing failed.
        updates, summary = leg_market_data_updates(run_rows, facts_by_contract)
        document = None
        if summary["counts"].get("rows"):
            document = {
                "contract": RECORD_CONTRACT, "mode": mode.value, "applied": True, "status": "OK",
                "cutoff": cutoff.isoformat() if hasattr(cutoff, "isoformat") else str(cutoff),
                "facts": len(facts_by_contract), **summary,
                "missing_truncated": summary["counts"].get("legs_with_a_missing_value", 0) > len(summary["missing"]),
            }
            while document["missing"] and len(json.dumps(document, default=str)) > LINE_BYTE_LIMIT:
                document["missing"] = document["missing"][:-1]
                document["missing_truncated"] = True
        for leg, fields in updates:
            leg.update(fields)
    except Exception as error:  # noqa: BLE001 - never fails the window
        try:
            emit(ALERT_LEG_MARKET_DATA_FAILED_EVENT, {
                "contract": RECORD_CONTRACT, "mode": mode.value, "status": "FAILED", "cutoff": str(cutoff),
                "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass
        return None
    if document is not None:
        try:
            emit(ALERT_LEG_MARKET_DATA_RECORD_EVENT, {**document, "ms": round((time.monotonic() - started) * 1000.0, 2)})
        except Exception:  # noqa: BLE001 - the legs are already right; only the line is lost
            pass
    return summary["counts"]


__all__ = [
    "ALERT_LEG_MARKET_DATA_FAILED_EVENT", "ALERT_LEG_MARKET_DATA_RECORD_EVENT", "ALERT_LEG_MARKET_DATA_SETTING",
    "AlertLegMarketDataMode", "COMPLETE_BASELINE_KINDS",
    "LEG_MARKET_DATA_BASIS", "NO_CONTRACT_FACTS", "OPEN_INTEREST_UNAVAILABLE", "VOLUME_BASELINE_INCOMPLETE",
    "alert_leg_market_data_mode", "apply_alert_leg_market_data", "leg_market_data_updates",
    "prepare_alert_leg_market_data",
]
