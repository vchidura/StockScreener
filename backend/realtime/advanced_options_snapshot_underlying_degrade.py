"""G102 R106 / A2.2 (Nov 22): the Options scheduler's quiet-contract rule, degraded per underlying - RECORD only.

Why (ops `evidence/first-window-20261120/RESULT.md` D3): the scheduler's quiet-contract rule
(`advanced_options_quiet_contracts`) needs every underlying / side pair to keep a fresh contract in the chain snapshot,
else the snapshot is stale and the Equity window is skipped before an Options window exists (`SNAPSHOT_STALE_SKIPPED`,
`OPTIONS_SNAPSHOT_RETRY_BUDGET_EXHAUSTED`: Nov 20 E:14:40, all 24 AMZN contracts quiet). The snapshot's validity is also
the earliest fresh contract's quote time + 300 s, so one stalled name pulls the Options cutoff earlier for every name
(Nov 20 E:14:35: cutoff 14:39:08 instead of 14:40:00).

The rule this module judges (not applied anywhere yet): a name is at fault when one of its sides has no fresh contract
or more than half of its contracts are quiet (the window's per-name limit). Names at fault, within the cap of
`advanced_options_underlying_degrade` and not every name, are set aside: the quiet-contract rule of today is then applied
to the other names' contracts alone.

`REALTIME_V3_SNAPSHOT_UNDERLYING_DEGRADE` on the Options scheduler (`realtime-v3-options-scheduler`):
| OFF (default, unset, blank) | today, byte for byte: nothing is evaluated, no line |
| RECORD | per snapshot attempt whose answer is stale today or names a name at fault: one
           `OPTIONS_SNAPSHOT_UNDERLYING_DEGRADE_RECORD` line (the names the rule would set aside, the snapshot validity
           and the Options cutoff it would give next to today's, whether a stale answer would be fresh); per skipped
           Equity window one line with `skip_avoided`. Nothing else changes: not `valid_until`, not a hash, not a
           decision |
ON is refused at the scheduler's start: applying the rule needs the reload check of every service that loads the
selection (`option_session_manifest.quiet_minority_is_valid`) to accept it first. Anything else is refused as well.
Recording never raises and never calls the clock.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Iterable, Mapping

from .advanced_options_quiet_contracts import QUIET_CONTRACT_MARGIN, maximum_quiet_contracts
from .advanced_options_underlying_degrade import degrade_within_cap, maximum_degraded_underlyings

SNAPSHOT_UNDERLYING_DEGRADE_SETTING = "REALTIME_V3_SNAPSHOT_UNDERLYING_DEGRADE"
SNAPSHOT_UNDERLYING_DEGRADE_SETTING_EVENT = "OPTIONS_SNAPSHOT_UNDERLYING_DEGRADE_SETTING"
SNAPSHOT_UNDERLYING_DEGRADE_EVENT = "OPTIONS_SNAPSHOT_UNDERLYING_DEGRADE_RECORD"
OPTION_UNDERLYING_SNAPSHOT_QUIET = "OPTION_UNDERLYING_SNAPSHOT_QUIET"
RULE_SNAPSHOT_QUIET = "SNAPSHOT_QUIET"
_MODES = ("OFF", "RECORD")
_PRICE_AGE = timedelta(seconds=300)
_RECEIPTS_KEPT = 16


def snapshot_underlying_degrade_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_SNAPSHOT_UNDERLYING_DEGRADE`: OFF (unset or blank) or RECORD, any case. ON is refused with its
    reason; anything else raises as well."""
    raw = (os.environ if environ is None else environ).get(SNAPSHOT_UNDERLYING_DEGRADE_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value == "ON":
        raise ValueError(
            f"{SNAPSHOT_UNDERLYING_DEGRADE_SETTING}=ON is not available in this build: only OFF or RECORD. Applying the "
            "rule changes the snapshot validity, and the selection reload check of every Options service must accept "
            "that first (not built)."
        )
    if value not in _MODES:
        raise ValueError(f"{SNAPSHOT_UNDERLYING_DEGRADE_SETTING} must be OFF or RECORD, not {raw!r}")
    return value


def degrade_tolerant_valid_until(
    rows: Iterable[tuple[str, str, datetime]], *, reviewed_at: datetime, maximum_age: timedelta,
) -> dict[str, object]:
    """rows: (underlyer, side, market_data_time) per contract. Pure. Returns the validity of today's rule
    (`today_valid_until`), of the rule with the names at fault set aside (`valid_until`; the same when no name is set
    aside), and the names: `at_fault` (every name at fault), `set_aside` (those the rule sets aside: within the cap, not
    every name; else empty and today's rule stands)."""
    expiries = tuple((str(name), str(side), market_time + maximum_age) for name, side, market_time in rows)
    if not expiries:
        raise ValueError("quiet-contract rule needs at least one contract")
    horizon = reviewed_at + QUIET_CONTRACT_MARGIN

    def today_rule(items):
        earliest = min(expiry for _, _, expiry in items)
        if earliest > horizon:
            return earliest
        fresh = tuple(row for row in items if row[2] > horizon)
        if (
            not fresh
            or len(items) - len(fresh) > maximum_quiet_contracts(len(items))
            or {row[:2] for row in fresh} != {row[:2] for row in items}
        ):
            return earliest
        return min(expiry for _, _, expiry in fresh)

    today = today_rule(expiries)
    names: dict[str, dict[str, object]] = {}
    for name, side, expiry in expiries:
        entry = names.setdefault(name, {"contracts": 0, "quiet": 0, "pairs": set(), "fresh_pairs": set()})
        entry["contracts"] += 1
        entry["pairs"].add(side)
        if expiry > horizon:
            entry["fresh_pairs"].add(side)
        else:
            entry["quiet"] += 1
    at_fault = {}
    for name, entry in sorted(names.items()):
        without = sorted(entry["pairs"] - entry["fresh_pairs"])
        if without or entry["quiet"] * 2 > entry["contracts"]:
            at_fault[name] = {
                "quiet": entry["quiet"], "contracts": entry["contracts"], "sides_without_fresh_contract": without,
            }
    set_aside = at_fault if degrade_within_cap(len(at_fault), len(names)) else {}
    valid_until = today
    if set_aside:
        valid_until = today_rule(tuple(row for row in expiries if row[0] not in set_aside))
    return {
        "today_valid_until": today,
        "valid_until": valid_until,
        "underlyings": len(names),
        "cap": maximum_degraded_underlyings(len(names)),
        "at_fault": at_fault,
        "set_aside": set_aside,
        "quiet_contracts": sum(int(entry["quiet"]) for entry in names.values()),
        "contracts": len(expiries),
    }


def _emit(document: Mapping[str, object]) -> None:
    try:
        print(f"{SNAPSHOT_UNDERLYING_DEGRADE_EVENT} {json.dumps(document, sort_keys=True, default=str)}",
              file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001 - a log line never changes the capture
        pass


def _underlying_price_validity(captures) -> datetime | None:
    """The earliest `newest underlying price time + 300 s` over the names (what bounds the cutoff beside the selection's
    validity, `advanced_options_underlying_snapshot.binding_from_selection_capture`). None when it cannot be read."""
    newest: dict[str, datetime] = {}
    for capture in captures:
        for raw in capture.selected_snapshots.values():
            underlying = raw.get("underlying_asset") or {}
            stamp = underlying.get("last_updated")
            name = str(underlying.get("ticker", ""))
            if stamp is None or not name:
                return None
            at = datetime.fromtimestamp(int(stamp) / 1_000_000_000, timezone.utc)
            if name not in newest or at > newest[name]:
                newest[name] = at
    if not newest:
        return None
    return min(newest.values()) + _PRICE_AGE


def _cutoff(valid_until, price_validity, *, stop, equity_cutoff) -> datetime:
    """The Options cutoff of `advanced_options_continuous_scheduler._run_schedule_cycle` for a snapshot validity:
    min(validity, stop - 1 min, underlying validity - 1 us, Equity cutoff + 300 s)."""
    underlying = valid_until if price_validity is None else min(valid_until, price_validity)
    return min(valid_until, stop - timedelta(minutes=1), underlying - timedelta(microseconds=1),
               equity_cutoff + timedelta(seconds=300))


class SnapshotUnderlyingDegradeRecord:
    """Built by the scheduler only when the switch is RECORD. `observe` is called once per snapshot attempt whose
    batches all answered, with today's decision for it; `skipped` once per Equity window skipped as stale."""

    def __init__(self) -> None:
        self._would_be_fresh: dict[str, bool] = {}

    def observe(self, *, receipt, attempt, captures, fresh_today: bool, stop) -> dict[str, object] | None:
        try:
            reviewed_at = max(item.selection.reviewed_at for item in captures)
            maximum_age = timedelta(seconds=captures[0].selection.policy.maximum_snapshot_age_seconds)
            rows = tuple(
                (row.underlyer, row.option_type, row.market_data_time)
                for capture in captures for row in capture.selection.selected
            )
            judged = degrade_tolerant_valid_until(rows, reviewed_at=reviewed_at, maximum_age=maximum_age)
            today_valid = min(item.selection.valid_until for item in captures)
            would_valid = judged["valid_until"]
            would_fresh = would_valid > reviewed_at
            receipt_id = str(receipt[0])
            self._would_be_fresh[receipt_id] = self._would_be_fresh.get(receipt_id, False) or (
                fresh_today or would_fresh
            )
            while len(self._would_be_fresh) > _RECEIPTS_KEPT:
                self._would_be_fresh.pop(next(iter(self._would_be_fresh)))
            if fresh_today and not judged["at_fault"]:
                return None  # nothing the rule would change: no line
            price_validity = _underlying_price_validity(captures)
            document = {
                "contract": "snapshot-underlying-degrade-record-v1",
                "mode": "RECORD",
                "equity_receipt_id": receipt_id,
                "equity_cutoff": receipt[1].isoformat(),
                "attempt": attempt + 1,
                "reviewed_at": reviewed_at.isoformat(),
                "underlyings": judged["underlyings"],
                "cap": judged["cap"],
                "contracts": judged["contracts"],
                "quiet_contracts": judged["quiet_contracts"],
                "at_fault": judged["at_fault"],
                "set_aside": sorted(judged["set_aside"]),
                "reason_code": OPTION_UNDERLYING_SNAPSHOT_QUIET if judged["set_aside"] else None,
                "today": {
                    "valid_until": today_valid.isoformat(),
                    "fresh": bool(fresh_today),
                    "options_cutoff": (
                        _cutoff(today_valid, price_validity, stop=stop, equity_cutoff=receipt[1]).isoformat()
                        if fresh_today else None
                    ),
                },
                "would": {
                    "valid_until": would_valid.isoformat(),
                    "fresh": bool(would_fresh),
                    "options_cutoff": (
                        _cutoff(would_valid, price_validity, stop=stop, equity_cutoff=receipt[1]).isoformat()
                        if would_fresh else None
                    ),
                },
                # This attempt's answer is stale today and would be fresh with the names set aside.
                "stale_answer_would_be_fresh": bool(not fresh_today and would_fresh),
            }
        except Exception as error:  # noqa: BLE001 - never worse than OFF
            _emit({"status": "FAILED", "attempt": attempt + 1,
                   "reason": f"{type(error).__name__}: {str(error)[:160]}"})
            return None
        _emit(document)
        return document

    def skipped(self, *, receipt, reason: str) -> dict[str, object] | None:
        """The Equity window was skipped as stale: would any of its attempts have been fresh with the rule?"""
        try:
            receipt_id = str(receipt[0])
            document = {
                "contract": "snapshot-underlying-degrade-record-v1",
                "mode": "RECORD",
                "status": "SKIPPED",
                "equity_receipt_id": receipt_id,
                "equity_cutoff": receipt[1].isoformat(),
                "reason": reason,
                "attempts_judged": receipt_id in self._would_be_fresh,
                "skip_avoided": bool(self._would_be_fresh.get(receipt_id, False)),
            }
        except Exception:  # noqa: BLE001 - a log line never changes the cycle
            return None
        _emit(document)
        return document


def setting_line(mode: str) -> str:
    return SNAPSHOT_UNDERLYING_DEGRADE_SETTING_EVENT + " " + json.dumps({
        "setting": SNAPSHOT_UNDERLYING_DEGRADE_SETTING, "mode": mode, "rule": "snapshot-underlying-degrade-v1",
    }, sort_keys=True)


def start_snapshot_underlying_degrade(environ: Mapping[str, str] | None = None) -> SnapshotUnderlyingDegradeRecord | None:
    """The scheduler's start: validate (an invalid value or ON raises here); None for OFF (unset logs nothing), the
    recorder for RECORD (one setting line)."""
    environment = os.environ if environ is None else environ
    mode = snapshot_underlying_degrade_mode(environment)
    if (environment.get(SNAPSHOT_UNDERLYING_DEGRADE_SETTING) or "").strip():
        print(setting_line(mode), file=sys.stderr, flush=True)
    return SnapshotUnderlyingDegradeRecord() if mode == "RECORD" else None


__all__ = [
    "OPTION_UNDERLYING_SNAPSHOT_QUIET", "RULE_SNAPSHOT_QUIET", "SNAPSHOT_UNDERLYING_DEGRADE_EVENT",
    "SNAPSHOT_UNDERLYING_DEGRADE_SETTING", "SNAPSHOT_UNDERLYING_DEGRADE_SETTING_EVENT",
    "SnapshotUnderlyingDegradeRecord", "degrade_tolerant_valid_until", "setting_line",
    "snapshot_underlying_degrade_mode", "start_snapshot_underlying_degrade",
]
