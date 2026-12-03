"""G106 D5 F0DTE, r206 row 7 (Dec 4 2026): F0DTE's activity test side by side with the relative rule, RECORD only.

What (rollout/r206/PLAN.md row 7, the rule named for O3 in row 8): for every 0DTE contract the F0DTE lane judged in a
window of its entry time, whether it would be selected under today's activity test and under the REST broad-scan
route's RELATIVE_ACTIVITY test, every other F0DTE check unchanged. No selection, alert, evaluation or package changes.

- Today (f0dte_intraday_v1): the 5-minute window's volume >= max(3x the contract's own average 5-minute volume since the
  open, 500 index ETF / 200 stock) - reasons F0DTE_VOLUME_BELOW_THRESHOLD / F0DTE_DAY_VOLUME_UNAVAILABLE.
- Relative (policy `options/policies/f0dte_relative_activity_v1.json`): the contract's trailing ~15-minute volume
  (the window's rolling checkpoints through `options_broad_selector.trailing_activity`, the reader of r206 row 8)
  >= the P99 of its baseline bucket (`Baseline.bucket`: underlying, call / put, 30-minute New York slot, DTE group 0,
  ETF_0DTE / STOCK_0DTE profile, no delta passed: MONEYNESS then POOLED; `relative_test`, volume only).
- Would-select under the relative rule = the contract's other F0DTE reasons (prints, premium, aggressor, quote, mid,
  spread, delta, universe, time, packageable, flow evidence, late window) unchanged, the volume reasons replaced by the
  relative verdict (F0DTE_RELATIVE_BELOW_P99 / F0DTE_RELATIVE_<unavailable reason>); would-alert = the lane's caps
  (`_apply_caps`) on those, with today's prior alerts.

Switch `REALTIME_V3_F0DTE_RELATIVE_ACTIVITY` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, no line (F0DTE as at 7f84322c, byte for byte) |
| RECORD | in the entry time with 0DTE contracts: after F0DTE's own verdict, one read-only transaction (the rolling
           checkpoints of the last 1,080 s, savepoint, 2 s timeout) and one `F0DTE_ACTIVITY_RECORD` line per window
           (counts complete; rows where either rule passes or either would select, numbered parts under 15,000 bytes) |
ON and anything else stop the window service at start (a selection change is a new F0DTE policy version). Never fails
the window or F0DTE: any error is the line's status.
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Callable, Mapping, Sequence

from .contracts import canonical_sha256

SETTING = "REALTIME_V3_F0DTE_RELATIVE_ACTIVITY"
EVENT = "F0DTE_ACTIVITY_RECORD"
VERSION = "f0dte-activity-record-v1"
POLICY_PATH = Path(__file__).resolve().parents[1] / "options" / "policies" / "f0dte_relative_activity_v1.json"
RELATIVE_BELOW = "F0DTE_RELATIVE_BELOW_P99"


class RecordMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def f0dte_relative_activity_mode(environ: Mapping[str, str] | None = None) -> RecordMode:
    """`REALTIME_V3_F0DTE_RELATIVE_ACTIVITY`; unset or blank is OFF; ON and anything else raise."""
    raw = (os.environ if environ is None else environ).get(SETTING)
    value = (raw or "").strip().upper() or RecordMode.OFF.value
    if value == "ON":
        raise ValueError(f"{SETTING} must be OFF or RECORD, not {raw!r}: {SETTING} is RECORD only (a selection change "
                         "is a new F0DTE policy version)")
    try:
        return RecordMode(value)
    except ValueError:
        raise ValueError(f"{SETTING} must be OFF or RECORD, not {raw!r}") from None


def f0dte_relative_activity_on(environ: Mapping[str, str] | None = None) -> bool:
    try:
        return f0dte_relative_activity_mode(environ) is RecordMode.RECORD
    except Exception:  # noqa: BLE001 - refused at start; a window never fails on it
        return False


@dataclass(frozen=True)
class F0DTEActivityPolicy:
    version: str
    sha256: str
    document: Mapping
    baseline_file: str
    baseline_sha256: str
    minimum_sessions: int
    lookback_seconds: int
    read_timeout_ms: int
    listed: int


def policy_from_document(document: Mapping) -> F0DTEActivityPolicy:
    if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
        raise ValueError("F0DTE relative activity policy: version is required")
    if document.get("applied") is not False or document.get("execution_permission") is not False:
        raise ValueError("F0DTE relative activity policy: applied and execution_permission must be false")
    if document.get("test") != "P99" or document.get("basis") != "VOLUME_ONLY" or document.get("delta") != "NOT_PASSED":
        raise ValueError("F0DTE relative activity policy: v1 is test P99, basis VOLUME_ONLY, delta NOT_PASSED")

    def whole(value, low, high, name):
        if type(value) is not int or not low <= value <= high:
            raise ValueError(f"F0DTE relative activity policy: {name} must be a whole number in [{low}, {high}]")
        return value

    baseline = document.get("baseline")
    if not isinstance(baseline, Mapping) or not str(baseline.get("file") or "").strip() or len(
            str(baseline.get("sha256") or "")) != 64:
        raise ValueError("F0DTE relative activity policy: baseline.file and baseline.sha256 are required")
    return F0DTEActivityPolicy(
        version=str(document["version"]), sha256=canonical_sha256(dict(document)), document=dict(document),
        baseline_file=str(baseline["file"]), baseline_sha256=str(baseline["sha256"]),
        minimum_sessions=whole(baseline.get("minimum_sessions"), 1, 1000, "baseline.minimum_sessions"),
        lookback_seconds=whole(document.get("checkpoint_lookback_seconds"), 60, 3600, "checkpoint_lookback_seconds"),
        read_timeout_ms=whole(document.get("read_timeout_ms"), 100, 20_000, "read_timeout_ms"),
        listed=whole(document.get("listed"), 0, 200, "listed"))


_CACHE: dict = {}


def load_policy(path: Path | str = POLICY_PATH) -> F0DTEActivityPolicy:
    key = str(Path(path).resolve())
    if key not in _CACHE:
        _CACHE[key] = policy_from_document(json.loads(Path(path).read_text(encoding="utf-8")))
    return _CACHE[key]


def prepare_f0dte_relative_activity(environ: Mapping[str, str] | None = None) -> RecordMode:
    """The window service's start check: the switch parses; RECORD loads the policy and the broad selector's policy and
    baseline (which must be the one this policy pins)."""
    mode = f0dte_relative_activity_mode(environ)
    if mode is RecordMode.RECORD:
        from .advanced_options_o3_relative_activity import selector_parts

        selector_parts(load_policy())
    return mode


# ---- the comparison (pure) ------------------------------------------------------------------------------------------

def _verdict_name(row, alert_ids: set, capped: Mapping) -> str:
    ticker = row.contract.contract_ticker
    return "ALERT" if ticker in alert_ids else "CAPPED" if ticker in capped else (
        "ELIGIBLE" if not row.reasons else "REJECTED")


def side_by_side(result, inputs, *, prior_alerts: Sequence = (), f0dte_policy=None, selector=None,
                 baseline=None) -> dict:
    """Counts and rows of one window: today's verdict (the lane's result) and the relative one per 0DTE contract."""
    from .advanced_options_f0dte import (
        F0DTE_DAY_VOLUME_UNAVAILABLE, F0DTE_POLICY, F0DTE_VOLUME_BELOW_THRESHOLD, _apply_caps,
    )
    from .advanced_options_o3_relative_activity import relative_verdict, selector_parts

    f0dte_policy = f0dte_policy or F0DTE_POLICY
    volume_reasons = {F0DTE_VOLUME_BELOW_THRESHOLD, F0DTE_DAY_VOLUME_UNAVAILABLE}
    if selector is None or baseline is None:
        try:
            selector, baseline = selector_parts(inputs.policy)
        except Exception:  # noqa: BLE001 - every verdict then says NO_INPUTS / unavailable
            selector = baseline = None
    counts: Counter = Counter()
    states: Counter = Counter()
    relative_rows = []
    verdicts = {}
    for row in result.candidates:
        contract = row.contract
        printed = row.tally is not None and bool(row.tally.trades)
        counts["contracts"] += 1
        counts["with_prints"] += int(printed)
        if selector is None:
            from .advanced_options_o3_relative_activity import RelativeVerdict

            verdict = RelativeVerdict("UNAVAILABLE", "NO_BASELINE")
        else:
            try:
                verdict = relative_verdict(contract, inputs=inputs, strike=contract.strike, spot=row.spot,
                                           selector=selector, baseline=baseline)
            except Exception as error:  # noqa: BLE001
                from .advanced_options_o3_relative_activity import RelativeVerdict

                verdict = RelativeVerdict("UNAVAILABLE", f"VERDICT_FAILED:{type(error).__name__}")
        verdicts[contract.contract_ticker] = verdict
        if printed:
            states[f"{verdict.state}:{verdict.reason}"] += 1
        other = [reason for reason in row.reasons if reason not in volume_reasons]
        if verdict.state == "PASS":
            reasons = other
        else:
            reasons = [*other, RELATIVE_BELOW if verdict.state == "FAIL" else f"F0DTE_RELATIVE_{verdict.reason}"]
        today_volume = printed and not (set(row.reasons) & volume_reasons)
        counts["today_volume_pass"] += int(today_volume)
        counts["relative_pass"] += int(printed and verdict.state == "PASS")
        relative_rows.append(replace(row, reasons=tuple(reasons)))
    relative_eligible = [row for row in relative_rows if not row.reasons]
    alerts, capped = _apply_caps(result.cutoff, relative_eligible, prior_alerts, f0dte_policy)
    relative_alert_ids = {row.contract.contract_ticker for row in alerts}
    relative_capped = {row.contract.contract_ticker: reason for row, reason in capped}
    today_alert_ids = {row.contract.contract_ticker for row in result.alerts}
    today_capped = {row.contract.contract_ticker: reason for row, reason in result.capped}
    rows = []
    for today_row, relative_row in zip(result.candidates, relative_rows):
        ticker = today_row.contract.contract_ticker
        today = _verdict_name(today_row, today_alert_ids, today_capped)
        relative = _verdict_name(relative_row, relative_alert_ids, relative_capped)
        today_select, relative_select = today in ("ALERT", "CAPPED", "ELIGIBLE"), relative in (
            "ALERT", "CAPPED", "ELIGIBLE")
        counts["today_eligible"] += int(today_select)
        counts["relative_eligible"] += int(relative_select)
        counts["both_eligible"] += int(today_select and relative_select)
        counts["today_only"] += int(today_select and not relative_select)
        counts["relative_only"] += int(relative_select and not today_select)
        printed = today_row.tally is not None and bool(today_row.tally.trades)
        today_volume = printed and not (set(today_row.reasons) & volume_reasons)
        verdict = verdicts[ticker]
        if not (today_volume or (printed and verdict.state == "PASS") or today_select or relative_select):
            continue
        tally = today_row.tally
        rows.append({
            "ticker": ticker.removeprefix("O:"), "underlyer": today_row.contract.underlyer,
            "type": today_row.contract.contract_type, "strike": str(today_row.contract.strike),
            "today": today, "relative": relative,
            "volume_5m": None if tally is None else tally.volume, "threshold_5m": today_row.volume_threshold,
            "today_volume_pass": today_volume, **{f"rel_{key}": value for key, value in verdict.brief().items()},
            "premium": None if tally is None else int(tally.premium), "aggressor": today_row.aggressor_class,
            "other_reasons": [reason for reason in today_row.reasons if reason not in volume_reasons],
            "today_cap": today_capped.get(ticker), "relative_cap": relative_capped.get(ticker),
        })
    order = {"ALERT": 0, "CAPPED": 1, "ELIGIBLE": 2, "REJECTED": 3}
    rows.sort(key=lambda item: (min(order[item["today"]], order[item["relative"]]), -(item["premium"] or 0),
                                item["ticker"]))
    counts["today_alerts"] = len(result.alerts)
    counts["relative_would_alert"] = len(alerts)
    return {"counts": dict(sorted(counts.items())), "relative_states": dict(sorted(states.items())),
            "today_would_alert": sorted(today_alert_ids), "relative_would_alert": sorted(relative_alert_ids),
            "rows": rows}


# ---- the window's record --------------------------------------------------------------------------------------------

def _emit(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stderr, flush=True)


def record_f0dte_activity(provider, *, result, rolling, cohort_id, session_date, cutoff: datetime, contracts: Sequence,
                          prior_alerts: Sequence = (), f0dte_policy=None, environ: Mapping[str, str] | None = None,
                          emit: Callable[[str, Mapping], None] = _emit, read=None) -> dict | None:
    """F0DTE's hook after its own verdict: OFF -> None at once (no read, no line). RECORD, in the entry time with 0DTE
    contracts: one read-only transaction for the trailing volumes and one F0DTE_ACTIVITY_RECORD line (numbered parts).
    Never raises."""
    if not f0dte_relative_activity_on(environ):
        return None
    if not getattr(result, "in_entry_time", False) or not contracts:
        return None
    started = time.monotonic()
    head = {"contract": VERSION, "mode": RecordMode.RECORD.value, "applied": False, "execution_permission": False,
            "session": str(session_date), "cutoff": cutoff.isoformat()}
    try:
        policy = load_policy()
        head.update(policy=policy.version, policy_sha256=policy.sha256, baseline=policy.baseline_file)
        tickers = [row.contract_ticker for row in contracts]
        if read is None:
            from .advanced_options_o3_relative_activity import read_trailing_cursor
            from .database_access_v2 import APP_ROLE

            with provider.transaction(APP_ROLE, read_only=True, dict_cursor=True) as unit:
                inputs = read_trailing_cursor(unit.cursor, cohort_id=cohort_id, session_date=session_date,
                                              cutoff=cutoff, rolling=rolling, tickers=tickers, policy=policy)
        else:
            inputs = read(tickers=tickers, policy=policy)
        compared = side_by_side(result, inputs, prior_alerts=prior_alerts, f0dte_policy=f0dte_policy)
        rows = compared.pop("rows")
        document = {**head, "status": "RECORDED", "trail": inputs.brief(), **compared, "rows_listed": min(
            len(rows), policy.listed), "rows": rows[:policy.listed], "seconds": round(time.monotonic() - started, 3)}
        from .advanced_options_levels import record_parts

        for part in record_parts(document, "rows", event=EVENT):
            emit(EVENT, part)
        return {"status": "RECORDED", **compared["counts"]}
    except Exception as error:  # noqa: BLE001 - recording never fails the window or F0DTE
        try:
            emit(EVENT, {**head, "status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200],
                         "seconds": round(time.monotonic() - started, 3)})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "EVENT", "F0DTEActivityPolicy", "RELATIVE_BELOW", "RecordMode", "SETTING", "f0dte_relative_activity_mode",
    "f0dte_relative_activity_on", "load_policy", "policy_from_document", "prepare_f0dte_relative_activity",
    "record_f0dte_activity", "side_by_side",
]
