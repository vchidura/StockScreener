"""G106 SP6: matched baselines for F0DTE alerts.

For each existing F0DTE alert this offline evaluator compares:

* the alerted contract;
* a causal, liquid, same-direction 0DTE contract with similar absolute delta;
* the stock's direction from the last two completed five-minute bars.

Option outcomes reuse the DQ6 ask-in/bid-out execution labels. This module does
not change F0DTE, publish an alert, or grant execution permission.
"""
from __future__ import annotations

import hashlib
import json
import statistics
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime, timedelta
from typing import Iterable, Mapping, Sequence

from realtime import options_alert_execution as oae
from realtime import options_alert_outcomes as oao
from research.options_opening_flow import StockBar

POLICY_VERSION = "g106-f0dte-sp6-baseline-v1"
RECORD_CONTRACT = "g106-f0dte-sp6-comparison-v1"
SUMMARY_CONTRACT = "g106-f0dte-sp6-summary-v1"

NO_ALERT_SNAPSHOT = "ALERT_CONTRACT_SNAPSHOT_UNAVAILABLE"
ALERT_DELTA_UNAVAILABLE = "ALERT_DELTA_UNAVAILABLE"
NO_MATCHED_CONTRACT = "NO_MATCHED_CONTRACT"


def _sha(document: Mapping[str, object]) -> str:
    payload = json.dumps(document, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _number(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and number not in (float("inf"), float("-inf")) else None


def _integer(value) -> int | None:
    number = _number(value)
    return None if number is None else int(number)


@dataclass(frozen=True, slots=True)
class F0DTEBaselinePolicy:
    maximum_quote_age_seconds: int = 300
    minimum_mid: float = 0.20
    maximum_mid: float = 10.0
    maximum_spread_pct_of_mid: float = 15.0
    minimum_open_interest: int = 100
    minimum_day_volume: int = 100
    minimum_absolute_delta: float = 0.20
    maximum_absolute_delta: float = 0.60
    preferred_delta_distance: float = 0.05
    maximum_delta_distance: float = 0.10
    index_underlyings: tuple[str, ...] = ("IWM", "QQQ", "SPY")

    def __post_init__(self) -> None:
        if self.maximum_quote_age_seconds < 0:
            raise ValueError("maximum_quote_age_seconds must be non-negative")
        if not 0 < self.minimum_mid <= self.maximum_mid:
            raise ValueError("mid bounds are invalid")
        if self.maximum_spread_pct_of_mid < 0:
            raise ValueError("maximum_spread_pct_of_mid must be non-negative")
        if min(self.minimum_open_interest, self.minimum_day_volume) < 0:
            raise ValueError("liquidity floors must be non-negative")
        if not 0 <= self.minimum_absolute_delta <= self.maximum_absolute_delta <= 1:
            raise ValueError("absolute-delta bounds are invalid")
        if not 0 <= self.preferred_delta_distance <= self.maximum_delta_distance <= 1:
            raise ValueError("delta-distance bounds are invalid")

    def identity(self) -> dict[str, object]:
        return {
            "version": POLICY_VERSION,
            **{
                key: list(value) if isinstance(value, tuple) else value
                for key, value in asdict(self).items()
            },
            "candidate": (
                "same underlying, expiration, and option type; snapshot observed by the decision; "
                "quote no later than the snapshot or decision"
            ),
            "rank": [
                "DELTA_DISTANCE_TIER",
                "SPREAD_PCT_ASC",
                "ABS_DELTA_DISTANCE_ASC",
                "OPEN_INTEREST_DESC",
                "DAY_VOLUME_DESC",
                "TICKER",
            ],
            "thresholds": "UNCALIBRATED_MATCHED_BASELINE_SEEDS",
            "execution_permission": False,
        }

    @property
    def sha256(self) -> str:
        return _sha(self.identity())


@dataclass(frozen=True, slots=True)
class ChainSnapshot:
    contract_ticker: str
    underlyer: str
    contract_type: str
    expiration_date: date
    strike: float
    bid: float | None
    ask: float | None
    quote_at: datetime | None
    observed_at: datetime
    delta: float | None
    open_interest: int | None
    day_volume: int | None

    @property
    def mid(self) -> float | None:
        if self.bid is None or self.ask is None:
            return None
        return (self.bid + self.ask) / 2

    @property
    def spread_pct_of_mid(self) -> float | None:
        mid = self.mid
        return None if mid is None or mid <= 0 else (self.ask - self.bid) / mid * 100

    @classmethod
    def from_mapping(cls, row: Mapping[str, object]) -> "ChainSnapshot | None":
        contract_type = str(row.get("contract_type") or "").strip().upper()
        if contract_type in ("C", "CALL"):
            contract_type = "CALL"
        elif contract_type in ("P", "PUT"):
            contract_type = "PUT"
        else:
            return None
        try:
            expiration = date.fromisoformat(str(row.get("expiration_date"))[:10])
            observed = oao.parse_ts(row.get("observed_at"))
        except (TypeError, ValueError):
            return None
        strike = _number(row.get("strike_price", row.get("strike")))
        if observed is None or strike is None:
            return None
        local_delta = _number(row.get("local_delta"))
        delta = local_delta if local_delta is not None else _number(row.get("delta"))
        return cls(
            contract_ticker=str(row.get("contract_ticker") or "").strip().upper(),
            underlyer=str(row.get("underlying", row.get("underlyer")) or "").strip().upper(),
            contract_type=contract_type,
            expiration_date=expiration,
            strike=strike,
            bid=_number(row.get("bid")),
            ask=_number(row.get("ask")),
            quote_at=oao.parse_ts(row.get("quote_at")),
            observed_at=observed,
            delta=delta,
            open_interest=_integer(row.get("open_interest")),
            day_volume=_integer(row.get("day_volume")),
        )


@dataclass(frozen=True, slots=True)
class MatchedSelection:
    matched: ChainSnapshot | None
    alert_snapshot: ChainSnapshot | None
    alert_delta: float | None
    preferred_delta_distance: float
    reason: str | None
    stages: Mapping[str, int]
    policy_sha256: str

    def record(self, decision_at: datetime) -> dict[str, object]:
        alert_delta = self.alert_delta
        matched = self.matched
        return {
            "status": "MATCHED" if matched is not None else "UNAVAILABLE",
            "reason": self.reason,
            "decision_at": decision_at.isoformat(),
            "alert_delta": alert_delta,
            "policy": POLICY_VERSION,
            "policy_sha256": self.policy_sha256,
            "stages": dict(self.stages),
            "matched": (
                None
                if matched is None
                else {
                    "contract_ticker": matched.contract_ticker,
                    "expiration_date": matched.expiration_date.isoformat(),
                    "strike": matched.strike,
                    "delta": matched.delta,
                    "delta_distance": (
                        None if alert_delta is None else round(abs(abs(matched.delta) - abs(alert_delta)), 6)
                    ),
                    "delta_tier": (
                        "PREFERRED"
                        if alert_delta is not None
                        and abs(abs(matched.delta) - abs(alert_delta))
                        <= self.preferred_delta_distance
                        else "ACCEPTABLE"
                    ),
                    "bid": matched.bid,
                    "ask": matched.ask,
                    "spread_pct_of_mid": matched.spread_pct_of_mid,
                    "open_interest": matched.open_interest,
                    "day_volume": matched.day_volume,
                    "quote_at": None if matched.quote_at is None else matched.quote_at.isoformat(),
                    "observed_at": matched.observed_at.isoformat(),
                }
            ),
        }


def _latest_snapshots(
    snapshots: Iterable[ChainSnapshot],
    *,
    underlyer: str,
    decision_at: datetime,
) -> dict[str, ChainSnapshot]:
    latest: dict[str, ChainSnapshot] = {}
    for row in snapshots:
        if row.underlyer != underlyer or row.observed_at > decision_at:
            continue
        previous = latest.get(row.contract_ticker)
        if previous is None or row.observed_at > previous.observed_at:
            latest[row.contract_ticker] = row
    return latest


def select_matched_contract(
    alert: oao.OptionAlert,
    snapshots: Iterable[ChainSnapshot],
    *,
    policy: F0DTEBaselinePolicy = F0DTEBaselinePolicy(),
) -> MatchedSelection:
    """Select the simple liquid similar-delta baseline known at the alert decision."""
    if alert.detector != "F0DTE" or len(alert.legs) != 1:
        raise ValueError("SP6 requires a single-leg F0DTE alert")
    decision_at = alert.t0
    leg = alert.legs[0]
    latest = _latest_snapshots(snapshots, underlyer=alert.underlyer.upper(), decision_at=decision_at)
    alert_snapshot = latest.get(leg.contract_ticker.upper())
    if alert_snapshot is None:
        return MatchedSelection(
            None, None, None, policy.preferred_delta_distance,
            NO_ALERT_SNAPSHOT, {"known": len(latest)}, policy.sha256,
        )
    signal_delta = _number((alert.signal or {}).get("delta"))
    alert_delta = signal_delta if signal_delta is not None else alert_snapshot.delta
    if alert_delta is None:
        return MatchedSelection(
            None,
            alert_snapshot,
            None,
            policy.preferred_delta_distance,
            ALERT_DELTA_UNAVAILABLE,
            {"known": len(latest)},
            policy.sha256,
        )

    stages: Counter[str] = Counter(known=len(latest))
    candidates: list[ChainSnapshot] = []
    for row in latest.values():
        if row.contract_ticker == leg.contract_ticker.upper():
            continue
        if row.expiration_date != alert.session_date:
            continue
        if row.contract_type != leg.contract_type:
            continue
        stages["same_contract_role"] += 1
        if row.quote_at is None or not row.quote_at <= row.observed_at <= decision_at:
            continue
        quote_age = (decision_at - row.quote_at).total_seconds()
        if quote_age < 0 or quote_age > policy.maximum_quote_age_seconds:
            continue
        stages["causal_quote"] += 1
        if (
            row.bid is None
            or row.ask is None
            or row.bid <= 0
            or row.ask < row.bid
            or row.mid is None
            or not policy.minimum_mid <= row.mid <= policy.maximum_mid
            or row.spread_pct_of_mid is None
            or row.spread_pct_of_mid > policy.maximum_spread_pct_of_mid
        ):
            continue
        stages["quoted"] += 1
        if (
            (row.open_interest or 0) < policy.minimum_open_interest
            or (row.day_volume or 0) < policy.minimum_day_volume
        ):
            continue
        stages["liquid"] += 1
        if row.delta is None:
            stages["delta_unavailable"] += 1
            continue
        if not policy.minimum_absolute_delta <= abs(row.delta) <= policy.maximum_absolute_delta:
            stages["delta_outside_policy"] += 1
            continue
        if abs(abs(row.delta) - abs(alert_delta)) > policy.maximum_delta_distance:
            stages["delta_too_far"] += 1
            continue
        stages["matched_delta"] += 1
        candidates.append(row)

    candidates.sort(
        key=lambda row: (
            0
            if abs(abs(row.delta) - abs(alert_delta)) <= policy.preferred_delta_distance
            else 1,
            row.spread_pct_of_mid,
            abs(abs(row.delta) - abs(alert_delta)),
            -(row.open_interest or 0),
            -(row.day_volume or 0),
            row.contract_ticker,
        )
    )
    return MatchedSelection(
        candidates[0] if candidates else None,
        alert_snapshot,
        alert_delta,
        policy.preferred_delta_distance,
        None if candidates else NO_MATCHED_CONTRACT,
        dict(stages),
        policy.sha256,
    )


def matched_option_alert(
    alert: oao.OptionAlert,
    selection: MatchedSelection,
) -> oao.OptionAlert | None:
    """A DQ6-compatible synthetic alert for the matched expression."""
    row = selection.matched
    if row is None or row.mid is None:
        return None
    leg = oao.Leg(
        leg_index=0,
        side="BUY",
        ratio=1,
        multiplier=100,
        contract_ticker=row.contract_ticker,
        contract_id=None,
        contract_type=row.contract_type,
        strike=row.strike,
        expiration_date=row.expiration_date,
        entry_mark=row.mid,
    )
    signal = alert.signal
    if not signal or not signal.get("id"):
        signal = {
            "kind": "F0DTE_WINDOW",
            "id": f"{alert.alert_id}@{alert.t0.isoformat()}",
            "at": alert.t0.isoformat(),
        }
    return replace(
        alert,
        alert_id=f"{alert.alert_id}:MATCHED",
        event_id=None,
        detector="F0DTE_MATCHED",
        market_data_time=alert.t0,
        legs=(leg,),
        structure_type=f"LONG_{row.contract_type}",
        capital_at_risk=row.ask * 100,
        signal=signal,
    )


def stock_direction_baseline(
    alert: oao.OptionAlert,
    bars: Iterable[StockBar],
    *,
    clock: oao.SessionClock,
    horizons_minutes: tuple[int, ...],
) -> dict[str, object]:
    rows = sorted(
        (
            bar
            for bar in bars
            if bar.underlyer.upper() == alert.underlyer.upper()
            and clock.open_at < bar.bar_end <= clock.close_at
        ),
        key=lambda bar: bar.bar_end,
    )
    completed = [bar for bar in rows if bar.bar_end <= alert.t0]
    if len(completed) < 2:
        return {
            "status": "UNAVAILABLE",
            "reason": "TWO_COMPLETED_5M_BARS_UNAVAILABLE",
            "direction": None,
            "relation": "UNKNOWN",
            "points": {},
        }
    previous, current = completed[-2:]
    direction = 1 if current.close > previous.close else -1 if current.close < previous.close else 0

    def first_after(at: datetime) -> StockBar | None:
        return next(
            (bar for bar in rows if at <= bar.bar_end <= at + timedelta(minutes=5)),
            None,
        )

    def point(at: datetime) -> dict[str, object]:
        row = first_after(at)
        raw = None if row is None else (row.close / current.close - 1) * 100
        return {
            "target_at": at.isoformat(),
            "observed_at": None if row is None else row.bar_end.isoformat(),
            "price": None if row is None else row.close,
            "return_pct": raw,
            "signed_return_pct": None if raw is None or direction == 0 else raw * direction,
        }

    points = {
        f"+{minutes}": point(alert.t0 + timedelta(minutes=minutes))
        for minutes in horizons_minutes
        if alert.t0 + timedelta(minutes=minutes) <= clock.close_at
    }
    deadline = min(alert.exit_deadline or clock.close_at, clock.close_at)
    points["exit"] = point(deadline)
    points["close"] = point(clock.close_at)
    return {
        "status": "AVAILABLE",
        "reason": None,
        "direction": direction,
        "entry_at": current.bar_end.isoformat(),
        "entry_price": current.close,
        "previous_close": previous.close,
        "relation": (
            "FLAT"
            if direction == 0
            else "WITH_5M_TREND"
            if direction == alert.direction
            else "AGAINST_5M_TREND"
        ),
        "points": points,
    }


def _execution_record(
    alert: oao.OptionAlert,
    book: oao.QuoteBook,
    clock: oao.SessionClock,
    outcome_policy: oao.OutcomePolicy,
    execution_policy: oae.ExecutionPolicy,
) -> dict[str, object]:
    model = oao.outcome_record(alert, book, clock, outcome_policy)
    return oae.add_execution([model], [alert], book, clock, outcome_policy, execution_policy)[0]


def compare_f0dte_alert(
    alert: oao.OptionAlert,
    snapshots: Iterable[ChainSnapshot],
    book: oao.QuoteBook,
    bars: Iterable[StockBar],
    *,
    clock: oao.SessionClock,
    baseline_policy: F0DTEBaselinePolicy = F0DTEBaselinePolicy(),
    outcome_policy: oao.OutcomePolicy = oao.OutcomePolicy(horizons_min=(15, 30, 45)),
    execution_policy: oae.ExecutionPolicy = oae.ExecutionPolicy(),
) -> dict[str, object]:
    """One SP6 comparison record."""
    selection = select_matched_contract(alert, snapshots, policy=baseline_policy)
    matched = matched_option_alert(alert, selection)
    alerted_record = _execution_record(alert, book, clock, outcome_policy, execution_policy)
    matched_record = (
        None if matched is None else _execution_record(matched, book, clock, outcome_policy, execution_policy)
    )
    stock = stock_direction_baseline(
        alert,
        bars,
        clock=clock,
        horizons_minutes=outcome_policy.horizons_min,
    )
    point_names = [f"+{minutes}" for minutes in outcome_policy.horizons_min] + ["exit", "close"]
    paired = {}
    for name in point_names:
        alerted = alerted_record["execution"]["points"][name]["return_on_risk_pct"]
        alternative = (
            None
            if matched_record is None
            else matched_record["execution"]["points"][name]["return_on_risk_pct"]
        )
        paired[name] = {
            "alerted_return_on_risk_pct": alerted,
            "matched_return_on_risk_pct": alternative,
            "matched_minus_alerted_pct": (
                None if alerted is None or alternative is None else round(alternative - alerted, 6)
            ),
            "stock_signed_return_pct": (stock.get("points", {}).get(name, {}) or {}).get(
                "signed_return_pct"
            ),
        }
    original_leg = alert.legs[0]
    return {
        "contract": RECORD_CONTRACT,
        "session_date": alert.session_date.isoformat(),
        "alert_id": alert.alert_id,
        "signal": alert.signal,
        "underlyer": alert.underlyer,
        "product": (
            "INDEX" if alert.underlyer.upper() in baseline_policy.index_underlyings else "STOCK"
        ),
        "direction": alert.direction,
        "contract_type": original_leg.contract_type,
        "decision_at": alert.t0.isoformat(),
        "selection": selection.record(alert.t0),
        "stock_baseline": stock,
        "alerted": alerted_record,
        "matched": matched_record,
        "paired": paired,
        "baseline_policy": baseline_policy.identity(),
        "baseline_policy_sha256": baseline_policy.sha256,
        "outcome_policy_sha256": outcome_policy.sha256,
        "execution_policy_sha256": execution_policy.sha256,
        "execution_permission": False,
    }


def _stats(values: Iterable[float | None]) -> dict[str, object]:
    usable = [value for value in values if value is not None]
    return {
        "n": len(usable),
        "mean": None if not usable else round(statistics.fmean(usable), 6),
        "median": None if not usable else round(statistics.median(usable), 6),
        "win": None if not usable else round(sum(value > 0 for value in usable) / len(usable), 6),
    }


def summarize_sp6(records: Sequence[Mapping[str, object]]) -> dict[str, object]:
    """SP6 distributions by the preregistered stock/index, call/put and trend cells."""
    groups: dict[tuple[str, str, str], list[Mapping[str, object]]] = defaultdict(list)
    for row in records:
        relation = str((row.get("stock_baseline") or {}).get("relation", "UNKNOWN"))
        groups[(str(row["product"]), str(row["contract_type"]), relation)].append(row)
    points = sorted({name for row in records for name in (row.get("paired") or {})})

    def cells(members: Sequence[Mapping[str, object]]) -> dict[str, object]:
        return {
            point: {
                "alerted": _stats(
                    (row["paired"][point] or {}).get("alerted_return_on_risk_pct")
                    for row in members
                ),
                "matched": _stats(
                    (row["paired"][point] or {}).get("matched_return_on_risk_pct")
                    for row in members
                ),
                "matched_minus_alerted": _stats(
                    (row["paired"][point] or {}).get("matched_minus_alerted_pct")
                    for row in members
                ),
                "stock": _stats(
                    (row["paired"][point] or {}).get("stock_signed_return_pct")
                    for row in members
                ),
            }
            for point in points
        }

    return {
        "contract": SUMMARY_CONTRACT,
        "alerts": len(records),
        "sessions": len({row["session_date"] for row in records}),
        "matched": sum((row.get("selection") or {}).get("status") == "MATCHED" for row in records),
        "selection_missing": dict(
            Counter(
                (row.get("selection") or {}).get("reason")
                for row in records
                if (row.get("selection") or {}).get("status") != "MATCHED"
            )
        ),
        "all": cells(records),
        "groups": [
            {
                "product": key[0],
                "contract_type": key[1],
                "relation": key[2],
                "alerts": len(members),
                "points": cells(members),
            }
            for key, members in sorted(groups.items())
        ],
        "execution_permission": False,
    }


__all__ = [
    "ALERT_DELTA_UNAVAILABLE",
    "ChainSnapshot",
    "F0DTEBaselinePolicy",
    "MatchedSelection",
    "NO_ALERT_SNAPSHOT",
    "NO_MATCHED_CONTRACT",
    "compare_f0dte_alert",
    "matched_option_alert",
    "select_matched_contract",
    "stock_direction_baseline",
    "summarize_sp6",
]
