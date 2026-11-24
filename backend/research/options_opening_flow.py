"""G106 S1: causal, name-level opening option-flow observations.

This module is offline research only. It turns retained option prints from the
first part of a session into one signed-premium observation per underlying and
compares that direction with later stock returns. It never selects an option
contract, publishes an alert, or grants execution permission.
"""
from __future__ import annotations

import hashlib
import json
import statistics
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Mapping, Sequence

UTC = timezone.utc
POLICY_VERSION = "g106-opening-flow-s1-v1"
OBSERVATION_CONTRACT = "g106-opening-flow-observation-v1"
OUTCOME_CONTRACT = "g106-opening-flow-stock-outcome-v1"

ASK = "AT_OR_ABOVE_ASK"
BID = "AT_OR_BELOW_BID"
CONFIDENT_SIDES = ("HIGH", "MEDIUM")


def _utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _sha(document: Mapping[str, object]) -> str:
    payload = json.dumps(document, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class OpeningFlowPolicy:
    """One frozen S1 research cell.

    The score thresholds are uncalibrated observation labels. They do not turn
    a score into an alert or a trade recommendation.
    """

    window_minutes: int = 30
    minimum_classified_premium: float = 100_000.0
    minimum_absolute_score: float = 0.30
    minimum_classified_share: float = 0.25
    include_zero_dte: bool = True

    def __post_init__(self) -> None:
        if self.window_minutes <= 0:
            raise ValueError("window_minutes must be positive")
        if self.minimum_classified_premium < 0:
            raise ValueError("minimum_classified_premium must be non-negative")
        if not 0 <= self.minimum_absolute_score <= 1:
            raise ValueError("minimum_absolute_score must be between 0 and 1")
        if not 0 <= self.minimum_classified_share <= 1:
            raise ValueError("minimum_classified_share must be between 0 and 1")

    def identity(self) -> dict[str, object]:
        return {
            "version": POLICY_VERSION,
            **asdict(self),
            "window": "[session_open, session_open + window_minutes)",
            "bullish": "ask-side calls plus bid-side puts",
            "bearish": "ask-side puts plus bid-side calls",
            "counted": {
                "trade_treatment": "INCLUDED",
                "revision": 1,
                "single_leg": True,
                "side_confidence": list(CONFIDENT_SIDES),
                "side_class": [ASK, BID],
            },
            "thresholds": "UNCALIBRATED_RESEARCH_SEEDS",
            "execution_permission": False,
        }

    @property
    def sha256(self) -> str:
        return _sha(self.identity())


@dataclass(frozen=True, slots=True)
class OpeningFlowPrint:
    event_id: str
    session_date: date
    event_time: datetime
    underlyer: str
    contract_ticker: str
    contract_type: str
    expiration_date: date
    premium: float
    size: int
    trade_treatment: str
    revision: int
    is_multi_leg: bool
    side_class: str
    side_confidence: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_time", _utc(self.event_time, "event_time"))
        if self.contract_type not in ("CALL", "PUT"):
            raise ValueError("contract_type must be CALL or PUT")
        if not self.underlyer.strip() or not self.contract_ticker.strip():
            raise ValueError("print identity cannot be blank")
        if self.premium < 0 or self.size < 0:
            raise ValueError("print premium and size must be non-negative")

    @property
    def is_zero_dte(self) -> bool:
        return self.expiration_date == self.session_date

    @property
    def retained(self) -> bool:
        return self.trade_treatment == "INCLUDED" and self.revision == 1

    def signed_direction(self, policy: OpeningFlowPolicy) -> int:
        if (
            not self.retained
            or self.is_multi_leg
            or self.side_confidence not in CONFIDENT_SIDES
            or self.side_class not in (ASK, BID)
            or (self.is_zero_dte and not policy.include_zero_dte)
        ):
            return 0
        aggressor = 1 if self.side_class == ASK else -1
        contract = 1 if self.contract_type == "CALL" else -1
        return aggressor * contract


@dataclass(frozen=True, slots=True)
class StockBar:
    """A finalized five-minute stock bar. High, low and volume are optional (the false-breakout labels need them)."""

    underlyer: str
    bar_end: datetime
    close: float
    open: float | None = None
    high: float | None = None
    low: float | None = None
    volume: float | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "bar_end", _utc(self.bar_end, "bar_end"))
        if not self.underlyer.strip() or self.close <= 0:
            raise ValueError("stock bar must have an underlyer and positive close")
        if self.open is not None and self.open <= 0:
            raise ValueError("stock bar open must be positive")
        if (self.high is not None and self.high <= 0) or (self.low is not None and self.low <= 0):
            raise ValueError("stock bar high and low must be positive")
        if self.high is not None and self.low is not None and self.high < self.low:
            raise ValueError("stock bar high must not be below its low")
        if self.volume is not None and self.volume < 0:
            raise ValueError("stock bar volume must be non-negative")


@dataclass(frozen=True, slots=True)
class OpeningFlowObservation:
    session_date: date
    underlyer: str
    window_start: datetime
    window_end: datetime
    first_retained_at: datetime | None
    available_from: datetime | None
    retained_prints: int
    retained_premium: float
    classified_prints: int
    bullish_premium: float
    bearish_premium: float
    classified_premium: float
    classified_share: float | None
    score: float | None
    direction: int | None
    status: str
    reasons: tuple[str, ...]
    policy_sha256: str

    def record(self) -> dict[str, object]:
        return {
            "contract": OBSERVATION_CONTRACT,
            "session_date": self.session_date.isoformat(),
            "underlyer": self.underlyer,
            "window_start": self.window_start.isoformat(),
            "window_end": self.window_end.isoformat(),
            "first_retained_at": (
                None if self.first_retained_at is None else self.first_retained_at.isoformat()
            ),
            "available_from": None if self.available_from is None else self.available_from.isoformat(),
            "minutes_observed": (
                0.0
                if self.available_from is None
                else round((self.window_end - max(self.window_start, self.available_from)).total_seconds() / 60, 3)
            ),
            "retained_prints": self.retained_prints,
            "retained_premium": round(self.retained_premium, 4),
            "classified_prints": self.classified_prints,
            "bullish_premium": round(self.bullish_premium, 4),
            "bearish_premium": round(self.bearish_premium, 4),
            "net_premium": round(self.bullish_premium - self.bearish_premium, 4),
            "classified_premium": round(self.classified_premium, 4),
            "classified_share": (
                None if self.classified_share is None else round(self.classified_share, 6)
            ),
            "score": None if self.score is None else round(self.score, 6),
            "direction": self.direction,
            "status": self.status,
            "reasons": list(self.reasons),
            "policy": POLICY_VERSION,
            "policy_sha256": self.policy_sha256,
            "execution_permission": False,
        }


def score_opening_flow(
    prints: Iterable[OpeningFlowPrint],
    *,
    session_date: date,
    underlyer: str,
    session_open: datetime,
    available_from: datetime | None = None,
    policy: OpeningFlowPolicy = OpeningFlowPolicy(),
) -> OpeningFlowObservation:
    """Build one causal S1 observation for one name and session."""
    start = _utc(session_open, "session_open")
    end = start + timedelta(minutes=policy.window_minutes)
    name = underlyer.strip().upper()
    seen: set[tuple[str, int]] = set()
    retained: list[OpeningFlowPrint] = []
    bullish = bearish = 0.0
    classified = 0
    for item in sorted(prints, key=lambda row: (row.event_time, row.event_id, row.revision)):
        if item.session_date != session_date or item.underlyer.upper() != name:
            continue
        if not start <= item.event_time < end:
            continue
        identity = (item.event_id, item.revision)
        if identity in seen:
            continue
        seen.add(identity)
        if not item.retained or (item.is_zero_dte and not policy.include_zero_dte):
            continue
        retained.append(item)
        direction = item.signed_direction(policy)
        if direction > 0:
            bullish += item.premium
            classified += 1
        elif direction < 0:
            bearish += item.premium
            classified += 1

    retained_premium = sum(item.premium for item in retained)
    classified_premium = bullish + bearish
    share = None if retained_premium <= 0 else classified_premium / retained_premium
    score = None if classified_premium <= 0 else (bullish - bearish) / classified_premium
    direction = None if score is None or score == 0 else (1 if score > 0 else -1)
    first = min((item.event_time for item in retained), default=None)
    available = None if available_from is None else _utc(available_from, "available_from")

    reasons: list[str] = []
    coverage_reasons: list[str] = []
    if available is None:
        coverage_reasons.append("OPENING_CAPTURE_START_UNAVAILABLE")
    elif available > start:
        coverage_reasons.append("OPENING_CAPTURE_PARTIAL")
    if classified_premium < policy.minimum_classified_premium:
        reasons.append("CLASSIFIED_PREMIUM_BELOW_RESEARCH_FLOOR")
    if share is None or share < policy.minimum_classified_share:
        reasons.append("CLASSIFIED_SHARE_BELOW_RESEARCH_FLOOR")
    if score is None:
        reasons.append("DIRECTION_UNAVAILABLE")
    elif abs(score) < policy.minimum_absolute_score:
        reasons.append("ABSOLUTE_SCORE_BELOW_RESEARCH_FLOOR")
    if reasons:
        status = "OBSERVATION_ONLY"
    elif coverage_reasons:
        status = "RESEARCH_CANDIDATE_PARTIAL_COVERAGE"
    else:
        status = "RESEARCH_CANDIDATE"

    return OpeningFlowObservation(
        session_date=session_date,
        underlyer=name,
        window_start=start,
        window_end=end,
        first_retained_at=first,
        available_from=available,
        retained_prints=len(retained),
        retained_premium=retained_premium,
        classified_prints=classified,
        bullish_premium=bullish,
        bearish_premium=bearish,
        classified_premium=classified_premium,
        classified_share=share,
        score=score,
        direction=direction,
        status=status,
        reasons=tuple((*coverage_reasons, *reasons)),
        policy_sha256=policy.sha256,
    )


def _price_at(bars: Sequence[StockBar], at: datetime) -> float | None:
    match = next((bar for bar in bars if bar.bar_end == at), None)
    return None if match is None else match.close


def _return_pct(start: float | None, end: float | None) -> float | None:
    return None if start is None or end is None or start <= 0 else (end / start - 1) * 100


def stock_outcome(
    observation: OpeningFlowObservation,
    bars: Iterable[StockBar],
    *,
    session_close: datetime,
    horizons_minutes: tuple[int, ...] = (60,),
) -> dict[str, object]:
    """Compare S1 with the stock's own opening-window direction on the same name-day."""
    close_at = _utc(session_close, "session_close")
    rows = sorted(
        (
            bar
            for bar in bars
            if bar.underlyer.upper() == observation.underlyer
            and observation.window_start < bar.bar_end <= close_at
        ),
        key=lambda bar: bar.bar_end,
    )
    entry = _price_at(rows, observation.window_end)
    first = next((bar for bar in rows if bar.bar_end <= observation.window_start + timedelta(minutes=5)), None)
    opening_price = None if first is None else first.open
    opening_return = _return_pct(opening_price, entry)
    momentum_direction = (
        None if opening_return is None or opening_return == 0 else (1 if opening_return > 0 else -1)
    )

    def point(at: datetime) -> dict[str, object]:
        price = _price_at(rows, at)
        raw = _return_pct(entry, price)
        return {
            "at": at.isoformat(),
            "price": price,
            "return_pct": raw,
            "flow_signed_return_pct": (
                None if raw is None or observation.direction is None else raw * observation.direction
            ),
            "momentum_signed_return_pct": (
                None if raw is None or momentum_direction is None else raw * momentum_direction
            ),
        }

    points = {
        f"+{minutes}": point(observation.window_end + timedelta(minutes=minutes))
        for minutes in horizons_minutes
        if observation.window_end + timedelta(minutes=minutes) <= close_at
    }
    points["close"] = point(close_at)
    return {
        "contract": OUTCOME_CONTRACT,
        "session_date": observation.session_date.isoformat(),
        "underlyer": observation.underlyer,
        "observation_policy_sha256": observation.policy_sha256,
        "flow_direction": observation.direction,
        "momentum_direction": momentum_direction,
        "opening_return_pct": opening_return,
        "relation": (
            "UNKNOWN"
            if observation.direction is None or momentum_direction is None
            else "WITH_MOVE"
            if observation.direction == momentum_direction
            else "AGAINST_MOVE"
        ),
        "entry_at": observation.window_end.isoformat(),
        "entry_price": entry,
        "points": points,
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


def summarize_opening_flow(
    observations: Sequence[OpeningFlowObservation],
    outcomes: Sequence[Mapping[str, object]],
) -> dict[str, object]:
    """Compact S1 qualification summary; sessions, not name-days, remain visible."""
    by_key = {
        (row["session_date"], row["underlyer"]): row
        for row in outcomes
    }
    candidates = [item for item in observations if item.status.startswith("RESEARCH_CANDIDATE")]
    missing = Counter(reason for item in observations for reason in item.reasons)

    def metric(point: str, field: str) -> list[float | None]:
        values = []
        for item in candidates:
            outcome = by_key.get((item.session_date.isoformat(), item.underlyer))
            value = None if outcome is None else (outcome.get("points", {}).get(point, {}) or {}).get(field)
            values.append(value)
        return values

    return {
        "contract": "g106-opening-flow-summary-v1",
        "policy_sha256": observations[0].policy_sha256 if observations else None,
        "sessions": len({item.session_date for item in observations}),
        "name_days": len(observations),
        "research_candidates": len(candidates),
        "candidate_directions": {
            "bullish": sum(item.direction == 1 for item in candidates),
            "bearish": sum(item.direction == -1 for item in candidates),
        },
        "observation_reasons": dict(sorted(missing.items())),
        "flow": {
            "+60": _stats(metric("+60", "flow_signed_return_pct")),
            "close": _stats(metric("close", "flow_signed_return_pct")),
        },
        "momentum_same_rows": {
            "+60": _stats(metric("+60", "momentum_signed_return_pct")),
            "close": _stats(metric("close", "momentum_signed_return_pct")),
        },
        "execution_permission": False,
    }


__all__ = [
    "ASK",
    "BID",
    "OBSERVATION_CONTRACT",
    "OpeningFlowObservation",
    "OpeningFlowPolicy",
    "OpeningFlowPrint",
    "StockBar",
    "score_opening_flow",
    "stock_outcome",
    "summarize_opening_flow",
]
