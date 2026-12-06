"""P4C stored Advanced Options projections and inert publisher handoff."""
from __future__ import annotations

from collections import Counter, OrderedDict
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime, time as clock_time, timedelta, timezone
from decimal import Decimal
from enum import Enum
import json
import logging
import math
import re
from threading import Lock
from typing import Mapping
from uuid import NAMESPACE_URL, UUID, uuid5
from zoneinfo import ZoneInfo

from options.analytics.greeks import OptionValuationInput, solve_local_greeks
from options.domain import ContractType

from .acquisition_ledger import load_raw_payload_cursor
from .advanced_options_control_plane import (
    CANONICAL_PUBLISHER_OWNER,
    AdvancedOptionsControlPlanePlan,
)
from .advanced_options_cycle import AdvancedOptionsCycleResult
from .contracts import canonical_json, canonical_sha256
from .orchestration_repository import (
    OPTIONS_CYCLE,
    OPTIONS_PORTAL_READY,
    CycleReceiptSpec,
    build_options_receipt_spec,
)
from .portal_projection import (
    RealtimePortalSnapshot,
    build_portal_snapshot,
)
from .portal_projection_repository import (
    PortalReleaseReceipt,
    persist_portal_snapshot_cursor,
)
from .preflight import DetectorFamily, ProviderTier


OPTIONS_PROJECTION_TYPES = (
    "OPTIONS_FLOW",
    "OPTIONS_SCREENER",
    "OPTIONS_ALERTS",
    "OPTIONS_MARKS",
)
OPTIONS_PAGE_SNAPSHOT_TYPES = {
    "FLOW": "OPTIONS_FLOW_PAGE_V2",
    "SCREENER": "OPTIONS_SCREENER_PAGE_V2",
    "ALERTS": "OPTIONS_ALERTS_PAGE_V2",
}
OPTIONS_FULL_PAGE_ARTIFACT_KINDS = tuple(OPTIONS_PAGE_SNAPSHOT_TYPES)
OPTIONS_SNAPSHOT_TYPES = (
    *OPTIONS_PROJECTION_TYPES,
    *OPTIONS_PAGE_SNAPSHOT_TYPES.values(),
)
OPTIONS_PAGE_CONTRACTS = {
    "FLOW": "advanced-options-flow-page-v2",
    "SCREENER": "advanced-options-screener-page-v2",
    "ALERTS": "advanced-options-alerts-page-v2",
}
P8_DISPOSABLE_DATABASE_PREFIX = "test_realtime_v2_p8_"
P8_DISPOSABLE_SCOPE_REFERENCE = "OWNED_DISPOSABLE_P8_CANARY"
ADVANCED_OPTIONS_PAGE_FLOW_EVENT_DETAIL_LIMIT = 250
_EXCHANGE_TIME_ZONE = ZoneInfo("America/New_York")
_OPTION_TICKER = re.compile(
    r"^O:(?P<underlyer>[A-Z0-9.-]+)"
    r"(?P<expiration>\d{6})(?P<call_put>[CP])"
    r"(?P<strike>\d{8})$"
)


def _utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def _json_value(value):
    if isinstance(value, Mapping):
        return {
            str(key): _json_value(item)
            for key, item in value.items()
        }
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    raise TypeError(
        "Advanced Options page payload contains an unsupported "
        f"{type(value).__name__}"
    )


def _number(value, default=0):
    if value is None:
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _integer(value, default=0):
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _asset_type(underlyer: str) -> str:
    return (
        "ETF"
        if underlyer in {"DIA", "IWM", "QQQ", "SPY"}
        else "STOCK"
    )


def _evaluation_legs(evaluation) -> tuple[dict[str, object], ...]:
    payload = evaluation.payload
    values = payload.get("legs") if isinstance(payload, Mapping) else None
    if not isinstance(values, (tuple, list)):
        return ()
    rows = []
    for value in values:
        if not isinstance(value, Mapping):
            continue
        row = _json_value(value)
        if (
            row.get("snapshot_id") is None
            or row.get("contract_id") is None
            or row.get("contract_ticker") is None
        ):
            continue
        rows.append(row)
    return tuple(rows)


def _flow_contract_row(leg: Mapping[str, object], cutoff: datetime):
    expiration = str(leg.get("expiration_date") or cutoff.date())
    try:
        calendar_dte = max(
            0,
            (date.fromisoformat(expiration) - cutoff.date()).days,
        )
    except ValueError:
        calendar_dte = 0
    volume = _integer(leg.get("day_volume"))
    open_interest = leg.get("open_interest")
    model_mark = leg.get("model_mark")
    multiplier = _integer(leg.get("multiplier"), 100)
    premium = (
        None
        if model_mark is None
        else str(Decimal(str(model_mark)) * volume * multiplier)
    )
    return {
        "contract_id": int(leg["contract_id"]),
        "contract_ticker": str(leg["contract_ticker"]),
        "contract_type": str(leg.get("contract_type") or "CALL"),
        "expiration_date": expiration,
        "calendar_dte": calendar_dte,
        "strike": str(leg.get("strike") or "0"),
        "spot": str(leg.get("spot") or "0"),
        "day_volume": volume,
        "open_interest": (
            None if open_interest is None else _integer(open_interest)
        ),
        "model_mark": (
            None if model_mark is None else str(model_mark)
        ),
        "display_mark": (
            None if model_mark is None else str(model_mark)
        ),
        "local_iv": (
            None
            if leg.get("local_iv") is None
            else _number(leg.get("local_iv"))
        ),
        "local_delta": (
            None
            if leg.get("local_delta") is None
            else _number(leg.get("local_delta"))
        ),
        "volume_open_interest_ratio": (
            None
            if not open_interest
            else volume / _integer(open_interest)
        ),
        "premium_activity": premium,
        "moneyness_fraction": str(
            leg.get("moneyness_fraction") or "0"
        ),
    }


def _flow_event_contract_rows(
    events: tuple[Mapping[str, object], ...],
    cutoff: datetime,
) -> tuple[
    dict[str, tuple[dict[str, object], ...]],
    dict[str, tuple[datetime, ...]],
    dict[str, int],
]:
    grouped: dict[tuple[str, int], dict[str, object]] = {}
    observed: dict[str, list[datetime]] = {}
    event_counts: Counter = Counter()
    for event in events:
        underlyer = str(event["underlyer"])
        ticker = str(event["contract_ticker"])
        match = _OPTION_TICKER.fullmatch(ticker)
        if match is None or match.group("underlyer") != underlyer:
            raise ValueError(
                "Advanced Options page flow contract identity changed"
            )
        event_time = event["event_time"]
        if not isinstance(event_time, datetime):
            event_time = datetime.fromisoformat(str(event_time))
        event_time = _utc(event_time, "flow event time")
        contract_id = int(event["contract_id"])
        key = underlyer, contract_id
        expiration = datetime.strptime(
            match.group("expiration"),
            "%y%m%d",
        ).date()
        strike = (
            Decimal(match.group("strike")) / Decimal("1000")
        )
        row = grouped.setdefault(key, {
            "contract_id": contract_id,
            "contract_ticker": ticker,
            "contract_type": (
                "CALL" if match.group("call_put") == "C" else "PUT"
            ),
            "expiration_date": expiration.isoformat(),
            "calendar_dte": max(0, (expiration - cutoff.date()).days),
            "strike": str(strike),
            "spot": "0",
            "day_volume": 0,
            "open_interest": (
                None
                if event["prior_open_interest"] is None
                else int(event["prior_open_interest"])
            ),
            "model_mark": str(event["price"]),
            "display_mark": str(event["price"]),
            "local_iv": None,
            "local_delta": None,
            "volume_open_interest_ratio": None,
            "premium_activity": "0",
            "moneyness_fraction": "0",
            "market_data_time": event_time.isoformat(),
        })
        row["day_volume"] += int(event["size"])
        row["premium_activity"] = str(
            Decimal(str(row["premium_activity"]))
            + Decimal(str(event["premium"]))
        )
        if event_time.isoformat() > row["market_data_time"]:
            row["market_data_time"] = event_time.isoformat()
            row["model_mark"] = str(event["price"])
            row["display_mark"] = str(event["price"])
        first_event_time = event.get("first_event_time")
        if first_event_time is not None:
            if not isinstance(first_event_time, datetime):
                first_event_time = datetime.fromisoformat(
                    str(first_event_time)
                )
            observed.setdefault(underlyer, []).append(
                _utc(first_event_time, "first flow event time")
            )
        observed.setdefault(underlyer, []).append(event_time)
        event_counts[underlyer] += int(
            event.get("event_count", 1)
        )
    by_underlyer: dict[str, list[dict[str, object]]] = {}
    for (underlyer, _contract_id), row in grouped.items():
        open_interest = row["open_interest"]
        row["volume_open_interest_ratio"] = (
            None
            if not open_interest
            else row["day_volume"] / open_interest
        )
        by_underlyer.setdefault(underlyer, []).append(row)
    return (
        {
            underlyer: tuple(
                sorted(rows, key=lambda row: row["contract_id"])
            )
            for underlyer, rows in by_underlyer.items()
        },
        {
            underlyer: tuple(rows)
            for underlyer, rows in observed.items()
        },
        dict(event_counts),
    )


def _time_to_expiration_years(expiration: date, cutoff: datetime) -> float | None:
    """Whole days, as the production valuation counts them. A contract expiring today has
    no whole day left, so it counts the time to that day's close instead: the exchange calendar's close of the
    expiration session (G102 R80: 13:00 New York on an early-close day; 16:00 New York on every regular session, as
    before, and when the calendar has no such session)."""
    days = (expiration - cutoff.date()).days
    if days > 0:
        return days / 365.0
    if days < 0:
        return None
    from .option_expiry_close import expiry_close

    close = expiry_close(expiration)
    remaining = (close - cutoff).total_seconds()
    return remaining / (365.0 * 86400.0) if remaining > 0 else None


def _with_contract_greeks(
    facts: list[dict[str, object]],
    valuation_inputs,
    cutoff: datetime,
) -> None:
    """Local IV and Greeks from each contract's quote, using the stored valuation inputs.
    These describe the quote for display. A row the solver cannot identify says why."""
    valuations = {
        (str(row["ticker"]), str(row["expiration_date"])): row
        for row in valuation_inputs or ()
    }
    requests = []
    for fact in facts:
        match = _OPTION_TICKER.fullmatch(str(fact["contract_ticker"]))
        expiration = datetime.strptime(match.group("expiration"), "%y%m%d").date()
        valuation = valuations.get((str(fact["underlyer"]), expiration.isoformat()))
        years = _time_to_expiration_years(expiration, cutoff)
        if valuation is None or years is None or not fact.get("spot") or not fact.get("mark"):
            fact["greeks_reason"] = "VALUATION_INPUT_UNAVAILABLE"
            continue
        requests.append((fact, valuation, years, OptionValuationInput(
            contract_type=(
                ContractType.CALL
                if match.group("call_put") == "C"
                else ContractType.PUT
            ),
            spot=Decimal(str(fact["spot"])),
            strike=Decimal(match.group("strike")) / Decimal("1000"),
            model_mark=Decimal(str(fact["mark"])),
            time_to_expiration_years=years,
            risk_free_rate=float(valuation["risk_free_rate"]),
            dividend_yield=float(valuation["dividend_yield"]),
        )))
    results = solve_local_greeks(tuple(item[3] for item in requests))
    for (fact, valuation, years, _input), result in zip(requests, results):
        fact.update({
            "local_iv": result.local_iv,
            "local_delta": result.local_delta,
            "local_gamma": result.local_gamma,
            "local_theta_per_day": result.local_theta_per_day,
            "local_vega_per_vol_point": result.local_vega_per_vol_point,
            "local_rho_per_rate_point": result.local_rho_per_rate_point,
            "time_to_expiration_years": years,
            "risk_free_rate": str(valuation["risk_free_rate"]),
            "dividend_yield": str(valuation["dividend_yield"]),
            "model_version": str(valuation.get("model_version") or ""),
            "greeks_reason": (
                None
                if result.failure_reason is None
                else result.failure_reason.value
            ),
            "iv_converged": bool(result.converged),
            "iv_solver": None if result.solver is None else result.solver.value,
            "iv_iteration_count": int(result.iteration_count),
            "iv_price_error": (
                None if result.price_error is None else float(result.price_error)
            ),
            "iv_failure_reason": (
                None
                if result.failure_reason is None
                else result.failure_reason.value
            ),
        })


def _contract_facts(
    contract_volumes,
    underlying_ticks,
    open_interest,
    admitted_contracts: tuple[Mapping[str, object], ...],
    quotes=(),
    *,
    spot_closes=(),
    valuation_inputs=(),
    cutoff: datetime | None = None,
    contract_terms=(),
    provider_greeks=None,
) -> tuple[dict[str, object], ...]:
    """What the window's stored state knows about every subscribed contract.

    Flow events are only the prints that pass the flow filter, so their sizes are not a
    contract's volume: on Nov 5 a contract with 74,878 traded showed 1,000 (G71).
    """
    contract_ids = {
        str(row["contract_ticker"]): int(row["contract_id"])
        for row in admitted_contracts
    }
    spots = {}
    for tick in underlying_ticks or ():
        evidence = tick.get("evidence")
        if isinstance(evidence, Mapping) and evidence.get("price"):
            spots[str(evidence["ticker"])] = str(evidence["price"])
    # The stock's own close at the cutoff when it is stored. The tick above can be minutes old.
    spot_times = {}
    for stock_close in spot_closes:
        spots[str(stock_close[0])] = format(
            Decimal(str(stock_close[1])).normalize(),
            "f",
        )
        if len(stock_close) > 2:
            spot_times[str(stock_close[0])] = _json_value(stock_close[2])
    terms = {
        int(contract_id): (exercise_style, multiplier)
        for contract_id, exercise_style, multiplier in contract_terms
    }
    interest = {
        str(row["contract_ticker"]): int(row["open_interest"])
        for row in open_interest or ()
        if row.get("availability") == "AVAILABLE"
        and row.get("open_interest") is not None
    }
    tickers_by_instrument = {
        int(row["instrument_id"]): str(row["contract_ticker"])
        for row in admitted_contracts
        if row.get("instrument_id") is not None
    }
    quotes_by_ticker = {
        tickers_by_instrument[int(instrument_id)]: (bid, ask, quoted_at)
        for instrument_id, bid, ask, quoted_at in quotes
        if int(instrument_id) in tickers_by_instrument
    }
    facts = []
    for state in contract_volumes or ():
        checkpoint = state["checkpoint"]
        ticker = str(checkpoint["contract_ticker"])
        match = _OPTION_TICKER.fullmatch(ticker)
        if match is None or ticker not in contract_ids:
            raise ValueError(
                "Advanced Options contract facts changed cycle scope"
            )
        bid, ask, quoted_at = quotes_by_ticker.get(ticker, (None, None, None))
        exercise_style, multiplier = terms.get(contract_ids[ticker], (None, None))
        facts.append({
            "exercise_style": None if exercise_style is None else str(exercise_style),
            "shares_per_contract": None if multiplier is None else int(multiplier),
            "spot_market_data_time": spot_times.get(match.group("underlyer")),
            "contract_ticker": ticker,
            "contract_id": contract_ids[ticker],
            "underlyer": match.group("underlyer"),
            "day_volume": int(checkpoint["cumulative_volume"]),
            "baseline_kind": str(checkpoint["baseline_kind"]),
            "last_event_time": checkpoint.get("last_event_time"),
            "open_interest": interest.get(ticker),
            "spot": spots.get(match.group("underlyer")),
            "bid": None if bid is None else str(bid),
            "ask": None if ask is None else str(ask),
            "mark": (
                None
                if bid is None or ask is None
                else str((Decimal(str(bid)) + Decimal(str(ask))) / 2)
            ),
            "quoted_at": None if quoted_at is None else _json_value(quoted_at),
        })
    if cutoff is not None:
        _with_contract_greeks(facts, valuation_inputs, cutoff)
    for fact in facts:
        fact.update((provider_greeks or {}).get(fact["contract_ticker"], {}))
    return tuple(sorted(facts, key=lambda row: row["contract_ticker"]))


_PROVIDER_SNAPSHOT_READ_LIMIT = 8
PROVIDER_GREEK_NAMES = ("delta", "gamma", "theta", "vega")
PROVIDER_VALUE_FIELDS = ("provider_iv", *(f"provider_{name}" for name in PROVIDER_GREEK_NAMES))


def _provider_number(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) else None


def _provider_greeks_cursor(
    cursor,
    *,
    session_date: date,
    cutoff: datetime,
    tickers,
) -> dict[str, dict[str, float]]:
    """The provider's own IV and gamma, from the newest snapshots stored by the cutoff.

    Display only, beside the values we solve. No detector reads them, so a snapshot that
    cannot be read leaves them empty instead of stopping the window. The provider omits
    Greeks for some contracts, and those stay empty too."""
    wanted = set(tickers)
    found: dict[str, dict[str, float]] = {}
    seen: set[str] = set()
    cursor.execute(
        "SELECT payload_id FROM rt.provider_request_ledger "
        "WHERE endpoint_class='OPTIONS_UNIFIED_SNAPSHOT' AND outcome='OK' "
        "AND payload_id IS NOT NULL AND reserved_at>=%s AND requested_to<=%s "
        "ORDER BY requested_to DESC LIMIT %s",
        (
            datetime.combine(session_date, clock_time.min, tzinfo=timezone.utc),
            cutoff,
            _PROVIDER_SNAPSHOT_READ_LIMIT,
        ),
    )
    for payload in tuple(cursor.fetchall()):
        try:
            document = json.loads(load_raw_payload_cursor(cursor, payload[0]))
        except ValueError:
            continue
        results = document.get("results") if isinstance(document, dict) else None
        for row in results if isinstance(results, list) else ():
            if not isinstance(row, dict):
                continue
            details = row.get("details")
            ticker = str(
                (details if isinstance(details, dict) else {}).get(
                    "ticker",
                    row.get("ticker", ""),
                )
            ).strip().upper()
            if ticker not in wanted or ticker in seen:
                continue
            seen.add(ticker)
            greeks = row.get("greeks") if isinstance(row.get("greeks"), dict) else {}
            # All of the provider's values the snapshot reports, beside ours (`local_*`), never in their place.
            values = {
                "provider_iv": _provider_number(row.get("implied_volatility")),
                **{
                    f"provider_{name}": _provider_number(greeks.get(name))
                    for name in PROVIDER_GREEK_NAMES
                },
            }
            found[ticker] = {
                key: value for key, value in values.items() if value is not None
            }
        if wanted <= seen:
            break
    return found


def _apply_contract_facts(
    rows_by_underlyer: dict[str, list[dict[str, object]]],
    contract_facts: tuple[Mapping[str, object], ...],
    cutoff: datetime,
) -> None:
    """Every subscribed contract gets a row with its true volume. Premium and mark stay
    what flow events support, so a contract with none says so rather than showing zero."""
    for fact in contract_facts:
        rows = rows_by_underlyer.get(str(fact["underlyer"]))
        if rows is None:
            continue
        ticker = str(fact["contract_ticker"])
        row = next(
            (item for item in rows if item["contract_ticker"] == ticker),
            None,
        )
        if row is None:
            match = _OPTION_TICKER.fullmatch(ticker)
            expiration = datetime.strptime(
                match.group("expiration"),
                "%y%m%d",
            ).date()
            row = {
                "contract_id": int(fact["contract_id"]),
                "contract_ticker": ticker,
                "contract_type": (
                    "CALL" if match.group("call_put") == "C" else "PUT"
                ),
                "expiration_date": expiration.isoformat(),
                "calendar_dte": max(0, (expiration - cutoff.date()).days),
                "strike": str(Decimal(match.group("strike")) / Decimal("1000")),
                "spot": "0",
                "day_volume": 0,
                "open_interest": None,
                "model_mark": fact.get("mark"),
                "display_mark": fact.get("mark"),
                "local_iv": None,
                "local_delta": None,
                "volume_open_interest_ratio": None,
                "premium_activity": None,
                "moneyness_fraction": "0",
                "market_data_time": str(
                    fact.get("last_event_time") or cutoff.isoformat()
                ),
            }
            rows.append(row)
        row["day_volume"] = int(fact["day_volume"])
        row["volume_baseline"] = str(fact["baseline_kind"])
        # The quote at this cutoff, so a contract reads the same on every page. A flow
        # event's price can be far older, and is kept only when no quote exists.
        if fact.get("mark") is not None:
            row["model_mark"] = fact["mark"]
            row["display_mark"] = fact["mark"]
        if fact.get("local_iv") is not None:
            row["local_iv"] = fact["local_iv"]
            row["local_delta"] = fact["local_delta"]
        if fact.get("open_interest") is not None:
            row["open_interest"] = int(fact["open_interest"])
        if fact.get("spot"):
            spot = Decimal(str(fact["spot"]))
            row["spot"] = str(spot)
            row["moneyness_fraction"] = str(
                Decimal(str(row["strike"])) / spot - 1
            )
        open_interest = row["open_interest"]
        row["volume_open_interest_ratio"] = (
            None if not open_interest else row["day_volume"] / open_interest
        )


def _eligible_chain_row(
    evaluation,
    leg: Mapping[str, object],
    cutoff: datetime,
) -> dict[str, object]:
    flow = _flow_contract_row(leg, cutoff)
    market_time = str(
        leg.get("source_market_time")
        or evaluation.observed_at.isoformat()
    )
    model_mark = flow["model_mark"] or "0"
    local_delta = _number(leg.get("local_delta"))
    spot = str(leg.get("spot") or "0")
    strike = flow["strike"]
    spot_value = Decimal(spot)
    strike_value = Decimal(strike)
    return {
        "snapshot_id": str(leg["snapshot_id"]),
        "contract_id": flow["contract_id"],
        "contract_ticker": flow["contract_ticker"],
        "underlying": evaluation.underlyer,
        "contract_type": flow["contract_type"],
        "expiration_date": flow["expiration_date"],
        "strike": strike,
        "calendar_dte": flow["calendar_dte"],
        "spot": spot,
        "model_mark": model_mark,
        "mark": model_mark,
        "absolute_delta": abs(local_delta),
        "local_delta": local_delta,
        "local_iv": _number(leg.get("local_iv")),
        "local_gamma": _number(leg.get("local_gamma")),
        "local_theta_per_day": _number(
            leg.get("local_theta_per_day")
        ),
        "local_vega_per_vol_point": _number(
            leg.get("local_vega_per_vol_point")
        ),
        "local_rho_per_rate_point": _number(
            leg.get("local_rho_per_rate_point")
        ),
        "bid": (
            None if leg.get("bid") is None else str(leg.get("bid"))
        ),
        "ask": (
            None if leg.get("ask") is None else str(leg.get("ask"))
        ),
        "mark_market_data_time": market_time,
        "day_volume": (
            None
            if leg.get("day_volume") is None
            else _integer(leg.get("day_volume"))
        ),
        "open_interest": (
            None
            if leg.get("open_interest") is None
            else _integer(leg.get("open_interest"))
        ),
        "volume_open_interest_ratio": (
            flow["volume_open_interest_ratio"]
        ),
        "otm_fraction": (
            "0"
            if spot_value == 0
            else str(abs(strike_value - spot_value) / spot_value)
        ),
        "market_data_time": market_time,
        "first_observed_at": evaluation.observed_at.isoformat(),
        "mark_source": str(
            leg.get("mark_source") or "ADVANCED_CANONICAL_EVIDENCE"
        ),
        "quality_flags": list(leg.get("quality_flags") or ()),
        "asset_type": _asset_type(evaluation.underlyer),
        "batch_id": str(evaluation.dataset_id),
        "matrix_id": (
            str(evaluation.package.matrix_id)
            if evaluation.package is not None
            else str(evaluation.dataset_id)
        ),
        "display_mark": model_mark,
        "time_to_expiration_years": leg.get(
            "time_to_expiration_years"
        ),
        "risk_free_rate": leg.get("risk_free_rate"),
        "dividend_yield": leg.get("dividend_yield"),
        "model_version": leg.get("model_version"),
        "valuation_policy_version": leg.get(
            "valuation_policy_version"
        ),
        "valuation_policy_sha256": leg.get(
            "valuation_policy_sha256"
        ),
    }


def _admitted_chain_row(
    contract,
    *,
    dataset_id: UUID,
    cutoff: datetime,
    fact: Mapping[str, object] | None = None,
) -> dict[str, object]:
    row = {
        "snapshot_id": str(uuid5(
            NAMESPACE_URL,
            (
                "advanced-options-admitted-contract:"
                f"{dataset_id}:{contract['contract_id']}"
            ),
        )),
        "contract_id": int(contract["contract_id"]),
        "contract_ticker": str(contract["contract_ticker"]),
        "underlying": str(contract["underlyer"]),
        "contract_type": (
            "CALL" if contract["call_put"] == "C" else "PUT"
        ),
        "expiration_date": contract["expiration"].isoformat(),
        "strike": str(contract["strike"]),
        "calendar_dte": max(
            0,
            (contract["expiration"] - cutoff.date()).days,
        ),
        "spot": "0",
        "model_mark": "0",
        "mark": "0",
        "absolute_delta": None,
        "local_delta": None,
        "local_iv": None,
        "local_gamma": None,
        "local_theta_per_day": None,
        "local_vega_per_vol_point": None,
        "local_rho_per_rate_point": None,
        "bid": None,
        "ask": None,
        "mark_market_data_time": (
            contract["observed_at"].isoformat()
        ),
        "day_volume": None,
        "open_interest": None,
        "volume_open_interest_ratio": None,
        "otm_fraction": None,
        "market_data_time": contract["observed_at"].isoformat(),
        "first_observed_at": (
            contract["observed_at"].isoformat()
        ),
        "mark_source": "ADMITTED_INVENTORY_UNEVALUATED",
        "quality_flags": ["NOT_DETECTOR_EVALUATED"],
        "asset_type": _asset_type(str(contract["underlyer"])),
        "batch_id": str(dataset_id),
        "matrix_id": str(dataset_id),
        "display_mark": "0",
        "time_to_expiration_years": None,
        "risk_free_rate": None,
        "dividend_yield": None,
        "model_version": None,
        "valuation_policy_version": None,
        "valuation_policy_sha256": None,
    }
    if fact is None:
        return row
    # A contract no detector evaluated still has stored facts. Placeholders read as a $0
    # price, and the reference row's own time read as a stale source (G71).
    strike = Decimal(str(contract["strike"]))
    volume = int(fact["day_volume"])
    open_interest = fact.get("open_interest")
    row.update({
        "strike": format(strike.normalize(), "f"),
        "model_mark": fact.get("mark"),
        "mark": fact.get("mark"),
        "display_mark": fact.get("mark"),
        "bid": fact.get("bid"),
        "ask": fact.get("ask"),
        "mark_market_data_time": fact.get("quoted_at") or cutoff.isoformat(),
        "mark_source": (
            "QUOTE_MIDPOINT" if fact.get("mark") is not None else "UNAVAILABLE"
        ),
        "day_volume": volume,
        "open_interest": open_interest,
        "volume_open_interest_ratio": (
            None if not open_interest else volume / int(open_interest)
        ),
        "market_data_time": cutoff.isoformat(),
        "first_observed_at": cutoff.isoformat(),
        "volume_baseline": str(fact["baseline_kind"]),
    })
    if fact["baseline_kind"] == "INCOMPLETE":
        row["quality_flags"] = [*row["quality_flags"], "VOLUME_INCOMPLETE"]
    if fact.get("greeks_reason"):
        row["quality_flags"] = [*row["quality_flags"], f"GREEKS_{fact['greeks_reason']}"]
    for key in (
        "local_iv",
        "local_delta",
        "local_gamma",
        "local_theta_per_day",
        "local_vega_per_vol_point",
        "local_rho_per_rate_point",
        "time_to_expiration_years",
        "risk_free_rate",
        "dividend_yield",
        "model_version",
        "iv_converged",
        "iv_solver",
        "iv_iteration_count",
        "iv_price_error",
        "iv_failure_reason",
        "exercise_style",
        "shares_per_contract",
        "spot_market_data_time",
    ):
        if fact.get(key) is not None:
            row[key] = fact[key]
    if fact.get("local_delta") is not None:
        row["absolute_delta"] = abs(fact["local_delta"])
    mark = None if fact.get("mark") is None else Decimal(str(fact["mark"]))
    if mark is not None:
        row["midpoint"] = str(mark)
        row["single_contract_breakeven"] = str(
            strike + mark if row["contract_type"] == "CALL" else strike - mark
        )
    if fact.get("spot"):
        spot = Decimal(str(fact["spot"]))
        is_call = row["contract_type"] == "CALL"
        row["spot"] = str(spot)
        row["otm_fraction"] = str(
            (strike - spot) / spot if is_call else (spot - strike) / spot
        )
        intrinsic = max(spot - strike if is_call else strike - spot, Decimal(0))
        row["intrinsic_value"] = str(intrinsic)
        if mark is not None:
            row["extrinsic_value"] = str(mark - intrinsic)
    return row


def _known_sum(rows, key):
    values = [row[key] for row in rows]
    if any(value is None for value in values):
        return None
    return sum(values)

def _flow_response(
    *,
    underlyer: str,
    underlyers: tuple[str, ...],
    evaluations,
    dataset_id: UUID,
    flow_events: tuple[Mapping[str, object], ...],
    flow_event_detail: tuple[Mapping[str, object], ...],
    cutoff: datetime,
    policy_sha256: str,
    configuration_sha256: str,
    session_date: date,
    contract_facts: tuple[Mapping[str, object], ...] = (),
) -> dict[str, object]:
    event_rows, event_times, event_counts = _flow_event_contract_rows(
        flow_events,
        cutoff,
    )
    rows_by_underlyer: dict[str, list[dict[str, object]]] = {
        symbol: list(event_rows.get(symbol, ()))
        for symbol in underlyers
    }
    observed: dict[str, list[datetime]] = {
        symbol: list(event_times.get(symbol, ()))
        for symbol in underlyers
    }
    matrix_ids: dict[str, set[str]] = {
        symbol: set() for symbol in underlyers
    }
    for evaluation in evaluations:
        observed[evaluation.underlyer].append(evaluation.observed_at)
        if evaluation.package is not None:
            matrix_ids[evaluation.underlyer].add(
                str(evaluation.package.matrix_id)
            )
        for leg in _evaluation_legs(evaluation):
            projected = _flow_contract_row(leg, cutoff)
            existing = next((
                row
                for row in rows_by_underlyer[evaluation.underlyer]
                if row["contract_id"] == projected["contract_id"]
            ), None)
            if existing is None:
                rows_by_underlyer[evaluation.underlyer].append(projected)
            else:
                existing.update({
                    key: value
                    for key, value in projected.items()
                    if value is not None
                    and not (
                        key in {"day_volume", "premium_activity"}
                        and not value
                    )
                })
    _apply_contract_facts(rows_by_underlyer, contract_facts, cutoff)
    summaries = []
    for symbol in underlyers:
        contracts = {
            row["contract_id"]: row
            for row in rows_by_underlyer[symbol]
        }
        rows = tuple(contracts.values())
        call_rows = tuple(
            row for row in rows if row["contract_type"] == "CALL"
        )
        put_rows = tuple(
            row for row in rows if row["contract_type"] == "PUT"
        )
        call_volume = sum(row["day_volume"] for row in call_rows)
        put_volume = sum(row["day_volume"] for row in put_rows)
        call_oi = _known_sum(call_rows, "open_interest")
        put_oi = _known_sum(put_rows, "open_interest")
        call_premium = sum(
            Decimal(row["premium_activity"] or "0")
            for row in call_rows
        )
        put_premium = sum(
            Decimal(row["premium_activity"] or "0")
            for row in put_rows
        )
        source_times = observed[symbol]
        summaries.append({
            "underlying": symbol,
            "asset_type": _asset_type(symbol),
            "batch_id": str(dataset_id),
            "matrix_id": (
                sorted(matrix_ids[symbol])[0]
                if matrix_ids[symbol]
                else str(dataset_id)
            ),
            "scheduled_cycle": cutoff.isoformat(),
            "market_data_time": (
                max(source_times).isoformat()
                if source_times
                else cutoff.isoformat()
            ),
            "first_observed_at": (
                min(source_times).isoformat()
                if source_times
                else cutoff.isoformat()
            ),
            "received_row_count": (
                event_counts.get(symbol, len(rows))
            ),
            "retained_row_count": len(rows),
            "retention_fraction": 1,
            "model_version": "advanced-options-v2",
            "spot": rows[0]["spot"] if rows else "0",
            "contract_count": len(rows),
            "expiration_count": len({
                row["expiration_date"] for row in rows
            }),
            "strike_count": len({row["strike"] for row in rows}),
            "call_contract_count": len(call_rows),
            "put_contract_count": len(put_rows),
            "call_volume": call_volume,
            "put_volume": put_volume,
            "total_volume": call_volume + put_volume,
            "call_open_interest": call_oi,
            "put_open_interest": put_oi,
            "total_open_interest": (
                None
                if call_oi is None or put_oi is None
                else call_oi + put_oi
            ),
            "call_premium_activity": str(call_premium),
            "put_premium_activity": str(put_premium),
            "total_premium_activity": str(call_premium + put_premium),
            "premium_activity_contract_count": sum(
                row["premium_activity"] is not None for row in rows
            ),
            "put_call_volume_ratio": (
                None if call_volume == 0 else put_volume / call_volume
            ),
            "put_call_open_interest_ratio": (
                None
                if call_oi in {None, 0} or put_oi is None
                else put_oi / call_oi
            ),
            "open_interest_change": None,
        })
    selected_rows = tuple({
        row["contract_id"]: row
        for row in rows_by_underlyer[underlyer]
    }.values())
    expiration_groups: dict[str, list[dict[str, object]]] = {}
    strike_groups: dict[tuple[str, str], list[dict[str, object]]] = {}
    for row in selected_rows:
        expiration_groups.setdefault(
            row["expiration_date"], []
        ).append(row)
        strike_groups.setdefault(
            (row["expiration_date"], row["strike"]), []
        ).append(row)
    expirations = []
    for expiration, rows in sorted(expiration_groups.items()):
        calls = tuple(
            row for row in rows if row["contract_type"] == "CALL"
        )
        puts = tuple(
            row for row in rows if row["contract_type"] == "PUT"
        )
        expirations.append({
            "expiration_date": expiration,
            "calendar_dte": rows[0]["calendar_dte"],
            "contract_count": len(rows),
            "call_volume": sum(row["day_volume"] for row in calls),
            "put_volume": sum(row["day_volume"] for row in puts),
            "call_open_interest": _known_sum(
                calls,
                "open_interest",
            ),
            "put_open_interest": _known_sum(
                puts,
                "open_interest",
            ),
            "call_premium_activity": str(sum(
                Decimal(row["premium_activity"] or "0")
                for row in calls
            )),
            "put_premium_activity": str(sum(
                Decimal(row["premium_activity"] or "0")
                for row in puts
            )),
        })
    strikes = []
    for (expiration, strike), rows in sorted(strike_groups.items()):
        calls = tuple(
            row for row in rows if row["contract_type"] == "CALL"
        )
        puts = tuple(
            row for row in rows if row["contract_type"] == "PUT"
        )
        strikes.append({
            "expiration_date": expiration,
            "strike": strike,
            "contract_count": len(rows),
            "call_volume": sum(row["day_volume"] for row in calls),
            "put_volume": sum(row["day_volume"] for row in puts),
            "call_open_interest": _known_sum(
                calls,
                "open_interest",
            ),
            "put_open_interest": _known_sum(
                puts,
                "open_interest",
            ),
        })
    selected_summary = next(
        row for row in summaries if row["underlying"] == underlyer
    )
    return {
        "available": True,
        "reason": None,
        "data_tier": "REAL-TIME ADVANCED RESEARCH DATA",
        "generated_at": cutoff.isoformat(),
        "as_of": cutoff.isoformat(),
        "observed_at": selected_summary["first_observed_at"],
        "policy_sha256": policy_sha256,
        "model_version": "advanced-options-v2",
        "data": {
            "serving_mode": "CURRENT_POLICY",
            "active_policy_sha256": policy_sha256,
            "active_configuration_sha256": configuration_sha256,
            "underlyers": summaries,
            "selected": underlyer,
            "session_date": session_date.isoformat(),
            "selected_summary": selected_summary,
            "expirations": expirations,
            "strikes": strikes,
            "top_contracts": sorted(
                selected_rows,
                key=lambda row: (
                    -Decimal(row["premium_activity"] or "0"),
                    row["contract_id"],
                ),
            )[:25],
            "event_detail_page": {
                "offset": 0,
                "limit": ADVANCED_OPTIONS_PAGE_FLOW_EVENT_DETAIL_LIMIT,
                "total": event_counts.get(underlyer, 0),
                "has_more": (
                    event_counts.get(underlyer, 0)
                    > sum(
                        str(row["underlyer"]) == underlyer
                        for row in flow_event_detail
                    )
                ),
                "rows": [
                    {
                        "event_id": str(row["event_id"]),
                        "event_time": _utc(
                            row["event_time"],
                            "flow event detail time",
                        ).isoformat(),
                        "contract_ticker": str(
                            row["contract_ticker"]
                        ),
                        "contract_id": int(row["contract_id"]),
                        "price": str(row["price"]),
                        "size": int(row["size"]),
                        "premium": str(row["premium"]),
                        "prior_open_interest": (
                            None
                            if row["prior_open_interest"] is None
                            else int(row["prior_open_interest"])
                        ),
                    }
                    for row in flow_event_detail
                    if str(row["underlyer"]) == underlyer
                ],
            },
            "directional_flow_available": False,
            "quote_liquidity": "NOT_AVAILABLE",
            "trade_tape_scope": (
                "EXCLUDED_FROM_TOTALS_WATCHLIST_BIASED"
            ),
            "definitions": {
                "source": (
                    "Canonical Advanced detector/package evidence sealed "
                    "during OPTIONS_PROJECTION."
                )
            },
        },
    }


# --- G106 D5 F0DTE BEGIN: an F0DTE alert rides the O1 lane (the cycle's detector set is fixed by the control plane)
# and is told apart by its payload contract; on the alert it is detector F0DTE, category ZERO_DTE_INTRADAY.
_F0DTE_EVALUATION_CONTRACT = "f0dte-evaluation-v1"
_F0DTE_DETECTOR_ID = "F0DTE"
# The page's evaluation filter: a detector id that is not a cycle lane, and the lane its evaluations ride (r138).
_EVALUATION_LANE = {_F0DTE_DETECTOR_ID: "O1"}


def _f0dte_payload(evaluation) -> Mapping | None:
    payload = getattr(evaluation, "payload", None)
    if isinstance(payload, Mapping) and payload.get("contract") == _F0DTE_EVALUATION_CONTRACT:
        return payload
    return None


def _evaluation_detector_id(evaluation) -> str:
    """The detector id an alert shows: F0DTE for an F0DTE alert, else the evaluation's lane."""
    return _F0DTE_DETECTOR_ID if _f0dte_payload(evaluation) is not None else evaluation.detector.value


def _f0dte_session_variant(evaluation) -> str:
    """One session alert per F0DTE trigger (a repeat on a contract after the block is its own alert): its window."""
    try:
        at = datetime.fromisoformat(str(evaluation.payload["cutoff"]))
    except (KeyError, TypeError, ValueError):
        at = evaluation.observed_at
    return f"F0DTE:{at.astimezone(timezone.utc):%H%M}"
# --- G106 D5 F0DTE END


def _alert_evaluation_row(evaluation, cutoff: datetime):
    direction = evaluation.payload.get("direction")
    if direction not in (-1, 1):
        decision = evaluation.payload.get("decision")
        if isinstance(decision, Mapping):
            direction = decision.get("direction")
    if direction not in (-1, 1):
        direction = None
    detector = _evaluation_detector_id(evaluation)  # G106 D5: F0DTE alerts carry their own id
    f0dte = _f0dte_payload(evaluation)
    return {
        "evaluation_id": str(evaluation.evaluation_id),
        "candidate_id": (
            str(evaluation.package.candidate_id)
            if evaluation.package is not None
            else None
        ),
        "run_id": str(evaluation.dataset_id),
        "scheduled_cycle": cutoff.isoformat(),
        "detector_id": detector,
        "origin": (
            "OPTIONS_FIRST"
            if evaluation.detector in {
                DetectorFamily.O1,
                DetectorFamily.O2,
                DetectorFamily.O3,
            }
            else "STOCK_FIRST"
        ),
        "underlyer": evaluation.underlyer,
        "direction": direction,
        "category": str(f0dte.get("category")) if f0dte is not None else detector,
        "strategy_name": str(f0dte.get("structure_type")) if f0dte is not None else detector,
        "candidate_rank": None,
        "selection_status": evaluation.selection_status,
        "selection_reason": evaluation.selection_status,
        "plan_sha256": None,
        "selected_at": evaluation.observed_at.isoformat(),
        "entry_deadline": (
            evaluation.package.exit_deadline.isoformat()
            if evaluation.package is not None
            and evaluation.package.exit_deadline is not None
            else None
        ),
        "exit_deadline": (
            evaluation.package.exit_deadline.isoformat()
            if evaluation.package is not None
            and evaluation.package.exit_deadline is not None
            else None
        ),
        "entry_limit": (
            str(evaluation.package.entry_net_premium)
            if evaluation.package is not None
            else None
        ),
        "outcome_status": "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES",
        "net_return": None,
        "event_horizon_status": None,
        "shared_model_exposure": False,
        "observation": (
            None
            if evaluation.package is not None
            and evaluation.detector in {
                DetectorFamily.OS1,
                DetectorFamily.OS2,
            }
            else _json_value(evaluation.payload)
        ),
    }


def _sealed_current_mark(
    mark: Mapping[str, object] | None,
    *,
    package,
    cutoff: datetime,
):
    if mark is None:
        return {
            "status": "UNAVAILABLE",
            "reason": "CURRENT_MARK_NOT_SEALED_IN_PAGE_ARTIFACT",
            "market_time": None,
            "observed_time": None,
            "age_seconds": None,
            "signed_package_mark": None,
            "package_price": None,
            "gross_pnl": None,
            "price_return": None,
            "estimated_cost": None,
            "net_pnl": None,
            "net_return": None,
            "basis": "PERSISTED_EVIDENCE_ONLY",
            "price_return_basis": "UNAVAILABLE",
            "net_return_basis": "UNAVAILABLE",
            "slippage": "UNAVAILABLE",
            "execution_permission": False,
        }
    market_value = mark["market_time"]
    observed_value = mark["observed_time"]
    market_time = _utc(
        (
            datetime.fromisoformat(market_value)
            if isinstance(market_value, str)
            else market_value
        ),
        "mark market_time",
    )
    observed_time = _utc(
        (
            datetime.fromisoformat(observed_value)
            if isinstance(observed_value, str)
            else observed_value
        ),
        "mark observed_time",
    )
    gross_pnl = Decimal(str(mark["gross_pnl"]))
    capital_at_risk = Decimal(str(mark["capital_at_risk"]))
    return {
        "status": "FRESH",
        "reason": None,
        "market_time": market_time.isoformat(),
        "observed_time": observed_time.isoformat(),
        "oldest_leg_market_time": market_time.isoformat(),
        "age_seconds": max(
            0,
            int((cutoff - observed_time).total_seconds()),
        ),
        "signed_package_mark": str(mark["exit_net_premium"]),
        "package_price": str(abs(Decimal(str(
            mark["exit_net_premium"]
        )))),
        "gross_pnl": str(gross_pnl),
        "price_return": str(gross_pnl / capital_at_risk),
        "estimated_cost": str(mark["estimated_cost"]),
        "net_pnl": str(mark["net_pnl"]),
        "net_return": str(mark["net_return"]),
        "basis": str(mark["availability_flag"]),
        "price_return_basis": "GROSS_PNL_OVER_CAPITAL_AT_RISK",
        "net_return_basis": "PERSISTED_PACKAGE_MARK",
        "valuation_policy_sha256": str(
            mark["valuation_policy_sha256"]
        ),
        "source_snapshot_ids": list(
            mark.get("source_snapshot_ids") or ()
        ),
        "after_exit_deadline": (
            package.exit_deadline is not None
            and market_time > package.exit_deadline
        ),
        "slippage": "UNAVAILABLE",
        "execution_permission": False,
    }


def _session_alert_contract(evaluation):
    """The contract a v1 single-contract package alerts on; None for stored multi-leg packages (one row each)."""
    from .advanced_options_native_loader import is_options_alert_v1_package

    package = evaluation.package
    if package is None:
        return None
    # Nov 10: v1 legs now carry the session valuation policy, so v1 is recognised by its candidate identity.
    if is_options_alert_v1_package(package):
        return package.legs[0].contract_id
    return None


def _session_alert_key(evaluation):
    """(contract id, variant) of a session alert: v1 single contract -> (contract, "") as before; G106 AL2 O1 debit
    vertical -> (long leg contract, "O1_DEBIT_VERTICAL:<short contract>"), a session alert of its own so a single
    contract and a vertical on one contract never share a row (their marks differ). None: one row per evaluation."""
    f0dte = _f0dte_payload(evaluation)
    if f0dte is not None and evaluation.package is not None:  # G106 D5: one session alert per F0DTE trigger
        return evaluation.package.legs[0].contract_id, _f0dte_session_variant(evaluation)
    contract_id = _session_alert_contract(evaluation)
    if contract_id is not None:
        return contract_id, ""
    package = evaluation.package
    if package is not None and _o1_debit_vertical_fields(package):
        return package.legs[0].contract_id, f"O1_DEBIT_VERTICAL:{package.legs[1].contract_id}"
    return None


def _o1_debit_vertical_fields(package) -> dict | None:
    """Structure, direction and payoff of an O1 debit vertical (leg 0 BUY long, leg 1 SELL short); None otherwise.
    Money is per package (x multiplier), as the package's premium and capital at risk."""
    from .advanced_options_o1_debit_vertical import debit_vertical_structure

    structure = debit_vertical_structure(package)
    if structure is None:
        return None
    long, short = package.legs[0], package.legs[1]
    width = abs(short.strike - long.strike)
    debit = long.entry_mark - short.entry_mark
    if debit <= 0:
        return None
    multiplier = Decimal(long.multiplier)
    call = long.contract_type.value == "CALL"
    return {
        "structure_type": structure[0],
        "direction": structure[1],
        "maximum_profit": str((width - debit) * multiplier),
        "return_on_risk": float((width - debit) / debit),
        "breakevens": [str(long.strike + debit if call else long.strike - debit)],
    }


def _one_alert_per_contract(pairs):
    """Options alerts v1 grouping (user, Nov 6): one alert per contract and detector in a window.

    A busy contract trades many times and each large trade is its own detection (Nov 6: 24 NVDA 192.5C trades), which
    listed one near-identical alert per trade. For v1 single-contract packages the earliest detection in the window is
    the alert; later ones on the same contract add to its hit count and last-seen time. Rows from stored packages keep
    one row per evaluation, as before."""
    groups: dict[tuple[str, str], list] = {}
    for evaluation, row in pairs:
        alert_key = _session_alert_key(evaluation)
        if alert_key is not None:
            contract_id, variant = alert_key
            key = (str(row["detector_id"]), f"contract:{contract_id}" + (f":{variant}" if variant else ""))
        else:
            key = (str(row["detector_id"]), f"evaluation:{row['evaluation_id']}")
        groups.setdefault(key, []).append((evaluation, row))
    rows = []
    for members in groups.values():
        members.sort(key=lambda pair: (pair[0].observed_at, str(pair[1]["evaluation_id"])))
        first = members[0][1]
        if len(members) > 1:
            first["hit_count"] = len(members)
            first["repeat_count"] = len(members) - 1
            first["last_seen_at"] = max(pair[0].observed_at for pair in members).isoformat()
        rows.append(first)
    return rows


def _legs_direction(legs) -> int | None:
    """R30 (Nov 10): the direction a package expresses, from its legs: a long call or a short put is +1, a long put or
    a short call is -1, legs add by ratio. O1 records no direction of its own (it observes activity), and the alert row
    defaulted to +1, so a bought put read Bullish. None when the legs cancel or are unreadable."""
    total = 0
    for leg in legs or ():
        if isinstance(leg, Mapping):
            side, kind, ratio = leg.get("side"), leg.get("contract_type"), leg.get("ratio", 1)
        else:
            side = getattr(getattr(leg, "side", None), "value", None)
            kind = getattr(getattr(leg, "contract_type", None), "value", None)
            ratio = getattr(leg, "ratio", 1)
        if side not in ("BUY", "SELL") or kind not in ("CALL", "PUT"):
            return None
        try:
            weight = int(ratio)
        except (TypeError, ValueError):
            return None
        total += (1 if side == "BUY" else -1) * (1 if kind == "CALL" else -1) * weight
    return 1 if total > 0 else -1 if total < 0 else None


def _contract_side_key(row):
    """R46: the alert's contract(s) and side: its package legs (contract, side, ratio) and direction."""
    package = row.get("original_package") if isinstance(row.get("original_package"), Mapping) else None
    legs = (package or {}).get("legs") or ()
    if legs:
        contracts = tuple(sorted(
            (str(leg.get("contract_id")), str(leg.get("side")), int(leg.get("ratio") or 1)) for leg in legs))
    elif row.get("contract_id") is not None:
        contracts = ((str(row["contract_id"]), "", 1),)
    else:
        return None
    return (row.get("underlyer"), contracts, row.get("direction"))


def _grouped_by_contract_and_side(rows):
    """R46 (Nov 11, user): one row per contract and side for the session. The first trigger is the alert; a later
    detector on the same contract and side is added to it as a confirmation (its own trigger time and price kept),
    and its hits count on the alert. The caller's rows are copies."""
    ordered = sorted(rows, key=lambda row: (str(row.get("triggered_at") or "~"), str(row["evaluation_id"])))
    groups, result = {}, []
    for row in ordered:
        key = _contract_side_key(row)
        primary = groups.get(key) if key is not None else None
        if primary is None:
            if key is not None:
                groups[key] = row
                row["detectors"] = [row.get("detector_id")]
                row["confirmations"] = []
            result.append(row)
            continue
        package = row.get("original_package") if isinstance(row.get("original_package"), Mapping) else {}
        primary["confirmations"].append(dict(
            detector_id=row.get("detector_id"), candidate_id=row.get("candidate_id"),
            session_alert_id=row.get("session_alert_id"), evaluation_id=row.get("evaluation_id"),
            triggered_at=row.get("triggered_at"), entry_limit=row.get("entry_limit"),
            net_premium=package.get("net_premium"), hit_count=int(row.get("hit_count") or 1),
        ))
        if row.get("detector_id") not in primary["detectors"]:
            primary["detectors"].append(row.get("detector_id"))
        primary["hit_count"] = int(primary.get("hit_count") or 1) + int(row.get("hit_count") or 1)
        primary["repeat_count"] = primary["hit_count"] - 1
        primary["evaluation_ids"] = [
            *(primary.get("evaluation_ids") or (primary["evaluation_id"],)),
            *(row.get("evaluation_ids") or (row["evaluation_id"],)),
        ]
        seen = [str(value) for value in (primary.get("last_seen_at"), row.get("last_seen_at"), row.get("triggered_at"))
                if value]
        if seen:
            primary["last_seen_at"] = max(seen)
    return result


def _in_latest_run(row, latest_ids, latest_run_id):
    """R45: the alert was triggered or hit in the latest run."""
    ids = {str(value) for value in (row.get("evaluation_ids") or (row["evaluation_id"],))}
    return bool(ids & latest_ids) or (latest_run_id is not None and row.get("run_id") == latest_run_id)


def _first_in_latest_run(row, latest_ids, latest_run_id):
    """R45: the alert was first triggered in the latest run (a window row without a session alert counts)."""
    if row.get("run_id") is not None and latest_run_id is not None:
        return row["run_id"] == latest_run_id
    ids = row.get("evaluation_ids") or (row["evaluation_id"],)
    return str(ids[0]) in latest_ids


def _with_package_direction(row):
    """An O1 row's direction from its package (see `_legs_direction`), for rows stored before R30."""
    if row.get("detector_id") == "O1":
        legs = ((row.get("original_package") or {}).get("legs")) if isinstance(row.get("original_package"), Mapping) else None
        direction = _legs_direction(legs) if legs else None
        if direction is not None:
            row["direction"] = direction
    return row


def _alert_run_row(
    evaluation,
    cutoff: datetime,
    current_marks: Mapping[str, Mapping[str, object]],
):
    row = _alert_evaluation_row(evaluation, cutoff)
    package = evaluation.package
    if package is None:
        return None
    persisted_mark = current_marks.get(str(package.candidate_id))
    if persisted_mark and persisted_mark.get("publication_hold_reasons"):
        return None
    f0dte = _f0dte_payload(evaluation)  # G106 D5: the F0DTE management policy and entry limit
    direction = row["direction"]
    vertical = _o1_debit_vertical_fields(package)
    if direction not in (-1, 1):
        # G106 AL2: a debit vertical's legs cancel by count (BUY + SELL of one type); its direction is its BUY leg's.
        direction = vertical["direction"] if vertical else (_legs_direction(package.legs) or 1)
    return {
        "evaluation_id": row["evaluation_id"],
        "candidate_id": row["candidate_id"],
        "matrix_id": str(package.matrix_id),
        "run_id": row["run_id"],
        "scheduled_cycle": row["scheduled_cycle"],
        "triggered_at": evaluation.observed_at.isoformat(),
        "detector_id": row["detector_id"],
        "origin": row["origin"],
        "underlyer": row["underlyer"],
        "direction": direction,
        "category": row["category"],
        "strategy_name": row["strategy_name"],
        "candidate_rank": row["candidate_rank"],
        "first_selected_at": evaluation.observed_at.isoformat(),
        "hit_count": 1,
        "repeat_count": 0,
        "confirmation_timeframes": [],
        "last_seen_at": evaluation.observed_at.isoformat(),
        "plan_sha256": None,
        "management_status": (
            str(current_marks[str(package.candidate_id)][
                "management_status"
            ])
            if str(package.candidate_id) in current_marks
            and current_marks[str(package.candidate_id)][
                "management_status"
            ] is not None
            else "UNAVAILABLE"
        ),
        # G106 D5: an F0DTE alert's limit is the ask at detection per package (a positive maximum debit, the basis
        # the portal's plan cells read with its management policy); others as before.
        "entry_limit": (
            str(f0dte["entry_limit_per_package"]) if f0dte is not None and f0dte.get("entry_limit_per_package")
            else str(package.entry_net_premium)
        ),
        "entry_deadline": row["entry_deadline"],
        "exit_deadline": row["exit_deadline"],
        "management_policy": (
            dict(f0dte["management_policy"]) if f0dte is not None and isinstance(f0dte.get("management_policy"), Mapping)
            else {}
        ),
        "event_horizon_status": None,
        "original_package": {
            "status": "AVAILABLE",
            "basis": "ORIGINAL_CANDIDATE_SNAPSHOTS",
            "structure_type": (
                vertical["structure_type"] if vertical
                else str(f0dte["structure_type"]) if f0dte is not None and f0dte.get("structure_type") else None
            ),
            "expiration_date": (
                max(leg.expiration_date for leg in package.legs).isoformat()
            ),
            "calendar_dte": 0 if f0dte is not None else None,
            "net_premium": str(package.entry_net_premium),
            "capital_at_risk": str(package.capital_at_risk),
            "maximum_loss": str(package.capital_at_risk),
            "maximum_profit": vertical["maximum_profit"] if vertical else None,
            "breakevens": vertical["breakevens"] if vertical else [],
            "market_data_time": package.entry_market_time.isoformat(),
            "observed_time": evaluation.observed_at.isoformat(),
            "legs": [
                {
                    "leg_index": leg.leg_index,
                    "contract_id": leg.contract_id,
                    "contract_ticker": leg.contract_ticker,
                    "side": leg.side.value,
                    "ratio": leg.ratio,
                    "multiplier": leg.multiplier,
                    "expiration_date": leg.expiration_date.isoformat(),
                    "strike": str(leg.strike),
                    "contract_type": leg.contract_type.value,
                    "model_mark": str(leg.entry_mark),
                    "local_iv": None,
                    "local_delta": None,
                    "local_gamma": None,
                    "source_market_time": (
                        leg.entry_market_time.isoformat()
                    ),
                    "mark_source": "ADVANCED_CANONICAL_PACKAGE",
                    "quality_flags": [],
                    "quote_bid": None,
                    "quote_ask": None,
                    "quote_midpoint": None,
                    "quote_spread_midpoint": None,
                }
                for leg in package.legs
            ],
        },
        "current_mark": _sealed_current_mark(
            current_marks.get(str(package.candidate_id)),
            package=package,
            cutoff=cutoff,
        ),
        "observation": _json_value(evaluation.payload),
        "outcome_status": "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES",
        "net_return": None,
        "fill": None,
    }


def _candidate_detail(evaluation, policy_sha256: str):
    package = evaluation.package
    if package is None:
        return None
    legs = [
        {
            "leg_index": leg.leg_index,
            "contract_id": leg.contract_id,
            "contract_ticker": leg.contract_ticker,
            "side": leg.side.value,
            "ratio": leg.ratio,
            "multiplier": leg.multiplier,
            "expiration_date": leg.expiration_date.isoformat(),
            "strike": str(leg.strike),
            "contract_type": leg.contract_type.value,
            "model_mark": str(leg.entry_mark),
            "local_iv": None,
            "local_delta": None,
            "local_gamma": None,
            "source_market_time": leg.entry_market_time.isoformat(),
            "mark_source": "ADVANCED_CANONICAL_PACKAGE",
            "quality_flags": [],
            "quote_bid": None,
            "quote_ask": None,
            "quote_midpoint": None,
            "quote_spread_midpoint": None,
            "valuation_policy_sha256": (
                leg.valuation_policy_sha256
            ),
        }
        for leg in package.legs
    ]
    expiration = max(leg.expiration_date for leg in package.legs)
    candidate_kind = (
        "SINGLE_CONTRACT"
        if len(package.legs) == 1
        else "MULTI_LEG"
    )
    candidate_id = str(package.candidate_id)
    # G106 AL2: an O1 debit vertical names its structure and payoff; every other package reads as before.
    vertical = _o1_debit_vertical_fields(package)
    # The source contract stays leg 0 for every package (O3's is its short anchor); a debit vertical's leg 0 is its
    # BUY leg, the O1 event's contract.
    bought = package.legs[0]
    f0dte = _f0dte_payload(evaluation)  # G106 D5: an F0DTE alert names itself, its structure and management
    detector_id = _evaluation_detector_id(evaluation)
    return {
        "candidate": {
            "candidate_id": candidate_id,
            "candidate_identity": package.candidate_identity_sha256,
            "candidate_identity_sha256": (
                package.candidate_identity_sha256
            ),
            "matrix_id": str(package.matrix_id),
            "strategy_name": detector_id,
            "strategy_version": "advanced-options-v2",
            "display_name": (
                f"{detector_id} {evaluation.underlyer}"
            ),
            "underlying": evaluation.underlyer,
            "candidate_kind": candidate_kind,
            "strategy_archetype": detector_id,
            "persona_tags": [],
            "structure_type": (
                vertical["structure_type"] if vertical
                else str(f0dte["structure_type"]) if f0dte is not None and f0dte.get("structure_type")
                else "ADVANCED_CANONICAL_PACKAGE"
            ),
            "structure_risk_class": "PREMIUM_AT_RISK_DEBIT" if vertical else "DEFINED_RISK",
            "expiration_date": expiration.isoformat(),
            "candidate_rank": 1,
            "status": "SELECTED",
            "primary_metric_name": None,
            "primary_metric_value": None,
            "rank_components": {},
            "primary_evidence": _json_value(evaluation.payload),
            "net_premium": str(package.entry_net_premium),
            "collateral_required": str(package.capital_at_risk),
            "capital_at_risk": str(package.capital_at_risk),
            "maximum_profit": vertical["maximum_profit"] if vertical else None,
            "maximum_loss": str(package.capital_at_risk),
            "return_on_collateral": None,
            "return_on_risk": vertical["return_on_risk"] if vertical else None,
            "breakevens": vertical["breakevens"] if vertical else [],
            "execution_eligibility": None,
            "reason_codes": [],
            "management_policy_version": (
                str(f0dte["management_policy"]["policy_version"])
                if f0dte is not None and isinstance(f0dte.get("management_policy"), Mapping) else None
            ),
            "management_policy": (
                dict(f0dte["management_policy"])
                if f0dte is not None and isinstance(f0dte.get("management_policy"), Mapping) else {}
            ),
            "policy_sha256": policy_sha256,
            "model_version": "advanced-options-v2",
            "market_data_time": package.entry_market_time.isoformat(),
            "observed_time": evaluation.observed_at.isoformat(),
            "valid_until": (
                package.exit_deadline.isoformat()
                if package.exit_deadline is not None
                else None
            ),
            "presentation_metadata": {},
            "source_contract_id": bought.contract_id,
            "source_contract_ticker": (
                bought.contract_ticker
            ),
            "context_status": "PERSISTED_EVIDENCE_ONLY",
            "trend_state": None,
            "earnings_blackout_state": None,
            "fed_blackout_state": None,
            "quote_spread_state": None,
            "context_reason_codes": [],
            "normalized_legs": deepcopy(legs),
            "decision_context": _json_value(evaluation.payload),
            "evidence_rank_components": {},
            "trigger_values": {},
            "evidence_quality_flags": [],
            "signal_id": str(evaluation.event_id),
            "signal_status": evaluation.selection_status,
            "signal_blocked_reasons": [],
        },
        "legs": legs,
        "scenarios": [],
        "execution_gates": [],
        "market_event_evidence": [],
        "event_coverage_evidence": [],
        "research_evidence": None,
        "quote_liquidity": "NOT_AVAILABLE",
        "execution_mode": "READ_ONLY_RESEARCH",
    }


def _run_summary(cycle, cutoff: datetime, *, unavailable=None, underlyers=()):
    """`unavailable` (G102 R106 degrade, REALTIME_V3_UNDERLYING_DEGRADE=ON only): {ticker: reason codes} of the names
    this window set aside, with the window's `underlyers`; None or empty = the summary as it is."""
    evaluations = cycle.evaluations
    selected = sum(
        row.selection_status == "SELECTED" for row in evaluations
    )
    statuses = Counter(row.selection_status for row in evaluations)
    if unavailable:
        return {
            "run_id": str(cycle.dataset_id),
            "scheduled_cycle": cutoff.isoformat(),
            "selected_at": cutoff.isoformat(),
            "published_at": cutoff.isoformat(),
            "market_time": cutoff.isoformat(),
            "observed_time": max(
                (row.observed_at for row in evaluations),
                default=cutoff,
            ).isoformat(),
            "expected_underlyings": len(set(underlyers) | set(unavailable)),
            "covered_underlyings": len(set(underlyers) - set(unavailable)),
            "coverage_status": "PARTIAL",
            "unavailable_underlyers": {
                str(name): sorted(str(code) for code in codes)
                for name, codes in sorted(unavailable.items())
            },
            "selection_counts": dict(statuses),
            "rejections": {},
            "selected": selected,
        }
    return {
        "run_id": str(cycle.dataset_id),
        "scheduled_cycle": cutoff.isoformat(),
        "selected_at": cutoff.isoformat(),
        "published_at": cutoff.isoformat(),
        "market_time": cutoff.isoformat(),
        "observed_time": max(
            (row.observed_at for row in evaluations),
            default=cutoff,
        ).isoformat(),
        "expected_underlyings": len({
            row.underlyer for row in evaluations
        }),
        "covered_underlyings": len({
            row.underlyer for row in evaluations
        }),
        "coverage_status": "COMPLETE",
        "unavailable_underlyers": {},
        "selection_counts": dict(statuses),
        "rejections": {},
        "selected": selected,
    }


def _build_advanced_options_page_payloads(
    *,
    control_plane: AdvancedOptionsControlPlanePlan,
    cycle: AdvancedOptionsCycleResult,
    generated_at: datetime,
    page_source: AdvancedOptionsPageSource,
) -> tuple[dict[str, object], ...]:
    if not isinstance(page_source, AdvancedOptionsPageSource):
        raise TypeError("Advanced Options page source is invalid")
    underlyers = control_plane.universe.option_underlyings
    if (
        not underlyers
        or {
            row.underlyer for row in cycle.evaluations
        } - set(underlyers)
    ):
        raise ValueError(
            "Advanced Options full-page evidence is incomplete"
        )
    closure = cycle.input_gate.closure
    configuration_sha256 = (
        closure.cycle_input.configuration_sha256
    )
    policy_sha256 = control_plane.manifest_policy.sha256
    published = generated_at.isoformat()
    valid_until = closure.reference_valid_until.isoformat()
    common_identity = {
        "cohort_id": str(control_plane.cohort_id),
        "provider_tier": control_plane.binding.provider_tier.value,
        "cycle_sha256": cycle.cycle_sha256,
        "dataset_id": str(cycle.dataset_id),
        "session_date": control_plane.session_date.isoformat(),
        "published_at": published,
        "valid_until": valid_until,
    }
    scope_sha256 = canonical_sha256({
        "contract": "advanced-options-page-scope-v2",
        **common_identity,
        "manifest_sha256": control_plane.manifest_sha256,
        "configuration_sha256": configuration_sha256,
        "policy_sha256": policy_sha256,
        "page_source_sha256": page_source.sha256,
        "evaluations": tuple(
            (row.evaluation_id, row.payload_sha256)
            for row in cycle.evaluations
        ),
    })
    flow = {
        "contract": OPTIONS_PAGE_CONTRACTS["FLOW"],
        "artifact_kind": "FLOW",
        **common_identity,
        "scope_sha256": scope_sha256,
        "aggregate_rows": [
            _flow_aggregate_payload(row)
            for row in page_source.flow_events
        ],
        "responses": {
            underlyer: _flow_response(
                underlyer=underlyer,
                underlyers=underlyers,
                evaluations=cycle.evaluations,
                dataset_id=cycle.dataset_id,
                flow_events=page_source.flow_events,
                flow_event_detail=page_source.flow_event_detail,
                cutoff=generated_at,
                policy_sha256=policy_sha256,
                configuration_sha256=configuration_sha256,
                session_date=control_plane.session_date,
                contract_facts=page_source.contract_facts,
            )
            for underlyer in underlyers
        },
    }
    screener_rows = []
    coverage = []
    facts_by_contract = {
        int(fact["contract_id"]): fact
        for fact in page_source.contract_facts
    }
    for underlyer in underlyers:
        source_evaluations = tuple(
            row for row in cycle.evaluations
            if row.underlyer == underlyer
        )
        evaluated = {}
        for evaluation in source_evaluations:
            for leg in _evaluation_legs(evaluation):
                row = _eligible_chain_row(
                    evaluation,
                    leg,
                    generated_at,
                )
                evaluated.setdefault(row["contract_id"], row)
        admitted = tuple(
            row
            for row in page_source.admitted_contracts
            if str(row["underlyer"]) == underlyer
        )
        members = [
            evaluated.get(int(contract["contract_id"]))
            or _admitted_chain_row(
                contract,
                dataset_id=cycle.dataset_id,
                cutoff=generated_at,
                fact=facts_by_contract.get(int(contract["contract_id"])),
            )
            for contract in admitted
        ]
        # Beside our own values on evaluated contracts too, not only the admitted ones.
        for member in members:
            fact = facts_by_contract.get(int(member["contract_id"])) or {}
            for key in PROVIDER_VALUE_FIELDS:
                if fact.get(key) is not None:
                    member[key] = fact[key]
        screener_rows.extend(members)
        evaluated_ids = set(evaluated)
        observed_ids = {
            int(row["contract_id"])
            for row in page_source.flow_events
            if str(row["underlyer"]) == underlyer
        } | evaluated_ids
        coverage.append({
            "underlying": underlyer,
            "batch_id": str(cycle.dataset_id),
            "matrix_id": (
                members[0]["matrix_id"]
                if members
                else str(cycle.dataset_id)
            ),
            "market_time": (
                max(
                    row.observed_at for row in source_evaluations
                ).isoformat()
                if source_evaluations
                else published
            ),
            "observed_time": (
                max(
                    row.observed_at for row in source_evaluations
                ).isoformat()
                if source_evaluations
                else published
            ),
            "admitted": len(admitted),
            "observed": sum(
                int(contract["contract_id"]) in observed_ids
                for contract in admitted
            ),
            "received": len(admitted),
            "retained": len(members),
            "eligible": sum(
                contract["eligibility"] == "VALIDATED_ACTIVE"
                for contract in admitted
            ),
            "evaluated": sum(
                int(contract["contract_id"]) in evaluated_ids
                for contract in admitted
            ),
        })
    screener = {
        "contract": OPTIONS_PAGE_CONTRACTS["SCREENER"],
        "artifact_kind": "SCREENER",
        **common_identity,
        "scope_sha256": scope_sha256,
        "policy_sha256": policy_sha256,
        "underlyers": list(underlyers),
        "rows": screener_rows,
        "coverage": coverage,
        "filter_values": {},
        "blocked": [],
        "session_date": control_plane.session_date.isoformat(),
    }
    current_marks = {
        str(row["candidate_id"]): row
        for row in page_source.current_marks
    }
    evaluation_rows = []
    for evaluation in cycle.evaluations:
        row = _alert_evaluation_row(evaluation, generated_at)
        candidate_id = row.get("candidate_id")
        holds = (
            ()
            if candidate_id is None
            else tuple(
                current_marks.get(candidate_id, {}).get(
                    "publication_hold_reasons",
                    (),
                )
            )
        )
        if holds:
            row["publication_hold_reasons"] = list(holds)
        evaluation_rows.append(row)
    run_rows = _one_alert_per_contract([
        (row, stored)
        for row in cycle.evaluations
        if (
            stored := _alert_run_row(
                row,
                generated_at,
                current_marks,
            )
        ) is not None
    ])
    # G106 item 5 (Nov 23): REALTIME_V3_ALERT_LEG_MARKET_DATA (OFF = returns at once: the rows as before). ON: each leg of
    # this window's alert rows gets its contract's day volume (complete baseline) and prior open interest from this
    # window's contract facts (already loaded, no read); the package and its hashes are not touched. Never raises.
    from .advanced_options_alert_leg_market_data import apply_alert_leg_market_data

    apply_alert_leg_market_data(run_rows, facts_by_contract, cutoff=generated_at)
    # G102 R106 degrade (REALTIME_V3_UNDERLYING_DEGRADE=ON only): the names this window's checks set aside, noted by the
    # window's attempt before its stages ({} for every other window: the summary as it is).
    from .advanced_options_underlying_degrade import window_unavailable_underlyers

    unavailable_underlyers = window_unavailable_underlyers(control_plane.cohort_id, generated_at)
    run = (
        _run_summary(cycle, generated_at, unavailable=unavailable_underlyers, underlyers=underlyers)
        if unavailable_underlyers
        else _run_summary(cycle, generated_at)
    )
    alerts = {
        "contract": OPTIONS_PAGE_CONTRACTS["ALERTS"],
        "artifact_kind": "ALERTS",
        **common_identity,
        "scope_sha256": scope_sha256,
        "policy_sha256": policy_sha256,
        "underlyers": list(underlyers),
        "session_date": control_plane.session_date.isoformat(),
        "run": run,
        "evaluation_rows": evaluation_rows,
        "alert_rows": run_rows,
        "lanes": [
            {
                "detector": row.detector.value,
                "state": row.state.value,
                "reason_codes": list(row.reason_codes),
                "outcome_sha256": row.outcome_sha256,
            }
            for row in cycle.outcomes
        ],
        "candidate_details": {
            str(row.package.candidate_id): detail
            for row in cycle.evaluations
            if row.package is not None
            if (
                detail := _candidate_detail(
                    row,
                    policy_sha256,
                )
            ) is not None
        },
        "production_authorized": False,
        "delivery_authorized": False,
        "execution_authorized": False,
    }
    return flow, screener, alerts


class AdvancedOptionsFlowPagePublication:
    def __init__(self, payload: Mapping[str, object]):
        self._payload = payload
        self.provider_tier = ProviderTier(
            str(payload["provider_tier"])
        )
        self.scope_sha256 = str(payload["scope_sha256"])

    def read(
        self,
        *,
        underlyer: str | None,
        cohort_id: UUID,
        provider_tier: ProviderTier,
        scope_sha256: str,
    ) -> dict[str, object]:
        _validate_page_identity(
            self._payload,
            cohort_id=cohort_id,
            provider_tier=provider_tier,
            scope_sha256=scope_sha256,
        )
        responses = self._payload["responses"]
        result = (
            next(iter(responses.values()), None)
            if underlyer is None
            else responses.get(underlyer)
        )
        if result is None:
            raise AdvancedOptionsPageUnavailable(
                "Requested Flow scope is outside the Advanced release"
            )
        return deepcopy(result)


UNDERLYING_CONTEXT_FIELDS = ("iv_rank", "iv_percentile")


def _underlying_context_fields(row, context) -> dict[str, object]:
    """Dec 6: the underlying-level values one contract row carries (`underlying_context`: underlying -> values)."""
    values = context.get(str(row.get("underlying"))) if isinstance(context, Mapping) else None
    if not values:
        return {**{name: None for name in UNDERLYING_CONTEXT_FIELDS}, "iv_rank_session": None,
                "iv_rank_reason": "IV_HISTORY_NOT_AVAILABLE"}
    return {**{name: values.get(name) for name in UNDERLYING_CONTEXT_FIELDS},
            "iv_rank_session": values.get("session"), "iv_rank_reason": values.get("reason")}


class AdvancedOptionsScreenerPagePublication:
    def __init__(self, payload: Mapping[str, object]):
        self._payload = payload
        self.provider_tier = ProviderTier(
            str(payload["provider_tier"])
        )
        self.scope_sha256 = str(payload["scope_sha256"])

    def query(
        self,
        request,
        *,
        cohort_id: UUID,
        provider_tier: ProviderTier,
        scope_sha256: str,
        breadth_rows=(),
        breadth_coverage=None,
        open_interest_previous=None,
        underlying_context=None,
    ) -> dict[str, object]:
        """`underlying_context` (Dec 6): underlying -> values every contract of that underlying carries (the IV rank and
        IV percentile); an underlying without an entry gets null with `iv_rank_reason`. None (the default) adds nothing.
        G75: `breadth_rows` are the chain's other contracts (read at the page's time, not published); a contract in
        the publication keeps its published row. Each underlying's coverage carries its breadth capture label.
        `open_interest_previous` (contract ticker -> the previous session's open interest) is given only with
        `REALTIME_V2_OPTIONS_SCREEN_OI_CHANGE=ON`: every row then carries its open interest change (null where there is
        no previous value) and the open interest change screens can be named. None (the default) reads as before."""
        from options.analytics.eligible_chain_projection import (
            query_stored_eligible_chain,
        )

        _validate_page_identity(
            self._payload,
            cohort_id=cohort_id,
            provider_tier=provider_tier,
            scope_sha256=scope_sha256,
        )
        from options.screens import (
            available_screens, customize_screen, derive_screen_fields, evaluate_screen, open_interest_change_fields,
        )

        oi_change = open_interest_previous is not None
        published = tuple(self._payload["rows"])
        known = {str(row.get("contract_ticker")) for row in published}
        rows = tuple(
            {**row, **derive_screen_fields(row),
             **(open_interest_change_fields(row, open_interest_previous) if oi_change else {}),
             **(_underlying_context_fields(row, underlying_context) if underlying_context is not None else {})}
            for row in published + tuple(
                row for row in breadth_rows if str(row["contract_ticker"]) not in known
            )
        )
        # Dec 6: how many contracts carry no open interest change (no previous close value), said beside the rows.
        scoped = [row for row in rows if (not request.underlyer or row.get("underlying") == request.underlyer)
                  and (not request.contract_type or row.get("contract_type") == request.contract_type)]
        oi_coverage = None if not oi_change else {
            "computed": sum(row.get("open_interest_change") is not None for row in scoped),
            "not_computed": sum(row.get("open_interest_change") is None for row in scoped),
        }
        screen_note = None
        if getattr(request, "screen_id", None):
            definition = available_screens(oi_change=oi_change).get(request.screen_id)
            if definition is None:
                raise ValueError(f"Unknown Options screen: {request.screen_id}")
            overrides = getattr(request, "screen_overrides", None)
            if overrides is not None:
                definition = customize_screen(definition, overrides)
            selected, screen_note = evaluate_screen(definition, rows)
            if overrides is not None:
                screen_note = {**screen_note, "customized": True}
            rows = tuple(selected)
        coverage = tuple(
            {**row, **((breadth_coverage or {}).get(str(row["underlying"])) or {
                "breadth_state": "NOT_CAPTURED",
            })}
            for row in self._payload["coverage"]
        )
        result = query_stored_eligible_chain(
            request,
            rows=rows,
            coverage=coverage,
            underlyers=tuple(self._payload["underlyers"]),
            filter_values=self._payload["filter_values"],
        )
        if screen_note is not None:
            result = {**result, "data": {**result["data"], "screen": screen_note}}
        if oi_coverage is not None and isinstance(result.get("data"), dict):
            result = {**result, "data": {**result["data"], "open_interest_change_coverage": oi_coverage}}
        return {
            **result,
            "data_tier": "REAL-TIME ADVANCED RESEARCH DATA",
            "generated_at": self._payload["published_at"],
            "policy_sha256": self._payload["policy_sha256"],
            "model_version": "advanced-options-v2",
        }


class AdvancedOptionsAlertsPagePublication:
    def __init__(self, payload: Mapping[str, object]):
        self._payload = payload
        self.provider_tier = ProviderTier(
            str(payload["provider_tier"])
        )
        self.scope_sha256 = str(payload["scope_sha256"])
        self.dataset_id = str(payload["dataset_id"])
        self.session_date = str(payload["session_date"])

    def _stored(self, identity):
        _validate_page_identity(self._payload, **identity)
        return self._payload

    @staticmethod
    def _envelope(stored, *, available, reason=None, data=None):
        return {
            "available": available,
            "reason": reason,
            "data_tier": "REAL-TIME ADVANCED RESEARCH DATA",
            "generated_at": stored["published_at"],
            "as_of": stored["published_at"] if available else None,
            "observed_at": stored["run"]["observed_time"],
            "policy_sha256": stored["policy_sha256"],
            "model_version": "advanced-options-v2",
            "data": data or {},
        }

    def datasets(self, **identity):
        stored = self._stored(identity)
        session = stored["session_date"]
        data = {
            "storage_ready": True,
            "datasets": [self.dataset_id],
            "dataset_sessions": {self.dataset_id: [session]},
            "sessions": [session],
            "session_datasets": {session: self.dataset_id},
            "current_session_date": session,
            "current_dataset_id": self.dataset_id,
            "default_dataset_id": self.dataset_id,
            "configured_dataset_id": self.dataset_id,
            "configured_effective_from": stored["published_at"],
        }
        return self._envelope(stored, available=True, data=data)

    def schedule(self, *, checked_at: datetime, **identity):
        stored = self._stored(identity)
        result = self._envelope(
            stored,
            available=False,
            reason="DETECTOR_LAUNCH_NOT_CONFIGURED",
            data={
                "dataset_id": self.dataset_id,
                "retained_cycle_cutoff": stored["published_at"],
                "completed_run_count": 1,
                "operational_schedule_state": "NOT_CONFIGURED",
                "worker_health": "NOT_CHECKED",
            },
        )
        result["generated_at"] = checked_at
        return result

    @staticmethod
    def _matches(row, request):
        if request.dataset_id not in (None, row["run_id"]):
            return False
        if request.detector is not None and (
            row["detector_id"] != request.detector
        ):
            return False
        if request.underlyer is not None and (
            row["underlyer"] != request.underlyer.strip().upper()
        ):
            return False
        return (
            request.selection_status is None
            or row["selection_status"] == request.selection_status
        )

    def evaluations(self, request, **identity):
        stored = self._stored(identity)
        lane_by_detector = {
            row["detector"]: row for row in stored["lanes"]
        }
        # G106 D5 (r138): F0DTE evaluations ride the O1 lane under their own detector id; the F0DTE filter needs that lane.
        lane_needed = _EVALUATION_LANE.get(request.detector, request.detector)
        if (
            len(lane_by_detector) != len(stored["lanes"])
            or lane_needed is not None
            and lane_needed not in lane_by_detector
        ):
            return self._envelope(
                stored,
                available=False,
                reason="DETECTOR_LANE_UNAVAILABLE",
                data={
                    "available_detectors": sorted(lane_by_detector),
                },
            )
        rows = [
            deepcopy(row)
            for row in stored["evaluation_rows"]
            if self._matches(row, request)
        ]
        reverse = request.sort_order == "desc"
        sort_key = {
            "triggered_at": "selected_at",
            "run": "scheduled_cycle",
            "underlyer": "underlyer",
            "detector": "detector_id",
            "category": "category",
            "strategy": "strategy_name",
            "rank": "candidate_rank",
            "entry_limit": "entry_limit",
        }[request.sort_by]
        rows.sort(
            key=lambda row: (
                row.get(sort_key) is None,
                str(row.get(sort_key)),
                row["evaluation_id"],
            ),
            reverse=reverse,
        )
        page = rows[request.offset:request.offset + request.limit]
        models = []
        for detector, lane in lane_by_detector.items():
            detector_rows = [
                row for row in stored["evaluation_rows"]
                if row["detector_id"] == detector
            ]
            detector_statuses = Counter(
                row["selection_status"] for row in detector_rows
            )
            models.append({
                "detector_id": detector,
                "accepted": not any(
                    reason.endswith("MODEL_NOT_ACCEPTED")
                    for reason in lane["reason_codes"]
                ),
                "lane_state": lane["state"],
                "reason_codes": list(lane["reason_codes"]),
                "evaluated": len(detector_rows),
                "detected": detector_statuses["SELECTED"],
                "selected": detector_statuses["SELECTED"],
                "not_selected": detector_statuses["NOT_SELECTED"],
                "repeats": detector_statuses["REPEAT"],
                "observations": detector_statuses["OBSERVATION"],
                "measured": None,
                "positive_rate": None,
                "mean_net_return": None,
                "outcome_status": (
                    "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES"
                ),
            })
        data = {
            "storage_ready": True,
            "dataset_id": self.dataset_id,
            "datasets": [self.dataset_id],
            "sessions": [stored["session_date"]],
            "session_date": stored["session_date"],
            "as_of": stored["published_at"],
            "maximum_new_alerts": 20,
            "completed_runs": [deepcopy(stored["run"])],
            "outcome_status": "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES",
            "total": len(rows),
            "models": models,
            "rows": page,
            "cells": [
                {
                    "detector_id": detector,
                    "selection_status": status,
                    "selection_reason": status,
                    "occurrences": count,
                    "distinct_packages": count,
                    "repeated_package_occurrences": 0,
                    "measured": None,
                    "positive_rate": None,
                    "mean_net_return": None,
                    "outcome_status": (
                        "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES"
                    ),
                }
                for detector in lane_by_detector
                for status, count in sorted(Counter(
                    row["selection_status"]
                    for row in stored["evaluation_rows"]
                    if row["detector_id"] == detector
                ).items())
            ],
        }
        return self._envelope(stored, available=True, data=data)

    def detector_runs(self, request, *, session_rows=None, current_session_date=None, **identity):
        """`session_rows` (G102 A0): the session's alerts from `rt.alert_current`; they replace this window's v1
        rows they cover, and the window's other rows (stored multi-leg packages) stay.

        With the session list (Nov 11, user): R46, one row per contract and side, the first trigger is the alert and
        later detectors on the same contract and side are added to it (`detectors`, `confirmations`, hits), unless a
        detector filter asks for that detector's own rows; R45, LATEST is the alerts triggered or hit in the latest
        run and HISTORY the alerts first triggered before it, the latest run withheld for the current session, as
        Stock Alerts does."""
        stored = self._stored(identity)
        if request.dataset_id != self.dataset_id:
            return self._envelope(
                stored,
                available=False,
                reason="DETECTOR_DATASET_UNAVAILABLE",
            )
        source = stored["alert_rows"]
        folded_repeats = 0
        if session_rows is not None:
            covered = {
                evaluation_id
                for row in session_rows
                for evaluation_id in row.get("evaluation_ids", ())
            }
            # R29 (Nov 10): a later run's row for a candidate the session list already holds is a repeat hit on
            # that alert, not a new alert. The list folds it in once its writer has run; until then it was shown
            # twice (TSLA 372.5 PUT). Counting it here matches what the writer will record.
            alerts = [deepcopy(row) for row in session_rows]
            by_candidate = {
                str(row["candidate_id"]): row for row in alerts if row.get("candidate_id")
            }
            others = []
            for row in source:
                if row["evaluation_id"] in covered:
                    continue
                alert = by_candidate.get(str(row.get("candidate_id"))) if row.get("candidate_id") else None
                if alert is None:
                    others.append(row)
                    continue
                folded_repeats += 1
                alert["hit_count"] = int(alert.get("hit_count") or 1) + 1
                alert["repeat_count"] = int(alert.get("repeat_count") or 0) + 1
                alert["evaluation_ids"] = [*alert.get("evaluation_ids", ()), row["evaluation_id"]]
                if row.get("triggered_at"):
                    alert["last_seen_at"] = max(str(alert.get("last_seen_at") or ""), str(row["triggered_at"]))
            source = [*alerts, *others]
        rows = [
            _with_package_direction(deepcopy(row)) for row in source
            if (
                request.detector is None
                or row["detector_id"] == request.detector
            )
            and (
                request.underlyer is None
                or row["underlyer"]
                == request.underlyer.strip().upper()
            )
        ]
        withheld_run = None
        if session_rows is not None:
            if request.detector is None:
                rows = _grouped_by_contract_and_side(rows)
            latest_ids = {str(row["evaluation_id"]) for row in stored["alert_rows"]}
            latest_run_id = stored["run"].get("run_id")
            if request.scope == "HISTORY":
                if current_session_date is not None and str(stored["session_date"]) == str(current_session_date):
                    rows = [row for row in rows if not _first_in_latest_run(row, latest_ids, latest_run_id)]
                    withheld_run = deepcopy(stored["run"])
            else:
                rows = [row for row in rows if _in_latest_run(row, latest_ids, latest_run_id)]
        reverse = request.sort_order == "desc"
        sort_key = {
            "triggered_at": "triggered_at",
            "run": "scheduled_cycle",
            "underlyer": "underlyer",
            "detector": "detector_id",
            "category": "category",
            "strategy": "strategy_name",
            "rank": "candidate_rank",
            "entry_limit": "entry_limit",
        }[request.sort_by]
        rows.sort(
            key=lambda row: (
                row.get(sort_key) is None,
                str(row.get(sort_key)),
                row["evaluation_id"],
            ),
            reverse=reverse,
        )
        page = rows[request.offset:request.offset + request.limit]
        data = {
            "version": "option_detector_alert_review_v2",
            "dataset_id": self.dataset_id,
            "scope": request.scope,
            # G102 R106 degrade: PARTIAL only for a run stored with names set aside (coverage_status PARTIAL and its
            # `unavailable_underlyers`); every run of today reads COMPLETE as before.
            "status": (
                "PARTIAL"
                if stored["run"].get("coverage_status") == "PARTIAL"
                and stored["run"].get("unavailable_underlyers")
                else "COMPLETE"
            ),
            "as_of": stored["published_at"],
            "latest_run_id": stored["run"]["run_id"],
            "run": deepcopy(stored["run"]),
            "latest_run": deepcopy(stored["run"]),
            "runs": [deepcopy(stored["run"])],
            "session_date": stored["session_date"],
            "sessions": [stored["session_date"]],
            "total": len(rows),
            "new_alerts": (
                sum(1 for row in rows if _first_in_latest_run(
                    row, {str(item["evaluation_id"]) for item in stored["alert_rows"]}, stored["run"].get("run_id")))
                if session_rows is not None and request.scope != "HISTORY" else len(rows)
            ),
            "withheld_run": withheld_run,
            "detected_observations": len(
                stored["evaluation_rows"]
            ),
            # Repeats recorded on the alerts (hit_count beyond the first) plus this window's folded repeats.
            "repeat_hits": sum(max(int(row.get("hit_count") or 1) - 1, 0) for row in rows),
            "maximum_new_alerts": 20,
            "outcome_status": "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES",
            "execution_permission": False,
            "rows": page,
        }
        return self._envelope(stored, available=True, data=data)

    def candidate(self, candidate_id: UUID, **identity):
        stored = self._stored(identity)
        detail = stored["candidate_details"].get(str(candidate_id))
        return self._envelope(
            stored,
            available=detail is not None,
            reason=None if detail is not None else "CANDIDATE_NOT_FOUND",
            data=deepcopy(detail) if detail is not None else {},
        )

    def preview(
        self,
        candidate_id: UUID,
        *,
        assessed_at: datetime,
        request: dict,
        **identity,
    ):
        stored = self._stored(identity)
        return self._envelope(
            stored,
            available=False,
            reason="ASSESSMENT_UNAVAILABLE",
            data={},
        )

    def unavailable(
        self,
        contract,
        *,
        requested_contract_ids=(),
        **identity,
    ):
        stored = self._stored(identity)
        reasons = {
            "schedule": "DETECTOR_LAUNCH_NOT_CONFIGURED",
            "candidate": "CANDIDATE_UNAVAILABLE",
            "quotes": "ADVANCED_QUOTES_UNAVAILABLE",
            "preview": "ASSESSMENT_UNAVAILABLE",
        }
        data = {}
        if contract == "quotes":
            values = list(requested_contract_ids)
            data = {
                "quotes": [],
                "requested_contract_ids": values,
                "missing_contract_ids": values,
                "source": "PERSISTED_ADVANCED_QUOTE_CURRENT",
                "provider_fetch_performed": False,
                "execution_permission": False,
            }
        return self._envelope(
            stored,
            available=False,
            reason=reasons[contract],
            data=data,
        )


class AdvancedOptionsPageUnavailable(LookupError):
    pass


def _validate_page_identity(
    payload: Mapping[str, object],
    *,
    cohort_id: UUID,
    provider_tier: ProviderTier,
    scope_sha256: str,
) -> None:
    if (
        str(payload["cohort_id"]) != str(cohort_id)
        or payload["provider_tier"] != provider_tier.value
        or payload["scope_sha256"] != scope_sha256
    ):
        raise AdvancedOptionsPageUnavailable(
            "Advanced Options stored page scope mismatch; fallback prohibited"
        )


def _stored_page_row(row):
    if isinstance(row, Mapping):
        return dict(row)
    names = (
        "release_id",
        "cutoff",
        "session_date",
        "provider_tier",
        "manifest",
        "manifest_sha256",
        "snapshot_type",
        "snapshot_id",
        "generated_at",
        "payload_sha256",
        "payload",
    )
    return dict(zip(names, row, strict=True))


# Dec 1 (r202, REALTIME_V2_API_READ_CACHE_V2=ON): the verified page payloads of the newest releases (~3.5 MB of JSON
# text each), so a read of a release already loaded neither fetches nor hashes its three page artifacts again.
PAGE_RELEASE_CACHE_SIZE = 4
_PAGE_RELEASE_CACHE: "OrderedDict[tuple, dict]" = OrderedDict()
_PAGE_RELEASE_CACHE_GUARD = Lock()


def _cached_page_release(key):
    with _PAGE_RELEASE_CACHE_GUARD:
        value = _PAGE_RELEASE_CACHE.get(key)
        if value is not None:
            _PAGE_RELEASE_CACHE.move_to_end(key)
        return value


def _keep_page_release(key, value) -> None:
    with _PAGE_RELEASE_CACHE_GUARD:
        _PAGE_RELEASE_CACHE[key] = value
        _PAGE_RELEASE_CACHE.move_to_end(key)
        while len(_PAGE_RELEASE_CACHE) > PAGE_RELEASE_CACHE_SIZE:
            _PAGE_RELEASE_CACHE.popitem(last=False)


def load_advanced_options_page_release_cursor(
    cursor,
    *,
    cohort_id: UUID,
    available_by: datetime,
    artifact_kind: str,
    release_id: UUID,
    release_cutoff: datetime,
):
    if artifact_kind not in OPTIONS_FULL_PAGE_ARTIFACT_KINDS:
        raise ValueError("Advanced Options page artifact kind is invalid")
    checked = _utc(available_by, "available_by")
    exact_cutoff = _utc(release_cutoff, "release_cutoff")
    # Dec 1 (r202 read cache v2, permanent since r205; REALTIME_V2_API_READ_CACHE_V2 is no longer read): a release's rows and page snapshots never change once published, so its verified payloads are
    # kept by (cohort, release, cutoff). Each read gets its own copy of the page it reads, and the release is visible
    # only from its cutoff, as the statement below makes it.
    key = (str(cohort_id), str(release_id), exact_cutoff)
    kept = _cached_page_release(key)
    if kept is None:
        verified = _verified_page_release_cursor(
            cursor, cohort_id=cohort_id, checked=checked, release_id=release_id, exact_cutoff=exact_cutoff)
        if verified is None:
            return None
        try:  # kept as JSON text: each later read decodes its own copy (faster than a deep copy)
            texts = {kind: json.dumps(payload, separators=(",", ":"), allow_nan=False)
                     for kind, payload in verified["payloads"].items()}
        except (TypeError, ValueError):  # not plain JSON: served as loaded, never kept
            return _page_release_answer(verified, artifact_kind, checked)
        _keep_page_release(key, dict(verified, payloads=texts))
        return _page_release_answer(verified, artifact_kind, checked)
    if _utc(kept["first"]["cutoff"], "release cutoff") > checked:
        return None
    return _page_release_answer(dict(kept, payloads={artifact_kind: json.loads(kept["payloads"][artifact_kind])}),
                                artifact_kind, checked)


def _verified_page_release_cursor(cursor, *, cohort_id, checked, release_id, exact_cutoff):
    """The release's three page artifacts, read and verified (`load_advanced_options_page_release_cursor` before
    Dec 1): None when the release is not visible at `checked`, else the release identity, the payloads, each
    artifact's valid_until and snapshot id, and the one scope digest."""
    cursor.execute(
        "SELECT release.release_id,release.cutoff,release.session_date,"
        "release.provider_tier,release.manifest,"
        "release.manifest_sha256,"
        "entry.value->>'snapshot_type' AS snapshot_type,"
        "catalog.snapshot_id,catalog.generated_at,"
        "catalog.payload_sha256,hot.payload "
        "FROM rt.portal_releases AS release "
        "JOIN LATERAL jsonb_array_elements("
        "release.manifest->'snapshots') AS entry(value) "
        "ON entry.value->>'snapshot_type'=ANY(%s) "
        "AND entry.value->>'snapshot_key'='CURRENT' "
        "JOIN rt.snapshot_catalog AS catalog "
        "ON catalog.snapshot_id=(entry.value->>'snapshot_id')::uuid "
        "AND catalog.cohort_id=release.cohort_id "
        "AND catalog.provider_tier=release.provider_tier "
        "JOIN rt.portal_snapshot_hot AS hot "
        "ON hot.snapshot_id=catalog.snapshot_id "
        "AND hot.generated_at=catalog.generated_at "
        "WHERE release.release_id=%s AND release.cutoff=%s "
        "AND release.cohort_id=%s "
        "AND release.provider_tier='MASSIVE_ADVANCED' "
        "AND release.cutoff<=%s "
        "ORDER BY entry.value->>'snapshot_type'",
        (
            list(OPTIONS_PAGE_SNAPSHOT_TYPES.values()),
            str(release_id),
            exact_cutoff,
            str(cohort_id),
            checked,
        ),
    )
    rows = tuple(_stored_page_row(row) for row in cursor.fetchall())
    if not rows:
        return None
    by_type = {row["snapshot_type"]: row for row in rows}
    if set(by_type) != set(OPTIONS_PAGE_SNAPSHOT_TYPES.values()):
        raise AdvancedOptionsPageUnavailable(
            "Advanced Options release does not contain every full page artifact"
        )
    first = rows[0]
    manifest = first["manifest"]
    if (
        canonical_sha256(manifest) != first["manifest_sha256"]
        or first["provider_tier"] != ProviderTier.MASSIVE_ADVANCED.value
        or any(
            row["release_id"] != first["release_id"]
            or row["cutoff"] != first["cutoff"]
            or row["manifest_sha256"] != first["manifest_sha256"]
            for row in rows
        )
    ):
        raise AdvancedOptionsPageUnavailable(
            "Advanced Options full page release identity drift"
        )
    manifest_types = {
        entry["snapshot_type"] for entry in manifest["snapshots"]
    }
    if not set(OPTIONS_SNAPSHOT_TYPES).issubset(manifest_types):
        raise AdvancedOptionsPageUnavailable(
            "Advanced Options release is missing page or diagnostic evidence"
        )
    payloads = {}
    valid_until_by_kind = {}
    for kind, snapshot_type in OPTIONS_PAGE_SNAPSHOT_TYPES.items():
        row = by_type[snapshot_type]
        payload = row["payload"]
        try:
            valid_until = _utc(
                datetime.fromisoformat(str(payload["valid_until"])),
                "Advanced Options page valid_until",
            )
        except (KeyError, TypeError, ValueError) as error:
            raise AdvancedOptionsPageUnavailable(
                "Advanced Options full page artifact identity drift"
            ) from error
        if (
            canonical_sha256(payload) != row["payload_sha256"]
            or payload.get("contract") != OPTIONS_PAGE_CONTRACTS[kind]
            or payload.get("artifact_kind") != kind
            or payload.get("cohort_id") != str(cohort_id)
            or payload.get("session_date") != first["session_date"].isoformat()
            or payload.get("provider_tier")
            != ProviderTier.MASSIVE_ADVANCED.value
            or payload.get("published_at")
            != row["generated_at"].astimezone(timezone.utc).isoformat()
        ):
            raise AdvancedOptionsPageUnavailable(
                "Advanced Options full page artifact identity drift"
            )
        payloads[kind] = payload
        valid_until_by_kind[kind] = valid_until
    scope_sha256s = {
        payload["scope_sha256"] for payload in payloads.values()
    }
    cycle_sha256s = {
        payload["cycle_sha256"] for payload in payloads.values()
    }
    dataset_ids = {
        payload["dataset_id"] for payload in payloads.values()
    }
    if (
        len(scope_sha256s) != 1
        or len(cycle_sha256s) != 1
        or len(dataset_ids) != 1
    ):
        raise AdvancedOptionsPageUnavailable(
            "Advanced Options full page artifacts changed release scope"
        )
    return {
        "first": {key: first[key] for key in ("release_id", "cutoff", "manifest_sha256", "session_date")},
        "payloads": payloads,
        "valid_until_by_kind": valid_until_by_kind,
        "snapshot_ids": {kind: str(by_type[snapshot_type]["snapshot_id"])
                         for kind, snapshot_type in OPTIONS_PAGE_SNAPSHOT_TYPES.items()},
        "scope_sha256": next(iter(scope_sha256s)),
    }


def _page_release_answer(verified, artifact_kind, checked):
    """(the page publication of `artifact_kind`, the retained release envelope at `checked`) of a verified release."""
    first = verified["first"]
    valid_until = verified["valid_until_by_kind"][artifact_kind]
    staleness_seconds = max(
        0,
        int((checked - valid_until).total_seconds()),
    )
    publication_types = {
        "FLOW": AdvancedOptionsFlowPagePublication,
        "SCREENER": AdvancedOptionsScreenerPagePublication,
        "ALERTS": AdvancedOptionsAlertsPagePublication,
    }
    return (
        publication_types[artifact_kind](verified["payloads"][artifact_kind]),
        {
            "release_id": str(first["release_id"]),
            "cutoff": first["cutoff"],
            "manifest_sha256": first["manifest_sha256"],
            "scope_sha256": verified["scope_sha256"],
            "snapshot_id": verified["snapshot_ids"][artifact_kind],
            "retained_session_date": first["session_date"].isoformat(),
            "valid_until": valid_until.isoformat(),
            "checked_at": checked.isoformat(),
            "stale": staleness_seconds > 0,
            "staleness_seconds": staleness_seconds,
            "serving_latest_available": staleness_seconds > 0,
        },
    )


@dataclass(frozen=True, slots=True)
class AdvancedOptionsProjectionBatch:
    cycle: AdvancedOptionsCycleResult
    snapshots: tuple[RealtimePortalSnapshot, ...]
    batch_sha256: str
    portal_ready_receipt: CycleReceiptSpec
    publication_authorized: bool = False


@dataclass(frozen=True, slots=True)
class AdvancedOptionsPageSource:
    flow_events: tuple[Mapping[str, object], ...] = ()
    current_marks: tuple[Mapping[str, object], ...] = ()
    flow_event_detail: tuple[Mapping[str, object], ...] = ()
    admitted_contracts: tuple[Mapping[str, object], ...] = ()
    contract_facts: tuple[Mapping[str, object], ...] = ()

    @property
    def sha256(self) -> str:
        return canonical_sha256({
            "contract": "advanced-options-page-source-v2",
            "flow_events": self.flow_events,
            "current_marks": self.current_marks,
            "flow_event_detail": self.flow_event_detail,
            "admitted_contracts": self.admitted_contracts,
            **(
                {"contract_facts": self.contract_facts}
                if self.contract_facts
                else {}
            ),
        })


def _flow_event_row(row):
    if isinstance(row, Mapping):
        return dict(row)
    names = (
        (
            "event_id",
            "event_time",
            "first_event_time",
            "contract_ticker",
            "contract_id",
            "underlyer",
            "price",
            "size",
            "multiplier",
            "premium",
            "prior_open_interest",
            "event_count",
        )
        if len(row) == 12
        else (
            "event_id",
            "event_time",
            "contract_ticker",
            "contract_id",
            "underlyer",
            "price",
            "size",
            "multiplier",
            "premium",
            "prior_open_interest",
        )
    )
    return dict(zip(names, row, strict=True))


def _flow_aggregate_payload(row) -> dict[str, object]:
    return {
        "event_id": str(row["event_id"]),
        "event_time": _utc(
            row["event_time"],
            "aggregate event time",
        ).isoformat(),
        "first_event_time": _utc(
            row["first_event_time"],
            "aggregate first event time",
        ).isoformat(),
        "contract_ticker": str(row["contract_ticker"]),
        "contract_id": int(row["contract_id"]),
        "underlyer": str(row["underlyer"]),
        "price": str(row["price"]),
        "size": int(row["size"]),
        "multiplier": int(row["multiplier"]),
        "premium": str(row["premium"]),
        "prior_open_interest": (
            None
            if row["prior_open_interest"] is None
            else int(row["prior_open_interest"])
        ),
        "event_count": int(row["event_count"]),
    }

def _current_mark_row(row):
    if isinstance(row, Mapping):
        candidate_id = row["candidate_id"]
        package_mark = row["package_mark"]
        degraded_reason_codes = row.get("degraded_reason_codes") or ()
    else:
        candidate_id, package_mark, *extra = row
        degraded_reason_codes = extra[0] if extra else ()
    if (
        not isinstance(package_mark, Mapping)
        or not isinstance(package_mark.get("outcome"), Mapping)
    ):
        raise ValueError(
            "Advanced Options package mark evidence is invalid"
        )
    from .options_rest_cutoff_quotes import HOLD_FRESHNESS, HOLD_MONITORING

    holds = tuple(
        reason
        for reason in degraded_reason_codes
        if reason in {HOLD_FRESHNESS, HOLD_MONITORING}
    )
    mark = {
        "candidate_id": str(candidate_id),
        "computed_at": package_mark["computed_at"],
        "management_status": None,
        **dict(package_mark["outcome"]),
    }
    if holds:
        # Only a held mark carries the key, so a page source without W1/W2 holds hashes exactly as in r208.
        mark["publication_hold_reasons"] = holds
    return mark


def _admitted_contract_row(row):
    if isinstance(row, Mapping):
        return dict(row)
    names = (
        "instrument_id",
        "contract_id",
        "contract_ticker",
        "underlyer",
        "call_put",
        "expiration",
        "strike",
        "eligibility",
        "observed_at",
    )
    return dict(zip(names, row, strict=True))


def load_advanced_options_page_source_cursor(
    cursor,
    *,
    control_plane: AdvancedOptionsControlPlanePlan,
    cycle: AdvancedOptionsCycleResult,
    generated_at: datetime,
) -> AdvancedOptionsPageSource:
    generated = _utc(generated_at, "generated_at")
    aggregate_query = (
        "SELECT (array_agg(event.event_id ORDER BY "
        "event.event_time,event.event_id))[1] AS event_id,"
        "max(event.event_time) AS event_time,"
        "min(event.event_time) AS first_event_time,"
        "event.contract_ticker,"
        "COALESCE(event.contract_id,contract.contract_id) AS contract_id,"
        "event.underlyer,"
        "(array_agg(event.price ORDER BY "
        "event.event_time DESC,event.event_id DESC))[1] AS price,"
        "sum(event.size) AS size,max(event.multiplier) AS multiplier,"
        "sum(event.premium) AS premium,"
        "(array_agg(event.prior_open_interest ORDER BY "
        "event.event_time DESC,event.event_id DESC))[1] "
        "AS prior_open_interest,count(*) AS event_count "
        "FROM rt.option_flow_events AS event "
        "LEFT JOIN ref.option_contracts AS contract "
        "ON contract.contract_ticker=event.contract_ticker "
        "WHERE event.cohort_id=%s "
        "AND event.provider_tier='MASSIVE_ADVANCED' "
        "AND event.session_date=%s AND event.event_time<=%s "
        "GROUP BY event.contract_ticker,"
        "COALESCE(event.contract_id,contract.contract_id),"
        "event.underlyer "
        "ORDER BY event.underlyer,event.contract_ticker"
    )
    cursor.execute(
        aggregate_query,
        (
            str(control_plane.cohort_id),
            control_plane.session_date,
            generated,
        ),
    )
    events = tuple(
        _flow_event_row(row) for row in cursor.fetchall()
    )
    if any(
        str(row["underlyer"]) not in control_plane.universe.option_underlyings
        or row["event_time"] > generated
        or row["contract_id"] is None
        for row in events
    ):
        raise ValueError(
            "Advanced Options page flow evidence changed cycle scope"
        )
    cursor.execute(
        "SELECT event.event_id,event.event_time,"
        "event.contract_ticker,"
        "COALESCE(event.contract_id,contract.contract_id) AS contract_id,"
        "event.underlyer,event.price,event.size,event.multiplier,"
        "event.premium,event.prior_open_interest "
        "FROM rt.option_flow_events AS event "
        "LEFT JOIN ref.option_contracts AS contract "
        "ON contract.contract_ticker=event.contract_ticker "
        "WHERE event.cohort_id=%s "
        "AND event.provider_tier='MASSIVE_ADVANCED' "
        "AND event.session_date=%s AND event.event_time<=%s "
        "ORDER BY event.event_time DESC,event.event_id DESC LIMIT %s",
        (
            str(control_plane.cohort_id),
            control_plane.session_date,
            generated,
            ADVANCED_OPTIONS_PAGE_FLOW_EVENT_DETAIL_LIMIT,
        ),
    )
    event_detail = tuple(
        _flow_event_row(row) for row in cursor.fetchall()
    )
    instrument_ids = sorted({
        member.instrument_id
        for member in control_plane.slot_set.members
    })
    cursor.execute(
        "SELECT DISTINCT ON (instrument.instrument_id) "
        "instrument.instrument_id,contract.contract_id,"
        "contract.contract_ticker,security.ticker AS underlyer,"
        "version.call_put,version.expiration,version.strike,"
        "version.eligibility,version.observed_at "
        "FROM rt.instruments AS instrument "
        "JOIN ref.option_contracts AS contract "
        "ON contract.contract_id=instrument.contract_id "
        "JOIN ref.option_contract_versions AS version "
        "ON version.contract_id=contract.contract_id "
        "JOIN LATERAL (SELECT revision.ticker "
        "FROM ref.security_revisions AS revision "
        "WHERE revision.security_id=contract.underlying_security_id "
        "AND revision.effective_from<=%s "
        "AND (revision.effective_to IS NULL "
        "OR revision.effective_to>%s) "
        "AND revision.observed_at<=%s "
        "ORDER BY revision.effective_from DESC,"
        "revision.observed_at DESC LIMIT 1) AS security ON true "
        "WHERE instrument.instrument_id=ANY(%s) "
        "AND version.effective_from<=%s "
        "AND (version.effective_to IS NULL "
        "OR version.effective_to>%s) "
        "AND version.observed_at<=%s "
        "ORDER BY instrument.instrument_id,"
        "version.effective_from DESC,version.observed_at DESC",
        (
            generated,
            generated,
            generated,
            instrument_ids,
            generated,
            generated,
            generated,
        ),
    )
    admitted_contracts = tuple(
        _admitted_contract_row(row) for row in cursor.fetchall()
    )
    if {
        int(row["instrument_id"]) for row in admitted_contracts
    } != set(instrument_ids):
        raise ValueError(
            "Advanced Options admitted contract inventory is incomplete"
        )
    if cycle.input_gate.closure.cycle_input.cohort_id != (
        control_plane.cohort_id
    ):
        raise ValueError(
            "Advanced Options page source changed cycle identity"
        )
    candidate_ids = sorted({
        str(row.package.candidate_id)
        for row in cycle.evaluations
        if row.package is not None
    })
    marks = ()
    if candidate_ids:
        cursor.execute(
            "SELECT candidate_id,"
            "evidence_document->'package_mark' AS package_mark,"
            "evidence_document->'degraded_reason_codes' AS degraded_reason_codes "
            "FROM rt.advanced_options_flow_package_evidence "
            "WHERE dataset_id=%s "
            "AND candidate_id=ANY(%s::uuid[]) "
            "AND selection_status='SELECTED' "
            "ORDER BY candidate_id",
            (
                str(cycle.dataset_id),
                candidate_ids,
            ),
        )
        rows = tuple(cursor.fetchall())
        if {
            str(row["candidate_id"] if isinstance(row, Mapping) else row[0])
            for row in rows
        } != set(candidate_ids):
            raise ValueError(
                "Advanced Options page mark evidence is incomplete"
            )
        # Nov 10: a selected package that could not be marked at the cutoff keeps its evidence row with no mark; the
        # page shows its current mark as UNAVAILABLE instead of failing the window.
        marks = tuple(
            _current_mark_row(row)
            for row in rows
            if (row["package_mark"] if isinstance(row, Mapping) else row[1])
            is not None
        )
    # This window's own stored state, so every value is as of the same cutoff.
    cursor.execute(
        "SELECT state_document->'contract_volumes',"
        "state_document->'underlying_ticks' "
        "FROM rt.advanced_options_rolling_checkpoints "
        "WHERE cohort_id=%s AND session_date=%s AND committed_at=%s "
        "ORDER BY created_at DESC LIMIT 1",
        (
            str(control_plane.cohort_id),
            control_plane.session_date,
            generated,
        ),
    )
    rolling = cursor.fetchone()
    cursor.execute(
        "SELECT state_document->'open_interest',"
        "state_document->'valuation_inputs' "
        "FROM rt.advanced_options_reference_states "
        "WHERE session_date=%s AND known_at=%s "
        "ORDER BY created_at DESC LIMIT 1",
        (control_plane.session_date, generated),
    )
    reference = cursor.fetchone()
    contract_facts = ()
    if isinstance(rolling, (tuple, list)) and isinstance(rolling[0], list):
        # The market-state role holds at this cutoff while the window runs. A quote past
        # it is not used: that contract reads as unavailable rather than from the future.
        cursor.execute(
            "SELECT instrument_id,bid,ask,event_at FROM rt.quote_current "
            "WHERE instrument_id=ANY(%s) AND event_at<=%s",
            (instrument_ids, generated),
        )
        quotes = tuple(cursor.fetchall())
        cursor.execute(
            "SELECT DISTINCT ON (ticker) ticker,close_price,bar_end "
            "FROM rt.bar_revisions "
            "WHERE ticker=ANY(%s) AND interval='1m' "
            "AND source_kind='REALTIME_STREAM' "
            "AND session_date=%s AND bar_end<=%s "
            "ORDER BY ticker,bar_end DESC",
            (
                list(control_plane.universe.option_underlyings),
                control_plane.session_date,
                generated,
            ),
        )
        spot_closes = tuple(cursor.fetchall())
        cursor.execute(
            "SELECT contract_id,exercise_style,multiplier "
            "FROM ref.option_contract_versions "
            "WHERE contract_id=ANY(%s) AND effective_to IS NULL",
            ([int(row["contract_id"]) for row in admitted_contracts],),
        )
        contract_facts = _contract_facts(
            rolling[0],
            rolling[1],
            reference[0] if isinstance(reference, (tuple, list)) else (),
            admitted_contracts,
            quotes,
            spot_closes=spot_closes,
            valuation_inputs=(
                reference[1] if isinstance(reference, (tuple, list)) else ()
            ),
            cutoff=generated,
            contract_terms=tuple(cursor.fetchall()),
            provider_greeks=_provider_greeks_cursor(
                cursor,
                session_date=control_plane.session_date,
                cutoff=generated,
                tickers=tuple(
                    str(row["contract_ticker"]) for row in admitted_contracts
                ),
            ),
        )
    return AdvancedOptionsPageSource(
        flow_events=events,
        current_marks=marks,
        flow_event_detail=event_detail,
        admitted_contracts=admitted_contracts,
        contract_facts=contract_facts,
    )


@dataclass(frozen=True, slots=True)
class AdvancedOptionsPublisherHandoff:
    owner_name: str
    receipt: PortalReleaseReceipt
    snapshots: tuple[RealtimePortalSnapshot, ...]
    batch_sha256: str
    dispatch_authorized: bool = False
    release_authorized: bool = False
    pointer_authorized: bool = False


@dataclass(frozen=True, slots=True)
class AdvancedOptionsPublicationAuthorization:
    authorization_id: UUID
    cohort_id: UUID
    provider_tier: ProviderTier
    batch_sha256: str
    receipt_id: UUID
    scope_reference: str
    release_authorized: bool = True
    pointer_authorized: bool = True
    dispatch_authorized: bool = False
    delivery_authorized: bool = False
    broker_authorized: bool = False
    trading_authorized: bool = False

    def __post_init__(self) -> None:
        if (
            not isinstance(self.authorization_id, UUID)
            or self.authorization_id.int == 0
            or not isinstance(self.cohort_id, UUID)
            or self.cohort_id.int == 0
            or not isinstance(self.provider_tier, ProviderTier)
            or not isinstance(self.receipt_id, UUID)
            or self.receipt_id.int == 0
            or len(self.batch_sha256) != 64
            or any(
                character not in "0123456789abcdef"
                for character in self.batch_sha256
            )
            or not self.scope_reference.strip()
            or any((
                not self.release_authorized,
                not self.pointer_authorized,
                self.dispatch_authorized,
                self.delivery_authorized,
                self.broker_authorized,
                self.trading_authorized,
            ))
        ):
            raise ValueError(
                "Advanced Options publication authority is invalid"
            )

    @property
    def sha256(self) -> str:
        return canonical_sha256(self)


@dataclass(frozen=True, slots=True)
class AdvancedOptionsCanaryPublicationAuthorization:
    database_name: str
    cohort_id: UUID
    batch_sha256: str
    receipt_id: UUID
    scope_reference: str = P8_DISPOSABLE_SCOPE_REFERENCE
    provider_authorized: bool = False
    production_authorized: bool = False
    release_authorized: bool = True
    pointer_authorized: bool = True
    dispatch_authorized: bool = False
    delivery_authorized: bool = False
    execution_authorized: bool = False

    def __post_init__(self) -> None:
        if (
            not self.database_name.startswith(
                P8_DISPOSABLE_DATABASE_PREFIX
            )
            or self.scope_reference != P8_DISPOSABLE_SCOPE_REFERENCE
            or not isinstance(self.receipt_id, UUID)
            or len(self.batch_sha256) != 64
            or any(
                character not in "0123456789abcdef"
                for character in self.batch_sha256
            )
            or any((
                self.provider_authorized,
                self.production_authorized,
                self.dispatch_authorized,
                self.delivery_authorized,
                self.execution_authorized,
                not self.release_authorized,
                not self.pointer_authorized,
            ))
        ):
            raise ValueError(
                "Advanced Options canary publication authority is invalid"
            )

    @property
    def sha256(self) -> str:
        return canonical_sha256(self)


def build_advanced_options_projection_batch(
    *,
    control_plane: AdvancedOptionsControlPlanePlan,
    cycle: AdvancedOptionsCycleResult,
    generated_at: datetime,
    build_id: str,
    page_source: AdvancedOptionsPageSource | None = None,
) -> AdvancedOptionsProjectionBatch:
    generated = _utc(generated_at, "generated_at")
    source = (
        AdvancedOptionsPageSource()
        if page_source is None
        else page_source
    )
    if (
        cycle.input_gate.closure.control_plane_plan_id
        != control_plane.plan_id
        or cycle.receipt.receipt_kind != OPTIONS_CYCLE
        or cycle.receipt.cutoff != generated
    ):
        raise ValueError("Advanced Options projection cycle scope changed")
    lanes = [
        {
            "detector": row.detector.value,
            "state": row.state.value,
            "reason_codes": list(row.reason_codes),
            "outcome_sha256": row.outcome_sha256,
        }
        for row in cycle.outcomes
    ]
    evaluations = [
        {
            "evaluation_id": str(row.evaluation_id),
            "event_id": str(row.event_id),
            "detector": row.detector.value,
            "underlyer": row.underlyer,
            "selection_status": row.selection_status,
            "observed_at": row.observed_at,
            "payload_sha256": row.payload_sha256,
            "payload": row.payload,
            "candidate_id": (
                str(row.package.candidate_id)
                if row.package is not None
                else None
            ),
        }
        for row in cycle.evaluations
    ]
    manifest = {
        "contract": "advanced-options-projection-manifest-v1",
        "cohort_id": str(control_plane.cohort_id),
        "manifest_sha256": control_plane.manifest_sha256,
        "cycle_sha256": cycle.cycle_sha256,
        "input_sha256": cycle.input_gate.closure_sha256,
        "valuation_policy_sha256": (
            control_plane.pins.valuation_policy_sha256
        ),
        "model_bundle_sha256": control_plane.pins.model_bundle_sha256,
        "build_id": build_id,
    }
    publication_holds = {
        str(row["candidate_id"]): list(row["publication_hold_reasons"])
        for row in source.current_marks
        if row.get("publication_hold_reasons")
    }
    payloads: Mapping[str, Mapping[str, object]] = {
        "OPTIONS_FLOW": {
            "status": cycle.dataset_status,
            "lanes": lanes,
            "evaluations": [
                row for row in evaluations
                if row["detector"] in {
                    "AGGRESSIVE_PREMIUM_BURST",
                    "PERSISTENT_REALTIME_FLOW",
                    "SWEEP_LIKE_CLUSTER",
                }
            ],
        },
        "OPTIONS_SCREENER": {
            "status": cycle.dataset_status,
            "lanes": lanes,
            "evaluations": evaluations,
        },
        "OPTIONS_ALERTS": {
            "status": cycle.dataset_status,
            "lanes": lanes,
            "evaluations": [
                row for row in evaluations
                if row["selection_status"] == "SELECTED"
                and row["candidate_id"] not in publication_holds
            ],
            **(
                {"publication_holds": publication_holds}
                if publication_holds
                else {}
            ),
            "production_authorized": False,
            "delivery_authorized": False,
        },
        "OPTIONS_MARKS": {
            "status": cycle.dataset_status,
            "candidate_ids": sorted({
                row["candidate_id"]
                for row in evaluations
                if row["candidate_id"] is not None
            }),
            "valuation_policy_sha256": (
                control_plane.pins.valuation_policy_sha256
            ),
        },
    }
    diagnostic_snapshots = tuple(
        build_portal_snapshot(
            cohort_id=control_plane.cohort_id,
            provider_tier=control_plane.binding.provider_tier,
            snapshot_type=snapshot_type,
            snapshot_key="CURRENT",
            source_generation=cycle.receipt.reference_generation,
            source_manifest={**manifest, "snapshot_type": snapshot_type},
            payload=payloads[snapshot_type],
            generated_at=generated,
        )
        for snapshot_type in OPTIONS_PROJECTION_TYPES
    )
    page_payloads = _build_advanced_options_page_payloads(
        control_plane=control_plane,
        cycle=cycle,
        generated_at=generated,
        page_source=source,
    )
    page_snapshots = tuple(
        build_portal_snapshot(
            cohort_id=control_plane.cohort_id,
            provider_tier=control_plane.binding.provider_tier,
            snapshot_type=OPTIONS_PAGE_SNAPSHOT_TYPES[
                payload["artifact_kind"]
            ],
            snapshot_key="CURRENT",
            source_generation=cycle.receipt.reference_generation,
            source_manifest={
                **manifest,
                "snapshot_type": OPTIONS_PAGE_SNAPSHOT_TYPES[
                    payload["artifact_kind"]
                ],
                "artifact_kind": payload["artifact_kind"],
                "scope_sha256": payload["scope_sha256"],
                "contract": payload["contract"],
            },
            payload=payload,
            generated_at=generated,
            valid_until=datetime.fromisoformat(payload["valid_until"]),
        )
        for payload in page_payloads
    )
    snapshots = (*diagnostic_snapshots, *page_snapshots)
    batch_sha256 = canonical_sha256({
        "contract": "advanced-options-projection-batch-v1",
        "cycle_sha256": cycle.cycle_sha256,
        "snapshot_ids": tuple(row.snapshot_id for row in snapshots),
        "publication_authorized": False,
    })
    portal_ready = build_options_receipt_spec(
        receipt_kind=OPTIONS_PORTAL_READY,
        cutoff=generated,
        reference_generation=cycle.receipt.reference_generation,
        universe_sha256=control_plane.universe.sha256,
        input_sha256=batch_sha256,
        build_id=build_id,
    )
    return AdvancedOptionsProjectionBatch(
        cycle,
        snapshots,
        batch_sha256,
        portal_ready,
    )


def persist_advanced_options_projection_cursor(
    cursor,
    batch: AdvancedOptionsProjectionBatch,
    *,
    snapshot_repository=persist_portal_snapshot_cursor,
    session_alert_writer=None,
) -> None:
    if batch.publication_authorized:
        raise ValueError("P4C projection cannot authorize publication")
    for snapshot in batch.snapshots:
        snapshot_repository(cursor, snapshot)
    # G102 A0 (G100): the session's alert list, in the same transaction as the ALERTS snapshot.
    alerts = next(
        (snapshot.payload for snapshot in batch.snapshots if snapshot.payload.get("artifact_kind") == "ALERTS"),
        None,
    )
    if alerts is not None:
        (session_alert_writer or persist_options_session_alerts_cursor)(
            cursor,
            cohort_id=alerts["cohort_id"],
            session_date=alerts["session_date"],
            alert_rows=alerts["alert_rows"],
            evaluations=batch.cycle.evaluations,
        )
    # G106 SP4a (Nov 22): REALTIME_V3_OS_ALERT_FOLLOW (OFF = returns at once, no SQL). RECORD / ON: the follow-up status
    # of the session's OS1 / OS2 alerts from the stock's 5m bars (ACTIVE / FADED / STOPPED / REVERSED / TARGET_REACHED);
    # ON writes it on the alerts as `setup_follow`. After the session alerts, same transaction, under a savepoint. Never
    # raises.
    if alerts is not None:
        from .advanced_options_os_alert_follow import apply_os_alert_follow_cursor

        apply_os_alert_follow_cursor(cursor, cohort_id=alerts["cohort_id"], session_date=alerts["session_date"],
                                     cutoff=batch.cycle.receipt.cutoff)
    # G106 F0DTE management (Nov 23): REALTIME_V3_F0DTE_MANAGEMENT (OFF = returns at once, no SQL). RECORD / ON: the
    # management status of the session's F0DTE alerts from this window's cutoff marks (MONITORING / TARGET_MET /
    # STOP_LOSS_HIT / EXPIRED); ON writes it, the refreshed current mark and `management_follow` on the alerts. After the
    # session alerts, same transaction, under a savepoint. Never raises.
    if alerts is not None:
        from .advanced_options_f0dte_management import apply_f0dte_management_cursor

        apply_f0dte_management_cursor(cursor, cohort_id=alerts["cohort_id"], session_date=alerts["session_date"],
                                      cutoff=batch.cycle.receipt.cutoff)


OPTIONS_SESSION_ALERT_NAMESPACE = uuid5(NAMESPACE_URL, "stockscreener:options-session-alert:v1")
OPTIONS_SESSION_ALERT_SCHEMA = "options-alert-session-v1"


def options_session_alert_id(session_date, detector_id: str, contract_id: int, variant: str = "") -> UUID:
    """One alert per session, detector and contract (and package variant: G106 AL2 debit vertical); a rerun writes the
    same row. The v1 single contract has no variant, so its ids are unchanged."""
    if variant:
        return uuid5(OPTIONS_SESSION_ALERT_NAMESPACE, f"{session_date}|{detector_id}|{contract_id}|{variant}")
    return uuid5(OPTIONS_SESSION_ALERT_NAMESPACE, f"{session_date}|{detector_id}|{contract_id}")


def _record(row, names):
    return dict(row) if isinstance(row, Mapping) else dict(zip(names, row, strict=True))


def persist_options_session_alerts_cursor(cursor, *, cohort_id, session_date, alert_rows, evaluations) -> int:
    """G102 A0 (G100): the Options Alerts page as a session list on `rt.alert_current`.

    A window evaluates the last 10 minutes of trades, so its own alert rows dropped an alert after about two windows.
    Each v1 single-contract alert row of this window is merged into one row per session, detector and contract. The
    first trigger (its row, event and time) is kept. The hit set is the distinct trades (`event_id`s): overlapping
    windows evaluate a trade twice under different evaluation ids, so `hit_count` is a set size and a rerun writes
    nothing. `event_id` must be unique across alerts, so a new alert anchors on its earliest trade no other alert
    holds (two detectors can fire on one trade). Stored multi-leg packages keep their per-window rows. Returns the
    number of rows inserted or updated."""
    evaluations_by_id = {str(row.evaluation_id): row for row in evaluations}
    groups: dict[tuple[str, int, str], list] = {}
    for evaluation in evaluations:
        alert_key = _session_alert_key(evaluation)
        if alert_key is not None:
            groups.setdefault((_evaluation_detector_id(evaluation), *alert_key), []).append(evaluation)
    rows = {}
    for row in alert_rows:
        evaluation = evaluations_by_id.get(str(row["evaluation_id"]))
        alert_key = None if evaluation is None else _session_alert_key(evaluation)
        if alert_key is not None:
            rows[(str(row["detector_id"]), *alert_key)] = row
    if not rows:
        return 0
    alert_ids = {key: str(options_session_alert_id(session_date, *key)) for key in rows}
    cursor.execute(
        "SELECT alert_id::text AS alert_id,event_id::text AS event_id,projection FROM rt.alert_current "
        "WHERE alert_id=ANY(%s::uuid[]) FOR UPDATE",
        (sorted(alert_ids.values()),),
    )
    existing = {
        item["alert_id"]: item
        for item in (_record(row, ("alert_id", "event_id", "projection")) for row in cursor.fetchall())
    }
    cursor.execute(
        "SELECT event_id::text AS event_id,alert_id::text AS alert_id FROM rt.alert_current "
        "WHERE event_id=ANY(%s::uuid[])",
        (sorted({str(evaluation.event_id) for key in rows for evaluation in groups[key]}),),
    )
    held = {
        item["event_id"]: item["alert_id"]
        for item in (_record(row, ("event_id", "alert_id")) for row in cursor.fetchall())
    }
    written = 0
    for key in sorted(rows):
        alert_id, row = alert_ids[key], rows[key]
        members = sorted(groups[key], key=lambda item: (item.observed_at, str(item.evaluation_id)))
        window_events = {str(item.event_id) for item in members}
        latest = max(item.observed_at for item in members)
        previous = existing.get(alert_id)
        if previous is None:
            anchor = next((item for item in members if held.get(str(item.event_id), alert_id) == alert_id), None)
            if anchor is None:
                logging.getLogger(__name__).warning(
                    "Options session alert %s %s not stored: each of its trades anchors another alert",
                    key[0], f"{key[1]} {key[2]}" if key[2] else key[1],
                )
                continue
            projection = deepcopy(dict(row))
            projection.update(
                session_date=str(session_date), contract_id=key[1], session_alert_id=alert_id,
                event_ids=sorted(window_events),
                evaluation_ids=sorted(str(item.evaluation_id) for item in members),
            )
            event_id, insert = str(anchor.event_id), True
        else:
            projection = deepcopy(dict(previous["projection"]))
            event_ids = sorted(set(projection["event_ids"]) | window_events)
            if event_ids == projection["event_ids"]:
                continue
            projection.update(
                event_ids=event_ids,
                evaluation_ids=sorted(
                    set(projection["evaluation_ids"]) | {str(item.evaluation_id) for item in members}
                ),
                current_mark=deepcopy(row["current_mark"]),
                management_status=row["management_status"],
            )
            latest = max(latest, datetime.fromisoformat(projection["last_seen_at"]))
            event_id, insert = str(previous["event_id"]), False
        projection.update(
            hit_count=len(projection["event_ids"]),
            repeat_count=len(projection["event_ids"]) - 1,
            last_seen_at=latest.isoformat(),
        )
        deadline = projection.get("exit_deadline")
        valid_until = datetime.fromisoformat(deadline) if deadline else None
        if valid_until is not None and valid_until <= latest:
            valid_until = None
        values = (
            latest, valid_until, OPTIONS_SESSION_ALERT_SCHEMA,
            canonical_sha256(projection), canonical_json(projection),
        )
        if insert:
            cursor.execute(
                "INSERT INTO rt.alert_current(alert_id,cohort_id,event_id,alert_kind,lifecycle,as_of,valid_until,"
                "projection_schema,projection_sha256,projection) "
                "VALUES(%s,%s,%s,'OPTION','OPEN',%s,%s,%s,%s,%s) ON CONFLICT (alert_id) DO NOTHING",
                (alert_id, str(cohort_id), event_id, *values),
            )
            held[event_id] = alert_id
        else:
            cursor.execute(
                "UPDATE rt.alert_current SET as_of=%s,valid_until=%s,projection_schema=%s,projection_sha256=%s,"
                "projection=%s,updated_at=clock_timestamp() WHERE alert_id=%s",
                (*values, alert_id),
            )
        written += 1
    return written


def load_options_session_alert_rows_cursor(cursor, *, cohort_id, session_date, cutoff: datetime) -> list[dict]:
    """G102 A0: the session's Options alerts first triggered by `cutoff`, newest activity first. The lifecycle reads
    CLOSED once the cutoff reaches the alert's exit deadline; nothing has to write the close."""
    day = datetime.combine(date.fromisoformat(str(session_date)), clock_time(0), tzinfo=timezone.utc)
    cursor.execute(
        "SELECT projection,valid_until FROM rt.alert_current "
        "WHERE cohort_id=%s AND alert_kind='OPTION' AND as_of>=%s AND as_of<%s "
        "AND projection_schema=%s AND projection->>'session_date'=%s "
        "ORDER BY as_of DESC,alert_id",
        (str(cohort_id), day, day + timedelta(hours=36), OPTIONS_SESSION_ALERT_SCHEMA, str(session_date)),
    )
    rows = []
    for record in (_record(row, ("projection", "valid_until")) for row in cursor.fetchall()):
        projection = dict(record["projection"])
        if datetime.fromisoformat(projection["triggered_at"]) > cutoff:
            continue
        valid_until = record["valid_until"]
        projection["lifecycle"] = "CLOSED" if valid_until is not None and cutoff >= valid_until else "OPEN"
        rows.append(projection)
    return rows


def load_advanced_options_projection_batch_cursor(
    cursor,
    *,
    control_plane: AdvancedOptionsControlPlanePlan,
    cycle: AdvancedOptionsCycleResult,
    portal_ready_receipt: CycleReceiptSpec,
) -> AdvancedOptionsProjectionBatch:
    if (
        portal_ready_receipt.receipt_kind != OPTIONS_PORTAL_READY
        or portal_ready_receipt.cutoff != cycle.receipt.cutoff
        or portal_ready_receipt.reference_generation
        != cycle.receipt.reference_generation
        or portal_ready_receipt.universe_sha256
        != control_plane.universe.sha256
    ):
        raise ValueError(
            "durable OPTIONS_PORTAL_READY receipt scope changed"
        )
    cursor.execute(
        "SELECT catalog.snapshot_id,catalog.cohort_id,"
        "catalog.provider_tier,catalog.snapshot_type,"
        "catalog.snapshot_key,catalog.source_generation,"
        "catalog.manifest_sha256,hot.source_manifest,"
        "catalog.payload_sha256,hot.payload,catalog.generated_at,"
        "catalog.valid_until FROM rt.snapshot_catalog AS catalog "
        "JOIN rt.portal_snapshot_hot AS hot "
        "ON hot.snapshot_id=catalog.snapshot_id "
        "AND hot.generated_at=catalog.generated_at "
        "WHERE catalog.cohort_id=%s "
        "AND catalog.provider_tier=%s "
        "AND catalog.snapshot_class='EPHEMERAL_PORTAL' "
        "AND catalog.snapshot_type=ANY(%s) "
        "AND catalog.snapshot_key='CURRENT' "
        "AND catalog.generated_at=%s "
        "ORDER BY catalog.snapshot_type",
        (
            str(control_plane.cohort_id),
            control_plane.binding.provider_tier.value,
            list(OPTIONS_SNAPSHOT_TYPES),
            portal_ready_receipt.cutoff,
        ),
    )
    names = (
        "snapshot_id",
        "cohort_id",
        "provider_tier",
        "snapshot_type",
        "snapshot_key",
        "source_generation",
        "manifest_sha256",
        "source_manifest",
        "payload_sha256",
        "payload",
        "generated_at",
        "valid_until",
    )
    stored = {}
    for row in cursor.fetchall():
        value = (
            dict(row)
            if isinstance(row, Mapping)
            else dict(zip(names, row, strict=True))
        )
        snapshot = RealtimePortalSnapshot(
            snapshot_id=UUID(str(value["snapshot_id"])),
            cohort_id=UUID(str(value["cohort_id"])),
            provider_tier=ProviderTier(str(value["provider_tier"])),
            snapshot_type=str(value["snapshot_type"]),
            snapshot_key=str(value["snapshot_key"]),
            source_generation=int(value["source_generation"]),
            source_manifest_sha256=str(value["manifest_sha256"]),
            source_manifest=value["source_manifest"],
            payload_sha256=str(value["payload_sha256"]),
            payload=value["payload"],
            generated_at=value["generated_at"],
            valid_until=value["valid_until"],
        )
        rebuilt = build_portal_snapshot(
            cohort_id=snapshot.cohort_id,
            provider_tier=snapshot.provider_tier,
            snapshot_type=snapshot.snapshot_type,
            snapshot_key=snapshot.snapshot_key,
            source_generation=snapshot.source_generation,
            source_manifest=snapshot.source_manifest,
            payload=snapshot.payload,
            generated_at=snapshot.generated_at,
            valid_until=snapshot.valid_until,
        )
        if (
            rebuilt != snapshot
            or snapshot.cohort_id != control_plane.cohort_id
            or snapshot.provider_tier
            is not control_plane.binding.provider_tier
            or snapshot.source_generation
            != portal_ready_receipt.reference_generation
            or snapshot.generated_at != portal_ready_receipt.cutoff
            or snapshot.source_manifest.get("cycle_sha256")
            != cycle.cycle_sha256
        ):
            raise ValueError(
                "durable Advanced Options projection identity changed"
            )
        if snapshot.snapshot_type in stored:
            raise ValueError(
                "durable Advanced Options projection is ambiguous"
            )
        stored[snapshot.snapshot_type] = snapshot
    if set(stored) != set(OPTIONS_SNAPSHOT_TYPES):
        raise ValueError(
            "durable Advanced Options projection is incomplete"
        )
    snapshots = tuple(stored[name] for name in OPTIONS_SNAPSHOT_TYPES)
    batch_sha256 = canonical_sha256({
        "contract": "advanced-options-projection-batch-v1",
        "cycle_sha256": cycle.cycle_sha256,
        "snapshot_ids": tuple(row.snapshot_id for row in snapshots),
        "publication_authorized": False,
    })
    if portal_ready_receipt.input_sha256 != batch_sha256:
        raise ValueError(
            "durable OPTIONS_PORTAL_READY projection hash changed"
        )
    return AdvancedOptionsProjectionBatch(
        cycle,
        snapshots,
        batch_sha256,
        portal_ready_receipt,
    )


def build_advanced_options_publisher_handoff(
    *,
    control_plane: AdvancedOptionsControlPlanePlan,
    batch: AdvancedOptionsProjectionBatch,
) -> AdvancedOptionsPublisherHandoff:
    receipt_id = uuid5(
        NAMESPACE_URL,
        "stockscreener:advanced-options-portal-ready:"
        f"{control_plane.cohort_id}:{batch.batch_sha256}",
    )
    return AdvancedOptionsPublisherHandoff(
        owner_name=CANONICAL_PUBLISHER_OWNER,
        receipt=PortalReleaseReceipt(
            receipt_id,
            control_plane.cohort_id,
            control_plane.binding.provider_tier,
            batch.portal_ready_receipt.cutoff,
            control_plane.universe.sha256,
        ),
        snapshots=batch.snapshots,
        batch_sha256=batch.batch_sha256,
    )


def authorize_advanced_options_publication(
    handoff: AdvancedOptionsPublisherHandoff,
    authorization: AdvancedOptionsPublicationAuthorization,
) -> AdvancedOptionsPublisherHandoff:
    if (
        not isinstance(handoff, AdvancedOptionsPublisherHandoff)
        or not isinstance(
            authorization,
            AdvancedOptionsPublicationAuthorization,
        )
        or handoff.owner_name != CANONICAL_PUBLISHER_OWNER
        or handoff.receipt.cohort_id != authorization.cohort_id
        or handoff.receipt.provider_tier is not authorization.provider_tier
        or handoff.batch_sha256 != authorization.batch_sha256
        or any((
            handoff.dispatch_authorized,
            handoff.release_authorized,
            handoff.pointer_authorized,
            authorization.dispatch_authorized,
            authorization.delivery_authorized,
            authorization.broker_authorized,
            authorization.trading_authorized,
            not authorization.release_authorized,
            not authorization.pointer_authorized,
        ))
    ):
        raise ValueError(
            "Advanced Options publisher authority scope changed"
        )
    return AdvancedOptionsPublisherHandoff(
        owner_name=handoff.owner_name,
        receipt=PortalReleaseReceipt(
            authorization.receipt_id,
            handoff.receipt.cohort_id,
            handoff.receipt.provider_tier,
            handoff.receipt.cutoff,
            handoff.receipt.universe_sha256,
        ),
        snapshots=handoff.snapshots,
        batch_sha256=handoff.batch_sha256,
        dispatch_authorized=False,
        release_authorized=True,
        pointer_authorized=True,
    )


def authorize_advanced_options_canary_publication(
    handoff: AdvancedOptionsPublisherHandoff,
    authorization: AdvancedOptionsCanaryPublicationAuthorization,
) -> AdvancedOptionsPublisherHandoff:
    if (
        not isinstance(handoff, AdvancedOptionsPublisherHandoff)
        or not isinstance(
            authorization,
            AdvancedOptionsCanaryPublicationAuthorization,
        )
        or handoff.owner_name != CANONICAL_PUBLISHER_OWNER
        or handoff.receipt.cohort_id != authorization.cohort_id
        or handoff.batch_sha256 != authorization.batch_sha256
        or any((
            handoff.dispatch_authorized,
            handoff.release_authorized,
            handoff.pointer_authorized,
        ))
    ):
        raise ValueError(
            "Advanced Options canary publisher handoff scope changed"
        )
    return AdvancedOptionsPublisherHandoff(
        owner_name=handoff.owner_name,
        receipt=PortalReleaseReceipt(
            authorization.receipt_id,
            handoff.receipt.cohort_id,
            handoff.receipt.provider_tier,
            handoff.receipt.cutoff,
            handoff.receipt.universe_sha256,
        ),
        snapshots=handoff.snapshots,
        batch_sha256=handoff.batch_sha256,
        dispatch_authorized=False,
        release_authorized=True,
        pointer_authorized=True,
    )


def read_advanced_options_projection_cursor(
    cursor,
    *,
    cohort_id: UUID,
    snapshot_type: str,
    available_by: datetime,
    release_id: UUID | None = None,
    release_cutoff: datetime | None = None,
) -> dict[str, object]:
    if snapshot_type not in OPTIONS_PROJECTION_TYPES:
        raise ValueError("Advanced Options projection type is invalid")
    checked = _utc(available_by, "available_by")
    if (release_id is None) != (release_cutoff is None):
        raise ValueError(
            "Advanced Options release pin identity is incomplete"
        )
    pinned_cutoff = (
        None
        if release_cutoff is None
        else _utc(release_cutoff, "release_cutoff")
    )
    release_source = (
        "FROM rt.portal_releases AS release "
        if release_id is not None
        else
        "FROM rt.portal_release_current AS pointer "
        "JOIN rt.portal_releases AS release "
        "ON release.release_id=pointer.release_id "
        "AND release.cutoff=pointer.cutoff "
    )
    where = (
        "WHERE release.release_id=%s AND release.cutoff=%s "
        "AND release.cohort_id=%s "
        "AND release.provider_tier='MASSIVE_ADVANCED' "
        "AND release.cutoff<=%s "
        if release_id is not None
        else
        "WHERE pointer.cohort_id=%s AND pointer.cutoff<=%s "
    )
    parameters = (
        (
            snapshot_type,
            str(release_id),
            pinned_cutoff,
            str(cohort_id),
            checked,
        )
        if release_id is not None
        else (snapshot_type, str(cohort_id), checked)
    )
    cursor.execute(
        "SELECT catalog.snapshot_id,catalog.generated_at,catalog.payload_sha256,"
        "hot.payload,release.release_id,release.cutoff,"
        "release.manifest_sha256 "
        + release_source +
        "JOIN LATERAL jsonb_array_elements("
        "release.manifest->'snapshots') AS entry(value) "
        "ON entry.value->>'snapshot_type'=%s "
        "AND entry.value->>'snapshot_key'='CURRENT' "
        "JOIN rt.snapshot_catalog AS catalog "
        "ON catalog.snapshot_id=(entry.value->>'snapshot_id')::uuid "
        "AND catalog.cohort_id=release.cohort_id "
        "AND catalog.provider_tier=release.provider_tier "
        "JOIN rt.portal_snapshot_hot AS hot "
        "ON hot.snapshot_id=catalog.snapshot_id "
        "AND hot.generated_at=catalog.generated_at "
        + where +
        "ORDER BY release.cutoff DESC LIMIT 1",
        parameters,
    )
    row = cursor.fetchone()
    if row is None:
        return {
            "available": False,
            "reason": "STORED_OPTIONS_PROJECTION_UNAVAILABLE",
            "snapshot_type": snapshot_type,
            "provider_fetch_performed": False,
            "detector_work_performed": False,
            "publication_performed": False,
            "data": None,
        }
    if isinstance(row, Mapping):
        values = (
            row["snapshot_id"],
            row["generated_at"],
            row["payload_sha256"],
            row["payload"],
            row["release_id"],
            row["cutoff"],
            row["manifest_sha256"],
        )
    else:
        values = row
    payload = values[3]
    if canonical_sha256(payload) != str(values[2]):
        raise ValueError("stored Advanced Options projection hash mismatch")
    return {
        "available": True,
        "reason": None,
        "snapshot_type": snapshot_type,
        "snapshot_id": str(values[0]),
        "generated_at": values[1],
        "release_id": str(values[4]),
        "release_cutoff": values[5],
        "release_manifest_sha256": str(values[6]),
        "provider_fetch_performed": False,
        "detector_work_performed": False,
        "publication_performed": False,
        "data": payload,
    }
