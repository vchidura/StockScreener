"""Shared helpers of the retired G106 AL10 slot-rotation lane (Nov 17 2026; retired in switch batch 2, Nov 27 2026).

The rotation recorder (`REALTIME_V3_OPTIONS_SLOT_ROTATION`, RECORD only: what the Options scheduler would swap in and
out of the watched set) is gone: nothing reads that key any more (a value still set is ignored), no
`OPTIONS_SLOT_ROTATION_*` line is written and the cycle result has no `slot_rotation` key. What other lanes import from
here is kept unchanged:
- `_print_line` / `render_line` / `LINE_BYTE_LIMIT`: the bounded `EVENT {json}` log line (the broad scan, the REST trade
  pass and the RB9 signal route print through it);
- `CAPTURES_SQL`: the window's capture states (U-SCAN, V-SKEW, V-CRUSH);
- `POLICY` (its `tradable` filters), `ROW_COLUMNS`, `WINDOW_SECONDS` and `evaluate_row`: the AL10 row evaluation U-SCAN
  reuses (port of `runner/chain_scan_record.py` v3, policy `options-slot-rotation-v1`).
"""
from __future__ import annotations

import json
import math
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Mapping

UTC = timezone.utc

# Docker splits a log line over 16 KiB.
LINE_BYTE_LIMIT = 15_000
WINDOW_SECONDS = 300

POLICY: dict[str, object] = {
    "version": "options-slot-rotation-v1",
    "source": "chain-scan-record-v3",
    "applied": False,
    "window_seconds": WINDOW_SECONDS,
    "tradable": {
        "min_dte": 1, "max_dte": 45,
        "min_abs_delta": 0.25, "max_abs_delta": 0.70, "delta": "local_delta else provider delta",
        "min_prior_oi": 100, "min_day_volume": 500, "bid_above": 0,
        "max_spread_fraction_of_mid": 0.10, "min_mid": 0.25, "max_quote_age_seconds": 60,
    },
    "candidate": {
        "min_premium_5m": 50_000, "min_burst": 3.0, "burst_average_floor": 1.0,
        "outside_watched_set": True, "catalogued": True, "confirm_windows": 2,
    },
    "rank": ["premium_5m desc", "burst desc", "contract_ticker asc"],
    "side": {
        "demand": "iv up and option above its delta-implied move", "supply": "iv down and option below it",
        "otherwise": "UNCLEAR", "contract_type_alone_is_direction": False,
    },
    "swap": {
        "same_underlying_only": True,
        "max_per_name_per_window": 2, "max_per_window": 8,
        "max_per_name_per_session": 6, "max_per_session": 48,
        "max_replaced_fraction_of_original": 0.5,
        "min_calls_per_name": 8, "min_puts_per_name": 8,
        "eviction_side": "same side first",
    },
    "eviction": {
        "idle_windows": 3, "flow_quiet_minutes": 15, "flow_unknown_protects": True,
        "protect_session_package_legs": True, "packages_unknown_protects": True,
        "protect_promoted_windows": 6, "evicted_never_repromoted": True,
        "rank": ["idle windows desc", "day volume asc", "open interest asc", "contract_ticker asc"],
    },
    "timing": {
        "skip_first_windows": 2, "stop_minutes_before_close": 30,
        "require_complete_capture": True, "require_previous_window": True,
    },
    "outcome_minutes": [15, 30, 60],
    "outcome_tracking_minutes": 90,
    "reserve_hypothesis": {
        "sizes": [8, 16, 24], "frozen_at": "first evaluated window of the name",
        "static_filters": ["DTE", "DELTA", "OI", "NO_BID", "SPREAD", "MID"],
        "rank": ["open interest desc", "abs(|delta|-0.5) asc", "contract_ticker asc"],
        "outside": "real watched set",
    },
}

_TRADABLE = POLICY["tradable"]
_CANDIDATE = POLICY["candidate"]


# ---- log lines --------------------------------------------------------------------------------------------------------

def _dumps(document: Mapping[str, object]) -> str:
    return json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))


def render_line(event: str, document: Mapping[str, object], limit: int = LINE_BYTE_LIMIT) -> str:
    """`EVENT {json}` under `limit` bytes: the longest lists are halved (marked `truncated`) until it fits; at worst only
    the scalar fields stay."""
    text = _dumps(document)
    if len(event) + 1 + len(text.encode("utf-8")) <= limit:
        return f"{event} {text}"
    trimmed = dict(document)
    trimmed["truncated"] = True
    while True:
        text = _dumps(trimmed)
        if len(event) + 1 + len(text.encode("utf-8")) <= limit:
            return f"{event} {text}"
        lists = [(len(_dumps({"v": value})), key) for key, value in trimmed.items()
                 if isinstance(value, list) and value]
        if not lists:
            break
        _size, key = max(lists)
        trimmed[key] = trimmed[key][: len(trimmed[key]) // 2]
    scalars = {key: value for key, value in trimmed.items()
               if isinstance(value, (int, float, bool)) or value is None or (isinstance(value, str) and len(value) < 200)}
    text = _dumps(scalars)
    if len(event) + 1 + len(text.encode("utf-8")) > limit:
        text = _dumps({key: scalars.get(key) for key in ("mode", "session", "equity_cutoff", "underlying")}
                      | {"truncated": True})
    return f"{event} {text}"


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(render_line(event, document), file=sys.stderr, flush=True)


# ---- plain-row helpers ------------------------------------------------------------------------------------------------

def _number(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _count(value) -> int | None:
    number = _number(value)
    return None if number is None else int(number)


def _moment(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _day(value) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


# ---- row evaluation (port of chain_scan_record.evaluate) -------------------------------------------------------------

def _intervals_since_open(at: datetime, session_open: datetime) -> float:
    return max((at - session_open).total_seconds() / WINDOW_SECONDS, 1.0)


def evaluate_row(
    row: Mapping[str, object],
    prior: tuple | None,
    *,
    session_date: date,
    session_open: datetime,
    equity_cutoff: datetime,
) -> dict[str, object]:
    """One breadth row: the tradable filters (with the reasons it fails), then, when `prior` is the previous window's
    values of the same contract (`prior_values`), its 5-minute volume and premium, burst, IV change, move against its
    delta and the demand / supply hint. The keys are the replay rows' (`chain_scan_record` v3)."""
    ticker = str(row["contract_ticker"]).strip().upper()
    kind = str(row.get("contract_type") or "").strip().lower()
    bid, ask = _number(row.get("bid")), _number(row.get("ask"))
    mid = (bid + ask) / 2.0 if bid is not None and ask is not None and ask > 0 and ask >= bid else None
    spread = (ask - bid) / mid if mid else None
    delta = _number(row.get("local_delta"))
    delta = _number(row.get("delta")) if delta is None else delta
    iv = _number(row.get("local_iv"))
    iv = _number(row.get("implied_volatility")) if iv is None else iv
    spot = _number(row.get("spot"))
    spot = _number(row.get("underlying_price")) if spot is None else spot
    observed = _moment(row.get("observed_at"))
    quote_at = _moment(row.get("quote_at"))
    expiration = _day(row.get("expiration_date"))
    dte = None if expiration is None else (expiration - session_date).days
    oi, vol = _count(row.get("open_interest")), _count(row.get("day_volume"))
    age = (observed - quote_at).total_seconds() if observed is not None and quote_at is not None else None
    reasons = []
    if dte is None or not _TRADABLE["min_dte"] <= dte <= _TRADABLE["max_dte"]:
        reasons.append("DTE")
    if delta is None or not _TRADABLE["min_abs_delta"] <= abs(delta) <= _TRADABLE["max_abs_delta"]:
        reasons.append("DELTA")
    if not oi or oi < _TRADABLE["min_prior_oi"]:
        reasons.append("OI")
    if not vol or vol < _TRADABLE["min_day_volume"]:
        reasons.append("VOLUME")
    if bid is None or bid <= _TRADABLE["bid_above"]:
        reasons.append("NO_BID")
    if spread is None or spread > _TRADABLE["max_spread_fraction_of_mid"]:
        reasons.append("SPREAD")
    if mid is None or mid < _TRADABLE["min_mid"]:
        reasons.append("MID")
    if age is None or age > _TRADABLE["max_quote_age_seconds"]:
        reasons.append("QUOTE_AGE")
    out: dict[str, object] = {
        "c": ticker, "u": str(row.get("underlying") or "").strip().upper(), "type": kind, "dte": dte,
        "strike": _number(row.get("strike_price")), "vol": vol, "oi": oi, "mid": mid, "spread": spread,
        "delta": delta, "iv": iv, "spot": spot, "obs": observed, "tradable": not reasons, "reasons": reasons,
        "vol_oi": (vol / oi) if vol is not None and oi else None,
    }
    previous = equity_cutoff - timedelta(seconds=WINDOW_SECONDS)
    if (
        prior is None or prior[5] != previous or observed is None or prior[4] is None
        or prior[4] >= observed.timestamp() or vol is None or prior[0] is None
    ):
        return out
    prior_vol, prior_mid, prior_iv, prior_spot, prior_epoch = prior[:5]
    prior_obs = datetime.fromtimestamp(prior_epoch, tz=UTC)
    dvol = max(vol - prior_vol, 0)
    average = prior_vol / _intervals_since_open(prior_obs, session_open) if prior_vol else 0.0
    out["dvol"] = dvol
    out["dprem"] = dvol * (mid or 0.0) * 100.0
    out["burst"] = dvol / max(average, _CANDIDATE["burst_average_floor"])
    if iv is not None and prior_iv is not None:
        out["div"] = (iv - prior_iv) * 100.0  # vol points
    if mid is not None and prior_mid and delta is not None and spot is not None and prior_spot:
        out["pvd"] = ((mid - prior_mid) - delta * (spot - prior_spot)) / prior_mid
    last_at = _moment(row.get("last_trade_at"))
    price = _number(row.get("last_trade_price"))
    if last_at is not None and last_at > prior_obs and price is not None and bid is not None and ask is not None:
        out["last"] = "AT_ASK" if price >= ask else "AT_BID" if price <= bid else "INSIDE"
    div, pvd = out.get("div"), out.get("pvd")
    side = "UNCLEAR"
    if div is not None and pvd is not None:
        side = "DEMAND" if div > 0 and pvd > 0 else "SUPPLY" if div < 0 and pvd < 0 else "UNCLEAR"
    out["side"] = side
    sign = 1 if kind.startswith("c") else -1
    out["dir"] = sign if side == "DEMAND" else -sign if side == "SUPPLY" else 0
    return out


# ---- the window's capture states (shared reads) -----------------------------------------------------------------------

CAPTURES_SQL = (
    "SELECT underlying,state,observed_at FROM rt.option_breadth_captures "
    "WHERE session_date=%s AND equity_cutoff=%s ORDER BY underlying,observed_at DESC"
)
ROW_COLUMNS = (
    "contract_ticker", "underlying", "contract_type", "expiration_date", "strike_price", "day_volume",
    "open_interest", "last_trade_price", "last_trade_at", "bid", "ask", "quote_at", "implied_volatility", "delta",
    "local_iv", "local_delta", "spot", "underlying_price", "observed_at",
)


__all__ = [
    "CAPTURES_SQL", "LINE_BYTE_LIMIT", "POLICY", "ROW_COLUMNS", "WINDOW_SECONDS", "evaluate_row", "render_line",
]
