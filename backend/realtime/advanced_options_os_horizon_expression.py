"""G106 A2 (Nov 25 2026, user's yes 16:36 UTC): the OS signal expressed by horizon, RECORD only.

Why: the OS debit verticals that exist today are near-DTE by construction. The D7 / O1 vertical's long leg is the flow
contract; the chain vertical's long leg is the DQ3 ranking's (mostly the next expiry). Their scenarios run 30-60
minutes and they exit at the session close. The OS signal's own target and stop are multi-day sized (Nov 25:
SPY 677.63 / 718.79, AMD -9.4 %, MU -11.8 %). The live session's study (Nov 25 16:30, Black-Scholes on leg IV, entry
ask - bid, exit minus half spreads, ATM long, short at the target) found:
- 2 DTE pays most at the target in a day but bleeds when the stock stays flat;
- 9-23 DTE keeps R/R 0.8-1.4 with flat P/L near 0;
- 36-51 DTE pays too little at the target.
This lane records, per live OS signal, the same debit vertical at several expiries beside each other, so later
sessions can score which horizon the signal actually suits.

Per OS signal (OS1 / OS2 lanes; setup-invalid signals skipped):
- expiries: NEAR (the first listed expiry with DTE >= 1), W1 / W2 / W3 (of the listed expiries within 3 calendar days of
  7 / 14 / 21 DTE, the one with the most day volume summed over the captured rows, open interest breaking ties: a
  liquidity proxy, recorded with its coverage), MATCHED (below); one entry per distinct expiry, every tag it carries;
- MATCHED (a scenario assumption, not a forecast): the "one-sigma time" of the target distance, (|target - spot| / spot
  / daily sigma)^2 exchange sessions, daily sigma = the reference ATM IV / sqrt(252) (reference: the expiry nearest 14
  DTE, else nearest with DTE >= 7), clamped to 1-25; the first listed expiry with at least max(5, 1.5 x those) exchange
  sessions left. None such in the read (to 45 DTE): status INSUFFICIENT_EXPIRY_COVERAGE and no MATCHED expression;
- legs: long = the contract of the trade side nearest |delta| 0.50 (band 0.35-0.65); short = the strike nearest the
  signal's target, further out of the money than the long; both with a fresh two-sided quote at the cutoff (chain
  capture observed by the cutoff, quote <= `max_quote_age_s`); width 0.5-15 % of spot;
- entry: conservative (long ask - short bid) and mid; R/R at expiry on the conservative debit; each leg's spread; the
  quote size is not in the chain capture (usable_size None, size_basis says so); a stable `expression_id`;
- checkpoints S1 / S5 / H: 1, 5 and the matched number of exchange sessions after the entry session (XNYS calendar),
  at the same elapsed time into the session, never past its close (early closes), then never past the expiry close
  (`clipped_to_expiry`); requested and effective times are kept; one with the effective time of an earlier one is
  `duplicate_of` it and is not an independent outcome;
- scenarios (indicative: Black-Scholes, rate 0, dividend 0, each leg's IV, sticky strike; not fills, not
  probabilities): P/L per spread in dollars (conservative entry, four fees, exit at model value minus / plus half each
  leg's spread) at TARGET / FLAT / STOP at each checkpoint, also with both legs' IV +2 and -2 vol points; the horizon
  R/R = P/L at TARGET / -P/L at STOP at H.
Rows: the DQ2 window read of `rt.option_breadth_current` (DTE 0-45, strikes +-15 % of spot), shared with
`REALTIME_V3_OS_EXPRESSION_CATALOG` (RECORD live): the pairs it read are not read again; the rest (or all, with it off)
in one bounded read (savepoint, 2 s statement timeout, never raises). The chain vertical lane that also shared it
(`REALTIME_V3_OS_CHAIN_VERTICAL`) is retired (switch batch 2).

`REALTIME_V3_OS_HORIZON_EXPRESSION` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, nothing kept, no line |
| RECORD | at the native input assembly, per OS lane the documents; after the window's run the
           `OS_HORIZON_EXPRESSION_RECORD {json}` record: lane counts + the new signals, as numbered parts of
           <= 15,000 bytes each (c6's `record_parts`: nothing cut; usually one part) |
Anything else (ON included: nothing consumes it) and the window service refuses to start. No provider call, no write,
no change to a lane, identity, bound set, package or alert. Never fails or delays the window beyond the read above.
Offline scoring of the recorded spreads against later sessions: `scripts/score_os_horizon_expressions.py`.

Fix session Nov 28 (P2-4): a spread ceiling for the W2 (14 DTE) expression, `REALTIME_V3_OS_HORIZON_SPREAD_CEILING` on the
same window service, read per window (only matters with the lane in RECORD). Nov 27: single-name W2 verticals cost a
median 32 % of the package mid in quote spread (55 of 98 above 30 %; APP 208 %, MU 90 %, BAC 80 %) while the monthly
(third Friday) was tighter. The ceiling is `SPREAD_CEILING_OF_MID` (0.30 of the package mid, `spread_of_mid`) on the tags
in `SPREAD_CEILING_TAGS` (W2); the fallback is the listed standard monthly expiry nearest the tag's target DTE, no
shorter than the tag's band (target - week_window_days), inside the read:
| OFF (default, unset, blank) | today's record, byte for byte (no ceiling field anywhere, same policy sha) |
| RECORD | the W2 expression above the ceiling carries `spread_ceiling` {status WOULD_MOVE / FALLBACK_ABOVE_CEILING /
           ALREADY_MONTHLY / NO_MONTHLY_IN_READ / FALLBACK_<reason>, the fallback expiry, its spread and expression id};
           tags and expressions are unchanged; lane counts by status, the setting and window lines name the ceiling |
| ON     | the same, and when the monthly's expression is at or under the ceiling the W2 tag moves to it (status MOVED;
           the monthly entry gets `spread_ceiling.moved_from`; an entry left without tags is dropped); else W2 stays |
Anything else: the window service refuses to start (`prepare_os_horizon_expression`); a bad value seen in a window is
OFF there (never fails the window). The lane stays record-only either way: ON changes only what this record lists.
"""
from __future__ import annotations

import math
import os
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from enum import Enum
from functools import lru_cache
from typing import Callable, Mapping, Sequence

from .contracts import canonical_sha256

OS_HORIZON_EXPRESSION_SETTING = "REALTIME_V3_OS_HORIZON_EXPRESSION"
OS_HORIZON_EXPRESSION_SETTING_EVENT = "OS_HORIZON_EXPRESSION_SETTING"
OS_HORIZON_EXPRESSION_RECORD_EVENT = "OS_HORIZON_EXPRESSION_RECORD"
OS_HORIZON_EXPRESSION_RECORD_FAILED_EVENT = "OS_HORIZON_EXPRESSION_RECORD_FAILED"
VERSION = "os-horizon-expression-record-v2"
LINE_BYTE_LIMIT = 15_000
# New signals listed per lane and window (the rest counted, `truncated`, and recorded at a later window). A window has
# 10-20 live OS signals; after the first windows of a session only the new ones (a few) are listed.
_SIGNAL_LIMIT = 40


class OSHorizonExpressionMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def parse_os_horizon_expression_mode(raw: object) -> OSHorizonExpressionMode:
    if isinstance(raw, OSHorizonExpressionMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{OS_HORIZON_EXPRESSION_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or OSHorizonExpressionMode.OFF.value
    if value == "ON":
        raise ValueError(f"{OS_HORIZON_EXPRESSION_SETTING} must be OFF or RECORD, not {raw!r} (ON is refused: the "
                         "horizon expression is record-only, nothing acts on it)")
    try:
        return OSHorizonExpressionMode(value)
    except ValueError:
        raise ValueError(f"{OS_HORIZON_EXPRESSION_SETTING} must be OFF or RECORD, not {raw!r}") from None


def os_horizon_expression_mode(environ: Mapping[str, str] | None = None) -> OSHorizonExpressionMode:
    """`REALTIME_V3_OS_HORIZON_EXPRESSION`; unset or blank is OFF. Anything but OFF or RECORD raises (ON included)."""
    return parse_os_horizon_expression_mode(
        (os.environ if environ is None else environ).get(OS_HORIZON_EXPRESSION_SETTING))


# Fix session Nov 28 (P2-4): the W2 spread ceiling (module docstring).
OS_HORIZON_SPREAD_CEILING_SETTING = "REALTIME_V3_OS_HORIZON_SPREAD_CEILING"
SPREAD_CEILING_OF_MID = 0.30
SPREAD_CEILING_TAGS = ("W2",)
_TAG_ORDER = ("NEAR", "W1", "W2", "W3", "MATCHED")


class OSHorizonSpreadCeilingMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def os_horizon_spread_ceiling_mode(environ: Mapping[str, str] | None = None) -> OSHorizonSpreadCeilingMode:
    """`REALTIME_V3_OS_HORIZON_SPREAD_CEILING`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    raw = (os.environ if environ is None else environ).get(OS_HORIZON_SPREAD_CEILING_SETTING)
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{OS_HORIZON_SPREAD_CEILING_SETTING} must be OFF, RECORD or ON, not {raw!r}")
    value = (raw or "").strip().upper() or OSHorizonSpreadCeilingMode.OFF.value
    try:
        return OSHorizonSpreadCeilingMode(value)
    except ValueError:
        raise ValueError(f"{OS_HORIZON_SPREAD_CEILING_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def _spread_ceiling_in_window(environ: Mapping[str, str] | None) -> OSHorizonSpreadCeilingMode:
    """The ceiling mode for one window: a bad value is OFF here (the service refused it at start)."""
    try:
        return os_horizon_spread_ceiling_mode(environ)
    except Exception:  # noqa: BLE001 - never fail a window on the setting
        return OSHorizonSpreadCeilingMode.OFF


def spread_ceiling_document() -> dict:
    return {"setting": OS_HORIZON_SPREAD_CEILING_SETTING, "ceiling_of_mid": SPREAD_CEILING_OF_MID,
            "tags": list(SPREAD_CEILING_TAGS),
            "fallback": "the listed standard monthly expiry (third Friday; the session before it when that Friday is "
                        "not an exchange session) nearest the tag's target DTE, no shorter than target - "
                        "week_window_days, in the read; ON moves the tag only when that expression is at or under the "
                        "ceiling"}


@dataclass(frozen=True)
class HorizonExpressionPolicy:
    version: str = VERSION
    max_quote_age_s: int = 300
    long_abs_delta: tuple = (0.35, 0.65)
    long_delta_target: float = 0.50
    min_width_fraction: float = 0.005
    max_width_fraction: float = 0.15
    week_targets_dte: tuple = (7, 14, 21)
    week_window_days: int = 3
    checkpoint_sessions: tuple = (("S1", 1), ("S5", 5))
    reference_iv_dte: int = 14
    minimum_reference_dte: int = 7
    minimum_matched_sessions: int = 5
    matched_buffer: float = 1.5
    horizon_trading_sessions: tuple = (1, 25)
    iv_shift: float = 0.02
    fee_per_contract: float = 0.65
    multiplier: int = 100
    applied: bool = False
    execution_permission: bool = False


POLICY_REASONS = {
    "expiries": "NEAR = today's near-DTE expression; W1-W3 = the 1-3 week band the Nov 25 study favoured; MATCHED = the "
                "expiry the signal's own target distance suggests, when one has enough sessions",
    "week_expiry": "W1-W3: of the listed expiries within 3 calendar days of 7 / 14 / 21 DTE, the one with the most day "
                   "volume summed over the captured rows (open interest breaks ties, then the nearest, then the earlier). "
                   "A liquidity proxy from the chain capture, not a measured fill quality",
    "matched": "a scenario assumption, not a forecast: the trading sessions over which one daily sigma (ATM IV / sqrt "
               "252) compounds to the target distance (1-25), and the first expiry with at least max(5, 1.5 x those) "
               "exchange sessions left; none such in the read = INSUFFICIENT_EXPIRY_COVERAGE (no MATCHED expression)",
    "checkpoints": "S1 / S5 / H = 1, 5 and the matched number of exchange sessions after the entry session (XNYS "
                   "calendar: weekends and holidays skipped), at the same elapsed time into that session, never past its "
                   "close (early closes included), then never past the expiry close (clipped_to_expiry); a checkpoint "
                   "whose effective time equals an earlier one is marked duplicate_of and is not an independent outcome",
    "long_abs_delta": "an at-the-money long (the study's ATM long), 0.35-0.65",
    "short": "the strike nearest the signal's target: the vertical pays its maximum where the signal says the move ends",
    "width": "0.5 % of spot (the O1 vertical's floor) to 15 % (OS targets were 2-14 % away on Nov 25)",
    "scenarios": "indicative P/L per spread: conservative entry (long ask - short bid), four x $0.65 fees, exit at "
                 "Black-Scholes value (rate 0, dividend 0, each leg's IV, sticky strike) minus / plus half the leg's "
                 "spread, at each checkpoint; IV +-2 vol points on both legs. Not fills, not probabilities",
    "spread_of_mid": "(long ask - bid + short ask - bid) / package mid: the round-trip quote cost as a share of the "
                     "package mid (a friction measure, not a return)",
}

_VALUATION = "INDICATIVE_BLACK_SCHOLES_R0_Q0"
_SIZE_BASIS = "UNAVAILABLE: the chain capture carries no quote sizes"
_OI_BASIS = "provider open interest as captured (the provider's last published value, normally the prior close)"


@lru_cache(maxsize=1)
def _calendar():
    from options.calendar import OptionExchangeCalendar

    return OptionExchangeCalendar("XNYS")


def _session_of(cutoff: datetime) -> date:
    from .advanced_options_os_expression_catalog import exchange_date

    return exchange_date(cutoff)


def sessions_to_expiry(session: date, expiration: date) -> int:
    """Exchange sessions after `session` up to and including the expiry's last trading session."""
    calendar = _calendar()
    last = calendar.expiration_cutoff(expiration).date()  # the expiry's last session (its close is on that UTC date)
    if last <= session:
        return 0
    return calendar.sessions_between(session, last)


def session_checkpoint(cutoff: datetime, sessions_ahead: int) -> tuple[date, datetime]:
    """(session, requested time): the `sessions_ahead`-th exchange session after the cutoff's, at the same elapsed time
    into the session as the cutoff, never past that session's close (early closes included)."""
    calendar = _calendar()
    session = _session_of(cutoff)
    try:
        offset = cutoff - calendar.session_open(session)
    except Exception:  # noqa: BLE001 - a cutoff outside a session: start of the next one
        offset = timedelta(0)
        session = calendar.session_on_or_after(session)
    target = session
    for _ in range(int(sessions_ahead)):
        target = calendar.next_session_date(target)
    requested = min(calendar.session_open(target) + max(offset, timedelta(0)), calendar.session_close(target))
    return target, requested


def checkpoints(cutoff: datetime, expiration: date, *, horizon_sessions: int | None,
                policy_value: "HorizonExpressionPolicy") -> dict[str, dict]:
    """S1 / S5 / H for one expression (pure but for the calendar): requested and effective times, the session, whether
    the expiry close clipped it, and which earlier checkpoint it duplicates (the same effective time)."""
    from .advanced_options_spread_legs import expiry_close

    close = expiry_close(expiration)
    out: dict[str, dict] = {}
    seen: dict[datetime, str] = {}
    plan = list(policy_value.checkpoint_sessions) + [("H", int(horizon_sessions or 1))]
    for label, ahead in plan:
        session, requested = session_checkpoint(cutoff, ahead)
        effective = min(requested, close)
        out[label] = {"sessions": int(ahead), "session": session.isoformat(),
                      "requested": requested.isoformat(timespec="minutes"),
                      "effective": effective.isoformat(timespec="minutes"),
                      "clipped_to_expiry": effective < requested, "duplicate_of": seen.get(effective)}
        seen.setdefault(effective, label)
    return out


@lru_cache(maxsize=1)
def policy() -> tuple[dict, str]:
    document = {**{key: (list(value) if isinstance(value, tuple) else value)
                   for key, value in asdict(HorizonExpressionPolicy()).items()},
                "reasons": POLICY_REASONS,
                "rows": "rt.option_breadth_current at the cutoff (DQ2 window read, shared window cache)",
                "price_basis": "CONSERVATIVE (long ask - short bid); MID beside it",
                "model": "Black-Scholes at each leg's IV (rate 0), per share x 100"}
    return document, canonical_sha256(document)


def prepare_os_horizon_expression(environ: Mapping[str, str] | None = None) -> OSHorizonExpressionMode:
    """The window service's start check (raises when invalid); RECORD loads the lane's modules here."""
    mode = os_horizon_expression_mode(environ)
    os_horizon_spread_ceiling_mode(environ)  # P2-4: an invalid ceiling value refuses the start too
    if mode is OSHorizonExpressionMode.RECORD:
        try:
            from . import advanced_options_os_expression_record, advanced_options_spread_legs  # noqa: F401
        except Exception:  # noqa: BLE001 - the first window then says why
            pass
    return mode


def _emit(event: str, document: Mapping[str, object]) -> None:
    from .advanced_options_levels import render_line

    print(render_line(event, document, LINE_BYTE_LIMIT), file=sys.stderr, flush=True)


def log_os_horizon_expression_setting(mode: OSHorizonExpressionMode, emit: Callable = _emit,
                                      environ: Mapping[str, str] | None = None) -> None:
    if mode is OSHorizonExpressionMode.OFF:
        return
    try:
        document, sha = policy()
        line = {"mode": mode.value, "setting": OS_HORIZON_EXPRESSION_SETTING, "version": VERSION, "applied": False,
                "policy": document, "policy_sha256": sha}
        ceiling = _spread_ceiling_in_window(environ)
        if ceiling is not OSHorizonSpreadCeilingMode.OFF:  # P2-4: OFF keeps the line as it was
            line["spread_ceiling"] = {"mode": ceiling.value, **spread_ceiling_document()}
        emit(OS_HORIZON_EXPRESSION_SETTING_EVENT, line)
    except Exception:  # noqa: BLE001
        pass


# ---- the rule (pure) -------------------------------------------------------------------------------------------------

def _fresh(rows: Sequence[object], *, cutoff: datetime) -> dict[str, object]:
    newest: dict[str, object] = {}
    for row in rows:
        if row.observed_at is None or row.observed_at > cutoff:
            continue
        seen = newest.get(row.contract_ticker)
        if seen is None or row.observed_at > seen.observed_at:
            newest[row.contract_ticker] = row
    return newest


def _usable(row, *, cutoff: datetime, policy_value: HorizonExpressionPolicy) -> bool:
    from .advanced_options_spread_legs import quote_problem

    return (quote_problem(bid=row.bid, ask=row.ask, quote_at=row.quote_at, observed_at=row.observed_at,
                          cutoff=cutoff, max_quote_age_s=policy_value.max_quote_age_s) is None
            and row.iv is not None and row.iv > 0)


def expiry_liquidity(rows: Sequence[object]) -> dict[date, dict]:
    """Per expiry of the captured rows: rows, summed day volume and open interest, observed range (pure)."""
    out: dict[date, dict] = {}
    for row in rows:
        item = out.setdefault(row.expiration, {"rows": 0, "day_volume": 0, "open_interest": 0, "first": None,
                                               "last": None})
        item["rows"] += 1
        item["day_volume"] += int(row.day_volume or 0)
        item["open_interest"] += int(row.open_interest or 0)
        if row.observed_at is not None:
            item["first"] = row.observed_at if item["first"] is None else min(item["first"], row.observed_at)
            item["last"] = row.observed_at if item["last"] is None else max(item["last"], row.observed_at)
    return out


def horizon_expiries(expiries: Sequence[date], *, session: date, matched: date | None,
                     policy_value: HorizonExpressionPolicy,
                     liquidity: Mapping[date, Mapping[str, int]] | None = None) -> dict[date, list[str]]:
    """{expiry: tags} for NEAR, W1-W3 and MATCHED (pure). `expiries`: the listed expiries read for the signal;
    `liquidity`: per expiry the captured rows' summed `day_volume` and `open_interest` (W1-W3: most day volume within
    `week_window_days` of the target DTE, open interest breaks ties, then the nearest, then the earlier)."""
    listed = sorted({value for value in expiries if (value - session).days >= 1})
    tags: dict[date, list[str]] = {}
    if not listed:
        return tags
    known = liquidity or {}
    tags.setdefault(listed[0], []).append("NEAR")
    for index, target in enumerate(policy_value.week_targets_dte, start=1):
        near = [value for value in listed if abs((value - session).days - target) <= policy_value.week_window_days]
        chosen = (
            max(near, key=lambda value: (int((known.get(value) or {}).get("day_volume", 0)),
                                         int((known.get(value) or {}).get("open_interest", 0)),
                                         -abs((value - session).days - target), -value.toordinal()))
            if near
            else min(listed, key=lambda value: (abs((value - session).days - target), value))
        )
        tags.setdefault(chosen, []).append(f"W{index}")
    if matched is not None and matched in listed:
        tags.setdefault(matched, []).append("MATCHED")
    return dict(sorted(tags.items()))


def _atm_iv(rows: Sequence[object], expiry: date, *, spot: float) -> float | None:
    side = [row for row in rows if row.expiration == expiry and row.iv is not None and row.iv > 0]
    if not side:
        return None
    return float(min(side, key=lambda row: (abs(row.strike - spot), row.contract_ticker)).iv)


def matched_horizon(rows: Sequence[object], *, session: date, spot: float, target: float,
                    policy_value: HorizonExpressionPolicy) -> dict:
    """The MATCHED horizon (pure but for the calendar): reference IV, daily sigma, the one-sigma time in exchange
    sessions (a scenario assumption), the sessions the expiry must cover, and the expiry; `status`
    INSUFFICIENT_EXPIRY_COVERAGE (expiry None) when no listed expiry in the read covers them."""
    listed = sorted({row.expiration for row in rows if (row.expiration - session).days >= 1})
    result = {"distance_pct": round(abs(target - spot) / spot * 100.0, 3), "reference_expiry": None, "iv_ref": None,
              "trading_sessions": None, "required_sessions": None, "expiry": None, "status": None,
              "basis": "SCENARIO_ASSUMPTION_NOT_FORECAST"}
    if not listed:
        result.update(status="NO_LISTED_EXPIRY", reason="NO_LISTED_EXPIRY")
        return result
    week_or_more = [value for value in listed if (value - session).days >= policy_value.minimum_reference_dte]
    reference = min(week_or_more or listed,
                    key=lambda value: (abs((value - session).days - policy_value.reference_iv_dte), value))
    iv = _atm_iv(rows, reference, spot=spot)
    result["reference_expiry"] = reference.isoformat()
    if iv is None:
        result.update(status="REFERENCE_IV_UNAVAILABLE", reason="REFERENCE_IV_UNAVAILABLE")
        return result
    sigma = iv / math.sqrt(252.0)
    low, high = policy_value.horizon_trading_sessions
    trading = max(low, min(high, round((abs(target - spot) / spot / sigma) ** 2))) if sigma > 0 else high
    required = max(policy_value.minimum_matched_sessions, math.ceil(policy_value.matched_buffer * trading))
    covered = [(value, sessions_to_expiry(session, value)) for value in listed]
    expiry = next((value for value, sessions in covered if sessions >= required), None)
    farthest, farthest_sessions = covered[-1]
    result.update(iv_ref=round(iv, 4), daily_sigma_pct=round(sigma * 100.0, 3), trading_sessions=int(trading),
                  required_sessions=int(required), farthest_expiry=farthest.isoformat(),
                  farthest_sessions=int(farthest_sessions))
    if expiry is None:
        result.update(status="INSUFFICIENT_EXPIRY_COVERAGE", reason="INSUFFICIENT_EXPIRY_COVERAGE")
    else:
        result.update(status="MATCHED", expiry=expiry.isoformat(),
                      expiry_sessions=int(dict(covered)[expiry]))
    return result


def choose_legs(rows: Sequence[object], *, expiry: date, call: bool, spot: float, target: float, cutoff: datetime,
                policy_value: HorizonExpressionPolicy) -> tuple[object, object] | str:
    """(long, short) at one expiry or the reason none qualifies (pure). `rows`: newest rows of the trade side."""
    usable = [row for row in rows if row.expiration == expiry and _usable(row, cutoff=cutoff, policy_value=policy_value)]
    low, high = policy_value.long_abs_delta
    longs = [row for row in usable if row.delta is not None and low <= abs(float(row.delta)) <= high]
    if not longs:
        return "OSHE_NO_ATM_LONG"
    long = min(longs, key=lambda row: (abs(abs(float(row.delta)) - policy_value.long_delta_target),
                                       row.contract_ticker))
    if (target <= long.strike) if call else (target >= long.strike):
        return "OSHE_TARGET_NOT_BEYOND_LONG"
    shorts = [row for row in usable if (row.strike > long.strike if call else row.strike < long.strike)]
    if not shorts:
        return "OSHE_NO_FURTHER_OTM_ROW"
    short = min(shorts, key=lambda row: (abs(row.strike - target), row.contract_ticker))
    width = abs(short.strike - long.strike) / spot
    if width < policy_value.min_width_fraction:
        return "OSHE_WIDTH_BELOW"
    if width > policy_value.max_width_fraction:
        return "OSHE_WIDTH_ABOVE"
    return long, short


def _pl(long, short, *, call: bool, level: float, at: datetime, conservative: float, iv_shift: float,
        policy_value: HorizonExpressionPolicy) -> float:
    from .advanced_options_spread_legs import bs_value, years_to_expiry

    years = years_to_expiry(long.expiration, at)
    value_long = bs_value(call, spot=level, strike=long.strike, years=years, iv=max(0.01, float(long.iv) + iv_shift))
    value_short = bs_value(call, spot=level, strike=short.strike, years=years, iv=max(0.01, float(short.iv) + iv_shift))
    exit_value = (value_long - (long.ask - long.bid) / 2.0) - (value_short + (short.ask - short.bid) / 2.0)
    fees = 4 * policy_value.fee_per_contract
    return round((exit_value - conservative) * policy_value.multiplier - fees, 1)


def expression_id(session: date, signal_key: Sequence, expiry: date, long_ticker: str, short_ticker: str) -> str:
    """Stable across restarts and windows: the session, the signal's levels and the exact legs."""
    return canonical_sha256({"session": session.isoformat(), "signal": list(signal_key), "expiry": expiry.isoformat(),
                             "legs": [long_ticker, short_ticker]})[:24]


def expiry_entry(long, short, *, tags: Sequence[str], call: bool, spot: float, target: float, stop: float,
                 cutoff: datetime, horizon_sessions: int | None, policy_value: HorizonExpressionPolicy,
                 coverage: Mapping[str, object] | None = None, signal_key: Sequence | None = None) -> dict | str:
    """One expiry's vertical: entry, R/R, the checkpoints and the scenario grid (pure but for the calendar)."""
    conservative = long.ask - short.bid
    mid = (long.bid + long.ask) / 2.0 - (short.bid + short.ask) / 2.0
    width = abs(short.strike - long.strike)
    if not conservative > 0 or not mid > 0:
        return "OSHE_NON_POSITIVE_DEBIT"
    if conservative >= width:
        return "OSHE_DEBIT_NOT_BELOW_WIDTH"
    session = _session_of(cutoff)
    points = checkpoints(cutoff, long.expiration, horizon_sessions=horizon_sessions, policy_value=policy_value)
    grid: dict[str, dict[str, list[float]]] = {}
    for label, shift in (("base", 0.0), ("iv+2", policy_value.iv_shift), ("iv-2", -policy_value.iv_shift)):
        grid[label] = {
            name: [_pl(long, short, call=call, level=level, at=datetime.fromisoformat(point["effective"]),
                       conservative=conservative, iv_shift=shift, policy_value=policy_value)
                   for level in (target, spot, stop)]
            for name, point in points.items()}
    target_h, _flat_h, stop_h = grid["base"]["H"]
    long_spread, short_spread = long.ask - long.bid, short.ask - short.bid
    return {
        "expression_id": expression_id(session, signal_key or (), long.expiration, long.contract_ticker,
                                       short.contract_ticker),
        "tags": list(tags), "expiry": long.expiration.isoformat(), "dte": (long.expiration - session).days,
        "sessions_to_expiry": sessions_to_expiry(session, long.expiration),
        "long": long.contract_ticker, "short": short.contract_ticker, "long_strike": long.strike,
        "short_strike": short.strike, "long_delta": round(float(long.delta), 3),
        "iv": [round(float(long.iv), 4), round(float(short.iv), 4)],
        "debit": round(conservative, 4), "mid": round(mid, 4), "width": round(width, 4),
        "rr_expiry": round((width - conservative) / conservative, 3),
        "rr_horizon": None if stop_h >= 0 else round(target_h / -stop_h, 3),
        "leg_spreads": [round(long_spread, 4), round(short_spread, 4)],
        "spread_of_mid": round((long_spread + short_spread) / mid, 4),
        "leg_quote_at": [None if long.quote_at is None else long.quote_at.isoformat(timespec="seconds"),
                         None if short.quote_at is None else short.quote_at.isoformat(timespec="seconds")],
        "usable_size": None, "size_basis": _SIZE_BASIS, "oi_basis": _OI_BASIS,
        "coverage": dict(coverage or {}), "valuation": _VALUATION,
        "checkpoints": points,
        "pl": grid["base"], "pl_iv_up": grid["iv+2"], "pl_iv_down": grid["iv-2"],
    }


def standard_monthly(expiry: date) -> bool:
    """The standard monthly expiry of its month: the third Friday, or the session before it when that Friday is not
    an exchange session (Good Friday). Pure but for the calendar."""
    first = expiry.replace(day=1)
    third_friday = first + timedelta(days=(4 - first.weekday()) % 7 + 14)
    if expiry == third_friday:
        return True
    if expiry != third_friday - timedelta(days=1):
        return False
    try:
        return _calendar().session_on_or_after(third_friday) != third_friday
    except Exception:  # noqa: BLE001 - outside the calendar: not a monthly
        return False


def monthly_fallback_expiry(expiries: Sequence[date], *, session: date, tag: str,
                            policy_value: HorizonExpressionPolicy) -> date | None:
    """P2-4: the listed standard monthly expiry nearest the week tag's target DTE, at least target - week_window_days
    (and 1) DTE; None when the read lists none."""
    target = policy_value.week_targets_dte[int(tag[1:]) - 1]
    low = max(1, target - policy_value.week_window_days)
    listed = sorted({value for value in expiries if (value - session).days >= low and standard_monthly(value)})
    if not listed:
        return None
    return min(listed, key=lambda value: (abs((value - session).days - target), value))


def _ordered_tags(tags) -> list[str]:
    return sorted(set(tags), key=lambda tag: (_TAG_ORDER.index(tag) if tag in _TAG_ORDER else len(_TAG_ORDER), tag))


def apply_spread_ceiling(built: list[dict], *, mode: OSHorizonSpreadCeilingMode, side: Sequence[object], call: bool,
                         spot: float, target: float, stop: float, cutoff: datetime, horizon_sessions: int | None,
                         liquidity: Mapping[date, Mapping[str, object]], signal_key: Sequence,
                         policy_value: HorizonExpressionPolicy) -> tuple[list[dict], list[dict]]:
    """P2-4 (pure but for the calendar): the W2 ceiling on one signal's built expressions -> (expressions, decisions),
    one decision per tag over the ceiling. RECORD annotates, ON may move the tag to the monthly (module docstring).
    OFF: (`built` itself, untouched, [])."""
    if mode is OSHorizonSpreadCeilingMode.OFF or not built:
        return built, []
    session = _session_of(cutoff)
    out = [dict(item, tags=list(item["tags"])) for item in built]
    decisions = []
    for tag in SPREAD_CEILING_TAGS:
        item = next((entry for entry in out if tag in entry["tags"]), None)
        if item is None or not item["spread_of_mid"] > SPREAD_CEILING_OF_MID:
            continue
        fallback = monthly_fallback_expiry([row.expiration for row in side], session=session, tag=tag,
                                           policy_value=policy_value)
        note = {"tag": tag, "ceiling_of_mid": SPREAD_CEILING_OF_MID, "spread_of_mid": item["spread_of_mid"],
                "fallback_expiry": None if fallback is None else fallback.isoformat(), "fallback_spread_of_mid": None,
                "fallback_expression_id": None}
        target_entry = None
        if fallback is None:
            note["status"] = "NO_MONTHLY_IN_READ"
        elif fallback.isoformat() == item["expiry"]:
            note["status"] = "ALREADY_MONTHLY"
        else:
            target_entry = next((entry for entry in out if entry["expiry"] == fallback.isoformat()), None)
            if target_entry is None:
                legs = choose_legs(side, expiry=fallback, call=call, spot=spot, target=target, cutoff=cutoff,
                                   policy_value=policy_value)
                priced = legs
                if not isinstance(legs, str):
                    known = liquidity.get(fallback) or {}
                    coverage = {"rows": known.get("rows", 0), "day_volume": known.get("day_volume", 0),
                                "open_interest": known.get("open_interest", 0),
                                "first_observed": None if known.get("first") is None
                                else known["first"].isoformat(timespec="seconds"),
                                "last_observed": None if known.get("last") is None
                                else known["last"].isoformat(timespec="seconds"),
                                "selection_basis": "MONTHLY_SPREAD_CEILING_FALLBACK"}
                    priced = expiry_entry(*legs, tags=[], call=call, spot=spot, target=target, stop=stop,
                                          cutoff=cutoff, horizon_sessions=horizon_sessions, policy_value=policy_value,
                                          coverage=coverage, signal_key=signal_key)
                if isinstance(priced, str):
                    note["status"] = f"FALLBACK_{priced}"[:80]
                else:
                    target_entry = priced
            if target_entry is not None:
                note.update(fallback_spread_of_mid=target_entry["spread_of_mid"],
                            fallback_expression_id=target_entry["expression_id"])
                if target_entry["spread_of_mid"] > SPREAD_CEILING_OF_MID:
                    note["status"] = "FALLBACK_ABOVE_CEILING"
                else:
                    note["status"] = "MOVED" if mode is OSHorizonSpreadCeilingMode.ON else "WOULD_MOVE"
        item["spread_ceiling"] = note
        decisions.append(note)
        if note["status"] != "MOVED":
            continue
        item["tags"].remove(tag)
        if target_entry not in out:
            out.append(target_entry)
        target_entry["tags"] = _ordered_tags([*target_entry["tags"], tag])
        target_entry["spread_ceiling"] = {"tag": tag, "moved_from": item["expiry"],
                                          "from_spread_of_mid": item["spread_of_mid"],
                                          "from_expression_id": item["expression_id"]}
    return sorted((entry for entry in out if entry["tags"]), key=lambda entry: entry["expiry"]), decisions


def evaluate_signal(signal, *, rows: Sequence[object], spot: float, cutoff: datetime,
                    policy_value: HorizonExpressionPolicy | None = None,
                    spread_ceiling: OSHorizonSpreadCeilingMode = OSHorizonSpreadCeilingMode.OFF) -> dict:
    """One OS signal's verticals by horizon (pure but for the calendar). `rows`: every chain row read for the signal's
    (name, type). `spread_ceiling` (P2-4): the W2 ceiling's mode; OFF (default) = as before."""
    policy_value = policy_value or HorizonExpressionPolicy()
    direction = int(signal.direction)
    call = direction == 1
    target, stop = float(signal.target), float(signal.stop)
    session = _session_of(cutoff)
    name = str(signal.underlyer).upper()
    key = [name, direction, round(target, 4), round(float(stop), 4)]
    entry: dict[str, object] = {"signal_id": str(signal.signal_id), "underlyer": name, "signal_key": key,
                                "session": session.isoformat(), "direction": direction, "spot": round(spot, 4),
                                "target": target, "stop": stop}
    fresh = list(_fresh(rows, cutoff=cutoff).values())
    side = [row for row in fresh if row.call_put == ("C" if call else "P")]
    matched = matched_horizon(side, session=session, spot=spot, target=target, policy_value=policy_value)
    entry["matched"] = matched
    matched_expiry = None if not matched.get("expiry") else date.fromisoformat(matched["expiry"])
    liquidity = expiry_liquidity(side)
    expiries = horizon_expiries([row.expiration for row in side], session=session, matched=matched_expiry,
                                policy_value=policy_value, liquidity=liquidity)
    if not expiries:
        entry["reason"] = "OSHE_NO_LISTED_EXPIRY"
        return entry
    built, rejected = [], {}
    for expiry, tags in expiries.items():
        legs = choose_legs(side, expiry=expiry, call=call, spot=spot, target=target, cutoff=cutoff,
                           policy_value=policy_value)
        if isinstance(legs, str):
            rejected["/".join(tags)] = legs
            continue
        item = liquidity.get(expiry) or {}
        coverage = {"rows": item.get("rows", 0), "day_volume": item.get("day_volume", 0),
                    "open_interest": item.get("open_interest", 0),
                    "first_observed": None if item.get("first") is None else item["first"].isoformat(timespec="seconds"),
                    "last_observed": None if item.get("last") is None else item["last"].isoformat(timespec="seconds"),
                    "selection_basis": "DAY_VOLUME_THEN_OI" if any(tag.startswith("W") for tag in tags) else None}
        priced = expiry_entry(*legs, tags=tags, call=call, spot=spot, target=target, stop=stop, cutoff=cutoff,
                              horizon_sessions=matched.get("trading_sessions"), policy_value=policy_value,
                              coverage=coverage, signal_key=key)
        if isinstance(priced, str):
            rejected["/".join(tags)] = priced
            continue
        built.append(priced)
    if spread_ceiling is not OSHorizonSpreadCeilingMode.OFF:
        built, decisions = apply_spread_ceiling(
            built, mode=spread_ceiling, side=side, call=call, spot=spot, target=target, stop=stop, cutoff=cutoff,
            horizon_sessions=matched.get("trading_sessions"), liquidity=liquidity, signal_key=key,
            policy_value=policy_value)
        if decisions:  # the signal's W2 decision(s), also when the entry it was on is dropped (ON)
            entry["spread_ceiling"] = decisions
    entry["expressions"] = built
    if rejected:
        entry["rejected"] = rejected
    if not built:
        entry["reason"] = "OSHE_NO_EXPRESSION"
    return entry


# ---- the window hook -------------------------------------------------------------------------------------------------

# The current window's documents per lane (the assembly runs up to three times per window: the last one is logged).
_MEMO: dict = {"key": None, "lanes": {}}
# Signals already recorded in full this session: (name, direction, target, stop). A live OS signal repeats in every
# window until it ends; its first sight is the entry the scorer needs, later windows only count it (`repeats`). Marked
# when a window's line is printed, so the assemblies of one window all see the same set. A restart records once more.
_SESSION: dict = {"session": None, "recorded": set()}


def _signal_key(name: str, signal) -> tuple:
    return (name, int(signal.direction), round(float(signal.target), 4), round(float(signal.stop), 4))


def _setup_invalid(invocation) -> bool:
    setup = getattr(getattr(invocation, "outcome", None), "setup", None)
    return bool(setup) and not setup.get("valid")


def lane_document(cursor, plan, detector: str, lane, *, policy_value: HorizonExpressionPolicy | None = None,
                  spread_ceiling: OSHorizonSpreadCeilingMode = OSHorizonSpreadCeilingMode.OFF) -> dict:
    """One OS lane's document for this window (the DQ2 rows, cached per window). Never raises. `spread_ceiling`
    (P2-4): OFF (default) = as before; otherwise each signal's W2 ceiling and the lane's count per ceiling status."""
    started = time.perf_counter()
    policy_value = policy_value or HorizonExpressionPolicy()
    ceiling_counts: Counter = Counter()
    try:
        from .advanced_options_o1_debit_vertical import spots_from_rolling_state
        from .advanced_options_os_expression_record import _WINDOW, _signal_spot, _window_read

        cutoff = plan.cutoff
        if getattr(lane, "blocked_reason_codes", ()):
            return {"detector": detector, "status": "LANE_BLOCKED", "signals": []}
        spots_in = {str(k).upper(): float(v) for k, v in spots_from_rolling_state(plan.rolling_state).items() if v}
        wanted = []
        for invocation in lane.invocations:
            signal = invocation.signal
            wanted.append((invocation, signal, str(signal.underlyer).upper(), _signal_spot(signal, spots_in)))
        session = plan.control_plane.session_date
        recorded = _SESSION["recorded"] if _SESSION["session"] == session else set()
        # Only the (name, type) pairs of signals not recorded yet need rows (the catalog lane's are cached already and
        # not read again).
        pairs = {(name, "call" if int(signal.direction) == 1 else "put"): spot
                 for invocation, signal, name, spot in wanted
                 if spot and not _setup_invalid(invocation) and _signal_key(name, signal) not in recorded}
        read = _window_read(cursor, (str(plan.control_plane.cohort_id), cutoff.isoformat()),
                            session_date=session, cutoff=cutoff, pairs=pairs)
        signals, counts, reasons, seen = [], Counter(), Counter(), set()
        for invocation, signal, name, spot in wanted:
            counts["signals"] += 1
            if _setup_invalid(invocation):
                counts["setup_invalid"] += 1
                continue
            key = _signal_key(name, signal)
            if key in recorded:  # recorded in full at its first sight this session
                counts["repeats"] += 1
                continue
            if key in seen:  # the same name, side, target and stop: one entry per window
                counts["duplicates"] += 1
                continue
            seen.add(key)
            if not spot:
                reasons["OSHE_SPOT_UNAVAILABLE"] += 1
                continue
            try:
                want = "C" if int(signal.direction) == 1 else "P"
                rows = [row for row in _WINDOW["rows"].get(name, ()) if row.call_put == want]
                entry = evaluate_signal(signal, rows=rows, spot=spot, cutoff=cutoff, policy_value=policy_value,
                                        spread_ceiling=spread_ceiling)
            except Exception as error:  # noqa: BLE001 - this signal only
                entry = {"signal_id": str(signal.signal_id), "underlyer": name,
                         "reason": f"OSHE_BUILD_FAILED:{type(error).__name__}"[:80]}
            expressions = entry.get("expressions") or []
            for note in entry.get("spread_ceiling") or ():
                ceiling_counts[note["status"]] += 1
            counts["expressions"] += len(expressions)
            if expressions:
                counts["built"] += 1
            else:
                reasons[entry.get("reason")] += 1
            for value in (entry.get("rejected") or {}).values():
                reasons[value] += 1
            signals.append(entry)
        signals.sort(key=lambda item: (not item.get("expressions"), item.get("underlyer") or "", item["signal_id"]))
        extra = ({} if spread_ceiling is OSHorizonSpreadCeilingMode.OFF
                 else {"spread_ceiling": dict(sorted(ceiling_counts.items()))})
        return {"detector": detector, "status": "OK", **extra,
                "read": {key: read.get(key) for key in ("status", "ms", "row_count", "truncated", "error")},
                "signals_n": counts["signals"], "new": len(seen), "repeats": counts["repeats"],
                "duplicates": counts["duplicates"],
                "built": counts["built"], "expressions": counts["expressions"],
                "setup_invalid": counts["setup_invalid"],
                "rejected": dict(sorted((str(k), v) for k, v in reasons.items())),
                "signals": signals[:_SIGNAL_LIMIT], "truncated": len(signals) > _SIGNAL_LIMIT,
                "build_ms": round((time.perf_counter() - started) * 1000, 1)}
    except Exception as error:  # noqa: BLE001 - recording never fails the window
        return {"detector": detector, "status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200],
                "build_ms": round((time.perf_counter() - started) * 1000, 1)}


def _read_all_pairs(cursor, plan, lanes: Mapping[object, object]) -> None:
    """One DQ2 read for every lane's (name, type) pairs of signals not recorded yet and not read yet this window (the
    lanes then find them cached). Nothing is read when the catalog lane already read them."""
    from .advanced_options_o1_debit_vertical import spots_from_rolling_state
    from .advanced_options_os_expression_record import _signal_spot, _window_read

    session = plan.control_plane.session_date
    recorded = _SESSION["recorded"] if _SESSION["session"] == session else set()
    spots_in = {str(k).upper(): float(v) for k, v in spots_from_rolling_state(plan.rolling_state).items() if v}
    pairs = {}
    for lane in lanes.values():
        if getattr(lane, "blocked_reason_codes", ()):
            continue
        for invocation in lane.invocations:
            signal = invocation.signal
            name = str(signal.underlyer).upper()
            spot = _signal_spot(signal, spots_in)
            if spot and not _setup_invalid(invocation) and _signal_key(name, signal) not in recorded:
                pairs[(name, "call" if int(signal.direction) == 1 else "put")] = spot
    if pairs:
        _window_read(cursor, (str(plan.control_plane.cohort_id), plan.cutoff.isoformat()), session_date=session,
                     cutoff=plan.cutoff, pairs=pairs)


def attach_os_horizon_expressions(cursor, plan, lanes: Mapping[object, object], *,
                                  environ: Mapping[str, str] | None = None) -> None:
    """The native input assembly's hook: OFF returns at once (nothing read, nothing kept). RECORD computes each OS
    lane's document and keeps it for this window's line. Lanes are not changed. Never raises."""
    try:
        if os_horizon_expression_mode(environ) is OSHorizonExpressionMode.OFF:
            return
    except Exception:  # noqa: BLE001 - the service refuses to start on an invalid value; never fail a window here
        return
    try:
        key = (str(plan.control_plane.cohort_id), plan.cutoff.isoformat())
        if _MEMO["key"] != key:
            _MEMO.update(key=key, lanes={}, session=plan.control_plane.session_date)
        _read_all_pairs(cursor, plan, lanes)
        ceiling = _spread_ceiling_in_window(environ)  # P2-4, read per window
        for detector, lane in lanes.items():
            name = getattr(detector, "value", str(detector))
            _MEMO["lanes"][name] = lane_document(cursor, plan, name, lane, spread_ceiling=ceiling)
    except Exception as error:  # noqa: BLE001
        _MEMO["lanes"]["_failed"] = {"status": "RECORD_FAILED", "reason": f"{type(error).__name__}: {error}"[:200]}


def window_document(cutoff: datetime, window_id: str | None, lanes: Mapping[str, dict],
                    spread_ceiling: OSHorizonSpreadCeilingMode = OSHorizonSpreadCeilingMode.OFF) -> dict:
    """The window's record: lane counts under `lanes`, every new signal (with its `lane`) under `signals`. With the
    P2-4 ceiling not OFF it names the ceiling (`spread_ceiling`); OFF: the document as before."""
    _document, sha = policy()
    signals = [{**entry, "lane": name} for name, lane in lanes.items() for entry in (lane.get("signals") or ())]
    document = {"contract": VERSION, "mode": OSHorizonExpressionMode.RECORD.value, "applied": False,
                "execution_permission": False, "cutoff": cutoff.isoformat(), "window_id": window_id, "status": "OK",
                "policy_sha256": sha, "built": sum(int(lane.get("built") or 0) for lane in lanes.values()),
                "lanes": {name: {key: value for key, value in lane.items() if key != "signals"}
                          for name, lane in lanes.items()},
                "signals": signals}
    if spread_ceiling is not OSHorizonSpreadCeilingMode.OFF:
        document["spread_ceiling"] = {"mode": spread_ceiling.value, **spread_ceiling_document()}
    return document


def window_parts(document: Mapping[str, object]) -> list[dict]:
    """The record as numbered lines within LINE_BYTE_LIMIT (c6's `record_parts`): nothing is cut; usually one part
    (each signal is recorded once per session, so a window lists a few)."""
    from .advanced_options_levels import record_parts

    return record_parts(document, "signals", LINE_BYTE_LIMIT, event=OS_HORIZON_EXPRESSION_RECORD_EVENT)


def _mark_recorded(session, document: Mapping[str, object]) -> None:
    """The signals this record lists with at least one expression are not recorded again this session."""
    if _SESSION["session"] != session:
        _SESSION.update(session=session, recorded=set())
    for entry in document.get("signals") or ():
        if entry.get("expressions"):
            _SESSION["recorded"].add((entry["underlyer"], int(entry["direction"]),
                                      round(float(entry["target"]), 4), round(float(entry["stop"]), 4)))


def record_os_horizon_expressions(*, cutoff: datetime, window_id: str | None = None,
                                  environ: Mapping[str, str] | None = None, emit: Callable = _emit) -> dict | None:
    """After the window's run: OFF -> None at once. RECORD -> the OS_HORIZON_EXPRESSION_RECORD line(s) with this
    cutoff's lane documents (numbered parts when long; none kept: status NO_ASSEMBLY). Never raises."""
    try:
        if os_horizon_expression_mode(environ) is OSHorizonExpressionMode.OFF:
            return None
    except Exception:  # noqa: BLE001
        return None
    try:
        lanes, session = {}, None
        if _MEMO["key"] is not None and _MEMO["key"][1] == cutoff.isoformat():
            lanes, session = dict(_MEMO["lanes"]), _MEMO.get("session")
        _MEMO.update(key=None, lanes={}, session=None)
        document = window_document(cutoff, window_id, lanes, spread_ceiling=_spread_ceiling_in_window(environ))
        if not lanes:
            document["status"] = "NO_ASSEMBLY"
        parts = window_parts(document)
        for part in parts:
            emit(OS_HORIZON_EXPRESSION_RECORD_EVENT, part)
        if session is not None:
            _mark_recorded(session, document)
        return {"built": document["built"], "parts": len(parts)}
    except Exception as error:  # noqa: BLE001
        try:
            emit(OS_HORIZON_EXPRESSION_RECORD_FAILED_EVENT, {"contract": VERSION, "cutoff": str(cutoff),
                                                             "reason": f"{type(error).__name__}: {error}"[:200]})
        except Exception:  # noqa: BLE001
            pass
        return {"status": "RECORD_FAILED"}


__all__ = [
    "HorizonExpressionPolicy", "OSHorizonExpressionMode", "OSHorizonSpreadCeilingMode",
    "OS_HORIZON_EXPRESSION_RECORD_EVENT", "OS_HORIZON_EXPRESSION_RECORD_FAILED_EVENT", "OS_HORIZON_EXPRESSION_SETTING",
    "OS_HORIZON_EXPRESSION_SETTING_EVENT", "OS_HORIZON_SPREAD_CEILING_SETTING", "POLICY_REASONS",
    "SPREAD_CEILING_OF_MID", "SPREAD_CEILING_TAGS", "apply_spread_ceiling", "attach_os_horizon_expressions",
    "choose_legs", "evaluate_signal", "expiry_entry", "horizon_expiries", "lane_document",
    "log_os_horizon_expression_setting", "matched_horizon", "monthly_fallback_expiry", "os_horizon_expression_mode",
    "os_horizon_spread_ceiling_mode", "parse_os_horizon_expression_mode", "policy", "prepare_os_horizon_expression",
    "record_os_horizon_expressions", "spread_ceiling_document", "standard_monthly", "window_document", "window_parts",
]
