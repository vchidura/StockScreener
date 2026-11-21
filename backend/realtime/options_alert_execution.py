"""G106 DQ6 (Nov 21 2026): executable outcome labels for Option alerts, beside the AO1 / W1-C model-mark series.

The review (`docs/g106/G106_DETECTOR_QUALITY_REVIEW_20261121.md`, DQ6): `options_alert_outcomes` values each alert's
package against its ORIGINAL ENTRY MARKS (model marks, often mid), so its "conservative" exit (bid for bought legs, ask
for sold legs) is not an ask-in / bid-out trade; returns divide by |entry premium|, which for a credit is not a return on
the money at risk; fees and slippage are not deducted. This module adds an explicitly labelled EXECUTION block to each
outcome record, computed from the same quote book and the same points, and leaves every model-mark field unchanged.

Policy `options-alert-execution-v1` (assumptions stated in every record and summary):
  entry     the package's first usable quote point at or after t0 (the same source rules and lags as AO1's horizons,
            target = t0): each BUY leg fills at its ask, each SELL leg at its bid, each moved against the trade by
            `slippage_spread_fraction` x the leg's quoted spread
  exit      at each AO1 point (+h, exit, close) with a value: each BUY leg sells at its bid, each SELL leg buys back at
            its ask, slippage the same way; a missing AO1 point stays missing with AO1's reason
  fees      `fee_per_contract` per contract per fill, on entry and on exit (ratio x legs)
  P&L       exit cash + entry cash - fees, in dollars (multiplier included)
  capital   the package's maximum loss at its expiry from the executable entry (single expiry: the intrinsic payoff at
  at risk   every strike, at 0 and beyond the highest strike, plus entry cash, minus both fills' fees; a long option or
            debit spread = debit + fees; a credit vertical = width - credit + fees); None with a basis for a package
            whose loss is unbounded (net short calls) or that spans expiries
  returns   P&L / capital at risk (the comparable return), and P&L / executable debit for debits
  quality   per point: the quote time distance from its target (AO1 lag / age) and each leg's NBBO age (valid_at -
            quote_at); coverage = points valued / alerts
Missing stays missing: no entry quote -> every execution point is MISSING (`NO_EXECUTABLE_ENTRY`); nothing is filled
from a model mark. Aggregation by setup (session, detector, underlying, direction): repeated alerts of one setup are one
sample (the setup's first alert, and the mean of its alerts), so repeated windows are not counted as independent.
"""
from __future__ import annotations

import hashlib
import json
import statistics
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime

from . import options_alert_outcomes as oao

EXECUTION_POLICY_VERSION = "options-alert-execution-v1"
NO_EXECUTABLE_ENTRY = "NO_EXECUTABLE_ENTRY"
QUOTE_NOT_IN_BOOK = "QUOTE_NOT_IN_BOOK"
UNBOUNDED = "UNBOUNDED"
MULTI_EXPIRY = "MULTI_EXPIRY"
NO_STRIKES = "NO_STRIKES"


@dataclass(frozen=True)
class ExecutionPolicy:
    fee_per_contract: float = 0.65          # USD per option contract per fill (entry and exit each); stated, not measured
    slippage_spread_fraction: float = 0.0   # beyond the touch, x each leg's quoted spread, per fill

    def __post_init__(self):
        if not (self.fee_per_contract >= 0):
            raise ValueError("fee_per_contract must be >= 0")
        if not (0 <= self.slippage_spread_fraction <= 1):
            raise ValueError("slippage_spread_fraction must be between 0 and 1")

    def identity(self) -> dict:
        return {"version": EXECUTION_POLICY_VERSION, **asdict(self),
                "entry": "first usable quote point at or after t0 (AO1 horizon rules, target t0): ask for BUY legs, "
                         "bid for SELL legs, minus/plus slippage",
                "exit": "each AO1 point's quotes: bid for BUY legs, ask for SELL legs, minus/plus slippage",
                "fees": "fee_per_contract x contracts, on entry and on exit"}

    @property
    def sha256(self) -> str:
        return hashlib.sha256(json.dumps(self.identity(), sort_keys=True, separators=(",", ":")).encode()).hexdigest()


# --- fills -----------------------------------------------------------------------------------------------------------

def _cash(leg: oao.Leg, quote: oao.Quote, *, opening: bool, policy: ExecutionPolicy) -> float:
    """Cash flow per share for one fill of one leg (negative = paid): opening buys a BUY leg / sells a SELL leg."""
    slip = policy.slippage_spread_fraction * (quote.ask - quote.bid)
    buying = (leg.sign > 0) == opening
    if buying:
        return -(quote.ask + slip)
    return max(quote.bid - slip, 0.0)


def _fill(alert: oao.OptionAlert, quotes: Sequence[oao.Quote], *, opening: bool, policy: ExecutionPolicy) -> dict:
    cash = sum(leg.ratio * leg.multiplier * _cash(leg, quote, opening=opening, policy=policy)
               for leg, quote in zip(alert.legs, quotes))
    contracts = sum(leg.ratio for leg in alert.legs)
    return {"cash": cash, "fees": policy.fee_per_contract * contracts,
            "quote_age_s": max((q.valid_at - q.quote_at).total_seconds() if q.quote_at else float("inf")
                               for q in quotes),
            "spreads": [round(q.ask - q.bid, 6) for q in quotes]}


def _quotes_of(book: oao.QuoteBook, alert: oao.OptionAlert, point: Mapping) -> list[oao.Quote] | None:
    """The exact quotes behind an AO1 point (by each leg's source, time and ref), or None if one is not in the book."""
    times, refs, sources = point.get("quote_times"), point.get("quote_refs"), point.get("leg_sources")
    if not times or not sources or len(times) != len(alert.legs):
        return None
    found = []
    for leg, stamp, ref, source in zip(alert.legs, times, refs or [""] * len(times), sources):
        at = oao.parse_ts(stamp)
        series, _ = book.series(source, leg.contract_ticker)
        match = next((q for q in series if q.valid_at == at and q.ref == (ref or "")), None)
        if match is None:
            match = next((q for q in series if q.valid_at == at), None)
        if match is None:
            return None
        found.append(match)
    return found


# --- capital at risk ---------------------------------------------------------------------------------------------------

def capital_at_risk(alert: oao.OptionAlert, entry_cash: float, round_trip_fees: float) -> tuple[float | None, str]:
    """(maximum loss at expiry in dollars, basis). Single expiry only: P&L(S) = intrinsic payoff + entry cash - fees
    at S = 0, every strike and beyond the highest strike; unbounded when the net call position is short."""
    if len({leg.expiration_date for leg in alert.legs}) != 1:
        return None, MULTI_EXPIRY
    if any(leg.strike is None or leg.contract_type not in ("CALL", "PUT") for leg in alert.legs):
        return None, NO_STRIKES
    net_calls = sum(leg.sign * leg.ratio for leg in alert.legs if leg.contract_type == "CALL")
    if net_calls < 0:
        return None, UNBOUNDED
    strikes = sorted({float(leg.strike) for leg in alert.legs})
    grid = [0.0, *strikes, strikes[-1] * 2 + 1]

    def payoff(spot: float) -> float:
        total = 0.0
        for leg in alert.legs:
            intrinsic = max(spot - leg.strike, 0.0) if leg.contract_type == "CALL" else max(leg.strike - spot, 0.0)
            total += leg.sign * leg.ratio * leg.multiplier * intrinsic
        return total

    worst = min(payoff(spot) + entry_cash - round_trip_fees for spot in grid)
    if worst >= 0:
        return 0.0, "NO_LOSS_AT_EXPIRY"
    basis = ("LONG_OPTION" if len(alert.legs) == 1 else
             "DEBIT_MAX_LOSS" if entry_cash < 0 else "CREDIT_MAX_LOSS")
    return -worst, basis


# --- the block ---------------------------------------------------------------------------------------------------------

def _missing_point(reason: str, detail: str | None) -> dict:
    return {"status": "MISSING", "reason": reason, "detail": detail, "at": None, "source": None, "exit_cash": None,
            "fees": None, "pnl_dollars": None, "return_on_risk_pct": None, "return_on_debit_pct": None,
            "distance_from_target_s": None, "quote_age_s": None, "spreads": None}


def _round(value, digits=4):
    return None if value is None else round(value, digits)


def execution_block(alert: oao.OptionAlert, record: Mapping, book: oao.QuoteBook, clock: oao.SessionClock,
                    outcome_policy: oao.OutcomePolicy, policy: ExecutionPolicy) -> dict:
    """The EXECUTION labels for one AO1 record (pure; the record is not changed)."""
    if alert.t0_basis != outcome_policy.t0_basis:
        from dataclasses import replace

        alert = replace(alert, t0_basis=outcome_policy.t0_basis)
    loaded = book.sources()
    sources = [s for s in outcome_policy.source_order if s in loaded]
    names = [f"+{m}" for m in outcome_policy.horizons_min] + ["exit", "close"]
    points_in = {name: (record["horizons"][name] if name.startswith("+") else record[name]) for name in names}
    base = {"policy": EXECUTION_POLICY_VERSION, "policy_sha256": policy.sha256,
            "fee_per_contract": policy.fee_per_contract, "slippage_spread_fraction": policy.slippage_spread_fraction}
    entry_point = oao._horizon(alert, book, clock, outcome_policy, sources, 0)
    entry_quotes = _quotes_of(book, alert, entry_point) if entry_point.get("status") == "OK" else None
    if entry_quotes is None:
        reason = entry_point.get("reason") or QUOTE_NOT_IN_BOOK
        return {**base, "entry": {"status": "MISSING", "reason": reason, "detail": entry_point.get("detail"),
                                  "at": None, "source": None, "cash": None, "fees": None, "debit": None,
                                  "vs_model_entry_dollars": None, "lag_s": None, "quote_age_s": None},
                "capital_at_risk": None, "capital_basis": None,
                "points": {name: _missing_point(NO_EXECUTABLE_ENTRY, reason) for name in names}}
    entry = _fill(alert, entry_quotes, opening=True, policy=policy)
    contracts_fees = entry["fees"]  # the exit fill pays the same contracts
    capital, capital_basis = capital_at_risk(alert, entry["cash"], 2 * contracts_fees)
    debit = -entry["cash"] if entry["cash"] < 0 else None
    model = alert.entry_dollars
    block = {
        **base,
        "entry": {"status": "OK", "reason": None, "detail": None, "at": entry_point["at"],
                  "source": entry_point["source"], "cash": _round(entry["cash"]), "fees": _round(entry["fees"]),
                  "debit": _round(debit), "vs_model_entry_dollars": None if model is None else _round(-entry["cash"] - model),
                  "lag_s": entry_point.get("lag_s"), "quote_age_s": _round(entry["quote_age_s"], 3),
                  "spreads": entry["spreads"]},
        "capital_at_risk": _round(capital), "capital_basis": capital_basis, "points": {},
    }
    t0_entry = oao.parse_ts(entry_point["at"])
    for name, point in points_in.items():
        if point.get("status") != "OK":
            block["points"][name] = _missing_point(point.get("reason") or "MISSING", point.get("detail"))
            continue
        quotes = _quotes_of(book, alert, point)
        if quotes is None:
            block["points"][name] = _missing_point(QUOTE_NOT_IN_BOOK, None)
            continue
        if max(q.valid_at for q in quotes) < t0_entry:
            block["points"][name] = _missing_point("BEFORE_EXECUTABLE_ENTRY", point.get("at"))
            continue
        exit_fill = _fill(alert, quotes, opening=False, policy=policy)
        fees = entry["fees"] + exit_fill["fees"]
        pnl = exit_fill["cash"] + entry["cash"] - fees
        block["points"][name] = {
            "status": "OK", "reason": None, "detail": None, "at": point.get("at"), "source": point.get("source"),
            "exit_cash": _round(exit_fill["cash"]), "fees": _round(fees), "pnl_dollars": _round(pnl),
            "return_on_risk_pct": None if not capital else _round(pnl / capital * 100.0),
            "return_on_debit_pct": None if not debit else _round(pnl / debit * 100.0),
            "distance_from_target_s": point.get("lag_s", point.get("age_s")),
            "quote_age_s": _round(exit_fill["quote_age_s"], 3), "spreads": exit_fill["spreads"],
        }
    return block


def add_execution(records: Sequence[dict], alerts: Sequence[oao.OptionAlert], book: oao.QuoteBook,
                  clock: oao.SessionClock, outcome_policy: oao.OutcomePolicy, policy: ExecutionPolicy) -> list[dict]:
    """The records with an `execution` key each (new dicts; the AO1 fields are unchanged)."""
    by_id = {alert.alert_id: alert for alert in alerts}
    return [{**record, "execution": execution_block(by_id[record["alert_id"]], record, book, clock, outcome_policy,
                                                    policy)} for record in records]


# --- summaries ---------------------------------------------------------------------------------------------------------

def _stats(values) -> dict:
    values = [v for v in values if v is not None]
    if not values:
        return {"n": 0, "mean": None, "median": None, "win": None}
    return {"n": len(values), "mean": round(statistics.fmean(values), 4), "median": round(statistics.median(values), 4),
            "win": round(sum(v > 0 for v in values) / len(values), 4)}


def _quantile(values, q):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    return round(values[min(len(values) - 1, int(q * len(values)))], 3)


def setup_key(record: Mapping) -> tuple:
    return (record["session_date"], record["detector"], record["underlyer"], record["direction"])


def signal_key(record: Mapping) -> tuple | None:
    """G106 DQ6b: (session, signal kind, signal id) of a record with `signal` (--signal-ids); None without an id."""
    signal = record.get("signal") or {}
    if not signal.get("id"):
        return None
    return (record["session_date"], signal["kind"], signal["id"])


def _first_alert_point(members: Sequence[Mapping], point: str, field: str):
    return members[0]["execution"]["points"][point][field]


def pair_by_signal(a: Sequence[Mapping], b: Sequence[Mapping], *, point: str = "exit",
                   field: str = "return_on_risk_pct") -> dict:
    """G106 DQ6b: two outcome sets judged on the same signals (two expression arms, or two detectors' readings of one
    episode) paired per signal: each signal's first alert (by t0) on each side, `point` / `field` of its execution
    block; unpaired signals are counted, never mixed in. Records without a signal id are left out (counted)."""
    def firsts(records):
        out, unidentified = {}, 0
        for record in sorted(records, key=lambda r: r["t0"]):
            key = signal_key(record)
            if key is None:
                unidentified += 1
                continue
            out.setdefault(key, record)
        return out, unidentified

    left, left_missing = firsts(a)
    right, right_missing = firsts(b)
    common = sorted(set(left) & set(right))
    rows, diffs = [], []
    for key in common:
        va = left[key]["execution"]["points"][point][field]
        vb = right[key]["execution"]["points"][point][field]
        diff = None if va is None or vb is None else round(vb - va, 4)
        diffs.append(diff)
        rows.append({"session_date": key[0], "kind": key[1], "signal_id": key[2], "a": va, "b": vb, "b_minus_a": diff,
                     "a_detector": left[key]["detector"], "b_detector": right[key]["detector"]})
    return {"point": point, "field": field, "pairs": len(common), "a_only": len(set(left) - set(right)),
            "b_only": len(set(right) - set(left)), "a_unidentified": left_missing, "b_unidentified": right_missing,
            "a": _stats(row["a"] for row in rows), "b": _stats(row["b"] for row in rows),
            "b_minus_a": _stats(diffs), "rows": rows}


def execution_summary(records: Sequence[dict], outcome_policy: oao.OutcomePolicy) -> dict:
    names = [f"+{m}" for m in outcome_policy.horizons_min] + ["exit", "close"]
    coverage = {}
    for name in names:
        points = [r["execution"]["points"][name] for r in records]
        ok = [p for p in points if p["status"] == "OK"]
        coverage[name] = {
            "alerts": len(points), "valued": len(ok),
            "missing": dict(Counter(p["reason"] for p in points if p["status"] != "OK")),
            "distance_from_target_s": {"median": _quantile([p["distance_from_target_s"] for p in ok], 0.5),
                                       "p90": _quantile([p["distance_from_target_s"] for p in ok], 0.9)},
            "quote_age_s": {"median": _quantile([p["quote_age_s"] for p in ok], 0.5),
                            "p90": _quantile([p["quote_age_s"] for p in ok], 0.9)},
        }
    entries = [r["execution"]["entry"] for r in records]
    by_detector: dict[str, dict] = {}
    for detector in sorted({r["detector"] for r in records}):
        members = [r for r in records if r["detector"] == detector]
        row = {"alerts": len(members)}
        for name in names:
            row[name] = {
                "model_mid_pct": _stats(_model(r, name, "return_mid_pct") for r in members),
                "model_cons_pct": _stats(_model(r, name, "return_cons_pct") for r in members),
                "exec_return_on_risk_pct": _stats(r["execution"]["points"][name]["return_on_risk_pct"]
                                                  for r in members),
                "exec_pnl_dollars": _stats(r["execution"]["points"][name]["pnl_dollars"] for r in members),
            }
        by_detector[detector] = row
    setups: dict[tuple, list[dict]] = defaultdict(list)
    for record in sorted(records, key=lambda r: r["t0"]):
        setups[setup_key(record)].append(record)
    per_setup = []
    for key, members in setups.items():
        first = members[0]["execution"]["points"]
        means = {}
        for name in names:
            values = [m["execution"]["points"][name]["return_on_risk_pct"] for m in members]
            values = [v for v in values if v is not None]
            means[name] = round(statistics.fmean(values), 4) if values else None
        per_setup.append({"session_date": key[0], "detector": key[1], "underlyer": key[2], "direction": key[3],
                          "alerts": len(members),
                          "first_alert_return_on_risk_pct": {n: first[n]["return_on_risk_pct"] for n in names},
                          "mean_return_on_risk_pct": means})
    with_signals = any("signal" in record for record in records)  # G106 DQ6b: --signal-ids
    if with_signals:
        for row, members in zip(per_setup, setups.values()):
            row["signals"] = len({signal_key(m) for m in members} - {None})
            row["unidentified_alerts"] = sum(signal_key(m) is None for m in members)
    by_detector_setups = {}
    for detector in sorted({s["detector"] for s in per_setup}):
        members = [s for s in per_setup if s["detector"] == detector]
        by_detector_setups[detector] = {
            "setups": len(members), "alerts": sum(s["alerts"] for s in members),
            **{name: {"first_alert": _stats(s["first_alert_return_on_risk_pct"][name] for s in members),
                      "setup_mean": _stats(s["mean_return_on_risk_pct"][name] for s in members)} for name in names},
        }
    extra = _signal_summary(records, names) if with_signals else {}
    return {
        **extra,
        "policy": EXECUTION_POLICY_VERSION,
        "entry": {"alerts": len(entries), "valued": sum(e["status"] == "OK" for e in entries),
                  "missing": dict(Counter(e["reason"] for e in entries if e["status"] != "OK")),
                  "lag_s": {"median": _quantile([e["lag_s"] for e in entries if e["status"] == "OK"], 0.5),
                            "p90": _quantile([e["lag_s"] for e in entries if e["status"] == "OK"], 0.9)},
                  "vs_model_entry_dollars": _stats(e["vs_model_entry_dollars"] for e in entries)},
        "capital_basis": dict(Counter(r["execution"]["capital_basis"] or "NO_ENTRY" for r in records)),
        "coverage": coverage, "by_detector": by_detector, "by_detector_setups": by_detector_setups,
        "setups": per_setup,
    }


def _signal_summary(records: Sequence[dict], names: Sequence[str]) -> dict:
    """G106 DQ6b: one sample per signal / episode (its first alert, and the mean over its alerts), beside the setup
    clusters; alerts without an id are counted per detector, never merged."""
    signals: dict[tuple, list[dict]] = defaultdict(list)
    unidentified: Counter = Counter()
    for record in sorted(records, key=lambda r: r["t0"]):
        key = signal_key(record)
        if key is None:
            unidentified[record["detector"]] += 1
            continue
        signals[(record["detector"], *key)].append(record)
    per_signal = []
    for (detector, session, kind, signal_id), members in signals.items():
        means = {}
        for name in names:
            values = [m["execution"]["points"][name]["return_on_risk_pct"] for m in members]
            values = [v for v in values if v is not None]
            means[name] = round(statistics.fmean(values), 4) if values else None
        first = members[0]
        per_signal.append({"session_date": session, "detector": detector, "kind": kind, "signal_id": signal_id,
                           "underlyer": first["underlyer"], "direction": first["direction"], "alerts": len(members),
                           "first_alert_return_on_risk_pct": {n: _first_alert_point(members, n, "return_on_risk_pct")
                                                              for n in names},
                           "mean_return_on_risk_pct": means})
    by_detector = {}
    for detector in sorted({s["detector"] for s in per_signal} | set(unidentified)):
        members = [s for s in per_signal if s["detector"] == detector]
        by_detector[detector] = {
            "signals": len(members), "alerts": sum(s["alerts"] for s in members),
            "unidentified_alerts": unidentified.get(detector, 0),
            "setups": len({(s["session_date"], s["underlyer"], s["direction"]) for s in members}),
            **{name: {"first_alert": _stats(s["first_alert_return_on_risk_pct"][name] for s in members),
                      "signal_mean": _stats(s["mean_return_on_risk_pct"][name] for s in members)} for name in names},
        }
    return {"by_detector_signals": by_detector, "signals": per_signal}


def _model(record: Mapping, name: str, field: str):
    point = record["horizons"][name] if name.startswith("+") else record[name]
    return point.get(field)


def _cell(stat: Mapping, suffix: str = "%") -> str:
    if not stat or not stat["n"]:
        return "-"
    return f"{stat['mean']:+.1f}{suffix} (win {stat['win']:.0%}, n {stat['n']})"


def render_execution_markdown(records: Sequence[dict], outcome_policy: oao.OutcomePolicy,
                              policy: ExecutionPolicy) -> str:
    summary = execution_summary(records, outcome_policy)
    names = [f"+{m}" for m in outcome_policy.horizons_min] + ["exit", "close"]
    lines = [
        "", "## Execution labels (DQ6, `options-alert-execution-v1`)", "",
        f"- Entry: the first usable quote point at or after t0 (AO1's horizon rules): ask for bought legs, bid for sold "
        f"legs. Exit at each AO1 point: bid for bought legs, ask for sold legs. Slippage "
        f"{policy.slippage_spread_fraction:g} x each leg's spread per fill; fees ${policy.fee_per_contract:.2f} per "
        f"contract per fill (stated assumptions).",
        "- Return on capital at risk = P&L (after fees) / the package's maximum loss at expiry from the executable "
        "entry. Model-mark returns (above) are kept as they were. A missing point stays missing.",
        f"- Entry valued {summary['entry']['valued']} / {summary['entry']['alerts']} "
        f"(missing {summary['entry']['missing'] or '-'}); executable entry vs model entry dollars "
        f"{_cell(summary['entry']['vs_model_entry_dollars'], ' $')}; capital basis {summary['capital_basis']}.",
        "", "### Coverage and quote quality per outcome", "",
        "| outcome | valued / alerts | missing | distance from target s (med / p90) | NBBO age s (med / p90) |",
        "|---|---|---|---|---|",
    ]
    for name in names:
        c = summary["coverage"][name]
        lines.append(f"| {name} | {c['valued']} / {c['alerts']} | {c['missing'] or '-'} | "
                     f"{c['distance_from_target_s']['median']} / {c['distance_from_target_s']['p90']} | "
                     f"{c['quote_age_s']['median']} / {c['quote_age_s']['p90']} |")
    lines += ["", "### By detector: model mark vs executable, per alert", "",
              "| detector | outcome | alerts | model mid | model cons | exec return on risk | exec P&L $ |",
              "|---|---|---|---|---|---|---|"]
    for detector, row in summary["by_detector"].items():
        for name in names:
            cell = row[name]
            lines.append(f"| {detector} | {name} | {row['alerts']} | {_cell(cell['model_mid_pct'])} | "
                         f"{_cell(cell['model_cons_pct'])} | {_cell(cell['exec_return_on_risk_pct'])} | "
                         f"{_cell(cell['exec_pnl_dollars'], ' $')} |")
    lines += ["", "### By detector: one sample per setup (session, detector, underlying, direction)", "",
              "| detector | setups | alerts | outcome | first alert, return on risk | setup mean, return on risk |",
              "|---|---|---|---|---|---|"]
    for detector, row in summary["by_detector_setups"].items():
        for name in names:
            lines.append(f"| {detector} | {row['setups']} | {row['alerts']} | {name} | "
                         f"{_cell(row[name]['first_alert'])} | {_cell(row[name]['setup_mean'])} |")
    if "by_detector_signals" in summary:  # G106 DQ6b
        lines += ["", "### By detector: one sample per signal (signal / episode id)", "",
                  "- OS1 / OS2: the stock signal id; O1: the activity episode; O3: its activity episode; F0DTE: contract "
                  "and window. Paired comparisons pair on these ids (`pair_by_signal`); the setup clusters above stay "
                  "beside them.", "",
                  "| detector | signals | setups | alerts (unidentified) | outcome | first alert, return on risk | "
                  "signal mean, return on risk |", "|---|---|---|---|---|---|---|"]
        for detector, row in summary["by_detector_signals"].items():
            for name in names:
                lines.append(f"| {detector} | {row['signals']} | {row['setups']} | {row['alerts']} "
                             f"({row['unidentified_alerts']}) | {name} | {_cell(row[name]['first_alert'])} | "
                             f"{_cell(row[name]['signal_mean'])} |")
    lines.append("")
    return "\n".join(lines)


__all__ = [
    "EXECUTION_POLICY_VERSION", "ExecutionPolicy", "MULTI_EXPIRY", "NO_EXECUTABLE_ENTRY", "QUOTE_NOT_IN_BOOK",
    "UNBOUNDED", "add_execution", "capital_at_risk", "execution_block", "execution_summary", "pair_by_signal",
    "render_execution_markdown", "setup_key", "signal_key",
]
