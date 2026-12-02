"""G106 W1 / W3 replay (Dec 2 2026), read-only, stored rows and recorded lines only - never the provider, never a DB
write.

Inputs per session (made read-only from a DB copy and the saved role logs):
- `--quotes` JSON Lines of rt.option_rest_cutoff_quotes (migration 058) for the session, `--selections` the pins;
- `--lines` the session's `*_RECORD` lines (`EVENT {json}` per line) of the Options window and scheduler.

What it computes per window and for the day:
1. W1 marks: the REST cutoff mark (`options_rest_cutoff_mark.rest_mark`, the RECORD code, policy v1: 5 s) on every
   stored X5 quote: mark age and spread distribution, 1 / 2 / 5 / 15 s coverage, quotes and marks after the cutoff
   (must be 0), receipt after the pin's freeze (must be 0).
2. W1 unlocks priced from stored quotes: OS stock-only alerts (a kept OS1 signal without a streamed expression whose
   chain pick has a REST mark within the arm's spread / mid limits), OS debit verticals with both chain legs REST-marked
   (debit > 0, reward / risk >= 1, width 0.5-10 % of the signal's spot), short legs priced for streamed expressions.
3. W1 feed (what RECORD would ask X5 for, by the policy's priority, under X5's cap of 20 unique contracts): the OS
   arm legs and OS debit-vertical legs, the W3 route's kept-signal contracts, the O1 debit-vertical legs (from the
   O1_DEBIT_VERTICAL_RECORD / OS_DEBIT_VERTICAL_RECORD rejections). Their prices are not in the stored rows (X5 never
   fetched them), so they are counted, not priced.
4. W3: the RB9 route of the day without OS2 and with only the window's kept OS1 signals (the OS_CHAIN_PRICE_RECORD
   signal ids of the same window), re-planned round-robin under the route's window cap (24).

Usage: python scripts/replay_rest_cutoff_mark_w1w3.py --session 2026-12-01 --quotes q.jsonl --selections s.jsonl
       --lines window.txt [--lines scheduler.txt] --out out.json
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from realtime import options_rest_cutoff_mark as mark  # noqa: E402
from realtime import options_rest_cutoff_quotes as x5  # noqa: E402

EVENTS = ("OPTIONS_REST_CUTOFF_QUOTES_RECORD", "OS_CHAIN_PRICE_RECORD", "O1_DEBIT_VERTICAL_RECORD",
          "OS_DEBIT_VERTICAL_RECORD", "OPTIONS_SIGNAL_ROUTE_RECORD", "OS_PARTICIPATION_RECORD")
UNLOCKABLE = mark.UNLOCKABLE
X5_CAP = x5.load_policy().max_unique_contracts
X5_REQUEST_CAP = x5.load_policy().max_requests_per_window
ROUTE_CAP = 24


def _time(value):
    return None if value in (None, "") else datetime.fromisoformat(str(value))


def read_lines(paths):
    found = defaultdict(list)
    for path in paths:
        for raw in Path(path).read_text(encoding="utf-8").splitlines():
            event, _, text = raw.partition(" ")
            if event in EVENTS:
                try:
                    found[event].append(json.loads(text))
                except ValueError:
                    found["UNPARSED"].append(event)
    return found


def read_quotes(path):
    rows = defaultdict(dict)
    for raw in Path(path).read_text(encoding="utf-8").splitlines():
        row = json.loads(raw)
        for name in ("cutoff", "quote_at", "requested_at", "received_at"):
            row[name] = _time(row.get(name))
        for name in ("bid", "ask"):
            row[name] = None if row.get(name) is None else Decimal(str(row[name]))
        rows[row["cutoff"]][row["contract_ticker"]] = row
    return rows


def read_selections(path):
    out = {}
    for raw in Path(path).read_text(encoding="utf-8").splitlines():
        row = json.loads(raw)
        out[_time(row["cutoff"])] = {"freeze_at": _time(row["freeze_at"]), "window_id": row.get("window_id"),
                                     "selection_sha256": row.get("selection_sha256")}
    return out


def _strike(ticker: str) -> Decimal:
    return Decimal(int(ticker[-8:])) / 1000


def _vertical(long_mark, short_mark, long_ticker, short_ticker, spot):
    """The debit vertical's checks on two REST marks (O1 debit-vertical policy: debit > 0, below width, RR >= 1,
    width 0.5-10 % of spot)."""
    debit = long_mark.mark - short_mark.mark
    width = abs(_strike(short_ticker) - _strike(long_ticker))
    if debit <= 0:
        return None, "NON_POSITIVE_DEBIT"
    if width - debit <= 0:
        return None, "DEBIT_NOT_BELOW_WIDTH"
    rr = (width - debit) / debit
    if rr < 1:
        return None, "REWARD_RISK_BELOW_POLICY"
    if spot:
        fraction = width / Decimal(str(spot))
        if not Decimal("0.005") <= fraction <= Decimal("0.10"):
            return None, "WIDTH_OUTSIDE_POLICY"
    return {"long": long_ticker, "short": short_ticker, "debit": str(debit), "width": str(width),
            "reward_risk": str(round(rr, 3)), "long_age_s": round(long_mark.age_seconds, 3),
            "short_age_s": round(short_mark.age_seconds, 3)}, None


def replay(session: str, quotes_path, selections_path, line_paths, strikes_per_expiry: int | None = None,
           x5_cap: int | None = None) -> dict:
    policy = mark.load_policy()
    strikes = policy.route_strikes_per_expiry if strikes_per_expiry is None else strikes_per_expiry
    cap = getattr(policy, "max_unique_contracts", X5_CAP) if x5_cap is None else x5_cap
    quotes = read_quotes(quotes_path)
    pins = read_selections(selections_path)
    lines = read_lines(line_paths)
    x5_lines = {_time(item["cutoff"]): item for item in lines["OPTIONS_REST_CUTOFF_QUOTES_RECORD"]}
    by_window = {item["window_id"]: cutoff for cutoff, item in x5_lines.items()}
    chain = defaultdict(list)
    for item in lines["OS_CHAIN_PRICE_RECORD"]:
        chain[_time(item.get("cutoff"))].append(item)
    spots = {}
    for item in lines["OS_PARTICIPATION_RECORD"]:
        spot = (item.get("setup") or {}).get("spot")
        if spot:
            spots[(_time(item["cutoff"]), item.get("signal_id"))] = spot
    o1 = {_time(item["cutoff"]): item for item in lines["O1_DEBIT_VERTICAL_RECORD"] if item.get("cutoff")}
    osdv = defaultdict(list)
    for item in lines["OS_DEBIT_VERTICAL_RECORD"]:
        if item.get("cutoff"):
            osdv[_time(item["cutoff"])].append(item)
    routes = {}
    for item in lines["OPTIONS_SIGNAL_ROUTE_RECORD"]:
        cutoff = by_window.get(item.get("window_id"))
        routes[cutoff if cutoff is not None else _time(item["equity_cutoff"])] = item

    day = Counter()
    ages_all, mark_ages, spreads = [], [], []
    windows = []
    unique_alerts, unique_alerts_1s, unique_promotion = set(), set(), set()
    kept_route_day = Counter()
    for cutoff in sorted(set(x5_lines) | set(quotes)):
        window = {"cutoff": cutoff.isoformat()}
        stored = quotes.get(cutoff, {})
        pin = pins.get(cutoff, {})
        rest = mark.rest_marks_from_rows(stored, cutoff=cutoff, policy=policy,
                                         selection_sha256=pin.get("selection_sha256"), freeze_at=pin.get("freeze_at"))
        summary = mark.mark_summary(rest, cutoff=cutoff, policy=policy)
        day["quotes"] += summary["quotes"]
        day["marked_5s"] += summary["marked"]
        day["quotes_after_cutoff"] += summary["quotes_after_cutoff"]
        day["marks_after_cutoff"] += summary["marks_after_cutoff"]
        day["received_after_freeze"] += sum(1 for reasons in rest.reasons.values()
                                            if "REST_QUOTE_RECEIVED_AFTER_FREEZE" in reasons)
        for row in stored.values():
            if row["status"] == "OK":
                ages_all.append(x5.quote_age_seconds(row, cutoff))
        for value in rest.marks.values():
            mark_ages.append(value.age_seconds)
            if value.spread_fraction is not None:
                spreads.append(value.spread_fraction)
        x5_line = x5_lines.get(cutoff) or {}
        window["x5_requests"] = (x5_line.get("fetch") or {}).get("requests")
        day["x5_requests"] += int(window["x5_requests"] or 0)
        window["marks"] = {"quotes": summary["quotes"], "marked_5s": summary["marked"],
                           "within": summary["valid_within"]}
        # -- unlocks priced from stored quotes: the kept OS signals' chain picks
        kept_ids, unlocked = set(), Counter()
        items = []
        for line in chain.get(cutoff, ()):
            for entry in line.get("signals") or ():
                kept_ids.add(entry["signal_id"])
                case = entry.get("case")
                long, short = entry.get("long") or {}, entry.get("short") or {}
                long_t, short_t = long.get("contract"), short.get("contract")
                if case == "NO_STREAMED_EXPRESSION":
                    unlocked["os_no_streamed_expression"] += 1
                    long_mark = rest.marks.get(long_t) if long_t else None
                    if long_t and long.get("streamed") and long_t not in stored:
                        unlocked["os_arm_long_watched_not_quoted"] += 1
                    if long_mark is not None and not mark.arm_reasons(long_mark):
                        unlocked["os_alerts_unlocked"] += 1
                        unique_alerts.add((line.get("detector"), entry["signal_id"]))
                        if long_mark.age_seconds <= 1:
                            unique_alerts_1s.add((line.get("detector"), entry["signal_id"]))
                        item = {"kind": "OS_ALERT", "signal": entry["signal_id"], "underlyer": entry["underlyer"],
                                "leg": long_mark.brief()}
                        short_mark = rest.marks.get(short_t) if short_t else None
                        if short_mark is not None:
                            vertical, reason = _vertical(long_mark, short_mark, long_t, short_t,
                                                         spots.get((cutoff, entry["signal_id"])))
                            if vertical:
                                unlocked["os_alert_verticals"] += 1
                                item["vertical"] = vertical
                            else:
                                item["vertical_reason"] = reason
                        items.append(item)
                    elif long_mark is not None:
                        unlocked["os_arm_refused"] += 1
                elif case == "STREAMED_EXPRESSION" and short_t and short_t in rest.marks:
                    unlocked["os_streamed_short_priced"] += 1
                elif case == "NO_CHAIN_CONTRACT":
                    unlocked["os_no_chain_contract"] += 1
        # RB5: contracts that confirmed a live signal without being streamed (X5's NEEDS_STREAM_PROMOTION source)
        for ticker, row in stored.items():
            if x5.SOURCE_PROMOTION in (row.get("sources") or ()):
                unlocked["rb5_promotion_quoted"] += 1
                if ticker in rest.marks:
                    unlocked["rb5_promotion_marked"] += 1
                    unique_promotion.add(ticker)
                    items.append({"kind": "OS_PARTICIPATION", "contract": ticker,
                                  "leg": rest.marks[ticker].brief()})
        window["unlocked"] = dict(unlocked)
        window["items"] = items[:6]
        day.update({f"unlocked:{key}": value for key, value in unlocked.items()})
        # -- the feed X5 would get under RECORD (priority, X5's cap), counted not priced
        requests = [x5.PromotionRequest(x5.SOURCE_PROMOTION, f"OS:{ticker}", (ticker,), 1)
                    for ticker, row in stored.items() if x5.SOURCE_PROMOTION in (row.get("sources") or ())]
        for line in chain.get(cutoff, ()):
            for entry in line.get("signals") or ():
                if entry.get("case") == "NO_STREAMED_EXPRESSION":
                    legs = tuple(leg["contract"] for leg in (entry.get("long"), entry.get("short")) if leg)
                    requests.append(x5.PromotionRequest(mark.SOURCE_OS_LEG, f"ARM:{entry['signal_id']}", legs, 2))
                for role in (entry.get("requested") or ()):
                    requests.append(x5.PromotionRequest(x5.SOURCE_CHAIN_ONLY, role, (role.split(":", 1)[1],), 1))
        for line in osdv.get(cutoff, ()):
            for item in line.get("items") or ():
                if item.get("reason") in UNLOCKABLE and item.get("long"):
                    legs = ((item["long"],) if item["reason"] == "O1DV_LONG_LEG_UNMARKED" else ()) + (
                        f"{item['long']}#SHORT",)
                    requests.append(x5.PromotionRequest(mark.SOURCE_OS_LEG, f"OSDV:{item['signal_id']}", legs, 1))
        route_line = routes.get(cutoff)
        if not chain and route_line:  # no setup rule that day (before Nov 30): the basis is OS2 dropped only
            columns = route_line.get("signal_columns") or []
            kept_ids = {dict(zip(columns, row))["signal_id"] for row in route_line.get("signals") or ()
                        if dict(zip(columns, row))["detector"] == "OS1"}
        kept = kept_route(route_line, kept_ids, strikes) if route_line else None
        if kept:
            for rank, ticker in kept["need_ranked"]:
                requests.append(x5.PromotionRequest(mark.SOURCE_ROUTE, f"ROUTE:{ticker}", (ticker,), 100 - rank))
        o1_line = o1.get(cutoff) or {}
        o1_events = sum(value for key, value in (o1_line.get("rejected") or {}).items() if key in UNLOCKABLE)
        for item in (o1_line.get("rejections") or ())[: policy.o1_requests_maximum]:
            if item.get("reason") in UNLOCKABLE:
                legs = ((item["long"],) if item["reason"] == "O1DV_LONG_LEG_UNMARKED" else ()) + (
                    f"{item['long']}#SHORT",)
                requests.append(x5.PromotionRequest(mark.SOURCE_O1_LEG, f"O1DV:{item['long']}", legs,
                                                    int(item.get("events") or 1)))
        projected = x5.build_promotion_set(requests, bound=(), cap=cap, priority=policy.priority)
        by_source = Counter()
        for contract in projected.contracts:
            by_source[projected.sources[contract][0]] += 1
        window["feed"] = {"requests": len(requests), "unique_contracts": len(projected.contracts),
                          "by_first_source": dict(by_source),
                          "dropped": dict(Counter(reason for _request, reason in projected.dropped)),
                          "o1_unlockable_events": o1_events}
        day["feed_contracts"] += len(projected.contracts)
        day["feed_dropped_requests"] += len(projected.dropped)
        day["o1_unlockable_events"] += o1_events
        day["windows_at_cap"] += int(len(projected.contracts) >= cap)
        day["projected_requests_max"] = max(day["projected_requests_max"], len(projected.contracts))
        if kept:
            admitted = set(projected.contracts)
            need = kept["need_quote"]
            covered = sum(1 for ticker in need if ticker in admitted)
            kept["x5_admitted"] = covered
            kept["x5_coverage_of_need"] = None if not need else round(covered / len(need), 4)

            window["route"] = {key: value for key, value in kept.items() if key not in ("need_quote", "need_ranked")}
            for key in ("signals", "os2", "os1_not_kept", "kept_signals", "chosen", "requested", "cut",
                        "orig_chosen", "orig_requested", "orig_cut", "x5_admitted", "fed"):
                kept_route_day[key] += int(kept.get(key) or 0)
            kept_route_day["need_quote"] += len(need)
            kept_route_day["windows"] += 1
        windows.append(window)

    def quantiles(values):
        values = sorted(values)
        if not values:
            return {}
        return {"n": len(values), "min": round(values[0], 3), "p50": round(values[len(values) // 2], 3),
                "p90": round(values[min(len(values) - 1, int(len(values) * 0.9))], 3), "max": round(values[-1], 3)}

    within = {f"{limit}s": sum(1 for age in ages_all if age <= limit) for limit in (1, 2, 5, 15)}
    return {
        "session": session, "policy": policy.version, "policy_sha256": policy.sha256,
        "route_strikes_per_expiry": strikes,
        "kept_basis": ("WINDOW_KEPT_SIGNAL_IDS (OS_CHAIN_PRICE_RECORD)" if chain
                       else "OS1_ONLY (OS2 dropped; no setup rule live that day)"),
        "windows": len(windows), "line_counts": {event: len(lines[event]) for event in EVENTS},
        "unparsed_lines": len(lines["UNPARSED"]),
        "day": dict(day), "valid_quote_ages_within": within, "valid_quote_age_s": quantiles(ages_all),
        "mark_age_s": quantiles(mark_ages), "mark_spread_of_mid": quantiles(spreads),
        "unique_os_alerts_unlocked": len(unique_alerts), "unique_os_alerts_unlocked_1s": len(unique_alerts_1s),
        "unique_rb5_promotion_contracts_marked": len(unique_promotion),
        "x5_cap": {"unique_contracts": cap, "requests": X5_REQUEST_CAP, "session_ceiling": 2400},
        "kept_route": dict(kept_route_day), "per_window": windows,
    }


def kept_route(line, kept_ids, strikes_per_expiry: int = 1):
    """W3 on one route line: OS2 dropped, OS1 only when the window kept it; the kept expressions re-planned
    round-robin under the route cap; contracts not streamed for trades or quotes need a REST quote. X5 is fed the
    best `strikes_per_expiry` strikes of each expiry, round-robin by rank (`need_ranked`)."""
    columns = line.get("signal_columns") or []
    signals = [dict(zip(columns, row)) for row in line.get("signals") or ()]
    kept = [signal for signal in signals if signal["detector"] == "OS1" and signal["signal_id"] in kept_ids]
    keys = {signal["expression"] for signal in kept}
    queues, chosen, need, ranked = [], 0, [], []
    for expression in line.get("expressions") or ():
        key, picks = expression[0], expression[7]
        if key not in keys:
            continue
        queue, per_expiry, rank = [], Counter(), 0
        for pick in picks:
            chosen += 1
            capability = pick[11]
            if capability != "STREAM_TRADES":
                queue.append(pick[0])
            fed = per_expiry[pick[1]] < strikes_per_expiry
            per_expiry[pick[1]] += 1
            if fed:
                if capability == "CHAIN_ONLY":
                    need.append(pick[0])
                    ranked.append((rank, pick[0]))
                rank += 1
        queues.append(queue)
    requested = []
    while len(requested) < ROUTE_CAP and any(queues):
        for queue in queues:
            if queue and len(requested) < ROUTE_CAP:
                requested.append(queue.pop(0))
    totals = line.get("totals") or {}
    return {"signals": len(signals), "os2": sum(1 for s in signals if s["detector"] == "OS2"),
            "os1_not_kept": sum(1 for s in signals if s["detector"] == "OS1" and s["signal_id"] not in kept_ids),
            "kept_signals": len(kept), "kept_os2": 0, "expressions": len(keys), "chosen": chosen,
            "requested": len(requested), "cut": sum(len(queue) for queue in queues),
            "orig_chosen": totals.get("chosen", 0), "orig_requested": totals.get("requested", 0),
            "orig_cut": totals.get("cut_by_window_cap", 0), "need_quote": need, "need_ranked": ranked,
            "fed": len(need)}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--session", required=True)
    parser.add_argument("--quotes", required=True)
    parser.add_argument("--selections", required=True)
    parser.add_argument("--lines", action="append", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--route-strikes-per-expiry", type=int, default=None)
    parser.add_argument("--x5-cap", type=int, default=None)
    args = parser.parse_args(argv)
    result = replay(args.session, args.quotes, args.selections, args.lines, args.route_strikes_per_expiry,
                    args.x5_cap)
    Path(args.out).write_text(json.dumps(result, indent=1, default=str, sort_keys=True), encoding="utf-8")
    brief = {key: result[key] for key in ("session", "windows", "kept_basis", "x5_cap", "day", "valid_quote_ages_within", "mark_age_s",
                                          "mark_spread_of_mid", "unique_os_alerts_unlocked",
                                          "unique_os_alerts_unlocked_1s", "unique_rb5_promotion_contracts_marked",
                                          "kept_route", "line_counts")}
    print(json.dumps(brief, indent=1, default=str, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
