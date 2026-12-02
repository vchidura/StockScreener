"""Replay of G106 W2 / W5 (r204, Dec 2 2026) on a database COPY, read-only.

Per stored Options window of a session (the rolling checkpoints: one per window, committed at the cutoff) it rebuilds
the O3 producer's inputs from stored rows and runs the producer's own `assemble_o3_inputs` with today's modes (refill
ON, DQ5 geometry RECORD) plus every W2 / W5 variant (`advanced_options_o3_activity_policy`), then the W2 window part
(RB5's stored activity rows, X5's pinned REST quotes as W1 marks): O1 / O3 non-bound gains and the W1 mark label of
every would-select O3 candidate. It writes nothing (READ ONLY transactions, `default_transaction_read_only`), calls no
provider, and prints one JSON document.

What is rebuilt and how close it is to the window:
- watched contracts: the session's slot set (rt.slot_set_members), with the producer's own loader;
- leg marks: rt.option_mark_evidence at the cutoff (the producer's own loader);
- day volume / last print: the window's rolling checkpoint (rt.advanced_options_rolling_checkpoints, committed at the
  cutoff); open interest and valuation inputs: the window's reference state (known at the cutoff);
- O1 activity sources: the O1 loader's event query (flow events of the last 10 minutes up to the checkpoint's offset,
  INCLUDED, slot-set contracts) mapped to `ActivitySource` as the loader maps them. Not applied: O1's print-quality
  drop (Dec 1: 30 events a day) - a few more O1 sources than live at most;
- spots, 30m / daily bars, splits, structural levels: the producer's own cursor functions;
- decision time: cutoff + --decision-lag seconds (live: the Equity input receipt's time, typically 10-40 s);
- stream cutoff marks ("marked"): a slot contract whose newest ADVANCED_NBBO mark is at most 1 s before the cutoff.
The DQ5 geometry stages of the replay are compared with the recorded O3_GEOMETRY_RECORD lines when --lines is given.

Usage (inside the realtime image, worktree backend mounted at /w2w5):
  python /w2w5/scripts/replay_o3_activity_policy_w2w5.py --dsn-file /run/dsn --session 2026-12-01 \
      --lines /lines/ev_v3-options-p8-window.txt --out /out/w2w5-2026-12-01.json
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

APP_ROLE_NAME = "stocks_realtime_v2_app"

EVENTS_SQL = (
    "SELECT event.event_id,event.event_time,contract.contract_id,event.contract_ticker,event.underlyer,"
    "event.cumulative_volume_after,event.prior_open_interest,event.open_interest_as_of,event.created_at,"
    "contract.underlying_security_id,version.call_put,version.expiration "
    "FROM rt.option_flow_events AS event "
    "JOIN ref.option_contracts AS contract ON contract.contract_ticker=event.contract_ticker "
    "JOIN rt.slot_set_members AS member ON member.cohort_id=event.cohort_id AND member.version=%s "
    "AND member.channel='T' "
    "JOIN rt.instruments AS instrument ON instrument.instrument_id=member.instrument_id "
    "AND instrument.contract_id=contract.contract_id "
    "JOIN ref.option_contract_versions AS version ON version.version_id=member.catalog_version_id "
    "AND version.contract_id=contract.contract_id "
    "WHERE event.cohort_id=%s AND event.session_date=%s AND event.source_offset<=%s "
    "AND event.event_time<=%s AND event.event_time>%s AND event.trade_treatment='INCLUDED' "
    "ORDER BY event.event_time,event.event_id"
)


def _date(value):
    return value if isinstance(value, date) else date.fromisoformat(str(value))


def _time(value):
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def recorded_geometry(path: str | None) -> dict:
    out = {}
    if not path:
        return out
    for line in Path(path).read_text(encoding="utf-8", errors="replace").splitlines():
        position = line.find("O3_GEOMETRY_RECORD {")
        if position < 0:
            continue
        try:
            document = json.loads(line[position + len("O3_GEOMETRY_RECORD "):])
        except ValueError:
            continue
        out[document.get("cutoff")] = document.get("stages") or {}
    return out


def o1_sources(cursor, plan, *, version: int) -> tuple:
    from options.calendar import OptionExchangeCalendar
    from options.dual_origin import ActivitySource

    from realtime.contracts import canonical_sha256

    calendar = OptionExchangeCalendar()
    cursor.execute(EVENTS_SQL, (version, str(plan.control_plane.cohort_id), plan.control_plane.session_date,
                                plan.rolling_state.committed_offset, plan.cutoff,
                                plan.cutoff - timedelta(minutes=10)))
    out, rejected = [], Counter()
    for row in cursor.fetchall():
        observed = max(row["created_at"], row["event_time"])
        try:
            out.append(ActivitySource(
                security_id=UUID(str(row["underlying_security_id"])), underlyer=str(row["underlyer"]),
                contract_id=int(row["contract_id"]), contract_ticker=str(row["contract_ticker"]),
                contract_type={"C": "CALL", "P": "PUT"}.get(str(row["call_put"]), str(row["call_put"])),
                expiration_date=row["expiration"], expiration_cutoff=calendar.session_close(row["expiration"]),
                snapshot_id=UUID(str(row["event_id"])), snapshot_payload_sha256=canonical_sha256(
                    [str(value) for value in row.values()]),
                batch_id=plan.source_flow.source_flow_id, matrix_id=plan.rolling_state.state_id,
                configuration_sha256=plan.source_flow.source_flow_sha256, market_policy_sha256="0" * 64,
                volume_session=plan.control_plane.session_date, day_volume=row["cumulative_volume_after"],
                open_interest=row["prior_open_interest"], oi_settlement_session=row["open_interest_as_of"],
                oi_observed_at=None if row["prior_open_interest"] is None else min(plan.reference_state.known_at,
                                                                                    observed),
                market_time=row["event_time"], observed_at=observed, recorded_at=observed, received_at=observed))
        except ValueError as error:
            rejected[str(error).splitlines()[-1][:80]] += 1
    return tuple(out), dict(rejected)


def window_plan(cursor, *, session: date, cohort, version: int, checkpoint: dict, source_flow_id):
    cutoff = checkpoint["committed_at"]
    cursor.execute("SELECT state_id,known_at,state_document->'underlyings' AS underlyings "
                   "FROM rt.advanced_options_reference_states WHERE session_date=%s AND known_at=%s",
                   (session, cutoff))
    reference = cursor.fetchone()
    if reference is None:
        return None
    cursor.execute("SELECT member_kind,member_document FROM rt.advanced_options_reference_state_members "
                   "WHERE state_id=%s AND member_kind IN ('OPEN_INTEREST','VALUATION_INPUT')",
                   (reference["state_id"],))
    open_interest, valuation = [], []
    for row in cursor.fetchall():
        document = row["member_document"]
        if row["member_kind"] == "OPEN_INTEREST":
            if document.get("open_interest") is None:
                continue
            open_interest.append(SimpleNamespace(
                contract_id=int(document["contract_id"]), open_interest=int(document["open_interest"]),
                settlement_session=None if document.get("settlement_session") is None
                else _date(document["settlement_session"]),
                observed_at=_time(document.get("observed_at")), known_at=_time(document.get("known_at")),
                availability=document.get("availability")))
        else:
            if document.get("risk_free_rate") is None or document.get("dividend_yield") is None:
                continue
            valuation.append(SimpleNamespace(
                ticker=str(document["ticker"]), expiration_date=_date(document["expiration_date"]),
                risk_free_rate=document["risk_free_rate"], dividend_yield=document["dividend_yield"],
                model_version=str(document["model_version"])))
    cursor.execute("SELECT instrument_id,catalog_version_id FROM rt.slot_set_members WHERE cohort_id=%s AND version=%s",
                   (str(cohort), version))
    members = [SimpleNamespace(instrument_id=int(row["instrument_id"]), catalog_version_id=int(row["catalog_version_id"]))
               for row in cursor.fetchall()]
    volumes = []
    for item in checkpoint["volumes"] or ():
        point = item.get("checkpoint") or {}
        volumes.append(SimpleNamespace(checkpoint=SimpleNamespace(
            contract_ticker=str(point.get("contract_ticker")), cumulative_volume=int(point.get("cumulative_volume") or 0),
            last_event_time=_time(point.get("last_event_time")))))
    return SimpleNamespace(
        cutoff=cutoff,
        control_plane=SimpleNamespace(cohort_id=UUID(str(cohort)), session_date=session,
                                      slot_set=SimpleNamespace(members=members),
                                      universe=SimpleNamespace(option_underlyings=tuple(reference["underlyings"] or ()))),
        rolling_state=SimpleNamespace(state_id=UUID(str(checkpoint["state_id"])),
                                      committed_offset=int(checkpoint["committed_offset"]), contract_volumes=volumes),
        reference_state=SimpleNamespace(open_interest=open_interest, valuation_inputs=valuation,
                                        known_at=reference["known_at"]),
        source_flow=SimpleNamespace(source_flow_id=UUID(str(source_flow_id)), source_flow_sha256="f" * 64),
        equity_input_receipt=None,
    )


def replay_window(cursor, plan, *, version: int, decision_lag: int, policy, recorded: dict) -> dict:
    from equity.materialization import materialize_equity_evidence
    from options.calendar import OptionExchangeCalendar
    from options.intraday_participation import build_canonical_trend_evidence

    from realtime import advanced_options_o3_activity_policy as w2
    from realtime.advanced_options_activity_input import read_activity_cursor
    from realtime.advanced_options_native_loader import _equity_bar
    from realtime.advanced_options_o3_geometry import O3GeometryMode
    from realtime.advanced_options_o3_inputs import O3InputPolicy
    from realtime.advanced_options_o3_producer import (
        GEOMETRY_SAVEPOINT_NAME, assemble_o3_inputs, leg_quotes_from_plan, load_leg_marks_cursor,
        load_security_cursor, load_spots_cursor, load_stock_instruments_cursor, load_trend_bars_cursor,
        load_watched_contracts_cursor, o3_input_policy, refill_savepoint, split_clear_cursor,
        valuation_inputs_from_plan,
    )
    from realtime.advanced_options_o3_refill import O3RefillMode
    from realtime.options_rest_cutoff_mark import load_policy as mark_policy, rest_marks_from_pin
    from realtime.options_rest_cutoff_quotes import read_pinned_cutoff_quotes_cursor

    started = time.monotonic()
    cutoff = plan.cutoff
    session_date = plan.control_plane.session_date
    decision_at = cutoff + timedelta(seconds=decision_lag)
    session_close = OptionExchangeCalendar().session_close(session_date)
    contracts = load_watched_contracts_cursor(cursor, plan)
    marks = load_leg_marks_cursor(cursor, [row.instrument_id for row in contracts], cutoff)
    quotes = leg_quotes_from_plan(plan, contracts, marks)
    sources, rejected = o1_sources(cursor, plan, version=version)
    underlyings = sorted({row.underlying for row in contracts})
    securities = {ticker: load_security_cursor(cursor, ticker, cutoff) for ticker in underlyings}
    stock_instruments = load_stock_instruments_cursor(cursor, securities)
    spots = load_spots_cursor(cursor, stock_instruments, cutoff=cutoff, known_by=decision_at)
    bars_cache: dict = {}

    def bars(underlyer):
        if underlyer not in bars_cache:
            security = securities.get(underlyer)
            bars_cache[underlyer] = (([], []) if security is None else load_trend_bars_cursor(
                cursor, security_id=security.security_id, cutoff=cutoff, known_by=decision_at))
        return bars_cache[underlyer]

    def stock_evidence(underlyer, required_window):
        security = securities.get(underlyer)
        if security is None:
            return None
        trend, daily = bars(underlyer)
        window = [row for row in trend if required_window is not None and row["bar_end"] <= required_window][-202:]
        start = window[0]["session_date"] if window else session_date
        return build_canonical_trend_evidence(
            security_id=security.security_id, underlyer=underlyer, session_date=session_date,
            required_window=required_window, trend_bars=trend, daily_bars=daily,
            split_clear=split_clear_cursor(cursor, security_id=security.security_id, start=start, end=session_date,
                                           known_by=decision_at),
            received_at=decision_at, session_close=session_close)

    def structural_levels(underlyer, stock):
        security = securities.get(underlyer)
        if security is None or stock is None or stock.status != "READY":
            return None
        trend, _daily = bars(underlyer)
        window = [row for row in trend if row["bar_end"] <= stock.required_window][-202:]
        if not window or str(window[-1]["bar_revision_id"]) != str(stock.trend_last_bar_revision_id):
            return None
        revisions = tuple(_equity_bar(row) for row in window)
        materialized = materialize_equity_evidence(
            analysis_run_id=uuid5(plan.rolling_state.state_id, f"o3-structural:{underlyer}"), security=security,
            interval="30m", bars=revisions, observed_at=decision_at, level_directions=(1, -1))
        return dict(interval="30m", market_time=revisions[-1].bar_end, computed_at=decision_at,
                    bar_revision_ids=tuple(row.bar_revision_id for row in revisions),
                    levels=materialized.directional_levels or {}), security

    activity = w2.read_producer_activity_cursor(cursor, session_date=session_date, cutoff=cutoff,
                                                underlyings=underlyings, cohort_id=plan.control_plane.cohort_id)
    rest_sources, rest_state = (), {"built": 0}
    if activity.usable:
        rest_sources, rest_state = w2.rest_activity_sources(
            activity.rows, contracts=contracts, o1_sources=sources, reference_oi=w2.reference_open_interest(plan),
            securities=securities, session_date=session_date, cutoff=cutoff, matrix_id=plan.rolling_state.state_id,
            manifest_sha256=activity.manifest.get("sha256"), policy=policy)
    review = w2.ReviewRequest(variants=policy.variants, policy=policy, rest_sources=rest_sources,
                              activity=activity.brief(), rest_state={**rest_state, "pass_sources": "O1"},
                              guard=lambda: refill_savepoint(cursor, w2.SAVEPOINT_NAME))
    prepared = time.monotonic()
    build = assemble_o3_inputs(
        contracts=contracts, quotes=quotes, marks=marks, activity_sources=sources, spot_by_underlying=spots,
        valuation_inputs=valuation_inputs_from_plan(plan), stock_evidence=stock_evidence,
        structural_levels=structural_levels, cohort_id=plan.control_plane.cohort_id,
        matrix_id=plan.rolling_state.state_id, session_date=session_date, cutoff=cutoff, decision_at=decision_at,
        session_close=session_close, batch_id=plan.source_flow.source_flow_id, refill_mode=O3RefillMode.ON,
        geometry_mode=O3GeometryMode.RECORD,
        geometry_guard=lambda: refill_savepoint(cursor, GEOMETRY_SAVEPOINT_NAME), review=review)
    assembled = time.monotonic()
    # The W2 window part: RB5's stored rows (as RB5b reads them), the bound / marked sets, X5's pin as W1 marks.
    read = read_activity_cursor(cursor, session_date=session_date, cutoff=cutoff, underlyings=underlyings,
                                cohort_id=plan.control_plane.cohort_id)
    rows = dict(read.rows) if read.usable else {}
    bound = frozenset(row.contract_ticker for row in contracts)
    fresh = frozenset(row.contract_ticker for row in contracts if row.instrument_id in marks
                      and (cutoff - marks[row.instrument_id].market_time).total_seconds() <= 1.0)
    pinned = read_pinned_cutoff_quotes_cursor(cursor, session_date=session_date,
                                              cohort_id=plan.control_plane.cohort_id, cutoff=cutoff)
    rest = rest_marks_from_pin(pinned, cutoff=cutoff, policy=mark_policy()) if pinned.usable else None
    last_print = {row.checkpoint.contract_ticker: row.checkpoint.last_event_time
                  for row in plan.rolling_state.contract_volumes}
    inputs = {"session_date": session_date, "contracts": contracts, "quotes": quotes,
              "spots": {key: value[0] for key, value in spots.items()}, "policy": o3_input_policy()}
    o1, o1_items = w2.o1_rest_gains(rows, bound=bound, rest=rest, cutoff=cutoff, listed=policy.listed)
    o3, o3_items = w2.o3_rest_gains(inputs, rows, bound=bound, rest=rest, cutoff=cutoff, last_print=last_print,
                                    listed=policy.listed)
    items = list((build.review or {}).get("items") or ())
    ticker_of = {}
    for item in items:
        ticker_of[item["short_instrument"]] = item["short"]
        ticker_of[item["long_instrument"]] = item["long"]
    marked_instruments = frozenset(row.instrument_id for row in contracts if row.contract_ticker in fresh)
    labels = w2.label_candidates(items, marked_instruments=marked_instruments, rest=rest, ticker_of=ticker_of)
    for item in items:
        item["legs_cutoff_mark"] = [
            w2.MARK_STREAM if item[f"{leg}_instrument"] in marked_instruments
            else w2.MARK_REST if rest is not None and rest.marks.get(item[leg].upper()) is not None else w2.MARK_NONE
            for leg in ("short", "long")]
    geometry = (build.geometry or {}).get("stages") or {}
    recorded_stages = recorded.get(cutoff.isoformat())
    return {
        "cutoff": cutoff.isoformat(), "contracts": len(contracts), "o1_sources": len(sources),
        "o1_sources_rejected": rejected, "spots": len(spots), "today_records": len(build.records),
        "today_rejections": dict(build.rejections), "geometry_stages": geometry,
        "recorded_geometry_stages": recorded_stages,
        "geometry_match": None if recorded_stages is None else {
            key: [geometry.get(key, 0), recorded_stages.get(key, 0)]
            for key in sorted(set(geometry) | set(recorded_stages)) if geometry.get(key, 0) != recorded_stages.get(key, 0)},
        "review": {key: value for key, value in (build.review or {}).items() if key != "items"},
        "items": items, "shadow_rows": len(rows), "shadow_read": read.status,
        "pin": {"status": pinned.status, "quotes": len(pinned.quotes),
                "marked": 0 if rest is None else len(rest.marks)},
        "o1_rest": o1, "o1_items": o1_items, "o3_broad": o3, "o3_items": o3_items, "o3_candidates": labels,
        "seconds": {"prepare": round(prepared - started, 3), "assemble": round(assembled - prepared, 3),
                    "total": round(time.monotonic() - started, 3)},
    }


def summarize(windows: list[dict]) -> dict:
    totals: Counter = Counter()
    by_variant: dict[str, Counter] = {}
    stages: dict[str, Counter] = {}
    unique: dict[str, dict] = {}
    geometry_diff = Counter()
    failed: dict[str, Counter] = {}
    for window in windows:
        if window.get("status"):
            totals[f"window_{window['status']}"] += 1
            continue
        totals["windows"] += 1
        totals["today_records"] += window["today_records"]
        totals["o1_sources"] += window["o1_sources"]
        for key, value in (window["review"].get("rest_sources") or {}).items():
            if isinstance(value, int):
                totals[f"rest_sources_{key}"] += value
        for key in ("needs_stream_promotion", "gained", "quoted_not_marked", "not_quoted"):
            totals[f"o1_{key}"] += window["o1_rest"].get(key, 0)
        for key in ("broad_pairs", "gate_pass", "legs_rest_marked", "gained"):
            totals[f"o3_broad_{key}"] += window["o3_broad"].get(key, 0)
        for key, value in window["o3_candidates"].items():
            if isinstance(value, int):
                totals[f"o3_candidates_{key}"] += value
        if window["geometry_match"]:
            totals["geometry_windows_differing"] += 1
            for key, (mine, theirs) in window["geometry_match"].items():
                geometry_diff[key] += mine - theirs
        elif window["geometry_match"] == {}:
            totals["geometry_windows_equal"] += 1
        for variant in window["review"].get("variants") or ():
            counts = by_variant.setdefault(variant["name"], Counter())
            counts["windows"] += 1
            counts[f"status_{variant['status']}"] += 1
            for key, value in (variant.get("totals") or {}).items():
                counts[key] += value
            stages.setdefault(variant["name"], Counter()).update(variant.get("stages") or {})
            failed.setdefault(variant["name"], Counter()).update(variant.get("failed_reasons") or {})
        for item in window["items"]:
            key = f"{item['variant']}:{item['id']}"
            known = unique.setdefault(key, {**{name: item[name] for name in (
                "variant", "underlying", "legs", "dte", "kind", "source", "activity", "ratio")},
                "first_cutoff": window["cutoff"], "windows": 0, "credit_first": item["credit"],
                "cw_first": item["cw"], "legs_cutoff_mark": item.get("legs_cutoff_mark")})
            known["windows"] += 1
    unique_by_variant = Counter(item["variant"] for item in unique.values())
    return {"totals": dict(sorted(totals.items())),
            "variants": {name: dict(sorted(values.items())) for name, values in by_variant.items()},
            "variant_stages": {name: dict(sorted(values.items())) for name, values in stages.items()},
            "variant_failed_reasons": {name: dict(values.most_common(10)) for name, values in failed.items()},
            "unique_candidates_by_variant": dict(sorted(unique_by_variant.items())),
            "unique_candidates": sorted(unique.values(), key=lambda row: (row["variant"], row["first_cutoff"])),
            "geometry_stage_difference_sum": dict(sorted(geometry_diff.items()))}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn-file", required=True)
    parser.add_argument("--session", required=True)
    parser.add_argument("--lines")
    parser.add_argument("--out", required=True)
    parser.add_argument("--decision-lag", type=int, default=20)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--budget-ms", type=int, default=0, help="override the policy's budget (0 = the policy's)")
    args = parser.parse_args(argv)

    import psycopg2
    from psycopg2.extras import RealDictCursor

    from realtime import advanced_options_o3_activity_policy as w2

    policy = w2.load_policy()
    if args.budget_ms:
        policy = w2.policy_from_document({**policy.document, "budget_ms": args.budget_ms})
    session = date.fromisoformat(args.session)
    recorded = recorded_geometry(args.lines)
    connection = psycopg2.connect(Path(args.dsn_file).read_text(encoding="utf-8").strip(),
                                  options="-c default_transaction_read_only=on")
    connection.set_session(readonly=True)
    windows = []
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(f"SET ROLE {APP_ROLE_NAME}")
            cursor.execute("SELECT cohort_id,version FROM rt.slot_set_versions WHERE effective_at::date=%s "
                           "AND kind='PRE_SESSION' ORDER BY effective_at DESC LIMIT 1", (session,))
            head = cursor.fetchone()
            cohort, version = head["cohort_id"], int(head["version"])
            cursor.execute("SELECT DISTINCT source_flow_id FROM rt.option_flow_events WHERE cohort_id=%s "
                           "AND session_date=%s", (str(cohort), session))
            flows = [row["source_flow_id"] for row in cursor.fetchall()]
            cursor.execute("SELECT state_id,committed_at,committed_offset,state_document->'contract_volumes' AS volumes "
                           "FROM rt.advanced_options_rolling_checkpoints WHERE session_date=%s AND cohort_id=%s "
                           "ORDER BY committed_at", (session, str(cohort)))
            checkpoints = list(cursor.fetchall())
            connection.rollback()
            if args.limit:
                step = max(1, len(checkpoints) // args.limit)
                checkpoints = checkpoints[::step][: args.limit]
            for checkpoint in checkpoints:
                cursor.execute(f"SET ROLE {APP_ROLE_NAME}")
                try:
                    plan = window_plan(cursor, session=session, cohort=cohort, version=version,
                                       checkpoint=checkpoint, source_flow_id=flows[0])
                    if plan is None:
                        windows.append({"cutoff": checkpoint["committed_at"].isoformat(), "status": "NO_REFERENCE"})
                    else:
                        windows.append(replay_window(cursor, plan, version=version,
                                                     decision_lag=args.decision_lag, policy=policy,
                                                     recorded=recorded))
                except Exception as error:  # noqa: BLE001 - one window's failure is its status
                    windows.append({"cutoff": checkpoint["committed_at"].isoformat(),
                                    "status": f"FAILED:{type(error).__name__}", "error": str(error)[:300]})
                connection.rollback()
                done = windows[-1]
                print(f"{done['cutoff']} {done.get('status') or 'OK'} records={done.get('today_records')} "
                      f"items={len(done.get('items') or ())} s={(done.get('seconds') or {}).get('total')}",
                      file=sys.stderr, flush=True)
    finally:
        connection.close()
    document = {"session": args.session, "cohort": str(cohort), "slot_set_version": version, "source_flows": len(flows),
                "decision_lag_s": args.decision_lag, "policy": policy.version, "policy_sha256": policy.sha256,
                "budget_ms": policy.budget_ms, "summary": summarize(windows), "windows": windows}
    Path(args.out).write_text(json.dumps(document, indent=1, sort_keys=True, default=str), encoding="utf-8")
    print(json.dumps(document["summary"]["totals"], sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
