#!/usr/bin/env python3
"""Maintenance: republish a completed Equity session close whose publication left members out.

When to use it. A close window can COMPLETE while publishing only part of the cohort. On Nov 27 2026 the early close ran
before the week's 1wk rollover rows existed: 17 of 147 ticker workspaces were published. After that:
- the close summary and Pattern Watch hold only the published members;
- the portal's current Market Universe and Pattern Watch reads refuse ("summary is behind current ticker publications");
- the saved close shows the short list for weeks.

Re-running the window cannot fix it. The publisher refuses a different snapshot at the same rank (source generation,
cutoff), and a failed attempt leaves duplicate INPUT_READY / PORTAL_READY receipts that stop the next PRE_OPEN daily
products.

What it does. The close window's two halves, one generation higher, without the window machinery:
  1. EQUITY_EVIDENCE: `compute_realtime_ticker_cycle` for the cohort, session and cutoff, at --known-by (a time when
     every input the close needed was visible), at `next_source_generation_cursor` (above the cohort's current release,
     the way the daily products job ranks itself), under the scheduler's Pattern Watch mode.
  2. PORTAL_PUBLISH: persist the workspaces, summary and Pattern Watch (with session-close kept copies), publish them on
     the cohort's CURRENT release receipt (as `publish_daily_products_cursor` does), then the session-close release. One
     transaction.
No window, stage, plan or cycle-receipt row is written.

It refuses:
- unless the cohort's current release is that session's close at that cutoff and the window recovery cursor says the
  close is COMPLETE (an incomplete close belongs to the scheduler's own recovery);
- unless every member is projected;
- if the release moved while it computed;
- in protected hours (weekdays 14:00-21:10 UTC) unless --allow-protected-hours.

Modes:
- default: a dry run. Read-only at the server; the projection runs and nothing is written (about 2.5 min and 5.2 GB for
  147 members).
- --execute: writes.
- --verify: read-only state only - current release, receipts at the cutoff by kind, the recovery cursor, and the
  saved session-close summaries / Pattern Watch with member counts. Run it before and after.

Database: a copy (dbname test_realtime_v2_*) skips the pool target check. Live needs dbname stocks_realtime_v2 plus
--confirm-database-name stocks_realtime_v2, and the pool target is verified. The DSN comes from --dsn-file or, as in the
services, from REALTIME_V2_APP_DSN. Run it with the Equity scheduler's environment (REALTIME_V2_PATTERN_WATCH*), e.g.
in a one-off container of the live image. Runbook: docs/g102/G102_RUNBOOK.md, "Republish a session close".
"""
from __future__ import annotations

import argparse
import json
import os
import re
import resource
import sys
import time
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

LIVE_DATABASE = "stocks_realtime_v2"
COPY_DATABASE = re.compile(r"test_realtime_v2_\w+")
PROTECTED_MINUTES = (14 * 60, 21 * 60 + 10)  # weekdays, UTC: the deploy tool's protected hours
COUNT_TABLES = ("rt.cycle_receipts", "rt.window_runs", "rt.stage_runs", "rt.service_plans", "rt.portal_releases")
EXIT_REFUSED = 2


class Refused(Exception):
    """A guard said no; nothing was written."""


def _aware(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError(f"{value!r} must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cohort-id", type=UUID, required=True)
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    parser.add_argument("--cutoff", type=_aware, required=True, help="the close window's cutoff (UTC-aware)")
    parser.add_argument("--known-by", type=_aware,
                        help="input visibility for the recomputed close; required unless --verify (e.g. after the rollover rows)")
    parser.add_argument("--expect-members", type=int, help="refuse unless the cohort has exactly this many members")
    parser.add_argument("--dsn-file", type=Path, help="DSN file (default: REALTIME_V2_APP_DSN)")
    parser.add_argument("--confirm-database-name")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true", help="write (default: dry run)")
    mode.add_argument("--verify", action="store_true", help="read-only state report, no projection")
    parser.add_argument("--allow-protected-hours", action="store_true")
    parser.add_argument("--report-path", type=Path)
    args = parser.parse_args(argv)
    if not args.verify:
        if args.known_by is None:
            parser.error("--known-by is required unless --verify")
        if args.known_by < args.cutoff:
            parser.error("--known-by must not precede the cutoff")
    return args


def protected_hours(now: datetime) -> bool:
    now = now.astimezone(timezone.utc)
    minute = now.hour * 60 + now.minute
    return now.isoweekday() <= 5 and PROTECTED_MINUTES[0] <= minute <= PROTECTED_MINUTES[1]


def database_target(dsn: str, confirm: str | None) -> tuple[str | None, bool]:
    """(dbname, is_copy); raises Refused for anything but a test copy or the confirmed live database."""
    match = re.search(r"dbname=(\S+)", dsn)
    dbname = match.group(1) if match else None
    if dbname and COPY_DATABASE.fullmatch(dbname):
        return dbname, True
    if dbname == LIVE_DATABASE and confirm == LIVE_DATABASE:
        return dbname, False
    raise Refused(f"not a test_realtime_v2_* copy and not the confirmed live database ({dbname!r})")


def release_view(current) -> dict | None:
    if current is None:
        return None
    entries = current["manifest"]["snapshots"]
    return dict(release_id=str(current["release_id"]), cutoff=current["cutoff"].isoformat(),
                session_date=str(current["session_date"]), generation=int(current["publication_generation"] or 0),
                receipt_id=str(current["receipt_id"]), entries=dict(Counter(entry["snapshot_type"] for entry in entries)))


def check_target(args, current) -> None:
    if current is None:
        raise Refused("the cohort has no current release")
    if current["cutoff"] != args.cutoff or current["session_date"] != args.session_date:
        raise Refused(f"the cohort's current release is {current['session_date']} {current['cutoff'].isoformat()}, "
                      f"not the {args.session_date} {args.cutoff.isoformat()} close")


def check_complete(args, inputs, projection) -> list[dict]:
    unavailable = [dict(ticker=str(item.get("ticker")), stage=item.get("stage"), reason=str(item.get("reason"))[:160])
                   for item in projection.unavailable_members]
    members = len(inputs.members)
    if args.expect_members is not None and members != args.expect_members:
        raise Refused(f"the cohort has {members} members, expected {args.expect_members}")
    if unavailable or len(projection.snapshots) != members:
        raise Refused(f"incomplete projection: {len(projection.snapshots)} of {members} workspaces, "
                      f"{len(unavailable)} unavailable (first: {unavailable[:3]})")
    return unavailable


def _snapshot_view(snapshot) -> dict:
    payload = snapshot.payload
    return dict(snapshot_id=str(getattr(snapshot, "snapshot_id", None)), generation=snapshot.source_generation,
                generated_at=snapshot.generated_at.isoformat(), workspaces=len(payload.get("workspaces") or ()),
                hold_policy=(payload.get("pattern_hold") or {}).get("policy"))


def _vm_hwm_mb():
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return round(int(line.split()[1]) / 1024, 1)
    except OSError:
        return None
    return None


# --- database and pipeline calls (replaced by fakes in the unit tests) ---------------------------------------------

def _connect(args, dsn: str):
    from psycopg2.pool import ThreadedConnectionPool

    from realtime.database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    write = args.execute
    pool = ThreadedConnectionPool(1, 3, dsn=dsn, options="-c timezone=UTC" + ("" if write else " -c default_transaction_read_only=on"))
    provider = V2ConnectionProvider({APP_ROLE: pool}, V2AccessConfig(
        security_mode="hardened", role_prefix=EXPECTED_V2_DATABASE_NAME, statement_timeout_ms=600_000))
    return provider, pool


def _read_state(compute, args, *, checked_at) -> dict:
    from realtime.advanced_scheduler import discover_advanced_window_recovery_cursor
    from realtime.daily_products import _current_release_cursor, next_source_generation_cursor

    state = {}
    with compute.transaction(read_only=True, dict_cursor=True) as cursor:
        state["current"] = _current_release_cursor(cursor, args.cohort_id)
        state["generation"] = next_source_generation_cursor(cursor, args.cohort_id)
        counts = {}
        for table in COUNT_TABLES:
            cursor.execute(f"SELECT count(*) AS n FROM {table}")
            counts[table] = int(cursor.fetchone()["n"])
        state["counts"] = counts
        cursor.execute("SELECT receipt_kind, count(*) AS n FROM rt.cycle_receipts WHERE cohort_id=%s AND cutoff=%s "
                       "GROUP BY 1 ORDER BY 1", (str(args.cohort_id), args.cutoff))
        state["receipts_at_cutoff"] = {row["receipt_kind"]: int(row["n"]) for row in cursor.fetchall()}
        cursor.execute(
            "SELECT kept.snapshot_type, kept.snapshot_id::text AS snapshot_id, catalog.source_generation, "
            "catalog.generated_at, jsonb_array_length(COALESCE(kept.payload->'workspaces','[]'::jsonb)) AS workspaces "
            "FROM rt.portal_snapshot_kept AS kept JOIN rt.snapshot_catalog AS catalog ON catalog.snapshot_id=kept.snapshot_id "
            "WHERE kept.cohort_id=%s AND kept.session_date=%s "
            "AND kept.snapshot_type IN ('TICKER_WORKSPACE_SUMMARY_V1','PATTERN_WATCH_V1') ORDER BY 1, 3",
            (str(args.cohort_id), args.session_date))
        state["session_close_snapshots"] = [
            dict(type=row["snapshot_type"], snapshot_id=row["snapshot_id"], generation=int(row["source_generation"]),
                 generated_at=row["generated_at"].isoformat(), workspaces=int(row["workspaces"]))
            for row in cursor.fetchall()]
    with compute.transaction(read_only=True) as cursor:
        recovery = discover_advanced_window_recovery_cursor(cursor, cohort_id=args.cohort_id, cutoff=args.cutoff,
                                                            checked_at=checked_at)
    state["recovery"] = dict(complete=bool(recovery.complete), latest_state=recovery.latest_state,
                             next_attempt=recovery.next_attempt)
    return state


def _project(compute, scope, *, persist: bool):
    from realtime.ticker_projection import pattern_watch_light, pattern_watch_mode
    from realtime.ticker_projection_shards import shard_pool
    from realtime.ticker_repository import _project_ticker_cycle, compute_realtime_ticker_cycle

    with pattern_watch_mode(pattern_watch_light()):
        if persist:
            cycle = compute_realtime_ticker_cycle(compute, **scope)
            return cycle, cycle.inputs, cycle.projection, cycle.summary, cycle.pattern_publication
        inputs, projection, summary, pattern = _project_ticker_cycle(
            compute, state=None, loader=None, scope=scope, should_stop=None, shards=shard_pool())
        return None, inputs, projection, summary, pattern


def _publish(publication, cycle, current, cohort_id):
    """Persist the cycle's snapshots and publish them on the current release's receipt, then the session-close release
    (the calls of `publish_realtime_portal_cycle_atomic`, without a Dashboard). Returns (release, close_release)."""
    from realtime.daily_products import _current_release_cursor
    from realtime.portal_projection_repository import (
        RELEASE_CLASS_SESSION_CLOSE, PortalReleaseReceipt, portal_session_date, publish_portal_release_cursor,
    )
    from realtime.preflight import ProviderTier
    from realtime.ticker_repository import persist_realtime_ticker_cycle_cursor

    receipt = PortalReleaseReceipt(
        UUID(str(current["receipt_id"])), UUID(str(cohort_id)), ProviderTier(current["provider_tier"]),
        current["cutoff"], current["universe_sha256"],
        desired_revision_id=(UUID(str(current["desired_revision_id"]))
                             if current["desired_revision_id"] is not None else None),
        desired_snapshot_sha256=current["desired_snapshot_sha256"],
        membership_sha256=current["membership_sha256"],
    )
    with publication.transaction(dict_cursor=True) as cursor:
        fresh = _current_release_cursor(cursor, cohort_id)
        if fresh is None or str(fresh["release_id"]) != str(current["release_id"]):
            raise Refused("the current release moved while the cycle was computed")
    with publication.transaction() as cursor:
        published, kept = persist_realtime_ticker_cycle_cursor(cursor, cycle, session_close=True)
        release = publish_portal_release_cursor(cursor, receipt, published)
        if not release.pointer_swapped:
            raise ValueError(f"the release did not become current ({release.publication_disposition})")
        close_release = publish_portal_release_cursor(
            cursor, receipt, kept, release_class=RELEASE_CLASS_SESSION_CLOSE,
            session_date=portal_session_date(cycle.summary))
    return release, close_release


def default_ports():
    from realtime.database_access import RealtimeDatabaseRole
    from realtime.stage_database_v2 import V2WorkerDatabase

    return SimpleNamespace(
        connect=_connect, verify_pool=lambda provider: provider.verify(),
        compute_db=lambda provider: V2WorkerDatabase(provider, RealtimeDatabaseRole.COMPUTE),
        publication_db=lambda provider: V2WorkerDatabase(provider, RealtimeDatabaseRole.PUBLICATION),
        read_state=_read_state, project=_project, publish=_publish)


# --- the run --------------------------------------------------------------------------------------------------------

def run(args, report: dict, *, ports, now: datetime) -> int:
    if not args.verify and protected_hours(now) and not args.allow_protected_hours:
        raise Refused(f"{now.astimezone(timezone.utc):%a %H:%M} UTC is inside the protected hours (weekdays 14:00-21:10)")
    dsn = args.dsn_file.read_text(encoding="utf-8").strip() if args.dsn_file else os.environ.get("REALTIME_V2_APP_DSN", "")
    if not dsn:
        raise Refused("no DSN: give --dsn-file or set REALTIME_V2_APP_DSN")
    dbname, copy = database_target(dsn, args.confirm_database_name)
    report.update(database=dbname, copy=copy)
    provider, pool = ports.connect(args, dsn)
    try:
        if not copy:
            ports.verify_pool(provider)
        compute, publication = ports.compute_db(provider), ports.publication_db(provider)
        before = ports.read_state(compute, args, checked_at=now)
        current = before["current"]
        report["before"] = dict(release=release_view(current), counts=before["counts"],
                                receipts_at_cutoff=before["receipts_at_cutoff"], recovery=before["recovery"],
                                session_close_snapshots=before["session_close_snapshots"])
        report["generation"] = before["generation"]
        if args.verify:
            report["result"] = "VERIFIED"
            return 0
        check_target(args, current)
        if not before["recovery"]["complete"]:
            raise Refused(f"the close window is not COMPLETE ({before['recovery']['latest_state']}): "
                          "leave it to the scheduler's completed-session recovery")
        scope = dict(cohort_id=args.cohort_id, session=args.session_date, cutoff=args.cutoff,
                     source_generation=before["generation"], known_by=args.known_by)
        step = time.perf_counter()
        cycle, inputs, projection, summary, pattern = ports.project(compute, scope, persist=args.execute)
        report.update(compute_seconds=round(time.perf_counter() - step, 1), members=len(inputs.members),
                      workspaces=len(projection.snapshots), summary=_snapshot_view(summary),
                      pattern_watch=_snapshot_view(pattern))
        check_complete(args, inputs, projection)
        report["unavailable"] = 0
        if not args.execute:
            report["result"] = "DRY_RUN_COMPLETE"
            return 0
        if int(current["publication_generation"] or 0) >= before["generation"]:
            raise Refused("the current release is not below the new generation")
        step = time.perf_counter()
        release, close_release = ports.publish(publication, cycle, current, args.cohort_id)
        report.update(publish_seconds=round(time.perf_counter() - step, 1),
                      release=dict(release_id=str(release.release_id), disposition=release.publication_disposition,
                                   pointer_swapped=release.pointer_swapped),
                      session_close_release=dict(release_id=str(close_release.release_id),
                                                 disposition=close_release.publication_disposition))
        after = ports.read_state(compute, args, checked_at=now)
        report["after"] = dict(release=release_view(after["current"]), counts=after["counts"],
                               receipts_at_cutoff=after["receipts_at_cutoff"], recovery=after["recovery"],
                               session_close_snapshots=after["session_close_snapshots"])
        moved = {table for table in COUNT_TABLES
                 if table != "rt.portal_releases" and after["counts"][table] != before["counts"][table]}
        if after["receipts_at_cutoff"] != before["receipts_at_cutoff"] or moved:
            report["warning"] = f"control rows changed during the run: {sorted(moved)} / receipts {after['receipts_at_cutoff']}"
        report["result"] = "PUBLISHED"
        return 0
    finally:
        pool.closeall()


def main(argv=None, *, ports=None, now=None) -> int:
    args = parse_args(argv)
    now = now or datetime.now(timezone.utc)
    started = time.perf_counter()
    report = dict(service="republish-session-close", cohort_id=str(args.cohort_id), session=str(args.session_date),
                  cutoff=args.cutoff.isoformat(), known_by=args.known_by.isoformat() if args.known_by else None,
                  mode="VERIFY" if args.verify else "EXECUTE" if args.execute else "DRY_RUN", checked_at=now.isoformat())
    status = 1
    try:
        status = run(args, report, ports=ports or default_ports(), now=now)
    except Refused as refusal:
        report.update(result="REFUSED", reason=str(refusal))
        status = EXIT_REFUSED
    finally:
        report.update(seconds=round(time.perf_counter() - started, 1), vm_hwm_mb=_vm_hwm_mb(),
                      ru_maxrss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1))
        line = json.dumps(report, default=str, sort_keys=True)
        print("REPUBLISH_SESSION_CLOSE " + line, flush=True)
        if args.report_path is not None:
            args.report_path.parent.mkdir(parents=True, exist_ok=True)
            args.report_path.write_text(line + "\n", encoding="utf-8")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
