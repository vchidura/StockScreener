#!/usr/bin/env python3
"""Hourly strategies (Dec 3): the hourly evaluation of the strategy pages for one (cohort, session, slot), built
outside the Equity window (`realtime/hourly_strategies.py`).

The Equity scheduler launches it as a separate, limited process (`DailyProductsLauncher`, trigger HOURLY_SLOT); an
operator can run it by hand with the same arguments. Exit codes: 0 COMPUTED (RECORD) / PUBLISHED / ALREADY_PUBLISHED,
3 NO_RELEASE (retry later), 1 failure (a FAULT record is written; the Hourly view stays as it was).
"""
from __future__ import annotations

import json
import argparse
import resource
import sys
import time
import traceback
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import UUID

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.daily_products import NO_RELEASE  # noqa: E402
from realtime.database_access import RealtimeDatabaseRole  # noqa: E402
from realtime.fault_journal import emit_fault  # noqa: E402
from realtime.hourly_strategies import MODE_ON, MODE_RECORD, run_hourly_strategies  # noqa: E402
from scripts.run_realtime_v2_daily_products import _apply_limits, _provider, _vm_hwm_mb, _vm_peak_mb  # noqa: E402

SERVICE = "realtime-v2-hourly-strategies"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cohort-id", type=UUID, required=True)
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    parser.add_argument("--slot-end", type=datetime.fromisoformat, required=True,
                        help="the hourly bar end to evaluate (timezone-aware)")
    parser.add_argument("--mode", choices=(MODE_RECORD, MODE_ON), required=True)
    parser.add_argument("--cutoff", type=datetime.fromisoformat,
                        help="input cutoff (default now); at or after the slot end + 15 minutes")
    parser.add_argument("--trigger", default="MANUAL")
    parser.add_argument("--report-path", type=Path)
    parser.add_argument("--dsn-file", type=Path, help="rehearsal: DSN from a file instead of the service config")
    parser.add_argument("--memory-limit-mb", type=int, default=0, help="address-space limit (RLIMIT_AS); 0 = none")
    parser.add_argument("--cpu-seconds", type=int, default=0, help="CPU-time limit (RLIMIT_CPU); 0 = none")
    parser.add_argument("--nice", type=int, default=0, help="niceness increment for this process")
    args = parser.parse_args(argv)
    for name in ("slot_end", "cutoff"):
        value = getattr(args, name)
        if value is not None and (value.tzinfo is None or value.utcoffset() is None):
            parser.error(f"--{name.replace('_', '-')} must be timezone-aware")
    args.dry_run = args.mode == MODE_RECORD  # RECORD connects read-only (`_provider`)
    return args


def main(argv=None) -> int:
    args = parse_args(argv)
    _apply_limits(args)
    started = time.perf_counter()
    report = dict(service=SERVICE, cohort_id=str(args.cohort_id), session=str(args.session_date), mode=args.mode,
                  slot_end=args.slot_end.isoformat(), trigger=args.trigger,
                  started_at=datetime.now(timezone.utc).isoformat())
    code = 1
    pool = None
    try:
        from realtime.stage_database_v2 import V2WorkerDatabase

        provider, pool = _provider(args)
        outcome = run_hourly_strategies(
            V2WorkerDatabase(provider, RealtimeDatabaseRole.COMPUTE),
            V2WorkerDatabase(provider, RealtimeDatabaseRole.PUBLICATION),
            cohort_id=args.cohort_id, session=args.session_date, slot_end=args.slot_end.astimezone(timezone.utc),
            mode=args.mode, cutoff=args.cutoff,
        )
        report.update(outcome.report())
        code = 3 if outcome.status == NO_RELEASE else 0
    except Exception as error:  # noqa: BLE001 - one record per failed run, then a non-zero exit
        report.update(status="FAILED", error=f"{type(error).__name__}: {error}"[:500])
        emit_fault(
            kind="HOURLY_STRATEGIES_FAILED", severity="DEGRADED", message=f"{type(error).__name__}: {error}",
            recoverable=True, action="HOURLY_VIEW_STAYS_AS_IT_WAS", service=SERVICE,
            key=f"{args.mode}:{type(error).__name__}",
            context=dict(cohort_id=str(args.cohort_id), session=str(args.session_date), trigger=args.trigger,
                         slot_end=args.slot_end.isoformat(), traceback=traceback.format_exc()[-3000:]),
        )
    finally:
        if pool is not None:
            pool.closeall()
        report.update(seconds=round(time.perf_counter() - started, 2),
                      maxrss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1),
                      vm_peak_mb=_vm_peak_mb(), vm_hwm_mb=_vm_hwm_mb(),
                      limits=dict(memory_mb=args.memory_limit_mb, cpu_seconds=args.cpu_seconds, nice=args.nice),
                      finished_at=datetime.now(timezone.utc).isoformat())
        line = json.dumps(report, default=str, sort_keys=True)
        print("HOURLY_STRATEGIES " + line, flush=True)
        if args.report_path is not None:
            args.report_path.parent.mkdir(parents=True, exist_ok=True)
            args.report_path.write_text(line + "\n", encoding="utf-8")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
