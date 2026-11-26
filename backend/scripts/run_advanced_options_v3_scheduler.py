#!/usr/bin/env python3
"""Continuously attach live E/O bindings for the current Options session."""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
from collections import deque
from pathlib import Path

from dotenv import dotenv_values


BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.advanced_equity_lifecycle import AdvancedEquityLifecyclePlanner  # noqa: E402
from realtime.advanced_realtime_v3_runtime import (  # noqa: E402
    ADVANCED_REALTIME_V3_COMPLETION_BUDGET_SECONDS,
    ADVANCED_REALTIME_V3_DRAIN_SECONDS,
    ADVANCED_REALTIME_V3_FINALITY_DELAY_SECONDS,
)
from realtime.advanced_options_continuous_scheduler import (  # noqa: E402
    STALE_SNAPSHOT_SKIPPED,
    run_continuous_options_schedule_cycle,
)
from realtime.advanced_options_levels import (  # noqa: E402
    options_levels_mode,
    start_options_levels,
)
from realtime.advanced_options_levels_stable import (  # noqa: E402
    levels_stable_mode,
    start_levels_stable,
)
from realtime.advanced_options_oi_change import (  # noqa: E402
    oi_change_mode,
    start_oi_change,
)
from realtime.advanced_options_regime import (  # noqa: E402
    regime_mode,
    start_regime,
)
from realtime.advanced_options_slot_rotation import (  # noqa: E402
    slot_rotation_mode,
    start_slot_rotation,
)
from realtime.advanced_options_stale_snapshot_wait import (  # noqa: E402
    StaleSnapshotRetryWait,
    announce_stale_snapshot_retry_wait,
    stale_snapshot_retry_wait_seconds,
)
from realtime.advanced_options_snapshot_underlying_degrade import (  # noqa: E402
    snapshot_underlying_degrade_mode,
    start_snapshot_underlying_degrade,
)
from realtime.advanced_options_uscan import (  # noqa: E402
    start_uscan,
    uscan_mode,
)
from realtime.advanced_options_vcrush import (  # noqa: E402
    start_vcrush,
    vcrush_mode,
)
from realtime.advanced_options_ilevel import (  # noqa: E402
    ilevel_mode,
    start_ilevel,
)
from realtime.advanced_options_vskew import (  # noqa: E402
    start_vskew,
    vskew_mode,
)
from realtime.migrations import validate_target_database_v2  # noqa: E402
from realtime.option_breadth_daily import ClosedSessionSnapshotter  # noqa: E402
from scripts.run_advanced_options_v3_lifecycle import _provider  # noqa: E402


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--confirm-database-name", required=True)
    parser.add_argument("--poll-seconds", type=float, default=2)
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    validate_target_database_v2(
        args.database, args.confirm_database_name, security_mode="hardened"
    )
    if args.poll_seconds <= 0 or not args.continuous or not args.execute:
        parser.error("Options scheduler requires --continuous --execute and positive polling")
    # G106 OV1-F2: an invalid REALTIME_V3_BREADTH_SPOT_SOURCE stops the scheduler at start (never silently BAR).
    from realtime.options_breadth_spot import breadth_spot_mode

    breadth_spot_mode()
    # G106 AL10: an invalid REALTIME_V3_OPTIONS_SLOT_ROTATION stops the scheduler at start as well.
    slot_rotation_mode()
    # G106 levels: an invalid REALTIME_V3_OPTIONS_LEVELS stops the scheduler at start as well.
    options_levels_mode()
    # G106 D15 stable walls and D8 OI change: an invalid REALTIME_V3_OPTIONS_LEVELS_STABLE or
    # REALTIME_V3_OPTIONS_OI_CHANGE (only OFF or RECORD) stops the scheduler at start as well.
    levels_stable_mode()
    oi_change_mode()
    # G106 D16: an invalid REALTIME_V3_REGIME (only OFF or RECORD) stops the scheduler at start as well.
    regime_mode()
    # G106 D17 U-SCAN / D12 V-SKEW (W1-D): an invalid REALTIME_V3_OPTIONS_USCAN or REALTIME_V3_OPTIONS_VSKEW (only OFF
    # or RECORD; USCAN=ON is refused) stops the scheduler at start as well.
    uscan_mode()
    vskew_mode()
    # G106 V-CRUSH (Nov 23): an invalid REALTIME_V3_VCRUSH (only OFF or RECORD; ON is refused) stops the scheduler at
    # start as well.
    vcrush_mode()
    # G106 I-LEVEL (Nov 23): an invalid REALTIME_V3_ILEVEL (only OFF or RECORD; ON is refused) stops the scheduler at
    # start as well.
    ilevel_mode()
    # G106 OP11 (Nov 20): an invalid REALTIME_V3_BREADTH_STALE_DAY_VOLUME (only OFF, RECORD or ON) stops the scheduler
    # at start as well.
    from realtime.options_breadth_stale_day_volume import stale_day_volume_mode

    stale_day_volume_mode()
    # G102 R107 (Nov 21): an invalid REALTIME_V3_STALE_SNAPSHOT_RETRY_WAIT (only OFF or whole seconds 5..60) stops the
    # scheduler at start as well.
    stale_snapshot_retry_wait_seconds()
    # G102 R106 (Nov 22): an invalid REALTIME_V3_SNAPSHOT_UNDERLYING_DEGRADE (only OFF or RECORD; ON is refused with
    # its reason) stops the scheduler at start as well.
    snapshot_underlying_degrade_mode()
    # Nov 23 (Options underlyings 16 -> 25): an invalid REALTIME_V3_BREADTH_SESSION_REQUEST_CEILING (only a whole number
    # of requests in [1,000, 32,000]; unset = 12,000) stops the scheduler at start as well.
    from realtime.advanced_options_breadth import session_request_ceiling as breadth_session_request_ceiling

    breadth_session_request_ceiling()
    # G106 RB (Nov 24): an invalid REALTIME_V3_OPTIONS_BROAD_SCAN or REALTIME_V3_OPTIONS_REST_TRADES (only OFF, RECORD
    # or ON; REST_TRADES RECORD / ON needs BROAD_SCAN RECORD / ON) or an invalid
    # REALTIME_V3_OPTIONS_REST_TRADES_SESSION_REQUEST_CEILING stops the scheduler at start as well.
    from realtime.options_broad_scan import broad_scan_mode
    from realtime.options_rest_trades import rest_trades_mode, session_request_ceiling as rest_trades_request_ceiling

    broad_scan_mode()
    rest_trades_mode()
    # G106 RB9 (Nov 25): an invalid REALTIME_V3_OPTIONS_SIGNAL_ROUTE (only OFF, RECORD or ON; RECORD / ON need the broad
    # scan RECORD / ON) or a signal route policy file that is not the pinned one stops the scheduler here as well.
    from realtime.options_signal_route import prepare_signal_route

    prepare_signal_route()
    # Nov 26 2026: REALTIME_V3_OPTIONS_REST_TRADES_FIRST_PAGE_CAP (unset = the policy's 340): an invalid value stops the
    # scheduler here, not in a window.
    from realtime.options_rest_trades import first_page_cap as rest_trades_first_page_cap
    from realtime.options_rest_trades import max_requests_per_second as rest_trades_max_requests_per_second

    rest_trades_first_page_cap()
    # r191: REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND (unset = unpaced): an invalid value stops here too.
    rest_trades_max_requests_per_second()
    # REALTIME_V3_OPTIONS_BROAD_SELECTOR (V1 default / V2): an invalid value, a broken selector policy file or a
    # baseline file that is not the one the policy pins stops the scheduler here, not in a window.
    if broad_scan_mode().value != "OFF":
        from realtime.options_broad_selector import prepare_selector

        prepare_selector()
    rest_trades_request_ceiling()
    # G106 RB3c (Nov 26): an invalid REALTIME_V3_OPTIONS_REST_CANCEL_NETTING (only OFF, RECORD or ON) stops the
    # scheduler at start as well.
    from realtime.options_rest_trades import cancel_netting_mode

    cancel_netting_mode()
    return args


MAXIMUM_CONSECUTIVE_CYCLE_FAILURES = 20


def main(argv=None):
    args = parse_args(argv)
    api_key = str(
        os.getenv("POLYGON_API_KEY")
        or dotenv_values(BACKEND_DIR / ".env").get("POLYGON_API_KEY")
        or ""
    ).strip()
    if not api_key:
        raise RuntimeError("POLYGON_API_KEY is required")
    provider, pool = _provider()
    # G106 AL10 phase 1: None when OFF (no line, nothing runs); RECORD / ON log their start lines here.
    slot_rotation = start_slot_rotation(slot_rotation_mode())
    # G106 levels: None when OFF (no line, nothing runs); RECORD / ON log their start lines here.
    # G106 D15 stable walls and D16 regime: None when OFF (no line, and the levels recorder is started exactly as
    # before when both are OFF).
    levels_extras = {
        key: value for key, value in (
            ("stable", start_levels_stable(levels_stable_mode(), levels_mode=options_levels_mode())),
            ("regime", start_regime(regime_mode(), levels_mode=options_levels_mode())),
        ) if value is not None
    }
    levels = start_options_levels(options_levels_mode(), **levels_extras)
    # G106 D8 / G102 R51 matched OI change: None when OFF (no line, nothing runs).
    oi_change = start_oi_change(oi_change_mode())
    # G106 D17 U-SCAN and D12 V-SKEW (W1-D): None when OFF (no line, nothing runs) and then not passed at all, so the
    # cycle call is the same as before.
    observations = {
        key: value for key, value in (
            ("uscan", start_uscan(uscan_mode())),
            ("vskew", start_vskew(vskew_mode())),
            # G106 V-CRUSH (Nov 23): None when OFF, and then not passed (the cycle call is the same as before).
            ("vcrush", start_vcrush(vcrush_mode())),
        ) if value is not None
    }
    # G106 I-LEVEL (Nov 23): None when OFF (nothing attached, no line, not passed: the cycle call is the same as before);
    # RECORD attaches to the levels recorder (and V-CRUSH when on) and is passed to the cycle.
    ilevel = start_ilevel(ilevel_mode(), levels=levels, vcrush=observations.get("vcrush"))
    if ilevel is not None:
        observations["ilevel"] = ilevel
    # G106 RB (Nov 24): None when OFF (no observer on the capture, no line, not passed: the cycle call is the same as
    # before); RECORD stores the versioned chain observations and selects candidates, and with
    # REALTIME_V3_OPTIONS_REST_TRADES=RECORD also runs the targeted trade pass.
    from realtime.options_broad_scan import broad_scan_mode, start_broad_scan
    from realtime.options_rest_trades import rest_trades_mode, start_rest_trades

    # G106 RB9: the STOCK_SIGNAL route, None when REALTIME_V3_OPTIONS_SIGNAL_ROUTE is OFF (no line, and the broad scan
    # is started exactly as before).
    from realtime.options_signal_route import signal_route_mode, start_signal_route

    signal_route = start_signal_route(signal_route_mode())
    broad_scan = start_broad_scan(broad_scan_mode(), rest_trades=start_rest_trades(rest_trades_mode()),
                                  **({} if signal_route is None else {"signal_route": signal_route}))
    if broad_scan is not None:
        observations["broad_scan"] = broad_scan
    # Nov 23: the breadth scope's request ceiling; one setting line only when the key is set (unset = 12,000, silent).
    from realtime.advanced_options_breadth import announce_session_request_ceiling as announce_breadth_request_ceiling

    announce_breadth_request_ceiling()
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    # G102 R107: OFF (unset) passes nothing and logs nothing, so the cycle call is the same as before; ON waits between
    # stale snapshot attempts with the stop-aware wait (a stop ends the wait and the attempt runs at once).
    stale_retry_seconds = announce_stale_snapshot_retry_wait()
    stale_retry = {} if stale_retry_seconds is None else {
        "stale_retry": StaleSnapshotRetryWait(stale_retry_seconds, sleep=stop.wait),
    }
    # G102 R106: OFF (unset) passes nothing and logs nothing, so the cycle call is the same as before; RECORD passes the
    # recorder (log lines only).
    snapshot_degrade_record = start_snapshot_underlying_degrade()
    if snapshot_degrade_record is not None:
        stale_retry = {**stale_retry, "snapshot_degrade": snapshot_degrade_record}
    planner = AdvancedEquityLifecyclePlanner()
    # G74: Equity windows whose Options snapshot was stale; never retried in this process (bounded, newest kept).
    skipped = deque(maxlen=256)
    # G106 H1: after the decision stop, copy the closed session's chain into rt.option_breadth_daily once (permanent
    # since r189; was REALTIME_V3_OPTIONS_BREADTH_DAILY_SNAPSHOT=ON).
    daily_snapshot = ClosedSessionSnapshotter(provider)
    failures = 0
    try:
        while not stop.is_set():
            lifecycle = planner.plan(
                drain_seconds=ADVANCED_REALTIME_V3_DRAIN_SECONDS,
                finality_delay_seconds=ADVANCED_REALTIME_V3_FINALITY_DELAY_SECONDS,
                completion_budget_seconds=ADVANCED_REALTIME_V3_COMPLETION_BUDGET_SECONDS,
            )
            # B11 (Nov 6): any refusal in a cycle raised out of main and Docker restarted the scheduler into a loop;
            # the cause was only in the traceback. A failed cycle now reports why, waits (backing off) and tries
            # again; only a run of failures exits, so a broken connection pool is still restarted.
            try:
                result = run_continuous_options_schedule_cycle(
                    provider, session_date=lifecycle.processing_session_date,
                    api_key=api_key, skipped_receipts=frozenset(skipped),
                    slot_rotation=slot_rotation, levels=levels, oi_change=oi_change, **observations, **stale_retry,
                )
            except Exception as error:  # noqa: BLE001 - reported, retried, bounded
                failures += 1
                print(json.dumps({
                    "status": "CYCLE_FAILED_WAITING", "consecutive_failures": failures,
                    "reason": f"{type(error).__name__}: {str(error)[:300]}",
                }, sort_keys=True), flush=True)
                if failures >= MAXIMUM_CONSECUTIVE_CYCLE_FAILURES:
                    raise
                stop.wait(args.poll_seconds * min(failures, 6))
                continue
            failures = 0
            if result.get("status") == STALE_SNAPSHOT_SKIPPED:
                skipped.append(result["equity_receipt_id"])
            print(json.dumps(result, sort_keys=True), flush=True)
            if result.get("status") == "WAITING_FOR_SESSION":
                snapshot = daily_snapshot.maybe_run()
                if snapshot is not None:
                    print(json.dumps(snapshot, sort_keys=True, default=str), flush=True)
            stop.wait(args.poll_seconds)
    finally:
        pool.closeall()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
