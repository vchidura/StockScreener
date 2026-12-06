#!/usr/bin/env python3
"""Run due provider-free Advanced five-minute V2 windows for one session."""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable
from uuid import UUID


BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from equity.plan_switches import validate_plan_switches  # noqa: E402
from options.calendar import OptionExchangeCalendar  # noqa: E402
from realtime.advanced_ingress_runtime_profile import (  # noqa: E402
    load_advanced_ingress_runtime_catalog,
)
from realtime.advanced_realtime_v3_runtime import (  # noqa: E402
    ADVANCED_REALTIME_V3_COMPLETION_BUDGET_SECONDS,
    ADVANCED_REALTIME_V3_DRAIN_SECONDS,
    ADVANCED_REALTIME_V3_FINALITY_DELAY_SECONDS,
)
from realtime.advanced_scheduler import (  # noqa: E402
    audit_completed_session_coverage_cursor,
    discover_advanced_window_recovery_cursor,
    ensure_advanced_scheduler_session_cursor,
    ensure_advanced_window_retry_cursor,
    load_advanced_scheduler_progress_cursor,
    load_advanced_scheduler_scope_cursor,
    load_continuous_advanced_scheduler_scope_cursor,
    order_advanced_due_windows,
    persist_advanced_scheduler_lifecycle_cursor,
    prioritize_live_over_blocked_backfill_cursor,
    set_advanced_window_retry_status_cursor,
)
from realtime.advanced_equity_lifecycle import (  # noqa: E402
    AdvancedEquityLifecyclePhase,
    AdvancedEquityLifecyclePlanner,
)
from realtime.advanced_session_recovery import (  # noqa: E402
    plan_session_windows,
)
from realtime.advanced_ingress_plan import (  # noqa: E402
    advanced_ingress_provider_deadline,
    is_advanced_canary_window,
)
from realtime.daily_products_launcher import (  # noqa: E402
    DailyProductsLauncher,
    discover_due_work,
)
from realtime.database_access_v2 import APP_ROLE  # noqa: E402
from realtime import window_memory  # noqa: E402
from realtime.equity_first_window_warmup import (  # noqa: E402
    FirstWindowWarmup,
    WarmupDatabase,
)
from realtime.equity_pipeline_config import (  # noqa: E402
    RealtimeV2PipelineConfig,
    RealtimeV2Process,
)
from realtime.session_windows import advanced_session_windows  # noqa: E402
from realtime.session_close_run import (  # noqa: E402
    MODE_OFF as SESSION_CLOSE_OFF,
    MODE_ON as SESSION_CLOSE_ON,
    SessionCloseRunPolicy,
    session_close_run_policy,
)
from scripts.run_realtime_v2_advanced_equity_window import (  # noqa: E402
    _provider,
    adopt_warm_pair,
    drop_stale_warm_pair,
    main as run_window,
)


PROJECTION_ONLY = "projection-only"
CONTINUOUS_PUBLICATION = "continuous-publication"
COMPLETED_SESSION_RECOVERY_POLL_SECONDS = 60
COMPLETED_SESSION_EXTRA_ATTEMPTS = 4
# B20 (Nov 6): one recovery attempt ran before the missed 5m bars were derived, failed, and nothing tried again.
# Attempts now repeat, spaced, while the close is incomplete and its inputs read ready.
COMPLETED_SESSION_RETRY_SPACING = timedelta(minutes=10)
# A window can take its whole budget, so stop early enough to be idle by the
# activation boundary at open minus 15 minutes.
COMPLETED_SESSION_RECOVERY_LEAD = timedelta(minutes=25)
CLOSE_RECOVERY_BUDGET_SWITCH = (
    "REALTIME_V2_CLOSE_RECOVERY_BUDGET_SECONDS"
)
CLOSE_RECOVERY_BUDGET_DEFAULT_SECONDS = 300
CLOSE_RECOVERY_BUDGET_MAXIMUM_SECONDS = 900


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--confirm-database-name", required=True)
    parser.add_argument(
        "--runtime-mode",
        choices=("continuous", "legacy-diagnostic"),
        default=(
            os.getenv("REALTIME_V2_ADVANCED_RUNTIME_MODE")
            or "continuous"
        ),
    )
    parser.add_argument("--authorization-id", type=UUID)
    parser.add_argument("--cohort-id", type=UUID)
    parser.add_argument("--session-date", type=date.fromisoformat)
    parser.add_argument("--first-cutoff", type=datetime.fromisoformat)
    parser.add_argument(
        "--finality-delay-seconds",
        type=int,
        default=int(
            os.getenv("REALTIME_V2_ADVANCED_FINALITY_DELAY_SECONDS")
            or ADVANCED_REALTIME_V3_FINALITY_DELAY_SECONDS
        ),
    )
    parser.add_argument(
        "--completion-budget-seconds",
        type=int,
        default=ADVANCED_REALTIME_V3_COMPLETION_BUDGET_SECONDS,
    )
    parser.add_argument("--authorization-reference")
    parser.add_argument(
        "--publication-mode",
        choices=(PROJECTION_ONLY, CONTINUOUS_PUBLICATION),
        default=PROJECTION_ONLY,
    )
    parser.add_argument(
        "--report-directory",
        type=Path,
        default=(
            BACKEND_DIR
            / ".realtime-canary"
            / "v2-advanced-windows"
        ),
    )
    parser.add_argument("--poll-seconds", type=float, default=1)
    parser.add_argument(
        "--scope-reconcile-seconds",
        type=float,
        default=15,
    )
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    close_recovery_budget = (
        os.getenv(CLOSE_RECOVERY_BUDGET_SWITCH) or ""
    ).strip()
    args.close_recovery_budget_configured = bool(
        close_recovery_budget
    )
    try:
        args.close_recovery_budget_seconds = int(
            close_recovery_budget
            or CLOSE_RECOVERY_BUDGET_DEFAULT_SECONDS
        )
    except ValueError:
        parser.error(
            f"{CLOSE_RECOVERY_BUDGET_SWITCH} must be an integer"
        )
    try:
        args.session_close_policy = session_close_run_policy(
            args.close_recovery_budget_seconds,
        )
    except ValueError as error:
        parser.error(str(error))
    explicit = (
        args.authorization_id,
        args.cohort_id,
        args.session_date,
        args.first_cutoff,
        args.authorization_reference,
    )
    if (
        args.publication_mode == CONTINUOUS_PUBLICATION
        and args.runtime_mode != "continuous"
    ):
        parser.error(
            "continuous publication requires the continuous runtime mode"
        )
    if args.runtime_mode == "continuous":
        if any(value is not None for value in explicit):
            parser.error(
                "continuous scheduler derives authorization, cohort, "
                "session, first cutoff and reference; use "
                "--runtime-mode legacy-diagnostic for explicit scope"
            )
    elif any(value is None for value in explicit):
        parser.error(
            "legacy diagnostic scheduler requires authorization, cohort, "
            "session, first cutoff and authorization reference"
        )
    if args.first_cutoff is not None:
        if (
            args.first_cutoff.tzinfo is None
            or args.first_cutoff.utcoffset() is None
        ):
            parser.error("--first-cutoff must be timezone-aware")
        args.first_cutoff = args.first_cutoff.astimezone(timezone.utc)
    if not 1 <= args.finality_delay_seconds <= 60:
        parser.error("--finality-delay-seconds must be in [1, 60]")
    if not 1 <= args.completion_budget_seconds <= 300:
        parser.error("--completion-budget-seconds must be in [1, 300]")
    if not (
        1
        <= args.close_recovery_budget_seconds
        <= CLOSE_RECOVERY_BUDGET_MAXIMUM_SECONDS
    ):
        parser.error(
            f"{CLOSE_RECOVERY_BUDGET_SWITCH} must be in "
            f"[1, {CLOSE_RECOVERY_BUDGET_MAXIMUM_SECONDS}]"
        )
    if (
        args.poll_seconds <= 0
        or args.scope_reconcile_seconds < args.poll_seconds
    ):
        parser.error("--poll-seconds must be positive")
    if (
        args.authorization_reference is not None
        and not args.authorization_reference.strip()
    ):
        parser.error("--authorization-reference cannot be blank")
    if not args.continuous or not args.execute:
        parser.error("Advanced scheduler requires --continuous --execute")
    args.report_directory = args.report_directory.resolve()
    args.windows = ()
    if args.runtime_mode == "legacy-diagnostic":
        windows = advanced_session_windows(
            args.session_date,
            finality_delay_seconds=args.finality_delay_seconds,
            completion_budget_seconds=args.completion_budget_seconds,
            serving_lag_seconds=30,
        )
        args.windows = tuple(
            window
            for window in windows
            if window.cutoff.astimezone(timezone.utc)
            >= args.first_cutoff
        )
        if (
            not args.windows
            or args.windows[0].cutoff.astimezone(timezone.utc)
            != args.first_cutoff
        ):
            parser.error(
                "--first-cutoff is not an Advanced five-minute boundary"
            )
    return args


def _authorized_windows(windows, *, first_cutoff, started, ended):
    if not started < first_cutoff <= ended:
        raise ValueError("first cutoff is outside the durable ingress window")
    selected = tuple(
        window for window in windows
        if first_cutoff <= window.cutoff <= ended
    )
    if not selected:
        raise ValueError("durable ingress window has no authorized cutoffs")
    return selected


LIVE_RETRY_HORIZON = timedelta(0)  # R72: no retry during the session (a same-slot retry collided with the next live window)


def _new_report_path(path):
    """R70 (Nov 13): a retry attempt re-run after its scheduler stopped finds its own earlier report; the window script
    refuses an existing --report-path (argparse error), and that exit ended the whole scheduler: a restart and a cold
    window each time (15:17, 15:29, 18:0x, 18:18 UTC). Write the new report beside the old one instead."""
    if not path.exists():
        return path
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return path.with_name(f"{path.stem}.rerun-{stamp}{path.suffix}")


def _window_arguments(
    args,
    scope,
    *,
    session_date,
    cutoff,
    retry,
    completion_budget_seconds=None,
    execution_deadline=None,
    completed_session_recovery=False,
    ordinary_close_window=False,
    session_close_run_mode=None,
    continuous_publication=None,
):
    window_args = [
        "--database",
        args.database,
        "--confirm-database-name",
        args.confirm_database_name,
        "--cohort-id",
        str(scope["cohort_id"]),
        "--session-date",
        session_date.isoformat(),
        "--cutoff",
        cutoff.isoformat(),
        "--finality-delay-seconds",
        str(args.finality_delay_seconds),
        "--completion-budget-seconds",
        str(
            args.completion_budget_seconds
            if completion_budget_seconds is None
            else completion_budget_seconds
        ),
        "--authorization-reference",
        scope.get(
            "authorization_reference",
            args.authorization_reference,
        ),
        "--report-path",
        str(_new_report_path(args.report_directory / retry.report_relative_path)),
        "--execute",
    ]
    if (
        retry.attempt
        or retry.reused_input_receipt
        or retry.reused_portal_receipt
        or session_close_run_mode is not None
        # r209: the window refuses --completed-session-recovery without a durable retry identity; an R77 attempt 0
        # (the close window never ran) would otherwise end the scheduler with a parser exit.
        or completed_session_recovery
    ):
        # R74 (Nov 13): a first attempt resumed with stored receipts (its earlier run was killed) also needs the retry
        # identity; without it the window step refused `--reuse-input-receipt` and that exit ended the scheduler.
        window_args.extend((
            f"--window-key-suffix=-retry{retry.attempt}",
            "--retry-release-now",
        ))
    if execution_deadline is not None:
        window_args.extend((
            "--execution-deadline",
            execution_deadline.isoformat(),
        ))
    if completed_session_recovery:
        window_args.append("--completed-session-recovery")
    if ordinary_close_window:
        window_args.append("--ordinary-close-window")
    if session_close_run_mode is not None:
        window_args.extend((
            "--session-close-run",
            session_close_run_mode,
        ))
    if retry.reused_input_receipt:
        window_args.append("--reuse-input-receipt")
    if retry.reused_portal_receipt:
        window_args.append("--reuse-portal-receipt")
    publish_continuously = (
        args.publication_mode == CONTINUOUS_PUBLICATION
        if continuous_publication is None
        else continuous_publication
    )
    if publish_continuously:
        window_args.append("--continuous-publication")
    return window_args


def _recover_completed_session_window(
    provider,
    args,
    catalog,
    calendar,
    *,
    lifecycle,
    now,
    state,
    window_runner=None,
) -> bool:
    """Run one window of the last closed session once its inputs are stored.

    Retries stop at the drain deadline, but a closing window needs the adjusted
    daily bar that only arrives after it, and repaired bars can arrive later too.
    """
    if lifecycle.phase not in {
        AdvancedEquityLifecyclePhase.IDLE,
        AdvancedEquityLifecyclePhase.BEFORE_OPEN,
    }:
        return False
    target = lifecycle.target_session_date
    if now >= calendar.session_open(target) - COMPLETED_SESSION_RECOVERY_LEAD:
        return False
    session = calendar.previous_session_date(target)
    if state.get("finished") == session or (
        state.get("next_check_at") is not None
        and now < state["next_check_at"]
    ):
        return False
    state["next_check_at"] = now + timedelta(
        seconds=COMPLETED_SESSION_RECOVERY_POLL_SECONDS
    )
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        scope = load_continuous_advanced_scheduler_scope_cursor(
            unit.cursor,
            session_date=session,
        )
    if scope is None:
        state["finished"] = session
        return False
    # Recovering a past session must never stop today's scheduler. A session closed before
    # migration 048 has receipts with no visibility seal, which raised here until 25 minutes
    # before the open (found Nov 5, G61).
    try:
        rows = plan_session_windows(provider, scope, session, checked_at=now)
    except ValueError as error:
        print(
            f"Advanced completed-session recovery skipped for {session}: {error}",
            file=sys.stderr,
            flush=True,
        )
        state["finished"] = session
        return False
    if not rows:
        state["finished"] = session
        return False
    settings = catalog.profile_for_sha(
        scope["runtime_profile_sha256"]
    ).settings
    final_cutoff = calendar.session_close(session)
    drain_deadline = final_cutoff + timedelta(
        seconds=getattr(
            settings,
            "drain_deadline_seconds",
            ADVANCED_REALTIME_V3_DRAIN_SECONDS,
        )
    )
    if now <= drain_deadline:
        return False
    row = next(
        (row for row in rows if row["cutoff"] == final_cutoff),
        None,
    )
    if row is None:
        state["finished"] = session
        return False
    last_recovery_attempt = (
        settings.scheduler_window_retry_max_attempts
        + COMPLETED_SESSION_EXTRA_ATTEMPTS
    )
    if row["next_attempt"] > last_recovery_attempt:
        state["finished"] = session
        return False
    # R77 (Nov 14): this runs only IDLE/BEFORE_OPEN, i.e. past the drain deadline, when the ordinary retries are over
    # whatever they spent. It used to wait for them to be spent (next_attempt > max_attempts): since R72 skips them in
    # the session, the Nov 13 close, MISSED at attempt 1, was never recovered nor marked finished.
    if not row["ready"]:
        return False
    with provider.transaction(APP_ROLE) as unit:
        recovery = discover_advanced_window_recovery_cursor(
            unit.cursor,
            cohort_id=scope["cohort_id"],
            cutoff=row["cutoff"],
            checked_at=now,
        )
        scheduler_session = ensure_advanced_scheduler_session_cursor(
            unit.cursor,
            authorization_id=scope["authorization_id"],
            ingress_plan_id=scope["plan_id"],
            cohort_id=scope["cohort_id"],
            session_date=session,
            first_authorized_cutoff=row["cutoff"],
            session_close_at=calendar.session_close(session),
            drain_deadline=now,
            checked_at=now,
        )
        retry = ensure_advanced_window_retry_cursor(
            unit.cursor,
            scheduler_session.scheduler_session_id,
            cohort_id=scope["cohort_id"],
            cutoff=row["cutoff"],
            attempt=recovery.next_attempt,
            retry_not_before=now,
            input_receipt=recovery.input_receipt,
            portal_receipt=recovery.portal_receipt,
        )
    switched_budget = (
        _retry_completion_budget(
            args,
            (),
            attempt=recovery.next_attempt,
            now=now,
            drain_deadline=drain_deadline,
            completed_session=True,
        )[0]
        if getattr(
            args,
            "close_recovery_budget_configured",
            False,
        )
        else None
    )
    (window_runner or run_window)(
        _window_arguments(
            args,
            scope,
            session_date=session,
            cutoff=row["cutoff"],
            retry=retry,
            completion_budget_seconds=switched_budget,
            completed_session_recovery=(
                getattr(
                    args,
                    "close_recovery_budget_configured",
                    False,
                )
            ),
            ordinary_close_window=(
                getattr(
                    args,
                    "session_close_policy",
                    SessionCloseRunPolicy(
                        SESSION_CLOSE_OFF,
                        CLOSE_RECOVERY_BUDGET_DEFAULT_SECONDS,
                    ),
                ).mode
                == SESSION_CLOSE_ON
            ),
        )
    )
    # Finished only when a later check finds the close complete (no row) or the attempts are spent.
    state["next_check_at"] = now + COMPLETED_SESSION_RETRY_SPACING
    return True


def _close_window_complete(cursor, *, cohort_id, cutoff, checked_at) -> bool:
    return discover_advanced_window_recovery_cursor(
        cursor, cohort_id=cohort_id, cutoff=cutoff, checked_at=checked_at,
    ).complete


def _session_close_window_complete(
    cursor,
    *,
    cohort_id,
    cutoff,
    checked_at,
) -> bool:
    return discover_advanced_window_recovery_cursor(
        cursor,
        cohort_id=cohort_id,
        cutoff=cutoff,
        checked_at=checked_at,
        window_kind="session_close",
    ).complete


def _run_session_close(
    provider,
    args,
    calendar,
    *,
    lifecycle,
    now,
    state,
    window_runner=None,
) -> bool:
    policy = args.session_close_policy
    if not policy.enabled or lifecycle.phase not in {
        AdvancedEquityLifecyclePhase.DRAINING,
        AdvancedEquityLifecyclePhase.IDLE,
        AdvancedEquityLifecyclePhase.BEFORE_OPEN,
    }:
        return False
    if lifecycle.phase is AdvancedEquityLifecyclePhase.DRAINING:
        session = lifecycle.processing_session_date
    else:
        target = lifecycle.target_session_date
        if now >= (
            calendar.session_open(target)
            - COMPLETED_SESSION_RECOVERY_LEAD
        ):
            return False
        session = calendar.previous_session_date(target)
    if now < calendar.session_close(session):
        return False
    if state.get("finished") == session or (
        state.get("next_check_at") is not None
        and now < state["next_check_at"]
    ):
        return False
    state["next_check_at"] = now + timedelta(
        seconds=COMPLETED_SESSION_RECOVERY_POLL_SECONDS
    )
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        scope = load_continuous_advanced_scheduler_scope_cursor(
            unit.cursor,
            session_date=session,
        )
        ordinary_complete = (
            False
            if scope is None
            else _close_window_complete(
                unit.cursor,
                cohort_id=scope["cohort_id"],
                cutoff=calendar.session_close(session),
                checked_at=now,
            )
        )
    if scope is None:
        state["finished"] = session
        return False
    if not ordinary_complete:
        return False
    with provider.transaction(APP_ROLE) as unit:
        recovery = discover_advanced_window_recovery_cursor(
            unit.cursor,
            cohort_id=scope["cohort_id"],
            cutoff=calendar.session_close(session),
            checked_at=now,
            retry_initial_backoff_seconds=int(
                policy.retry_spacing.total_seconds()
            ),
            retry_max_backoff_seconds=int(
                policy.retry_spacing.total_seconds()
            ),
            window_kind="session_close",
        )
        if recovery.complete:
            state["finished"] = session
            return False
        if (
            recovery.next_attempt >= policy.maximum_attempts
            or now < recovery.retry_not_before
        ):
            if recovery.next_attempt >= policy.maximum_attempts:
                state["finished"] = session
            return False
        scheduler_session = ensure_advanced_scheduler_session_cursor(
            unit.cursor,
            authorization_id=scope["authorization_id"],
            ingress_plan_id=scope["plan_id"],
            cohort_id=scope["cohort_id"],
            session_date=session,
            first_authorized_cutoff=calendar.session_close(session),
            session_close_at=calendar.session_close(session),
            drain_deadline=now + timedelta(seconds=policy.budget_seconds),
            checked_at=now,
        )
        retry = ensure_advanced_window_retry_cursor(
            unit.cursor,
            scheduler_session.scheduler_session_id,
            cohort_id=scope["cohort_id"],
            cutoff=calendar.session_close(session),
            attempt=recovery.next_attempt,
            retry_not_before=now,
            input_receipt=recovery.input_receipt,
            portal_receipt=recovery.portal_receipt,
            window_kind="session_close",
        )
    (window_runner or run_window)(
        _window_arguments(
            args,
            scope,
            session_date=session,
            cutoff=calendar.session_close(session),
            retry=retry,
            completion_budget_seconds=policy.budget_seconds,
            completed_session_recovery=True,
            session_close_run_mode=policy.mode,
            continuous_publication=policy.publishes,
        )
    )
    state["next_check_at"] = now + policy.retry_spacing
    return True


def _retry_completion_budget(
    args,
    windows,
    *,
    attempt,
    now,
    drain_deadline,
    completed_session=False,
) -> tuple[int, datetime]:
    """Bound retries before the next live slot and the session drain."""
    if completed_session and now > drain_deadline:
        budget = args.close_recovery_budget_seconds
        return budget, now + timedelta(seconds=budget)
    cap = drain_deadline
    if attempt > 0:
        next_live = min(
            (
                window.available_after
                for window in windows
                if window.available_after > now
            ),
            default=None,
        )
        if next_live is not None:
            cap = min(cap, next_live)
    budget = min(
        args.completion_budget_seconds,
        max(0, int((cap - now).total_seconds())),
    )
    return budget, cap


def _next_progress_check(
    windows,
    *,
    first_cutoff,
    now,
    retry_not_before,
    reconciliation_expires_at,
):
    candidates = [reconciliation_expires_at]
    if retry_not_before is not None:
        candidates.append(max(now, retry_not_before))
    if first_cutoff is not None:
        window = next(
            (
                candidate
                for candidate in windows
                if candidate.cutoff == first_cutoff
            ),
            None,
        )
        if window is not None and window.available_after > now:
            candidates.append(window.available_after)
    return min(candidates)


def main(
    argv=None,
    *,
    clock: Callable[[], datetime] | None = None,
) -> int:
    args = parse_args(argv)
    # R86: an invalid plan switch refuses the start (the projection would otherwise fail at its first window).
    validate_plan_switches()
    args.report_directory.mkdir(parents=True, exist_ok=True)
    config = RealtimeV2PipelineConfig.from_mapping(
        os.environ,
        process=RealtimeV2Process.SCHEDULER,
    )
    catalog = load_advanced_ingress_runtime_catalog(
        config.advanced_ingress_policy_path,
        expected_version=config.advanced_ingress_policy_version,
    )
    provider, pool = _provider(config)
    calendar = OptionExchangeCalendar("XNYS")
    utc_now = clock or (lambda: datetime.now(timezone.utc))
    planner = AdvancedEquityLifecyclePlanner(
        calendar=calendar,
        clock=utc_now,
    )
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    continuous = args.runtime_mode == "continuous"
    session_date = args.session_date
    first_cutoff = args.first_cutoff
    initial_session = True
    audited_sessions: set[UUID] = set()
    cached_session_date = None
    cached_scope = None
    cached_windows = None
    cached_progress = None
    next_scope_reconcile_at = None
    next_progress_check_at = None
    pending_retry_not_before = None
    completed_session_recovery = {}
    session_close_recovery = {}
    superseded_retries: set = set()  # P0-5: (cohort, cutoff, mode) already recorded
    # R78 (Nov 14): the daily products job (REALTIME_V2_DAILY_PRODUCTS=STRATEGIES|JOB), a separate limited process
    # started between windows; unset, the launcher does nothing.
    daily_products = DailyProductsLauncher(report_directory=args.report_directory)
    # r202 (Dec 1, permanent since r205): the session's first window gets a pair computed at activation
    # (realtime/equity_first_window_warmup.py; REALTIME_V2_EQUITY_FIRST_WINDOW_WARMUP is no longer read).
    warmup = FirstWindowWarmup(
        database_factory=lambda: WarmupDatabase(config.app_dsn), clock=utc_now,
    ) if continuous else None
    try:
        while not stop.is_set():
            now = utc_now()
            if continuous:
                bootstrap_profile = catalog.profile_for_target(9)
                lifecycle = planner.plan(
                    drain_seconds=(
                        bootstrap_profile.settings.drain_deadline_seconds
                    ),
                    finality_delay_seconds=args.finality_delay_seconds,
                    completion_budget_seconds=(
                        args.completion_budget_seconds
                    ),
                )
                session_date = lifecycle.target_session_date
                close_complete = (
                    _session_close_window_complete
                    if args.session_close_policy.mode == SESSION_CLOSE_ON
                    else _close_window_complete
                )
                if _run_session_close(
                    provider,
                    args,
                    calendar,
                    lifecycle=lifecycle,
                    now=now,
                    state=session_close_recovery,
                ):
                    continue
                daily_products.tick(now, lambda at, lifecycle=lifecycle: discover_due_work(
                    provider, lifecycle=lifecycle, calendar=calendar, now=at,
                    load_scope=load_continuous_advanced_scheduler_scope_cursor,
                    recovery_complete=close_complete, app_role=APP_ROLE,
                ))
                if _recover_completed_session_window(
                    provider,
                    args,
                    catalog,
                    calendar,
                    lifecycle=lifecycle,
                    now=now,
                    state=completed_session_recovery,
                ):
                    continue
            refresh_scope = (
                not continuous
                or cached_session_date != session_date
                or next_scope_reconcile_at is None
                or now >= next_scope_reconcile_at
            )
            if refresh_scope:
                prior_session_date = cached_session_date
                prior_scope = cached_scope
                with provider.transaction(
                    APP_ROLE,
                    read_only=True,
                ) as unit:
                    scope = (
                        load_continuous_advanced_scheduler_scope_cursor(
                            unit.cursor,
                            session_date=session_date,
                        )
                        if continuous
                        else load_advanced_scheduler_scope_cursor(
                            unit.cursor,
                            authorization_id=args.authorization_id,
                            session_date=session_date,
                        )
                    )
                if continuous:
                    scope_changed = (
                        prior_session_date != session_date
                        or prior_scope is None
                        or scope is None
                        or prior_scope["cohort_id"] != scope["cohort_id"]
                        or prior_scope["plan_id"] != scope["plan_id"]
                    )
                    cached_session_date = session_date
                    cached_scope = scope
                    if scope_changed:
                        cached_windows = None
                        cached_progress = None
                        first_cutoff = None
                        next_progress_check_at = None
                        pending_retry_not_before = None
                    next_scope_reconcile_at = (
                        now
                        + timedelta(
                            seconds=args.scope_reconcile_seconds
                        )
                    )
            else:
                scope = cached_scope
            if scope is None:
                stop.wait(
                    args.scope_reconcile_seconds
                    if continuous
                    else args.poll_seconds
                )
                continue
            if (
                not continuous
                and initial_session
                and scope["cohort_id"] != args.cohort_id
            ):
                raise ValueError("initial scheduler cohort differs from plan")
            runtime_profile = catalog.profile_for_sha(
                scope["runtime_profile_sha256"]
            )
            session_close = scope["authorized_end_at"]
            bounded = is_advanced_canary_window(
                scope["authorized_start_at"], session_close,
            )
            if bounded:
                session_close = advanced_ingress_provider_deadline(
                    scope["authorized_start_at"], session_close,
                    drain_seconds=runtime_profile.settings.drain_deadline_seconds,
                    shutdown_seconds=runtime_profile.settings.shutdown_deadline_seconds,
                )
            drain_deadline = (
                scope["authorized_end_at"] if bounded
                else session_close + timedelta(seconds=runtime_profile.settings.drain_deadline_seconds)
            )
            all_windows = cached_windows or advanced_session_windows(
                session_date,
                finality_delay_seconds=args.finality_delay_seconds,
                completion_budget_seconds=args.completion_budget_seconds,
                serving_lag_seconds=30,
            )
            if continuous:
                cached_windows = all_windows
            if continuous:
                refresh_progress = (
                    cached_progress is None
                    or refresh_scope
                    or next_progress_check_at is None
                    or now >= next_progress_check_at
                )
                if refresh_progress:
                    with provider.transaction(
                        APP_ROLE,
                        read_only=True,
                    ) as unit:
                        cached_progress = (
                            load_advanced_scheduler_progress_cursor(
                                unit.cursor,
                                cohort_id=scope["cohort_id"],
                                session_date=session_date,
                                first_cutoff=all_windows[0].cutoff,
                                final_cutoff=all_windows[-1].cutoff,
                            )
                        )
                progress = cached_progress
                lifecycle = planner.plan(
                    drain_seconds=(
                        runtime_profile.settings.drain_deadline_seconds
                    ),
                    finality_delay_seconds=args.finality_delay_seconds,
                    completion_budget_seconds=(
                        args.completion_budget_seconds
                    ),
                    last_completed_cutoff=(
                        progress.last_completed_cutoff
                    ),
                )
                if lifecycle.target_session_date != session_date:
                    stop.wait(args.poll_seconds)
                    continue
                first_cutoff = lifecycle.first_due_cutoff
                drain_deadline = lifecycle.processing_deadline
                if (
                    pending_retry_not_before is not None
                    and pending_retry_not_before <= now
                ):
                    pending_retry_not_before = None
                next_progress_check_at = _next_progress_check(
                    all_windows,
                    first_cutoff=first_cutoff,
                    now=now,
                    retry_not_before=pending_retry_not_before,
                    reconciliation_expires_at=next_scope_reconcile_at,
                )
            own_first_cutoff = (
                first_cutoff
                if continuous or initial_session
                else all_windows[0].cutoff
            )
            if own_first_cutoff is None:
                stop.wait(
                    args.scope_reconcile_seconds
                    if continuous
                    else args.poll_seconds
                )
                continue
            windows = _authorized_windows(
                all_windows,
                first_cutoff=own_first_cutoff,
                started=scope["authorized_start_at"],
                ended=session_close,
            )
            with provider.transaction(APP_ROLE) as unit:
                scheduler_session = ensure_advanced_scheduler_session_cursor(
                    unit.cursor,
                    authorization_id=scope.get(
                        "authorization_id",
                        args.authorization_id,
                    ),
                    ingress_plan_id=scope["plan_id"],
                    cohort_id=scope["cohort_id"],
                    session_date=session_date,
                    first_authorized_cutoff=own_first_cutoff,
                    session_close_at=session_close,
                    drain_deadline=drain_deadline,
                    checked_at=now,
                )
                prioritize_live_over_blocked_backfill_cursor(
                    unit.cursor,
                    scope["plan_id"],
                    checked_at=now,
                )
            if scheduler_session.scheduler_session_id not in audited_sessions:
                previous = calendar.previous_session_date(session_date)
                with provider.transaction(APP_ROLE, read_only=True) as unit:
                    coverage = audit_completed_session_coverage_cursor(
                        unit.cursor,
                        cohort_id=scope["cohort_id"],
                        sessions=(previous,),
                        checked_at=now,
                    )
                audited_sessions.add(scheduler_session.scheduler_session_id)
                if coverage["status"] != "COMPLETE":
                    with provider.transaction(APP_ROLE) as unit:
                        persist_advanced_scheduler_lifecycle_cursor(
                            unit.cursor,
                            scheduler_session.scheduler_session_id,
                            status="ACTIVE",
                            reason_code="STARTUP_COVERAGE_GAPS",
                            next_action=(
                                "PRIORITIZE_LIVE_KEEP_HISTORY_BLOCKED"
                            ),
                            last_discovered_cutoff=None,
                            checked_at=now,
                        )
            if now > session_close:
                with provider.transaction(APP_ROLE) as unit:
                    persist_advanced_scheduler_lifecycle_cursor(
                        unit.cursor,
                        scheduler_session.scheduler_session_id,
                        status=(
                            "IDLE" if now >= drain_deadline else "DRAINING"
                        ),
                        reason_code=(
                            "SESSION_DRAINED"
                            if now >= drain_deadline
                            else "SESSION_CLOSE_DRAINING"
                        ),
                        next_action=(
                            "WAIT_NEXT_SESSION"
                            if now >= drain_deadline
                            else "DRAIN_BOUNDED_WORK"
                        ),
                        last_discovered_cutoff=session_close,
                        checked_at=now,
                    )
                if now >= drain_deadline:
                    if not is_advanced_canary_window(
                        scope["authorized_start_at"], session_close,
                    ):
                        if not continuous:
                            session_date = calendar.next_session_date(
                                session_date
                            )
                            initial_session = False
                    stop.wait(args.poll_seconds)
                    continue
            if warmup is not None:
                # r202: starts the warm-up once, when today's cohort exists and its first window is still ahead.
                warmup.consider(
                    cohort_id=scope["cohort_id"], session=session_date, first_window=all_windows[0],
                    first_due_cutoff=first_cutoff, now=now, on_start=drop_stale_warm_pair,
                )
            due = order_advanced_due_windows(
                window for window in windows
                if window.available_after <= now
            )
            for window in due:
                with provider.transaction(APP_ROLE) as unit:
                    recovery = discover_advanced_window_recovery_cursor(
                        unit.cursor,
                        cohort_id=scope["cohort_id"],
                        cutoff=window.cutoff,
                        checked_at=now,
                        retry_initial_backoff_seconds=(
                            runtime_profile.settings
                            .scheduler_window_retry_initial_backoff_seconds
                        ),
                        retry_max_backoff_seconds=(
                            runtime_profile.settings
                            .scheduler_window_retry_max_backoff_seconds
                        ),
                    )
                    if recovery.complete:
                        next_progress_check_at = now
                        continue
                    # R72 (Nov 13): during the session a retry of a window more than LIVE_RETRY_HORIZON old is
                    # skipped (later windows have published; it runs after the close). Its cold rebuild of an older
                    # cutoff replaced, or when cancelled dropped, the live window's retained state, so each retry
                    # pushed the next live window cold (18:20-18:55 UTC).
                    if (
                        (
                            recovery.next_attempt > 0
                            or recovery.input_receipt is not None
                            or recovery.portal_receipt is not None
                        )
                        and now <= session_close
                        and now - window.cutoff >= LIVE_RETRY_HORIZON
                    ):
                        # R74: a resumed window (stored receipts from a killed run) waits for the close as well.
                        continue
                    # P0-5 (Nov 28, REALTIME_V2_SUPERSEDED_RETRY, realtime/window_memory.py): after the close, a retry
                    # of an intraday window that a later COMPLETE window superseded is a cold projection next to the
                    # warm pair (Nov 27 18:00-18:05: 8.76 GiB) that can only store a release behind the current
                    # pointer. RECORD records it once and runs it; ON skips it. Never the session's close window.
                    retry_mode = window_memory.switch_mode(window_memory.SUPERSEDED_RETRY_SWITCH)
                    if (
                        retry_mode != window_memory.OFF
                        and (
                            recovery.next_attempt > 0
                            or recovery.input_receipt is not None
                            or recovery.portal_receipt is not None
                        )
                        and window.cutoff < all_windows[-1].cutoff
                    ):
                        superseded_by = window_memory.superseding_complete_cutoff_cursor(
                            unit.cursor,
                            cohort_id=scope["cohort_id"],
                            cutoff=window.cutoff,
                            final_cutoff=all_windows[-1].cutoff,
                        )
                        if superseded_by is not None:
                            superseded_key = (str(scope["cohort_id"]), window.cutoff, retry_mode)
                            if superseded_key not in superseded_retries:
                                superseded_retries.add(superseded_key)
                                window_memory.record_superseded_retry(
                                    retry_mode,
                                    cohort_id=scope["cohort_id"],
                                    cutoff=window.cutoff,
                                    superseded_by=superseded_by,
                                    attempt=recovery.next_attempt,
                                )
                            if retry_mode == window_memory.ON:
                                continue
                    if now < recovery.retry_not_before:
                        pending_retry_not_before = (
                            recovery.retry_not_before
                            if pending_retry_not_before is None
                            else min(
                                pending_retry_not_before,
                                recovery.retry_not_before,
                            )
                        )
                        next_progress_check_at = min(
                            next_progress_check_at,
                            pending_retry_not_before,
                        )
                        continue
                    if recovery.next_attempt > (
                        runtime_profile.settings
                        .scheduler_window_retry_max_attempts
                    ):
                        persist_advanced_scheduler_lifecycle_cursor(
                            unit.cursor,
                            scheduler_session.scheduler_session_id,
                            status="BLOCKED",
                            reason_code="WINDOW_RETRY_EXHAUSTED",
                            next_action="OPERATOR_REVIEW",
                            last_discovered_cutoff=window.cutoff,
                            checked_at=now,
                        )
                        next_progress_check_at = (
                            next_scope_reconcile_at
                        )
                        continue
                    retry_budget, retry_cap = _retry_completion_budget(
                        args,
                        all_windows,
                        attempt=recovery.next_attempt,
                        now=now,
                        drain_deadline=drain_deadline,
                    )
                    if retry_budget < 1:
                        pending_retry_not_before = (
                            retry_cap
                            if pending_retry_not_before is None
                            else min(
                                pending_retry_not_before,
                                retry_cap,
                            )
                        )
                        next_progress_check_at = min(
                            next_progress_check_at,
                            retry_cap,
                        )
                        continue
                    retry = ensure_advanced_window_retry_cursor(
                        unit.cursor,
                        scheduler_session.scheduler_session_id,
                        cohort_id=scope["cohort_id"],
                        cutoff=window.cutoff,
                        attempt=recovery.next_attempt,
                        retry_not_before=recovery.retry_not_before,
                        input_receipt=recovery.input_receipt,
                        portal_receipt=recovery.portal_receipt,
                    )
                    set_advanced_window_retry_status_cursor(
                        unit.cursor,
                        retry.retry_id,
                        status="RUNNING",
                        reason_code="WINDOW_EXECUTION_STARTED",
                        checked_at=now,
                    )
                if warmup is not None:
                    # r202: a READY warm-up pair becomes this cohort's warm pair; a running one is abandoned (no wait).
                    warmup.before_window(scope["cohort_id"], window.cutoff, adopt=adopt_warm_pair)
                result = run_window(
                    _window_arguments(
                        args,
                        scope,
                        session_date=session_date,
                        cutoff=window.cutoff,
                        retry=retry,
                        completion_budget_seconds=retry_budget,
                        execution_deadline=(
                            retry_cap
                            if recovery.next_attempt > 0
                            else None
                        ),
                        ordinary_close_window=(
                            args.session_close_policy.mode
                            == SESSION_CLOSE_ON
                            and window.cutoff
                            == calendar.session_close(session_date)
                        ),
                    )
                )
                with provider.transaction(APP_ROLE) as unit:
                    after = discover_advanced_window_recovery_cursor(
                        unit.cursor,
                        cohort_id=scope["cohort_id"],
                        cutoff=window.cutoff,
                        checked_at=utc_now(),
                        retry_initial_backoff_seconds=(
                            runtime_profile.settings
                            .scheduler_window_retry_initial_backoff_seconds
                        ),
                        retry_max_backoff_seconds=(
                            runtime_profile.settings
                            .scheduler_window_retry_max_backoff_seconds
                        ),
                    )
                    set_advanced_window_retry_status_cursor(
                        unit.cursor,
                        retry.retry_id,
                        status="COMPLETE" if after.complete else "FAILED",
                        reason_code=(
                            "DURABLE_WINDOW_COMPLETE"
                            if after.complete
                            else f"WINDOW_EXIT_{result}"
                        ),
                        checked_at=utc_now(),
                    )
                    persist_advanced_scheduler_lifecycle_cursor(
                        unit.cursor,
                        scheduler_session.scheduler_session_id,
                        status="ACTIVE",
                        reason_code=(
                            "WINDOW_COMPLETE"
                            if after.complete
                            else "WINDOW_FAILED_CONTINUE_SIBLINGS"
                        ),
                        next_action="DISCOVER_DUE_WINDOWS",
                        last_discovered_cutoff=window.cutoff,
                        checked_at=utc_now(),
                    )
                next_progress_check_at = now
                # R78: a window just finished; the daily products check runs at the next tick (the publish-only run
                # follows the new cohort's first window at once).
                daily_products.check_soon()
                # Rediscover after one executed window, so a new live slot
                # always runs ahead of the rest of the backlog.
                break
            stop.wait(args.poll_seconds)
        return 0
    finally:
        daily_products.stop()  # review P2-5: no job or worker outlives the scheduler
        if warmup is not None:
            warmup.close()  # r202: a running warm-up stops at its next checkpoint (daemon thread)
        pool.closeall()


if __name__ == "__main__":
    raise SystemExit(main())
