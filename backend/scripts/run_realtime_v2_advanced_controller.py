#!/usr/bin/env python3
"""Run the single Advanced ingress daily-plan and reconnect authority."""
from __future__ import annotations

import argparse
import dataclasses
import json
import os
import signal
import subprocess
import sys
import threading
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from random import Random
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from psycopg2.pool import ThreadedConnectionPool


BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from options.calendar import OptionExchangeCalendar  # noqa: E402
from realtime.advanced_ingress_controller import (  # noqa: E402
    AdvancedReconnectState,
    HybridBarIdentity,
    HybridRepairIdentity,
    HybridStartupState,
    IngressFailureDisposition,
    classify_advanced_ingress_failure,
    full_jitter_backoff_seconds,
    hybrid_repair_identity,
    plan_hybrid_startup,
    reconcile_hybrid_minute_closure,
)
from realtime.advanced_equity_lifecycle import (  # noqa: E402
    AdvancedEquityLifecyclePlanner,
    claim_lifecycle_lease_cursor,
    ensure_desired_session_revision_cursor,
    ensure_automatic_stream_authorization_cursor,
    load_or_roll_effective_desired_session_cursor,
    release_lifecycle_lease_cursor,
    renew_lifecycle_lease_cursor,
)
from realtime.advanced_scheduler import (  # noqa: E402
    load_advanced_scheduler_progress_cursor,
)
from realtime.advanced_stream_gap_repair import (  # noqa: E402
    close_covered_stream_gaps_cursor,
    first_missing_minute_range,
    load_stored_minutes_cursor,
    load_stream_gap_repair_scope_cursor,
    member_only_hole,
    PENDING_LATER_BAR,
    RECHECK_RECORD_MARK,
)
from realtime.confirmed_empty_minutes import (  # noqa: E402
    MAX_CONFIRMED_EMPTY_RECHECKS,
    confirmed_empty_recheck_mode,
    load_confirmed_empty_minutes_cursor,
    member_hole_grace_seconds,
    repair_terminal_hole_skip_mode,
)
from realtime.advanced_realtime_desired_state_repository import (  # noqa: E402
    load_effective_desired_state_reconciliation_cursor,
)
from realtime.advanced_gap_repair import (  # noqa: E402
    plan_advanced_cold_start_cursor,
    transition_backfill_state_cursor,
)
from realtime.advanced_ingress_plan import (  # noqa: E402
    AUTOMATIC_CATCH_UP_EXPECTED_COST,
    AUTOMATIC_CATCH_UP_RESPONSE_BYTE_LIMIT,
    automatic_advanced_ingress_budgets,
    AdvancedIngressBudgets,
    AdvancedIngressPlanRequest,
    advanced_ingress_provider_deadline,
)
from realtime.advanced_ingress_repository import (  # noqa: E402
    AdvancedCohortResolutionError,
    AdvancedIngressAdmissionError,
    advanced_ingress_controller_status_cursor,
    finish_advanced_ingress_plan_cursor,
    load_pinned_advanced_ingress_plan_cursor,
    load_advanced_ingress_runtime_plan_cursor,
    load_advanced_stream_authorization_cursor,
    prepare_advanced_ingress_plan_cursor,
    resolve_advanced_ingress_plan_cursor,
)
from realtime.advanced_ingress_runtime_profile import (  # noqa: E402
    load_advanced_ingress_runtime_catalog,
)
from realtime.acquisition_ledger import (  # noqa: E402
    AcquisitionWatermark,
    advance_acquisition_watermark_cursor,
)
from realtime.advanced_journal_registry import (  # noqa: E402
    advanced_journal_recovery_gate_cursor,
)
from realtime.database_access_v2 import (  # noqa: E402
    APP_ROLE,
    V2AccessConfig,
    V2ConnectionProvider,
)
from realtime.equity_pipeline_config import (  # noqa: E402
    EquityPipeline,
    OptionsPipeline,
    RealtimeV2PipelineConfig,
    RealtimeV2Process,
)
from realtime.session_windows import advanced_session_windows  # noqa: E402
from realtime.migrations import (  # noqa: E402
    EXPECTED_V2_DATABASE_NAME,
    validate_target_database_v2,
)
from realtime.contracts import canonical_sha256  # noqa: E402
from scripts.realtime_script_support import write_report  # noqa: E402
from scripts.run_realtime_v2_advanced_equity_ingress import (  # noqa: E402
    _derived_runtime_paths,
)


UTC = timezone.utc
# A journal-backed minute normally lands within seconds of its bar closing, so a
# minute older than this is missing rather than merely in flight.
REPAIR_STORAGE_GRACE_SECONDS = 180
REPAIR_BLOCKED_RETRY_SECONDS = 300
# One hole gets this many repairs beyond the first. The provider budget still applies to each.
REPAIR_MAXIMUM_RETRIES = 5
ACTIVE_EXTERNAL_INGRESS_STATUSES = frozenset({
    "CONNECTING",
    "AUTHENTICATING",
    "SUBSCRIBING",
    "WARMING",
    "LIVE",
    "BACKOFF",
})


class AdvancedSessionActivationPending(RuntimeError):
    pass


def _now() -> datetime:
    return datetime.now(UTC)


def _budget_arguments(parser) -> None:
    parser.add_argument(
        "--stream-sessions",
        type=int,
        default=int(
            os.getenv("REALTIME_V2_ADVANCED_STREAM_SESSIONS") or 4
        ),
    )
    parser.add_argument(
        "--connection-attempts",
        type=int,
        default=int(
            os.getenv("REALTIME_V2_ADVANCED_CONNECTION_ATTEMPTS") or 12
        ),
    )
    parser.add_argument(
        "--decoded-bytes",
        type=int,
        default=int(
            os.getenv("REALTIME_V2_ADVANCED_DECODED_BYTES")
            or 1024 * 1024 * 1024
        ),
    )
    parser.add_argument("--rest-repair-requests", type=int, default=0)
    parser.add_argument(
        "--rest-repair-decoded-bytes",
        type=int,
        default=0,
    )
    parser.add_argument(
        "--catch-up-mode",
        choices=("DISABLED", "AUTO"),
        default=(
            os.getenv("REALTIME_V2_ADVANCED_CATCH_UP_MODE")
            or None
        ),
    )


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
    parser.add_argument("--universe-target", type=int)
    parser.add_argument(
        "--preferred-cohort-id",
        type=UUID,
        default=None,
    )
    parser.add_argument(
        "--cohort-selection-reference",
        default=None,
    )
    _budget_arguments(parser)
    parser.add_argument(
        "--startup-backfill-sessions",
        type=int,
        choices=(0, 1, 2),
        default=0,
    )
    parser.add_argument("--startup-request-ceiling", type=int)
    parser.add_argument("--startup-decoded-bytes", type=int)
    parser.add_argument("--startup-expected-cost")
    response_limit = os.getenv(
        "REALTIME_V2_ADVANCED_REST_REPAIR_RESPONSE_BYTE_LIMIT"
    )
    parser.add_argument(
        "--rest-repair-response-byte-limit",
        type=int,
        default=int(response_limit) if response_limit else None,
    )
    parser.add_argument(
        "--rest-repair-expected-cost",
        default=(
            os.getenv("REALTIME_V2_ADVANCED_REST_REPAIR_EXPECTED_COST")
            or None
        ),
    )
    parser.add_argument(
        "--rest-repair-minimum-spacing-seconds",
        type=float,
        default=0.5,
    )
    parser.add_argument(
        "--rest-repair-timeout-seconds",
        type=float,
        default=30,
    )
    parser.add_argument("--debug-single-session", action="store_true")
    parser.add_argument("--external-ingress", action="store_true")
    parser.add_argument(
        "--lifecycle-owner-id",
        type=UUID,
        default=(
            os.getenv("REALTIME_V2_ADVANCED_LIFECYCLE_OWNER_ID")
            or None
        ),
    )
    parser.add_argument(
        "--lifecycle-lease-seconds",
        type=int,
        default=45,
    )
    parser.add_argument(
        "--lifecycle-reconcile-seconds",
        type=float,
        default=15.0,
    )
    parser.add_argument(
        "--canary-start-at",
        type=datetime.fromisoformat,
        default=None,
    )
    parser.add_argument(
        "--canary-end-at",
        type=datetime.fromisoformat,
        default=None,
    )
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    validate_target_database_v2(
        args.database,
        args.confirm_database_name,
        security_mode="hardened",
    )
    if args.database != EXPECTED_V2_DATABASE_NAME:
        parser.error("Advanced controller targets only stocks_realtime_v2")
    if not args.execute:
        parser.error("Advanced controller requires --execute")
    if (
        not 10 <= args.lifecycle_lease_seconds <= 3600
        or args.lifecycle_reconcile_seconds <= 0
        or args.lifecycle_reconcile_seconds
        >= args.lifecycle_lease_seconds
    ):
        parser.error("Advanced lifecycle lease/cadence is invalid")
    if args.runtime_mode == "continuous":
        if not args.external_ingress:
            parser.error(
                "continuous mode requires --external-ingress; direct "
                "provider child execution is legacy-diagnostic only"
            )
        if any((
            args.authorization_id is not None,
            args.universe_target is not None,
            args.preferred_cohort_id is not None,
            args.cohort_selection_reference is not None,
            args.canary_start_at is not None,
            args.canary_end_at is not None,
            args.startup_backfill_sessions != 0,
            args.startup_request_ceiling is not None,
            args.startup_decoded_bytes is not None,
            args.startup_expected_cost is not None,
            args.rest_repair_requests != 0,
            args.rest_repair_decoded_bytes != 0,
            args.debug_single_session,
        )):
            parser.error(
                "continuous mode derives authorization, cohort, session, "
                "snapshot and repair budgets; use --runtime-mode "
                "legacy-diagnostic for explicit scope"
            )
        if (
            args.stream_sessions <= 0
            or args.connection_attempts < args.stream_sessions
            or args.decoded_bytes <= 0
        ):
            parser.error("continuous Advanced session budgets are invalid")
        args.catch_up_mode = args.catch_up_mode or "AUTO"
        args.budgets = None
    else:
        try:
            args.preferred_cohort_id = (
                args.preferred_cohort_id
                or (
                    UUID(value)
                    if (
                        value := os.getenv(
                            "REALTIME_V2_ADVANCED_PREFERRED_COHORT_ID"
                        )
                    )
                    else None
                )
            )
            args.canary_start_at = (
                args.canary_start_at
                or (
                    datetime.fromisoformat(value)
                    if (
                        value := os.getenv(
                            "REALTIME_V2_ADVANCED_CANARY_START_AT"
                        )
                    )
                    else None
                )
            )
            args.canary_end_at = (
                args.canary_end_at
                or (
                    datetime.fromisoformat(value)
                    if (
                        value := os.getenv(
                            "REALTIME_V2_ADVANCED_CANARY_END_AT"
                        )
                    )
                    else None
                )
            )
        except ValueError as error:
            parser.error(str(error))
        args.cohort_selection_reference = (
            args.cohort_selection_reference
            or os.getenv(
                "REALTIME_V2_ADVANCED_COHORT_SELECTION_REFERENCE"
            )
            or None
        )
        if args.authorization_id is None or args.universe_target is None:
            parser.error(
                "legacy diagnostic mode requires --authorization-id "
                "and --universe-target"
            )
        args.catch_up_mode = args.catch_up_mode or "DISABLED"
    if args.catch_up_mode == "AUTO":
        if args.universe_target is None:
            args.budgets = None
        else:
            args.budgets = automatic_advanced_ingress_budgets(
                universe_target=args.universe_target,
                stream_sessions=args.stream_sessions,
                connection_attempts=args.connection_attempts,
                decoded_bytes=args.decoded_bytes,
            )
        if (
            args.rest_repair_requests
            or args.rest_repair_decoded_bytes
        ):
            parser.error(
                "automatic catch-up derives REST repair budgets"
            )
        args.rest_repair_response_byte_limit = (
            args.rest_repair_response_byte_limit
            or AUTOMATIC_CATCH_UP_RESPONSE_BYTE_LIMIT
        )
        args.rest_repair_expected_cost = (
            args.rest_repair_expected_cost
            or AUTOMATIC_CATCH_UP_EXPECTED_COST
        )
        if (
            args.rest_repair_response_byte_limit
            != AUTOMATIC_CATCH_UP_RESPONSE_BYTE_LIMIT
            or args.rest_repair_expected_cost
            != AUTOMATIC_CATCH_UP_EXPECTED_COST
        ):
            parser.error(
                "automatic catch-up policy identity changed"
            )
    else:
        args.budgets = AdvancedIngressBudgets(
            args.stream_sessions,
            args.connection_attempts,
            args.decoded_bytes,
            args.rest_repair_requests,
            args.rest_repair_decoded_bytes,
        )
    if (args.preferred_cohort_id is None) != (
        args.cohort_selection_reference is None
    ):
        parser.error(
            "preferred cohort and selection reference must be supplied together"
        )
    if args.canary_start_at is not None or args.canary_end_at is not None:
        try:
            request = AdvancedIngressPlanRequest(
                args.authorization_id,
                (args.canary_start_at or args.canary_end_at).date(),
                args.universe_target,
                args.budgets,
                preferred_cohort_id=args.preferred_cohort_id,
                cohort_selection_reference=(
                    args.cohort_selection_reference
                ),
                canary_start_at=args.canary_start_at,
                canary_end_at=args.canary_end_at,
            )
        except (TypeError, ValueError) as error:
            parser.error(str(error))
        args.canary_start_at = request.canary_start_at
        args.canary_end_at = request.canary_end_at
        if args.startup_backfill_sessions:
            parser.error("bounded canary does not authorize startup backfill")
    startup_values = (
        args.startup_request_ceiling,
        args.startup_decoded_bytes,
        args.startup_expected_cost,
    )
    if args.startup_backfill_sessions:
        if (
            any(value is None for value in startup_values)
            or args.startup_request_ceiling < 0
            or args.startup_decoded_bytes < 0
            or not args.startup_expected_cost.strip()
        ):
            parser.error(
                "startup backfill requires exact request/byte/cost allocation"
            )
    elif any(value is not None for value in startup_values):
        parser.error(
            "startup allocation requires --startup-backfill-sessions"
        )
    repair_enabled = (
        args.catch_up_mode == "AUTO"
        or (
            args.budgets is not None
            and args.budgets.rest_repair_requests > 0
        )
    )
    if repair_enabled:
        if (
            args.rest_repair_response_byte_limit is None
            or args.rest_repair_response_byte_limit < 1_024
            or (
                args.budgets is not None
                and args.rest_repair_response_byte_limit + 1
                > args.budgets.rest_repair_decoded_bytes
            )
            or not (args.rest_repair_expected_cost or "").strip()
        ):
            parser.error(
                "REST repair requires exact response bytes and expected cost"
            )
    elif (
        args.rest_repair_response_byte_limit is not None
        or args.rest_repair_expected_cost is not None
    ):
        parser.error("REST repair allocation is zero")
    if (
        args.rest_repair_minimum_spacing_seconds <= 0
        or not 1 <= args.rest_repair_timeout_seconds <= 60
    ):
        parser.error("REST repair delay, pacing or timeout is invalid")
    return args


def _provider(config):
    if config.app_dsn is None:
        raise ValueError("Advanced controller app DSN is unavailable")
    pool = ThreadedConnectionPool(
        1,
        4,
        dsn=config.app_dsn,
        options="-c timezone=UTC",
    )
    provider = V2ConnectionProvider(
        {APP_ROLE: pool},
        V2AccessConfig(
            security_mode="hardened",
            role_prefix=EXPECTED_V2_DATABASE_NAME,
            statement_timeout_ms=30_000,
        ),
    )
    provider.verify()
    return provider, pool


def _read_child_report(path: Path) -> dict[str, object]:
    if not path.is_file() or path.stat().st_size > 1024 * 1024:
        raise ValueError("Advanced ingress child report is unavailable")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("Advanced ingress child report is invalid")
    return value


def _backfill_delays_live(backfill, *, now: datetime, warmup_at: datetime) -> bool:
    if now >= warmup_at:
        return False
    return bool(
        backfill.work
        or backfill.state in {"BACKFILL_BLOCKED", "WAIT_NEXT_SESSION"}
    )


def _recovery_blocks_reconnect(recovery_gate) -> bool:
    return bool(
        recovery_gate.registered
        or recovery_gate.writing
        or recovery_gate.quarantined
    )


def _allocate_runtime_paths(
    journal_root: Path,
    *,
    plan_id: UUID,
    session_date,
    connection_attempt: int,
) -> tuple[Path, Path, int]:
    for runtime_path_attempt in range(1, 1_001):
        try:
            journal_path, report_path = _derived_runtime_paths(
                journal_root,
                plan_id=plan_id,
                session_date=session_date,
                connection_attempt=connection_attempt,
                runtime_path_attempt=runtime_path_attempt,
            )
        except RuntimeError:
            continue
        return journal_path, report_path, runtime_path_attempt
    raise RuntimeError("Advanced ingress runtime path attempts are exhausted")


def _load_child_evidence(provider, plan_id, connection_attempt):
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT session.status,session.failure_code,"
            "session.started_at,session.ended_at,registry.status,"
            "registry.quarantine_reason "
            "FROM rt.stream_sessions AS session "
            "LEFT JOIN rt.advanced_journal_registry AS registry "
            "ON registry.journal_generation=session.journal_generation "
            "WHERE session.advanced_ingress_plan_id=%s "
            "AND session.connection_attempt=%s "
            "ORDER BY session.owner_epoch DESC LIMIT 1",
            (str(plan_id), connection_attempt),
        )
        row = unit.cursor.fetchone()
    if row is None:
        return None
    return {
        "session_status": str(row[0]),
        "failure_code": str(row[1]) if row[1] is not None else None,
        "started_at": row[2],
        "ended_at": row[3],
        "journal_status": str(row[4]) if row[4] is not None else None,
        "quarantine_reason": (
            str(row[5]) if row[5] is not None else None
        ),
    }


def _classify_child_result(
    *,
    return_code: int,
    intentional: bool,
    report: dict[str, object] | None,
    durable: dict[str, object] | None,
    stderr: str,
    checked_at: datetime,
):
    if return_code == 0 and (
        report is not None
        and str(report.get("status") or "").upper() == "STOPPED"
        or durable is not None
        and durable.get("session_status") == "STOPPED"
        and durable.get("journal_status") in {"DRAINING", "DRAINED"}
    ):
        return None
    failure_code = (
        str(report.get("failure_code") or "")
        if report is not None
        else ""
    )
    if not failure_code and durable is not None:
        failure_code = str(durable.get("failure_code") or "")
        if not failure_code and durable.get("quarantine_reason"):
            failure_code = (
                f"JOURNAL_{durable['quarantine_reason']}"
            )
    if not failure_code:
        failure_code = f"CHILD_EXIT_{return_code}"
    detail_parts = []
    if report is not None and report.get("failure_detail"):
        detail_parts.append(str(report["failure_detail"]))
    if durable is not None:
        detail_parts.append(
            "durable="
            f"{durable.get('session_status')}/"
            f"{durable.get('journal_status')}"
        )
    if stderr:
        detail_parts.append(stderr[-160:])
    live_seconds = (
        float(report.get("live_seconds") or 0)
        if report is not None
        else 0.0
    )
    if (
        live_seconds == 0
        and durable is not None
        and durable.get("started_at") is not None
    ):
        ended_at = durable.get("ended_at") or checked_at
        live_seconds = max(
            0.0,
            (ended_at - durable["started_at"]).total_seconds(),
        )
    return classify_advanced_ingress_failure(
        failure_code,
        detail="; ".join(detail_parts),
        live_seconds=live_seconds,
        intentional_shutdown=intentional,
    )


def _run_child(
    command: list[str],
    *,
    stop: threading.Event,
    deadline: datetime,
    poll_seconds: float,
    shutdown_seconds: int,
    utc_clock=_now,
    popen_factory=subprocess.Popen,
    tick=None,
):
    process = popen_factory(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    intentional = False
    while process.poll() is None:
        if tick is not None and tick() is False:
            intentional = True
            process.terminate()
            try:
                process.wait(timeout=shutdown_seconds)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=shutdown_seconds)
            break
        if stop.wait(poll_seconds) or utc_clock() >= deadline:
            intentional = True
            process.terminate()
            try:
                process.wait(timeout=shutdown_seconds)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=shutdown_seconds)
            break
    stdout, stderr = process.communicate()
    return process.returncode, intentional, stdout, stderr


def _child_command(
    args,
    plan_id: UUID,
    *,
    runtime_path_attempt: int = 1,
) -> list[str]:
    return [
        sys.executable,
        "-B",
        str(
            BACKEND_DIR
            / "scripts"
            / "run_realtime_v2_advanced_equity_ingress.py"
        ),
        "--database",
        args.database,
        "--confirm-database-name",
        args.confirm_database_name,
        "--ingress-plan-id",
        str(plan_id),
        "--runtime-path-attempt",
        str(runtime_path_attempt),
        "--execute",
    ]


def _record_terminal(provider, plan_id, outcome, checked_at):
    with provider.transaction(APP_ROLE) as unit:
        return finish_advanced_ingress_plan_cursor(
            unit.cursor,
            plan_id,
            terminal_outcome=outcome,
            completed_at=checked_at,
        )


def _connection_budget_exhausted(
    controller_status,
    *,
    external_ingress: bool,
) -> bool:
    if (
        controller_status.connection_attempt_count
        < controller_status.maximum_connection_attempts
    ):
        return False
    return not (
        external_ingress
        and controller_status.latest_stream_status
        in ACTIVE_EXTERNAL_INGRESS_STATUSES
    )


def _tick_hybrid_repair(
    hybrid,
    *,
    external_ingress: bool,
    rest_repair_requests: int,
    rest_repair_decoded_bytes: int,
) -> None:
    if (
        external_ingress
        and rest_repair_requests == 0
        and rest_repair_decoded_bytes == 0
    ):
        return
    hybrid.tick()


def _continuous_session_budgets(args, universe_target):
    if args.catch_up_mode == "AUTO":
        return automatic_advanced_ingress_budgets(
            universe_target=universe_target,
            stream_sessions=args.stream_sessions,
            connection_attempts=args.connection_attempts,
            decoded_bytes=args.decoded_bytes,
        )
    return AdvancedIngressBudgets(
        args.stream_sessions,
        args.connection_attempts,
        args.decoded_bytes,
        0,
        0,
    )


def _load_current_desired_pointer(provider):
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT revision_id::text,effective_session_date "
            "FROM rt.realtime_desired_current "
            "WHERE scope_key='ADVANCED_REALTIME'"
        )
        row = unit.cursor.fetchone()
    if row is None:
        return None
    return UUID(str(row[0])), row[1]


def _renew_lifecycle_lease_if_due(
    provider,
    lease,
    *,
    checked_at,
    next_renew_at,
    lease_seconds,
):
    if checked_at < next_renew_at:
        return lease, next_renew_at
    with provider.transaction(APP_ROLE) as unit:
        renewed = renew_lifecycle_lease_cursor(
            unit.cursor,
            lease,
            checked_at=checked_at,
            lease_seconds=lease_seconds,
        )
    if renewed is None:
        raise RuntimeError(
            "Advanced Equity lifecycle leadership was lost"
        )
    return (
        renewed,
        checked_at + timedelta(seconds=lease_seconds / 3),
    )


def _prepare_continuous_session_cursor(
    cursor,
    *,
    args,
    catalog,
    calendar,
    session_date,
    checked_at,
):
    exchange = calendar or OptionExchangeCalendar("XNYS")
    intended = load_effective_desired_state_reconciliation_cursor(
        cursor,
        session_date=session_date,
    )
    if intended is None:
        raise ValueError(
            "Advanced realtime desired intent is unavailable"
        )
    intended_target = len({
        member.ticker
        for member in intended.revision.members
        if member.enabled
        and member.kind.value in {"EQUITY", "SECTOR_ETF"}
    })
    activation_profile = catalog.profile_for_target(
        intended_target
    )
    activation_at = exchange.session_open(
        session_date
    ) - timedelta(
        seconds=(
            activation_profile.settings.controller_warmup_seconds
        )
    )
    if checked_at < activation_at:
        raise AdvancedSessionActivationPending(
            "SESSION_ACTIVATION_PENDING:"
            f"{activation_at.isoformat()}"
        )
    desired = load_or_roll_effective_desired_session_cursor(
        cursor,
        target_session_date=session_date,
        checked_at=checked_at,
        calendar=exchange,
        allow_partial_activation=True,
    )
    plan = load_pinned_advanced_ingress_plan_cursor(
        cursor,
        cohort_id=desired.snapshot.cohort_id,
        manifest_id=desired.snapshot.manifest_id,
        session_date=session_date,
    )
    if plan is None:
        # R62 (Nov 15): no runtime profile registration here. The size-independent profile (migration 053) covers
        # every size 1..400, and cohorts provisioned before it keep their stored profile; the app role only reads
        # rt.advanced_ingress_runtime_profiles.
        budgets = _continuous_session_budgets(
            args,
            desired.equity_member_count,
        )
        authorization = ensure_automatic_stream_authorization_cursor(
            cursor,
            desired=desired,
            budgets=budgets,
            runtime_policy_sha256=catalog.scale_policy.sha256,
        )
        plan = resolve_advanced_ingress_plan_cursor(
            cursor,
            AdvancedIngressPlanRequest(
                authorization.authorization_id,
                session_date,
                desired.equity_member_count,
                budgets,
                preferred_cohort_id=desired.snapshot.cohort_id,
                cohort_selection_reference=(
                    "desired-snapshot:"
                    f"{desired.snapshot.snapshot_sha256}"
                ),
            ),
            runtime_catalog=catalog,
            calendar=exchange,
        )
    runtime_profile = catalog.profile_for_sha(
        plan.runtime_profile_sha256
    )
    prepare_advanced_ingress_plan_cursor(
        cursor,
        plan,
        checked_at=checked_at,
    )
    return desired, plan, runtime_profile


@dataclass(frozen=True, slots=True)
class _HybridRepairWindow:
    identity: HybridRepairIdentity
    state: str
    owner_epoch: int
    updated_at: datetime
    lease_until: datetime | None
    report_path: Path


def _hybrid_report_path(journal_root, repair_id, attempt):
    if type(attempt) is not int or attempt < 1:
        raise ValueError("hybrid repair attempt must be positive")
    return (
        journal_root
        / f"advanced-hybrid-repair-{repair_id}-attempt-{attempt:02}.json"
    )


def _load_hybrid_window_cursor(
    cursor,
    *,
    identity,
    journal_root,
):
    cursor.execute(
        "SELECT state,owner_epoch,updated_at,lease_until "
        "FROM rt.window_runs WHERE window_id=%s",
        (str(identity.repair_id),),
    )
    row = cursor.fetchone()
    if row is None:
        raise ValueError("hybrid repair window is unavailable")
    attempt = max(1, int(row[1]))
    return _HybridRepairWindow(
        identity,
        str(row[0]),
        int(row[1]),
        row[2],
        row[3],
        _hybrid_report_path(
            journal_root,
            identity.repair_id,
            attempt,
        ),
    )


def _skip_minutes(skip_holes, instrument_ids):
    """P0-1 (REALTIME_V2_REPAIR_TERMINAL_HOLE_SKIP): the member minutes of holes the planner skips, counted as stored
    so the planner and the member-hole path look past them."""
    return {
        (instrument_id, start + timedelta(minutes=index))
        for start, end in skip_holes
        for index in range(int((end - start).total_seconds() // 60))
        for instrument_id in instrument_ids
    }


def _load_hybrid_progress_cursor(
    cursor,
    plan_id,
    cohort_id,
    *,
    session_open,
    through,
    skip_holes=(),
):
    cursor.execute(
        "SELECT min(started_at) FROM rt.stream_sessions "
        "WHERE advanced_ingress_plan_id=%s AND subscribed_at IS NOT NULL",
        (str(plan_id),),
    )
    stream_started_at = cursor.fetchone()[0]
    cursor.execute(
        "SELECT member.instrument_id "
        "FROM rt.cohorts AS cohort "
        "JOIN rt.subscription_members AS member USING(manifest_id) "
        "WHERE cohort.cohort_id=%s AND member.channel='AM' "
        "ORDER BY member.instrument_id",
        (str(cohort_id),),
    )
    instrument_ids = tuple(int(row[0]) for row in cursor.fetchall())
    if not instrument_ids:
        raise ValueError("Advanced hybrid repair has no AM members")
    # Stored bars define what is missing, not the first stream's start time:
    # a reconnect or a stalled bridge leaves holes long after that.
    hole = (
        first_missing_minute_range(
            load_stored_minutes_cursor(
                cursor,
                cohort_id=cohort_id,
                instrument_ids=instrument_ids,
                start=session_open,
                end=through,
                confirmed_empty_plan_id=plan_id,
            ) | _skip_minutes(skip_holes, instrument_ids),
            instrument_ids=instrument_ids,
            start=session_open,
            end=through,
        )
        if through > session_open
        else None
    )
    return (
        stream_started_at,
        hole[0] if hole is not None else None,
        hole[1] if hole is not None else None,
        instrument_ids,
    )


def _resume_or_retry_identity_cursor(cursor, identity, retries=REPAIR_MAXIMUM_RETRIES):
    """The identity to plan a hole with, or None when its retries are used up.

    A repair's identity includes when it was planned, so planning the same hole again never
    matched its stored window, and the controller crashed (found Nov 5). A repair still in
    progress keeps its stored time, and one that ended gets a new identity to try again.
    """
    for retry in range(retries + 1):
        candidate = identity
        if retry:
            repair_id = uuid5(
                NAMESPACE_URL,
                f"stockscreener:advanced-hybrid-repair-retry:{identity.repair_id}:{retry}",
            )
            candidate = dataclasses.replace(
                identity,
                repair_id=repair_id,
                window_key=f"adv-hybrid-{repair_id.hex[:24]}",
            )
        cursor.execute(
            "SELECT state,release_at FROM rt.window_runs WHERE window_id=%s",
            (str(candidate.repair_id),),
        )
        row = cursor.fetchone()
        if row is None:
            return candidate
        if row[0] in {"PENDING", "RUNNING"}:
            return dataclasses.replace(candidate, release_at=row[1])
    return None


def _ensure_hybrid_window_cursor(
    cursor,
    *,
    runtime_scope,
    identity,
    deadline,
    journal_root,
):
    cutoff = identity.repair_end or identity.gap_end
    if identity.release_at >= deadline:
        raise ValueError("hybrid repair release is outside authorization")
    configuration_sha256 = canonical_sha256({
        "contract": "advanced-hybrid-repair-window-v1",
        "ingress_plan_id": runtime_scope.plan_id,
        "repair_id": identity.repair_id,
        "cohort_id": runtime_scope.cohort_id,
        "session_date": runtime_scope.session_date,
        "gap_start": identity.gap_start,
        "gap_end": identity.gap_end,
        "repair_start": identity.repair_start,
        "repair_end": identity.repair_end,
        "release_at": identity.release_at,
        "endpoint_class": identity.endpoint_class,
        "eligibility_policy_version": (
            identity.eligibility_policy_version
        ),
        "provider_delay_seconds": identity.provider_delay.total_seconds(),
        "retry_grace_seconds": identity.retry_grace.total_seconds(),
        "maximum_attempts": identity.maximum_attempts,
        "deadline": deadline,
    })
    service_plan_id = uuid5(
        NAMESPACE_URL,
        f"stockscreener:advanced-hybrid-service:{configuration_sha256}",
    )
    cursor.execute(
        "INSERT INTO rt.service_plans ("
        "plan_id,cohort_id,session_date,stage_catalog_version,"
        "enabled_stages,config_sha256,deadline,scope_reference"
        ") VALUES (%s,%s,%s,'stages_v2',%s,%s,%s,%s) "
        "ON CONFLICT (cohort_id,session_date,config_sha256) DO NOTHING",
        (
            str(service_plan_id),
            str(runtime_scope.cohort_id),
            runtime_scope.session_date,
            ["EQUITY_INGEST"],
            configuration_sha256,
            deadline,
            runtime_scope.authorization_reference,
        ),
    )
    cursor.execute(
        "INSERT INTO rt.window_runs ("
        "window_id,plan_id,cohort_id,provider_tier,window_key,"
        "release_at,cutoff,deadline"
        ") VALUES (%s,%s,%s,'MASSIVE_ADVANCED',%s,%s,%s,%s) "
        "ON CONFLICT (cohort_id,window_key) DO NOTHING",
        (
            str(identity.repair_id),
            str(service_plan_id),
            str(runtime_scope.cohort_id),
            identity.window_key,
            identity.release_at,
            cutoff,
            deadline,
        ),
    )
    cursor.execute(
        "SELECT plan_id,state,release_at,cutoff,deadline "
        "FROM rt.window_runs WHERE window_id=%s",
        (str(identity.repair_id),),
    )
    row = cursor.fetchone()
    expected = (
        str(service_plan_id),
        identity.release_at,
        cutoff,
        deadline,
    )
    if row is None or (
        str(row[0]),
        row[2],
        row[3],
        row[4],
    ) != expected:
        raise ValueError("hybrid repair window identity changed")
    return _load_hybrid_window_cursor(
        cursor,
        identity=identity,
        journal_root=journal_root,
    )


def _claim_hybrid_window_cursor(
    cursor,
    repair_id,
    owner_id,
    *,
    checked_at,
    lease_seconds,
    retry_grace,
    maximum_attempts,
):
    cursor.execute(
        "UPDATE rt.window_runs SET state='RUNNING',owner_id=%s,"
        "owner_epoch=owner_epoch+1,lease_until=%s,updated_at=%s "
        "WHERE window_id=%s AND owner_epoch<%s AND ("
        "(state='PENDING' AND (owner_epoch=0 OR updated_at<=%s)) OR "
        "(state='RUNNING' AND lease_until<=%s)) RETURNING owner_epoch",
        (
            str(owner_id),
            checked_at + timedelta(seconds=lease_seconds),
            checked_at,
            str(repair_id),
            maximum_attempts,
            checked_at - retry_grace,
            checked_at,
        ),
    )
    row = cursor.fetchone()
    return int(row[0]) if row is not None else None


def _schedule_hybrid_retry_cursor(
    cursor,
    repair_id,
    *,
    attempt,
    checked_at,
):
    cursor.execute(
        "UPDATE rt.window_runs SET state='PENDING',lease_until=NULL,"
        "updated_at=%s WHERE window_id=%s AND state='RUNNING' "
        "AND owner_epoch=%s RETURNING owner_epoch",
        (checked_at, str(repair_id), attempt),
    )
    if cursor.fetchone() is None:
        raise ValueError("hybrid retry state changed before scheduling")


def _finish_hybrid_window_cursor(
    cursor,
    repair_id,
    *,
    state,
    checked_at,
):
    if state not in {"COMPLETE", "FAILED", "RETAINED_GAP"}:
        raise ValueError("hybrid repair terminal state is invalid")
    cursor.execute(
        "UPDATE rt.window_runs SET state=%s,lease_until=NULL,updated_at=%s "
        "WHERE window_id=%s AND state IN ('PENDING','RUNNING')",
        (state, checked_at, str(repair_id)),
    )


def _load_hybrid_bars_cursor(
    cursor,
    *,
    cohort_id,
    instrument_ids,
    requested_from,
    requested_to,
):
    cursor.execute(
        "SELECT current.instrument_id,current.bar_start,current.bar_end,"
        "revision.source_kind,revision.quality_codes "
        # G102 A4: the current minute by instrument from the head, whatever cohort wrote it (`cohort_id` is the
        # repair's identity only).
        "FROM rt.bar_head AS current "
        "JOIN rt.bar_revisions AS revision "
        "ON revision.bar_revision_id=current.bar_revision_id "
        "AND revision.observed_at=current.observed_at "
        "WHERE current.instrument_id=ANY(%s::bigint[]) "
        "AND current.interval='1m' "
        "AND current.session_scope='RTH' "
        "AND current.adjustment_basis='RAW_UNADJUSTED' "
        "AND current.bar_start>=%s AND current.bar_end<=%s "
        "AND revision.is_final "
        "ORDER BY current.instrument_id,current.bar_start",
        (
            list(instrument_ids),
            requested_from,
            requested_to,
        ),
    )
    return tuple(
        HybridBarIdentity(
            int(row[0]),
            row[1],
            row[2],
            str(row[3]),
            tuple(row[4] or ()),
        )
        for row in cursor.fetchall()
    )


def _gap_repair_command(
    args,
    runtime_scope,
    identity,
    report_path,
):
    return [
        sys.executable,
        "-B",
        str(
            BACKEND_DIR
            / "scripts"
            / "run_realtime_v2_advanced_gap_repair.py"
        ),
        "--database",
        args.database,
        "--confirm-database-name",
        args.confirm_database_name,
        "--plan-id",
        str(runtime_scope.plan_id),
        "--gap-start",
        identity.gap_start.isoformat(),
        "--gap-end",
        (identity.repair_end or identity.gap_end).isoformat(),
        "--response-byte-limit",
        str(args.rest_repair_response_byte_limit),
        "--report-path",
        str(report_path),
        "--execute",
    ]


class _HybridRepairCoordinator:
    def __init__(
        self,
        provider,
        args,
        runtime_scope,
        *,
        session_open,
        deadline,
        journal_root,
        lease_seconds,
        settings,
        utc_clock=_now,
        popen_factory=subprocess.Popen,
    ):
        self.provider = provider
        self.args = args
        self.runtime_scope = runtime_scope
        self.session_open = session_open
        self.deadline = deadline
        self.journal_root = journal_root
        self.lease_seconds = lease_seconds
        self.settings = settings
        self.utc_clock = utc_clock
        self.popen_factory = popen_factory
        self.owner_id = uuid5(
            NAMESPACE_URL,
            f"stockscreener:advanced-hybrid-owner:{runtime_scope.plan_id}",
        )
        # P0-1 (Nov 27): the hole the current window repairs; holes whose repair ended blocked, by start ->
        # [end, retry_at, blocks] (REALTIME_V2_REPAIR_TERMINAL_HOLE_SKIP); re-checks per hole start of a hole that waits
        # for a later provider bar (REALTIME_V2_CONFIRMED_EMPTY_RECHECK); RECORD lines already printed.
        self.planned_hole = None
        self.terminal_holes = {}
        self.recheck_counts = {}
        self.record_lines = set()
        self.window = None
        self.instrument_ids = ()
        self.process = None
        self.repair_blocked = None
        self.next_plan_at = None
        self.stream_started_at = None
        self.first_missing_minute = None
        self.repaired_through = None
        self.provider_requests = 0

    @property
    def unresolved(self):
        return self.process is not None or self.window is not None

    def _block_repair(self, now, reason, detail=None):
        # A repair that cannot finish must never end the session: the feed is
        # still live, and the input gate keeps the affected windows blocked.
        if reason != self.repair_blocked:
            print(
                f"Advanced hybrid repair blocked: {reason}",
                file=sys.stderr,
                flush=True,
            )
        if detail:
            # P0-1 (c): Nov 27 printed BLOCKED_CONFIGURATION once and nothing about why (the child's
            # "gap repair plan conflicts with durable gap state" was only in the report file).
            hole = self.planned_hole
            print(
                "Advanced hybrid repair failure detail"
                + (f" (hole {hole[0].isoformat()} - {hole[1].isoformat()})" if hole else "")
                + f": {detail}",
                file=sys.stderr,
                flush=True,
            )
        self.repair_blocked = reason
        self.window = None
        self.next_plan_at = now + timedelta(
            seconds=REPAIR_BLOCKED_RETRY_SECONDS
        )
        self._note_terminal_hole(now, reason)

    def _record_once(self, line):
        if line not in self.record_lines:
            self.record_lines.add(line)
            print(line, file=sys.stderr, flush=True)

    def _note_terminal_hole(self, now, reason):
        """P0-1 (b): remember the hole whose repair just ended blocked, so the planner can look past it (ON) or say it
        would (RECORD). A budget block is not about the hole."""
        mode = repair_terminal_hole_skip_mode()
        hole = self.planned_hole
        if mode == "OFF" or hole is None or reason == "AUTHORIZATION_EXHAUSTED":
            return
        end, _retry_at, blocks = self.terminal_holes.get(hole[0], (hole[1], None, 0))
        self.terminal_holes[hole[0]] = [
            max(end, hole[1]),
            now + timedelta(seconds=REPAIR_BLOCKED_RETRY_SECONDS),
            blocks + 1,
        ]
        if mode == "ON":
            # newer holes need not wait out the back-off; a short pause keeps a failing plan from spinning
            self.next_plan_at = now + timedelta(seconds=5)

    def _skip_holes(self, now):
        """P0-1 (b): (start, end) of the terminal holes the planner looks past now: in back-off, or out of tries."""
        return tuple(
            (start, end)
            for start, (end, retry_at, blocks) in sorted(self.terminal_holes.items())
            if now < retry_at or blocks >= REPAIR_MAXIMUM_RETRIES
        )

    @staticmethod
    def _child_failure_detail(report, stderr):
        """P0-1 (c): the child's own reason - a failed member's detail, else the last line of its stderr."""
        for member in (report or {}).get("members") or ():
            if member.get("status") not in {"REPAIRED", None} and member.get("detail"):
                return f"{member.get('ticker')}: {member['detail']}"[:240]
        lines = [line.strip() for line in (stderr or "").splitlines() if line.strip()]
        return lines[-1][:240] if lines else None

    def _reload_window(self):
        with self.provider.transaction(APP_ROLE, read_only=True) as unit:
            self.window = _load_hybrid_window_cursor(
                unit.cursor,
                identity=self.window.identity,
                journal_root=self.journal_root,
            )

    def _close_covered_gaps(self):
        """Close a stream gap once stored bars prove it lost nothing.

        A drop inside one minute loses no bar: that minute's bar arrives after
        the reconnect, so there is nothing for REST to fetch and no repair runs.
        Repairs used to be the only thing closing a gap, so the gap stayed open
        and the input gate failed every window overlapping it. The proof here is
        the one a repair ends with, and a gap with a missing minute stays open.
        """
        with self.provider.transaction(APP_ROLE, read_only=True) as unit:
            unit.cursor.execute(
                "SELECT EXISTS (SELECT 1 FROM rt.stream_gaps "
                "WHERE plan_id=%s AND instrument_id IS NULL "
                "AND recovery_status='UNRESOLVED' "
                "AND COALESCE(gap_end,reconnect_at) IS NOT NULL)",
                (str(self.runtime_scope.plan_id),),
            )
            if unit.cursor.fetchone()[0] is not True:
                return
        with self.provider.transaction(APP_ROLE) as unit:
            closed = close_covered_stream_gaps_cursor(
                unit.cursor,
                load_stream_gap_repair_scope_cursor(
                    unit.cursor,
                    self.runtime_scope.plan_id,
                ),
            )
        for gap_id in closed:
            print(
                f"Advanced stream gap closed by stored coverage: {gap_id}",
                file=sys.stderr,
                flush=True,
            )

    def _plan_next(self, now):
        self._close_covered_gaps()
        if self.next_plan_at is not None and now < self.next_plan_at:
            return
        through = min(
            (
                now - timedelta(seconds=REPAIR_STORAGE_GRACE_SECONDS)
            ).replace(second=0, microsecond=0),
            self.runtime_scope.authorized_end_at,
        )
        skip_mode = repair_terminal_hole_skip_mode()
        skip_holes = self._skip_holes(now) if skip_mode == "ON" else ()
        with self.provider.transaction(APP_ROLE, read_only=True) as unit:
            (
                stream_started_at,
                hole_start,
                hole_end,
                instrument_ids,
            ) = _load_hybrid_progress_cursor(
                unit.cursor,
                self.runtime_scope.plan_id,
                self.runtime_scope.cohort_id,
                session_open=self.session_open,
                through=through,
                skip_holes=skip_holes,
            )
        if stream_started_at is None:
            return
        self.stream_started_at = stream_started_at
        if hole_start is None:
            hole_start, hole_end = self._member_hole(now, through, instrument_ids, skip_holes=skip_holes)
        if skip_mode == "RECORD" and hole_start is not None:
            for start, end in self._skip_holes(now):
                if start <= hole_start < end:
                    self._record_once(
                        "Advanced hybrid repair RECORD: would skip terminal hole "
                        f"{start.isoformat()} - {end.isoformat()} and plan a newer hole"
                    )
        self.first_missing_minute = hole_start
        if hole_start is None:
            return
        self.planned_hole = (hole_start, hole_end)
        startup = plan_hybrid_startup(
            session_open=self.session_open,
            stream_started_at=hole_end,
            checked_at=now,
            provider_delay=timedelta(
                seconds=self.settings.rest_provider_delay_seconds
            ),
            complete_through=hole_start,
        )
        if startup.state is HybridStartupState.NO_GAP:
            return
        identity = hybrid_repair_identity(
            ingress_plan_id=self.runtime_scope.plan_id,
            cohort_id=self.runtime_scope.cohort_id,
            startup=startup,
            checked_at=now,
            provider_delay=timedelta(
                seconds=self.settings.rest_provider_delay_seconds
            ),
            endpoint_class=self.settings.rest_aggregate_endpoint_class,
            eligibility_policy_version=(
                self.settings.rest_eligibility_policy_version
            ),
            retry_grace=timedelta(
                seconds=(
                    self.settings.rest_publication_retry_grace_seconds
                )
            ),
            maximum_attempts=self.settings.rest_maximum_attempts,
        )
        if identity is None:
            return
        if (
            self.runtime_scope.budgets.rest_repair_requests == 0
            or self.runtime_scope.budgets.rest_repair_decoded_bytes == 0
        ):
            self._block_repair(now, "AUTHORIZATION_EXHAUSTED")
            return
        required_requests = len(instrument_ids) * identity.maximum_attempts
        required_bytes = required_requests * (
            self.args.rest_repair_response_byte_limit + 1
        )
        if (
            self.runtime_scope.budgets.rest_repair_requests
            < required_requests
            or self.runtime_scope.budgets.rest_repair_decoded_bytes
            < required_bytes
        ):
            self._block_repair(now, "AUTHORIZATION_EXHAUSTED")
            return
        if identity.release_at >= self.deadline:
            self._block_repair(now, "AUTHORIZATION_EXHAUSTED")
            return
        try:
            with self.provider.transaction(APP_ROLE) as unit:
                planned = _resume_or_retry_identity_cursor(unit.cursor, identity)
                if planned is None:
                    self._block_repair(now, "REPAIR_RETRIES_USED")
                    return
                self.window = _ensure_hybrid_window_cursor(
                    unit.cursor,
                    runtime_scope=self.runtime_scope,
                    identity=planned,
                    deadline=self.deadline,
                    journal_root=self.journal_root,
                )
        except ValueError as error:
            # A repair must never end the session; see _block_repair.
            print(f"Advanced hybrid repair could not be planned: {error}", file=sys.stderr, flush=True)
            self._block_repair(now, "BLOCKED_GAP")
            return
        self.instrument_ids = instrument_ids

    def _member_hole(self, now, through, instrument_ids, skip_holes=()):
        """Nov 24 (REALTIME_V2_MEMBER_HOLE_GRACE_SECONDS; unset = no read, as before): no hole is older than the
        storage grace, so look at the minutes younger than it for a hole that only a few members have.
        `skip_holes` (P0-1, REALTIME_V2_REPAIR_TERMINAL_HOLE_SKIP=ON): terminal holes it looks past."""
        grace = member_hole_grace_seconds()
        if grace is None:
            return None, None
        start = max(self.session_open, through)
        end = min(
            (now - timedelta(seconds=grace)).replace(second=0, microsecond=0),
            self.runtime_scope.authorized_end_at,
        )
        if end <= start:
            return None, None
        with self.provider.transaction(APP_ROLE, read_only=True) as unit:
            present = load_stored_minutes_cursor(
                unit.cursor,
                cohort_id=self.runtime_scope.cohort_id,
                instrument_ids=instrument_ids,
                start=start,
                end=end,
                confirmed_empty_plan_id=self.runtime_scope.plan_id,
            )
        if skip_holes:
            present = present | _skip_minutes(skip_holes, instrument_ids)
        hole = member_only_hole(present, instrument_ids=instrument_ids, start=start, end=end)
        if hole is None:
            return None, None
        print(
            f"Advanced hybrid repair: member hole {hole[0].isoformat()} - {hole[1].isoformat()} planned after "
            f"{grace} s",
            file=sys.stderr,
            flush=True,
        )
        return hole

    def _confirmed_empty(self, cursor, requested_from, requested_to):
        return load_confirmed_empty_minutes_cursor(
            cursor,
            plan_id=self.runtime_scope.plan_id,
            instrument_ids=self.instrument_ids,
            start=requested_from,
            end=requested_to,
        )

    def _verify_completed(self, now):
        identity = self.window.identity
        through = identity.repair_end or identity.gap_end
        with self.provider.transaction(APP_ROLE) as unit:
            bars = _load_hybrid_bars_cursor(
                unit.cursor,
                cohort_id=self.runtime_scope.cohort_id,
                instrument_ids=self.instrument_ids,
                requested_from=identity.gap_start,
                requested_to=through,
            )
            closure = reconcile_hybrid_minute_closure(
                requested_from=identity.gap_start,
                requested_to=through,
                instrument_ids=self.instrument_ids,
                bars=bars,
                confirmed_empty=self._confirmed_empty(unit.cursor, identity.gap_start, through),
            )
            if closure.complete_through != through:
                _finish_hybrid_window_cursor(
                    unit.cursor,
                    identity.repair_id,
                    state="RETAINED_GAP",
                    checked_at=now,
                )
                self._block_repair(now, "BLOCKED_GAP")
                return
            for instrument_id in self.instrument_ids:
                advance_acquisition_watermark_cursor(
                    unit.cursor,
                    AcquisitionWatermark(
                        cohort_id=self.runtime_scope.cohort_id,
                        instrument_id=instrument_id,
                        interval="1m",
                        source_kind="RECONCILED",
                        last_complete_bar_end=through,
                        overlap_policy="advanced_hybrid_exact_closure_v1",
                    ),
                )
            _finish_hybrid_window_cursor(
                unit.cursor,
                identity.repair_id,
                state="COMPLETE",
                checked_at=now,
            )
        self.first_missing_minute = None
        self.repair_blocked = None
        self.repaired_through = through
        self.window = None
        if self.planned_hole is not None:
            self.terminal_holes.pop(self.planned_hole[0], None)
            self.recheck_counts.pop(self.planned_hole[0], None)

    def _durable_closure_complete(self):
        identity = self.window.identity
        through = identity.repair_end or identity.gap_end
        with self.provider.transaction(
            APP_ROLE,
            read_only=True,
        ) as unit:
            bars = _load_hybrid_bars_cursor(
                unit.cursor,
                cohort_id=self.runtime_scope.cohort_id,
                instrument_ids=self.instrument_ids,
                requested_from=identity.gap_start,
                requested_to=through,
            )
            confirmed_empty = self._confirmed_empty(unit.cursor, identity.gap_start, through)
        closure = reconcile_hybrid_minute_closure(
            requested_from=identity.gap_start,
            requested_to=through,
            instrument_ids=self.instrument_ids,
            bars=bars,
            confirmed_empty=confirmed_empty,
        )
        return closure.complete_through == through

    def _handle_attempt_result(self, now, *, return_code, stderr):
        try:
            report = _read_child_report(self.window.report_path)
        except (OSError, ValueError, json.JSONDecodeError):
            report = None
        if report is not None:
            self.provider_requests += int(
                report.get("provider_requests") or 0
            )
        if (
            report is not None
            and report.get("status") == "RETRYABLE_COVERAGE_PENDING"
        ):
            if self._wait_for_later_bar(now, report):
                return
            attempt = self.window.owner_epoch
            if attempt < self.window.identity.maximum_attempts:
                with self.provider.transaction(APP_ROLE) as unit:
                    _schedule_hybrid_retry_cursor(
                        unit.cursor,
                        self.window.identity.repair_id,
                        attempt=attempt,
                        checked_at=now,
                    )
                self._reload_window()
                return
            with self.provider.transaction(APP_ROLE) as unit:
                _finish_hybrid_window_cursor(
                    unit.cursor,
                    self.window.identity.repair_id,
                    state="RETAINED_GAP",
                    checked_at=now,
                )
            self._block_repair(now, "BLOCKED_GAP", detail=self._child_failure_detail(report, None))
            return
        if return_code:
            if (
                report is None
                and self._durable_closure_complete()
            ):
                self._verify_completed(now)
                return
            failure = classify_advanced_ingress_failure(
                f"CHILD_EXIT_{return_code}",
                detail=stderr[-320:],
            )
            if report is None and not self.window.report_path.exists():
                write_report(self.window.report_path, {
                    "status": "FAILED",
                    "failure_code": f"CHILD_EXIT_{return_code}",
                    "detail": stderr[-320:],
                    "provider_requests": self.provider_requests,
                })
            with self.provider.transaction(APP_ROLE) as unit:
                _finish_hybrid_window_cursor(
                    unit.cursor,
                    self.window.identity.repair_id,
                    state="FAILED",
                    checked_at=now,
                )
            self._block_repair(
                now,
                failure.terminal_outcome or "FAILED_INFRASTRUCTURE",
                detail=self._child_failure_detail(report, stderr),
            )
            return
        self._verify_completed(now)

    def _wait_for_later_bar(self, now, report):
        """P0-1 (a), REALTIME_V2_CONFIRMED_EMPTY_RECHECK: every member the attempt did not repair lacks only no-trade
        minutes that the provider cannot prove empty before the member trades again. ON: end this window without a
        block and plan the hole again once the next minute's provider bar can exist, instead of spending the second
        attempt seconds later (Nov 27 15:13:05 / 15:13:19) and then blocking 300 s. True when it took over."""
        mode = confirmed_empty_recheck_mode()
        if mode == "OFF":
            return False
        members = report.get("members") or ()
        hole = self.planned_hole
        if mode == "RECORD":
            if hole is not None and any(RECHECK_RECORD_MARK in str(m.get("detail") or "") for m in members):
                self._record_once(
                    "Advanced hybrid repair RECORD: hole "
                    f"{hole[0].isoformat()} - {hole[1].isoformat()} would wait for a later provider bar"
                )
            return False
        pending = [m for m in members if m.get("status") == PENDING_LATER_BAR]
        if (
            hole is None
            or not pending
            or any(m.get("status") not in {"REPAIRED", PENDING_LATER_BAR} for m in members)
        ):
            return False
        count = self.recheck_counts.get(hole[0], 0) + 1
        if count > MAX_CONFIRMED_EMPTY_RECHECKS:
            return False
        self.recheck_counts[hole[0]] = count
        with self.provider.transaction(APP_ROLE) as unit:
            _finish_hybrid_window_cursor(
                unit.cursor,
                self.window.identity.repair_id,
                state="RETAINED_GAP",
                checked_at=now,
            )
        recheck_at = max(
            now.replace(second=0, microsecond=0) + timedelta(seconds=65),
            hole[1] + timedelta(seconds=65),
        )
        print(
            f"Advanced hybrid repair: hole {hole[0].isoformat()} - {hole[1].isoformat()} waits for a later "
            f"provider bar ({', '.join(str(m.get('ticker')) for m in pending)}); re-check at "
            f"{recheck_at.isoformat()} ({count}/{MAX_CONFIRMED_EMPTY_RECHECKS})",
            file=sys.stderr,
            flush=True,
        )
        self.window = None
        self.repair_blocked = None
        self.next_plan_at = recheck_at
        return True

    def _finish_process(self, now):
        return_code = self.process.poll()
        if return_code is None:
            return
        _stdout, stderr = self.process.communicate()
        self.process = None
        self._handle_attempt_result(
            now,
            return_code=return_code,
            stderr=stderr,
        )

    def tick(self):
        now = self.utc_clock()
        if self.process is not None:
            self._finish_process(now)
        if self.process is not None:
            return True
        if self.window is None:
            self._plan_next(now)
        if self.window is None:
            return True
        if self.window.state == "COMPLETE":
            self.window = None
            return True
        if self.window.state in {"FAILED", "MISSED", "RETAINED_GAP"}:
            self._block_repair(now, "BLOCKED_GAP")
            return True
        if (
            self.window.state == "RUNNING"
            and self.window.report_path.exists()
        ):
            self._handle_attempt_result(
                now,
                return_code=0,
                stderr="",
            )
            return True
        if now < self.window.identity.release_at:
            return True
        if (
            self.window.state == "PENDING"
            and self.window.owner_epoch > 0
            and now < self.window.updated_at + self.window.identity.retry_grace
        ):
            return True
        if (
            self.window.state == "RUNNING"
            and self.window.lease_until is not None
            and now < self.window.lease_until
        ):
            return True
        with self.provider.transaction(APP_ROLE) as unit:
            epoch = _claim_hybrid_window_cursor(
                unit.cursor,
                self.window.identity.repair_id,
                self.owner_id,
                checked_at=now,
                lease_seconds=self.lease_seconds,
                retry_grace=self.window.identity.retry_grace,
                maximum_attempts=self.window.identity.maximum_attempts,
            )
        if epoch is None:
            self._reload_window()
            if self.window.owner_epoch >= self.window.identity.maximum_attempts:
                with self.provider.transaction(APP_ROLE) as unit:
                    _finish_hybrid_window_cursor(
                        unit.cursor,
                        self.window.identity.repair_id,
                        state="RETAINED_GAP",
                        checked_at=now,
                    )
                self._block_repair(now, "BLOCKED_GAP")
                return True
            return True
        self._reload_window()
        self.process = self.popen_factory(
            _gap_repair_command(
                self.args,
                self.runtime_scope,
                self.window.identity,
                self.window.report_path,
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        return True

    def close(self):
        if self.process is None or self.process.poll() is not None:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=self.lease_seconds)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=self.lease_seconds)


def _wait_for_admissible_plan(stop, plan_id, error, seconds) -> None:
    """B3 (Nov 6): a BLOCKED plan raised out of main, and Docker restarted the controller 19 times; the real error was
    only in the tracebacks. The controller now says why it is waiting, waits and checks again, so a fixed or newly
    admitted plan is picked up without a restart."""
    print(json.dumps({
        "status": "WAITING_FOR_ADMISSIBLE_PLAN", "plan_id": str(plan_id), "reason": str(error)[:300],
        "checked_at": _now().isoformat(),
    }, sort_keys=True), flush=True)
    stop.wait(max(1.0, float(seconds)))


def main(argv=None) -> int:
    args = parse_args(argv)
    config = RealtimeV2PipelineConfig.from_mapping(
        os.environ,
        process=RealtimeV2Process.CONTROLLER,
    )
    if (
        config.equity_pipeline is not EquityPipeline.MASSIVE_ADVANCED
        or config.options_pipeline is not OptionsPipeline.DISABLED
    ):
        raise RuntimeError(
            "Advanced controller requires Advanced equity and disabled options"
        )
    journal_root = config.advanced_journal_dir
    if journal_root is None or not journal_root.is_dir():
        raise RuntimeError("Advanced controller journal directory is missing")
    catalog = load_advanced_ingress_runtime_catalog(
        config.advanced_ingress_policy_path,
        expected_version=config.advanced_ingress_policy_version,
    )
    continuous = args.runtime_mode == "continuous"
    runtime_profile = catalog.profile_for_target(
        9 if continuous else args.universe_target
    )
    settings = runtime_profile.settings
    calendar = OptionExchangeCalendar("XNYS")
    planner = AdvancedEquityLifecyclePlanner(
        calendar=calendar,
        clock=_now,
    )
    provider, pool = _provider(config)
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    reconnect = AdvancedReconnectState()
    random_source = Random()
    lifecycle_lease = None
    last_reconcile_error = None
    last_preparation_error = None
    observed_desired_pointer = None
    next_desired_pointer_check = None
    next_lifecycle_lease_renew_at = None
    try:
        if continuous:
            owner_id = args.lifecycle_owner_id or uuid4()
            with provider.transaction(APP_ROLE) as unit:
                lifecycle_lease = claim_lifecycle_lease_cursor(
                    unit.cursor,
                    owner_id=owner_id,
                    checked_at=_now(),
                    lease_seconds=args.lifecycle_lease_seconds,
                )
            if lifecycle_lease is None:
                raise RuntimeError(
                    "another Advanced Equity lifecycle owner is active"
                )
            next_lifecycle_lease_renew_at = (
                _now()
                + timedelta(
                    seconds=args.lifecycle_lease_seconds / 3
                )
            )
        while not stop.is_set():
            now = _now()
            if args.canary_end_at is not None and now >= args.canary_end_at:
                stop.wait(settings.bridge_poll_interval_seconds)
                continue
            if continuous:
                lifecycle = planner.plan(
                    drain_seconds=settings.drain_deadline_seconds,
                    finality_delay_seconds=5,
                    completion_budget_seconds=300,
                )
                session_date = lifecycle.processing_session_date
                lifecycle_windows = advanced_session_windows(
                    session_date,
                    finality_delay_seconds=5,
                    completion_budget_seconds=300,
                    serving_lag_seconds=30,
                )
                try:
                    (
                        lifecycle_lease,
                        next_lifecycle_lease_renew_at,
                    ) = _renew_lifecycle_lease_if_due(
                        provider,
                        lifecycle_lease,
                        checked_at=now,
                        next_renew_at=(
                            next_lifecycle_lease_renew_at
                        ),
                        lease_seconds=args.lifecycle_lease_seconds,
                    )
                    with provider.transaction(APP_ROLE) as unit:
                        ensure_desired_session_revision_cursor(
                            unit.cursor,
                            target_session_date=session_date,
                            checked_at=now,
                            calendar=calendar,
                        )
                    with provider.transaction(APP_ROLE) as unit:
                        (
                            desired,
                            plan,
                            runtime_profile,
                        ) = _prepare_continuous_session_cursor(
                            unit.cursor,
                            args=args,
                            catalog=catalog,
                            calendar=calendar,
                            session_date=session_date,
                            checked_at=now,
                        )
                        settings = runtime_profile.settings
                        progress = (
                            load_advanced_scheduler_progress_cursor(
                                unit.cursor,
                                cohort_id=desired.snapshot.cohort_id,
                                session_date=session_date,
                                first_cutoff=(
                                    lifecycle_windows[0].cutoff
                                ),
                                final_cutoff=(
                                    lifecycle_windows[-1].cutoff
                                ),
                            )
                        )
                    if (
                        lifecycle.preparation_session_date
                        != lifecycle.processing_session_date
                    ):
                        try:
                            with provider.transaction(APP_ROLE) as unit:
                                ensure_desired_session_revision_cursor(
                                    unit.cursor,
                                    target_session_date=(
                                        lifecycle.preparation_session_date
                                    ),
                                    checked_at=now,
                                    calendar=calendar,
                                )
                            last_preparation_error = None
                        except (
                            AdvancedCohortResolutionError,
                            ValueError,
                        ) as error:
                            detail = str(error)
                            if detail != last_preparation_error:
                                print(
                                    "Advanced Equity next-session "
                                    f"preparation waiting: {detail}",
                                    file=sys.stderr,
                                )
                            last_preparation_error = detail
                    lifecycle = planner.plan(
                        drain_seconds=settings.drain_deadline_seconds,
                        finality_delay_seconds=5,
                        completion_budget_seconds=300,
                        last_completed_cutoff=(
                            progress.last_completed_cutoff
                        ),
                    )
                    last_reconcile_error = None
                    observed_desired_pointer = (
                        desired.revision.revision_id,
                        desired.revision.effective_session_date,
                    )
                    next_desired_pointer_check = (
                        now
                        + timedelta(
                            seconds=args.lifecycle_reconcile_seconds
                        )
                    )
                except (
                    AdvancedCohortResolutionError,
                    AdvancedSessionActivationPending,
                    ValueError,
                ) as error:
                    detail = str(error)
                    if detail != last_reconcile_error:
                        print(
                            "Advanced Equity lifecycle waiting: "
                            f"{detail}",
                            file=sys.stderr,
                        )
                        last_reconcile_error = detail
                    stop.wait(args.lifecycle_reconcile_seconds)
                    continue
            else:
                session_date = (
                    args.canary_start_at.date()
                    if args.canary_start_at is not None
                    else calendar.session_on_or_after(now.date())
                )
                with provider.transaction(APP_ROLE, read_only=True) as unit:
                    authorization = load_advanced_stream_authorization_cursor(
                        unit.cursor,
                        args.authorization_id,
                    )
                if session_date < authorization.valid_from:
                    session_date = calendar.session_on_or_after(
                        authorization.valid_from
                    )
                if (
                    authorization.status != "READY"
                    or session_date > authorization.valid_through
                ):
                    stop.wait(settings.bridge_poll_interval_seconds)
                    continue
            session_open = calendar.session_open(session_date)
            session_close = calendar.session_close(session_date)
            warmup_at = session_open - timedelta(
                seconds=settings.controller_warmup_seconds
            )
            drain_deadline = session_close + timedelta(
                seconds=settings.drain_deadline_seconds
            )
            if not continuous and now > drain_deadline:
                session_date = calendar.next_session_date(session_date)
                session_open = calendar.session_open(session_date)
                session_close = calendar.session_close(session_date)
                warmup_at = session_open - timedelta(
                    seconds=settings.controller_warmup_seconds
                )
                drain_deadline = session_close + timedelta(
                    seconds=settings.drain_deadline_seconds
                )
                if session_date > authorization.valid_through:
                    stop.wait(settings.bridge_poll_interval_seconds)
                    continue
            if not continuous:
                try:
                    with provider.transaction(APP_ROLE) as unit:
                        plan = resolve_advanced_ingress_plan_cursor(
                            unit.cursor,
                            AdvancedIngressPlanRequest(
                                args.authorization_id,
                                session_date,
                                args.universe_target,
                                args.budgets,
                                preferred_cohort_id=(
                                    args.preferred_cohort_id
                                ),
                                cohort_selection_reference=(
                                    args.cohort_selection_reference
                                ),
                                canary_start_at=args.canary_start_at,
                                canary_end_at=args.canary_end_at,
                            ),
                            runtime_catalog=catalog,
                            calendar=calendar,
                        )
                        prepare_advanced_ingress_plan_cursor(
                            unit.cursor,
                            plan,
                            checked_at=now,
                        )
                except AdvancedCohortResolutionError:
                    stop.wait(settings.bridge_poll_interval_seconds)
                    continue
            provider_deadline = advanced_ingress_provider_deadline(
                plan.authorized_start_at,
                plan.authorized_end_at,
                drain_seconds=settings.drain_deadline_seconds,
                shutdown_seconds=settings.shutdown_deadline_seconds,
            )
            if args.canary_end_at is not None:
                drain_deadline = plan.authorized_end_at
            if continuous and now >= plan.authorized_end_at:
                stop.wait(args.lifecycle_reconcile_seconds)
                continue
            if args.startup_backfill_sessions:
                own_sessions = []
                previous = session_date
                for _index in range(args.startup_backfill_sessions):
                    previous = calendar.previous_session_date(previous)
                    own_sessions.append(previous)
                with provider.transaction(APP_ROLE) as unit:
                    backfill = plan_advanced_cold_start_cursor(
                        unit.cursor,
                        plan_id=plan.plan_id,
                        sessions=tuple(sorted(own_sessions)),
                        known_by=now,
                        request_ceiling=args.startup_request_ceiling,
                        decoded_byte_ceiling=args.startup_decoded_bytes,
                        expected_cost=args.startup_expected_cost,
                    )
                    if (
                        backfill.state == "BACKFILL_PLANNED"
                        and not backfill.work
                    ):
                        transition_backfill_state_cursor(
                            unit.cursor,
                            backfill.backfill_id,
                            state="BACKFILL_COMPLETE",
                            reason_code="COVERAGE_ALREADY_COMPLETE",
                            next_action="WAIT_FOR_NEXT_XNYS_SESSION",
                            checked_at=now,
                        )
                if _backfill_delays_live(
                    backfill,
                    now=now,
                    warmup_at=warmup_at,
                ):
                    stop.wait(settings.bridge_poll_interval_seconds)
                    continue
            if now < warmup_at:
                stop.wait(
                    min(
                        (
                            args.lifecycle_reconcile_seconds
                            if continuous
                            else settings.bridge_poll_interval_seconds
                        ),
                        max(0.0, (warmup_at - now).total_seconds()),
                    )
                )
                continue
            if now < plan.authorized_start_at:
                stop.wait(
                    min(
                        (
                            args.lifecycle_reconcile_seconds
                            if continuous
                            else settings.bridge_poll_interval_seconds
                        ),
                        max(
                            0.0,
                            (plan.authorized_start_at - now).total_seconds(),
                        ),
                    )
                )
                continue
            try:
                with provider.transaction(APP_ROLE, read_only=True) as unit:
                    initial_runtime_scope = (
                        load_advanced_ingress_runtime_plan_cursor(
                            unit.cursor,
                            plan.plan_id,
                        )
                    )
            except AdvancedIngressAdmissionError as error:
                _wait_for_admissible_plan(stop, plan.plan_id, error, settings.bridge_poll_interval_seconds)
                continue
            hybrid = _HybridRepairCoordinator(
                provider,
                args,
                initial_runtime_scope,
                session_open=session_open,
                deadline=provider_deadline,
                journal_root=journal_root,
                lease_seconds=max(
                    settings.shutdown_deadline_seconds,
                    int(args.rest_repair_timeout_seconds) + 300,
                ),
                settings=settings,
            )
            while not stop.is_set():
                now = _now()
                if continuous:
                    (
                        lifecycle_lease,
                        next_lifecycle_lease_renew_at,
                    ) = _renew_lifecycle_lease_if_due(
                        provider,
                        lifecycle_lease,
                        checked_at=now,
                        next_renew_at=(
                            next_lifecycle_lease_renew_at
                        ),
                        lease_seconds=args.lifecycle_lease_seconds,
                    )
                    if (
                        next_desired_pointer_check is None
                        or now >= next_desired_pointer_check
                    ):
                        pointer = _load_current_desired_pointer(provider)
                        if pointer is None:
                            detail = (
                                "Advanced realtime desired-state pointer "
                                "is missing"
                            )
                        elif pointer != observed_desired_pointer:
                            with provider.transaction(
                                APP_ROLE,
                                read_only=True,
                            ) as unit:
                                pointer_state = (
                                    load_effective_desired_state_reconciliation_cursor(
                                        unit.cursor,
                                        session_date=pointer[1],
                                    )
                                )
                            detail = (
                                None
                                if (
                                    pointer_state is not None
                                    and pointer_state.state == "READY"
                                    and pointer_state.snapshot is not None
                                )
                                else (
                                    "Advanced realtime desired pointer "
                                    "changed without a READY immutable snapshot"
                                )
                            )
                            observed_desired_pointer = pointer
                        else:
                            detail = None
                        if detail is not None:
                            if detail != last_reconcile_error:
                                print(
                                    "Advanced Equity lifecycle waiting: "
                                    f"{detail}",
                                    file=sys.stderr,
                                )
                            last_reconcile_error = detail
                        else:
                            last_reconcile_error = None
                        next_desired_pointer_check = (
                            now
                            + timedelta(
                                seconds=args.lifecycle_reconcile_seconds
                            )
                        )
                _tick_hybrid_repair(
                    hybrid,
                    external_ingress=args.external_ingress,
                    rest_repair_requests=(
                        initial_runtime_scope.budgets.rest_repair_requests
                    ),
                    rest_repair_decoded_bytes=(
                        initial_runtime_scope.budgets
                        .rest_repair_decoded_bytes
                    ),
                )
                with provider.transaction(APP_ROLE, read_only=True) as unit:
                    controller_status = (
                        advanced_ingress_controller_status_cursor(
                            unit.cursor,
                            plan.plan_id,
                        )
                    )
                if controller_status.terminal_outcome is not None:
                    break
                if controller_status.authorization_status != "READY":
                    _record_terminal(
                        provider,
                        plan.plan_id,
                        "AUTHORIZATION_EXHAUSTED",
                        now,
                    )
                    break
                if now >= provider_deadline:
                    with provider.transaction(
                        APP_ROLE,
                        read_only=True,
                    ) as unit:
                        recovery_gate = (
                            advanced_journal_recovery_gate_cursor(
                                unit.cursor,
                                plan.plan_id,
                            )
                        )
                    if (
                        recovery_gate.registered
                        or recovery_gate.writing
                        or recovery_gate.draining
                    ):
                        if args.canary_end_at is not None and now >= drain_deadline:
                            _record_terminal(
                                provider, plan.plan_id, "FAILED_INFRASTRUCTURE", now,
                            )
                            break
                        stop.wait(
                            settings.bridge_poll_interval_seconds
                        )
                        continue
                    if recovery_gate.quarantined:
                        _record_terminal(
                            provider,
                            plan.plan_id,
                            "BLOCKED_CONFIGURATION",
                            now,
                        )
                    elif hybrid.unresolved:
                        _record_terminal(
                            provider,
                            plan.plan_id,
                            "BLOCKED_GAP",
                            now,
                        )
                    else:
                        _record_terminal(
                            provider,
                            plan.plan_id,
                            "SESSION_COMPLETE",
                            now,
                        )
                    break
                with provider.transaction(
                    APP_ROLE,
                    read_only=True,
                ) as unit:
                    recovery_gate = advanced_journal_recovery_gate_cursor(
                        unit.cursor,
                        plan.plan_id,
                    )
                if recovery_gate.quarantined:
                    _record_terminal(
                        provider,
                        plan.plan_id,
                        "BLOCKED_CONFIGURATION",
                        now,
                    )
                    break
                if _recovery_blocks_reconnect(recovery_gate):
                    if recovery_gate.quarantined:
                        _record_terminal(
                            provider,
                            plan.plan_id,
                            "BLOCKED_CONFIGURATION",
                            now,
                        )
                        break
                    stop.wait(settings.bridge_poll_interval_seconds)
                    continue
                if _connection_budget_exhausted(
                    controller_status,
                    external_ingress=args.external_ingress,
                ):
                    _record_terminal(
                        provider, plan.plan_id, "AUTHORIZATION_EXHAUSTED", now,
                    )
                    break
                try:
                    with provider.transaction(APP_ROLE, read_only=True) as unit:
                        runtime_scope = load_advanced_ingress_runtime_plan_cursor(
                            unit.cursor,
                            plan.plan_id,
                        )
                except AdvancedIngressAdmissionError as error:
                    _wait_for_admissible_plan(stop, plan.plan_id, error, settings.bridge_poll_interval_seconds)
                    continue
                if args.external_ingress:
                    stop.wait(settings.bridge_poll_interval_seconds)
                    continue
                (
                    _journal_path,
                    child_report_path,
                    runtime_path_attempt,
                ) = _allocate_runtime_paths(
                    journal_root,
                    plan_id=plan.plan_id,
                    session_date=plan.session_date,
                    connection_attempt=(
                        runtime_scope.next_connection_attempt
                    ),
                )
                (
                    return_code,
                    intentional,
                    _stdout,
                    stderr,
                ) = _run_child(
                    _child_command(
                        args,
                        plan.plan_id,
                        runtime_path_attempt=runtime_path_attempt,
                    ),
                    stop=stop,
                    deadline=provider_deadline,
                    poll_seconds=settings.ingress_poll_interval_seconds,
                    shutdown_seconds=settings.shutdown_deadline_seconds,
                    tick=hybrid.tick,
                )
                if intentional:
                    if args.canary_end_at is not None and not stop.is_set():
                        continue
                    if not stop.is_set() and _now() >= drain_deadline:
                        _record_terminal(
                            provider,
                            plan.plan_id,
                            (
                                "BLOCKED_GAP"
                                if hybrid.unresolved
                                else "SESSION_COMPLETE"
                            ),
                            _now(),
                        )
                    break
                try:
                    report = _read_child_report(child_report_path)
                except (OSError, ValueError, json.JSONDecodeError):
                    report = None
                durable = _load_child_evidence(
                    provider,
                    plan.plan_id,
                    runtime_scope.next_connection_attempt,
                )
                failure = _classify_child_result(
                    return_code=return_code,
                    intentional=intentional,
                    report=report,
                    durable=durable,
                    stderr=stderr,
                    checked_at=_now(),
                )
                if failure is None:
                    stop.wait(settings.bridge_poll_interval_seconds)
                    continue
                if (
                    failure.disposition
                    is IngressFailureDisposition.TERMINAL
                ):
                    _record_terminal(
                        provider,
                        plan.plan_id,
                        failure.terminal_outcome,
                        _now(),
                    )
                    break
                reconnect = reconnect.after_failure(
                    failure,
                    stable_live_reset_seconds=(
                        settings.stable_live_reset_seconds
                    ),
                )
                delay = full_jitter_backoff_seconds(
                    reconnect,
                    initial_seconds=(
                        settings.reconnect_initial_backoff_seconds
                    ),
                    multiplier=settings.reconnect_backoff_multiplier,
                    maximum_seconds=(
                        settings.reconnect_maximum_backoff_seconds
                    ),
                    jitter_ceiling_seconds=(
                        settings.reconnect_jitter_ceiling_seconds
                    ),
                    random_source=random_source,
                )
                if _now() + timedelta(seconds=delay) >= provider_deadline:
                    _record_terminal(
                        provider,
                        plan.plan_id,
                        "SESSION_COMPLETE",
                        _now(),
                    )
                    break
                if stop.wait(delay):
                    break
            hybrid.close()
            terminal_report = {
                "status": "IDLE",
                "plan_id": str(plan.plan_id),
                "session_date": plan.session_date.isoformat(),
                "budgets": asdict(plan.budgets),
                "catch_up_mode": args.catch_up_mode,
                "lifecycle_phase": (
                    lifecycle.phase.value if continuous else "DIAGNOSTIC"
                ),
                "catch_up_needed": (
                    lifecycle.catch_up_needed if continuous else None
                ),
                "provider_requests": hybrid.provider_requests,
                "equity_watermark": {
                    "session_open_utc": session_open.isoformat(),
                    "websocket_started_at_utc": (
                        None
                        if hybrid.stream_started_at is None
                        else hybrid.stream_started_at.isoformat()
                    ),
                    "first_missing_minute_utc": (
                        None
                        if hybrid.first_missing_minute is None
                        else hybrid.first_missing_minute.isoformat()
                    ),
                    "repaired_through_utc": (
                        None
                        if hybrid.repaired_through is None
                        else hybrid.repaired_through.isoformat()
                    ),
                },
                "hybrid_repair_pending": hybrid.unresolved,
                "hybrid_repair_blocked": hybrid.repair_blocked,
                "credentials_exposed": False,
            }
            controller_report = (
                journal_root
                / f"advanced-controller-{plan.session_date}-{plan.plan_id}.json"
            )
            if not controller_report.exists():
                write_report(controller_report, terminal_report)
            if args.debug_single_session:
                return 0
            stop.wait(
                args.lifecycle_reconcile_seconds
                if continuous
                else settings.bridge_poll_interval_seconds
            )
        return 0
    finally:
        if lifecycle_lease is not None:
            with provider.transaction(APP_ROLE) as unit:
                release_lifecycle_lease_cursor(
                    unit.cursor,
                    lifecycle_lease,
                )
        pool.closeall()


if __name__ == "__main__":
    raise SystemExit(main())
