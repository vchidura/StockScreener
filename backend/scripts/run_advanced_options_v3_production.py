#!/usr/bin/env python3
"""Prepare and operate the single-bundle Advanced Options V3 handoff."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import UUID

from dotenv import dotenv_values
from psycopg2.pool import ThreadedConnectionPool


BACKEND_DIR = Path(__file__).resolve().parent.parent
REPOSITORY_ROOT = BACKEND_DIR.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.advanced_options_control_plane import (  # noqa: E402
    advanced_options_history_binding_payload,
    build_advanced_options_equity_input_binding,
    persist_advanced_options_enrollment_cursor,
    persist_advanced_options_equity_input_binding_cursor,
)
from realtime.advanced_equity_control_plane import (  # noqa: E402
    load_advanced_equity_control_plane_plan_cursor,
)
from realtime.advanced_options_p8_docker import (  # noqa: E402
    P8_SERVICE_NAMES,
)
from realtime.advanced_options_p8_production import (  # noqa: E402
    p8_production_binding_from_payload,
)
from realtime.advanced_options_p8_runtime import (  # noqa: E402
    LegacyArtifactSessionStateAdapter,
    P8ExecutionBundleStore,
    build_p8_preopen_session_binding,
    check_p8_docker_service_health,
    run_p8_docker_service,
    validate_p8_execution_bundle,
)
from realtime.advanced_options_acquisition_runtime import (  # noqa: E402
    acquisition_binding_from_payload,
)
from realtime.advanced_options_activity_momentum_c6 import (  # noqa: E402
    activity_momentum_allocation_from_payload,
)
from realtime.advanced_options_session_state import (  # noqa: E402
    LEGACY_DIAGNOSTIC_STATE_SOURCE,
    POSTGRES_STATE_SOURCE,
    PostgresContinuousSessionStateRepository,
    select_options_session_state,
)
from realtime.advanced_options_selection_c6 import (
    C6ConnectionCapacity,
)
from realtime.advanced_options_resident_barrier import (  # noqa: E402
    advanced_options_v3_session_status_cursor,
)
from realtime.advanced_options_service import (  # noqa: E402
    AdvancedOptionsProcessKind,
)
from realtime.advanced_options_v3_authority import (  # noqa: E402
    TargetWindowAgePolicy,
    build_window_cycle_authorization,
    load_window_cycle_authorization_cursor,
    persist_session_acquisition_authorization_cursor,
    persist_window_cycle_authorization_cursor,
    session_acquisition_authorization_from_payload,
)
from realtime.advanced_options_v3_deployment import (  # noqa: E402
    ADVANCED_OPTIONS_V3_COMPOSE_PROFILE,
    validate_advanced_options_v3_runtime_identity,
)
from realtime.advanced_options_v3_history import (  # noqa: E402
    AdvancedOptionsHistoryBindingIdentityError,
    advanced_options_v3_history_binding_from_payload,
    verify_advanced_options_v3_history_binding_cursor,
)
from realtime.contracts import canonical_sha256  # noqa: E402
from realtime.database_access_v2 import (  # noqa: E402
    APP_ROLE,
    V2AccessConfig,
    V2ConnectionProvider,
)
from realtime.migrations import (  # noqa: E402
    EXPECTED_V2_DATABASE_NAME,
    validate_target_database_v2,
)
from realtime.orchestration_repository import (  # noqa: E402
    PostgresOrchestrationRepository,
    WindowSpec,
)


UTC = timezone.utc
RESIDENT_KINDS = (
    AdvancedOptionsProcessKind.INGRESS,
    AdvancedOptionsProcessKind.MARKET_STATE,
    AdvancedOptionsProcessKind.FLOW,
)
ZERO_EFFECTS = {
    "provider_rest": 0,
    "provider_websocket": 0,
    "publication": 0,
    "stored_read_changes": 0,
    "dispatch": 0,
    "delivery": 0,
    "broker": 0,
    "trading": 0,
}


def _add_database_scope(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--database", required=True)
    parser.add_argument("--confirm-database-name", required=True)


def _add_artifacts(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--bundle", type=Path, required=True)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    prepare = subparsers.add_parser("prepare")
    _add_database_scope(prepare)
    prepare.add_argument("--package-source", type=Path, required=True)
    prepare.add_argument(
        "--production-binding",
        type=Path,
        required=True,
    )
    prepare.add_argument("--live-observation", type=Path, required=True)
    prepare.add_argument("--output-directory", type=Path, required=True)
    prepare.add_argument("--execute", action="store_true")

    waiting = subparsers.add_parser("prepare-waiting")
    _add_database_scope(waiting)
    waiting.add_argument("--package-source", type=Path, required=True)
    waiting.add_argument(
        "--acquisition-binding",
        type=Path,
        required=True,
    )
    waiting.add_argument("--output-directory", type=Path, required=True)
    waiting.add_argument("--execute", action="store_true")

    activate = subparsers.add_parser("activate-session")
    _add_database_scope(activate)
    activate.add_argument("--package-source", type=Path, required=True)
    activate.add_argument(
        "--pre-session-authority",
        type=Path,
        required=True,
    )
    activate.add_argument(
        "--acquisition-binding",
        type=Path,
        required=True,
    )
    activate.add_argument(
        "--sealed-selection",
        type=Path,
        required=True,
    )
    activate.add_argument(
        "--package-path-reference",
        default="/run/advanced-options-p8/package.json",
    )
    activate.add_argument(
        "--configured-options-connection-limit",
        type=int,
        default=1,
    )
    activate.add_argument(
        "--provider-options-connection-limit",
        type=int,
        default=1,
    )
    activate.add_argument(
        "--active-options-connections",
        type=int,
        default=0,
    )
    activate.add_argument(
        "--options-quote-contract-ceiling",
        type=int,
        default=1000,
    )
    activate.add_argument(
        "--options-active-quote-contract-budget",
        type=int,
    )
    activate.add_argument(
        "--maximum-contracts-per-logical-shard",
        type=int,
        required=True,
    )
    activate.add_argument("--execute", action="store_true")

    residents = subparsers.add_parser("start-residents")
    _add_artifacts(residents)
    residents.add_argument(
        "--docker-executable",
        type=Path,
        required=True,
    )
    residents.add_argument("--execute", action="store_true")

    authorize = subparsers.add_parser("authorize-window")
    _add_database_scope(authorize)
    _add_artifacts(authorize)
    authorize.add_argument(
        "--authorization-reference",
        required=True,
    )
    authorize.add_argument(
        "--publication-authorization-reference",
        required=True,
    )
    authorize.add_argument("--window-key", required=True)
    authorize.add_argument(
        "--options-cutoff",
        type=datetime.fromisoformat,
        required=True,
    )
    authorize.add_argument(
        "--window-deadline",
        type=datetime.fromisoformat,
        required=True,
    )
    authorize.add_argument(
        "--equity-receipt-id",
        type=UUID,
        required=True,
    )
    authorize.add_argument(
        "--activity-evidence-sha256",
    )
    authorize.add_argument("--execute", action="store_true")

    window = subparsers.add_parser("run-window")
    _add_artifacts(window)
    window.add_argument(
        "--docker-executable",
        type=Path,
        required=True,
    )
    window.add_argument("--execute", action="store_true")

    status = subparsers.add_parser("status")
    _add_database_scope(status)
    _add_artifacts(status)

    export = subparsers.add_parser("export-session")
    _add_database_scope(export)
    export.add_argument("--session-date", type=date.fromisoformat)
    export.add_argument("--output-directory", type=Path, required=True)
    export.add_argument("--execute", action="store_true")

    args = parser.parse_args(argv)
    for name in (
        "package",
        "bundle",
        "package_source",
        "production_binding",
        "acquisition_binding",
        "pre_session_authority",
        "sealed_selection",
        "live_observation",
        "output_directory",
        "docker_executable",
    ):
        value = getattr(args, name, None)
        if isinstance(value, Path):
            setattr(args, name, value.resolve())
    if hasattr(args, "database"):
        validate_target_database_v2(
            args.database,
            args.confirm_database_name,
            security_mode="hardened",
        )
        if args.database != EXPECTED_V2_DATABASE_NAME:
            parser.error("V3 production targets stocks_realtime_v2")
    if (
        args.command in {"prepare", "prepare-waiting"}
        and args.output_directory.exists()
    ):
        parser.error("--output-directory must be new")
    if args.command == "activate-session" and (
        not all(
            path.is_file()
            for path in (
                args.package_source,
                args.pre_session_authority,
                args.acquisition_binding,
                args.sealed_selection,
            )
        )
        or not args.package_path_reference.strip()
    ):
        parser.error(
            "activate-session requires exact sealed input documents"
        )
    if (
        args.command in {
            "prepare",
            "prepare-waiting",
            "activate-session",
            "start-residents",
            "authorize-window",
            "run-window",
            "export-session",
        }
        and not args.execute
    ):
        parser.error(f"{args.command} requires explicit --execute")
    if args.command == "authorize-window":
        if (
            args.options_cutoff.tzinfo is None
            or args.options_cutoff.utcoffset() is None
            or args.window_deadline.tzinfo is None
            or args.window_deadline.utcoffset() is None
            or args.window_deadline <= args.options_cutoff
            or not args.window_key.strip()
        ):
            parser.error("authorize-window clocks or key are invalid")
        args.options_cutoff = args.options_cutoff.astimezone(UTC)
        args.window_deadline = args.window_deadline.astimezone(UTC)
        if (
            args.activity_evidence_sha256 is not None
            and (
                len(args.activity_evidence_sha256) != 64
                or any(
                    character not in "0123456789abcdef"
                    for character in args.activity_evidence_sha256
                )
            )
        ):
            parser.error(
                "--activity-evidence-sha256 must be a SHA-256 digest"
            )
    return args


def relayed_stop_handler(stop, active_stop, *, poll_seconds: float = 0.05, done=None):
    """G102 R90 (Nov 18 night, REALTIME_V3_WINDOW_SAFE_STOP=ON): a stop signal handler that takes no lock.

    Found on a reproduction of the window service (the real container wrapper and this entry, database stubbed): the
    wrapper ends its child with SIGTERM twice (its own handler, then its main loop), and today's handler calls
    `Event.set()`. When the second SIGTERM lands while the first handler is inside `Event.set()` (holding the
    condition's lock), the second handler blocks on that same lock in the same thread: the main thread deadlocks, the
    stop never reaches the role, which keeps running windows until Docker kills it at the end of the grace (Nov 16 14:48:
    E:14:45 started at 14:50 and was killed at 14:51:05). 5 of 27 stops of an idle service hung this way.

    The handler here only appends the signal number to a list (no lock); a daemon thread sets `stop` and the current
    session's event within `poll_seconds`, from normal thread context, for as long as the process lives (a session
    started just after the signal is stopped too). Returns (handler, thread)."""
    seen: list = []

    def handler(signum=None, _frame=None):
        seen.append(signum)

    def relay():
        while done is None or not done.is_set():
            if seen:
                stop.set()
                current = active_stop[0]
                if current is not None and not current.is_set():
                    current.set()
            time.sleep(poll_seconds)

    thread = threading.Thread(target=relay, name="advanced-options-stop-relay", daemon=True)
    thread.start()
    return handler, thread


def _docker_service_main(argv) -> int | None:
    values = list(sys.argv[1:] if argv is None else argv)
    service_mode = "--docker-service-kind" in values
    health_mode = "--docker-health-kind" in values
    if not service_mode and not health_mode:
        return None
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument(
        "--docker-service-kind",
        choices=tuple(kind.value for kind in AdvancedOptionsProcessKind),
    )
    modes.add_argument(
        "--docker-health-kind",
        choices=tuple(kind.value for kind in AdvancedOptionsProcessKind),
    )
    parser.add_argument(
        "--state-source",
        choices=(
            POSTGRES_STATE_SOURCE,
            LEGACY_DIAGNOSTIC_STATE_SOURCE,
        ),
        default=POSTGRES_STATE_SOURCE,
    )
    parser.add_argument("--package", type=Path)
    parser.add_argument("--execution-bundle", type=Path)
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument("--poll-seconds", type=float, default=2.0)
    args = parser.parse_args(values)
    if (
        args.state_source == POSTGRES_STATE_SOURCE
        and (
            args.package is not None
            or args.execution_bundle is not None
        )
    ) or (
        args.state_source == LEGACY_DIAGNOSTIC_STATE_SOURCE
        and (
            args.package is None
            or args.execution_bundle is None
        )
    ):
        parser.error("Options state source and artifacts cannot be mixed")
    if (
        args.poll_seconds <= 0
        or service_mode
        and args.state_source == POSTGRES_STATE_SOURCE
        and not args.continuous
        or args.state_source == LEGACY_DIAGNOSTIC_STATE_SOURCE
        and args.continuous
        or health_mode
        and args.continuous
    ):
        parser.error("continuous Options roles require PostgreSQL state")
    kind = AdvancedOptionsProcessKind(
        args.docker_service_kind or args.docker_health_kind
    )
    if kind in (AdvancedOptionsProcessKind.FLOW, AdvancedOptionsProcessKind.MARKET_STATE):
        # G102 R103 fast journal read: permanent on these two roles since r189 (was REALTIME_V3_JOURNAL_FAST_READ=ON
        # on exactly these services, live since Nov 20), set before any journal reader exists in the process.
        from realtime.journal import use_journal_fast_read

        use_journal_fast_read()
    if kind is AdvancedOptionsProcessKind.WINDOW:
        # G106 AL2: the O1 debit vertical is ON permanently since r189 (was REALTIME_V3_O1_DEBIT_VERTICAL=ON).
        from realtime.advanced_options_o1_debit_vertical import o1_debit_vertical_policy

        # G106 AL2 follow-up (Nov 19): likewise REALTIME_V3_O1DV_MARK_TOLERANCE (OFF / RECORD).
        from realtime.advanced_options_o1dv_mark_tolerance import o1dv_mark_tolerance_mode

        o1dv_mark_tolerance_mode()
        # G102 R87: the O1 liquidity floor is ON permanently since r189 (was REALTIME_V3_O1_LIQUIDITY_FLOOR=ON); the
        # thresholds of both liquidity rules from the environment (REALTIME_V3_O1_LIQUIDITY_FLOOR_MIN_*,
        # REALTIME_V3_O1_DEBIT_VERTICAL_LEG_MIN_*): a value that is not a non-negative integer stops the service here.
        # Read once per process: the windows of this process use these values.
        from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy

        o1_liquidity_floor_policy()
        o1_debit_vertical_policy()
        # G106 AL5: OS participation and the OS refill are ON permanently since r189 (were
        # REALTIME_V3_OS_PARTICIPATION=ON / REALTIME_V3_OS_REFILL=ON); the participation thresholds are read here.
        from realtime.advanced_options_os_participation import os_participation_policy

        os_participation_policy()
        # G106 FU3 (Nov 19): REALTIME_V3_OS_STOCK_ARM (OFF / RECORD), the OS stock-only arm's record.
        from realtime.advanced_options_os_stock_arm import os_stock_arm_mode

        os_stock_arm_mode()
        # G106 DQ1 (Nov 21): REALTIME_V3_OS_SETUP_REVALIDATION (OFF / RECORD / ON): an invalid value stops the window
        # service here (never silently OFF); one OS_SETUP_REVALIDATION_SETTING line names the mode and policy.
        from realtime.advanced_options_os_setup_revalidation import (
            log_os_setup_revalidation_setting,
            os_setup_revalidation_mode,
        )

        log_os_setup_revalidation_setting(os_setup_revalidation_mode())
        # G106 DQ2 / DQ3 (Nov 21): REALTIME_V3_OS_EXPRESSION_CATALOG (OFF / RECORD): an invalid value stops the window
        # service here; one OS_EXPRESSION_CATALOG_SETTING line names the mode, policies and read bounds.
        from realtime.advanced_options_os_expression_record import (
            log_os_expression_catalog_setting,
            os_expression_catalog_mode,
        )

        log_os_expression_catalog_setting(os_expression_catalog_mode())
        # G106 AL6 / AL7: the O1 zero-DTE gate is ON permanently since r189 (was REALTIME_V3_O1_ZERO_DTE=ON);
        # REALTIME_V3_O1_AGGRESSOR_SIDE (OFF / RECORD / ON) and the thresholds (REALTIME_V3_O1_MIN_DTE,
        # REALTIME_V3_O1_AGGRESSOR_MIN_DOMINANCE_PCT / _MIN_SIDE_PREMIUM).
        from realtime.advanced_options_o1_gates import (
            o1_aggressor_side_mode,
            o1_aggressor_side_policy,
            o1_min_dte_policy,
        )

        o1_min_dte_policy()
        o1_aggressor_side_mode()
        o1_aggressor_side_policy()
        # G106 O1 episodes (Nov 19): REALTIME_V3_O1_EPISODES (OFF / RECORD / ON) and its thresholds
        # (REALTIME_V3_O1_EPISODES_MIN_GAP_MINUTES / _PREMIUM_MULTIPLE_PCT / _MAX_ALERTS / _INVALIDATION_BP).
        from realtime.advanced_options_o1_episodes import o1_episode_policy, o1_episodes_mode

        o1_episodes_mode()
        o1_episode_policy()
        # G106 O1 identity split (Nov 19): REALTIME_V3_O1_IDENTITY (OFF / RECORD; ON is not built and refused).
        from realtime.advanced_options_o1_identity import o1_identity_mode

        o1_identity_mode()
        # G106 OP3 (Nov 20): REALTIME_V3_O1_PRINT_QUALITY (OFF / RECORD / ON; ON since Nov 21, image r158).
        from realtime.advanced_options_o1_print_quality import o1_print_quality_mode

        o1_print_quality_mode()
        # G106 13.7 direction gate (Nov 20): REALTIME_V3_O1_DIRECTION_GATE (OFF / RECORD / ON).
        from realtime.advanced_options_o1_direction_gate import o1_direction_gate_mode

        o1_direction_gate_mode()
        # G106 SP7 / O1 review F1 (Nov 21): REALTIME_V3_O1_ACTIVITY_OBSERVATION (OFF / RECORD / ON).
        from realtime.advanced_options_o1_activity_observation import o1_activity_observation_mode

        o1_activity_observation_mode()
        # G106 SP4a (Nov 22): REALTIME_V3_OS_ALERT_FOLLOW (OFF / RECORD / ON), the follow-up status of OS alerts.
        from realtime.advanced_options_os_alert_follow import os_alert_follow_mode

        os_alert_follow_mode()
        # G106 F0DTE management (Nov 23): REALTIME_V3_F0DTE_MANAGEMENT (OFF / RECORD / ON), the management status of F0DTE
        # alerts from the window's cutoff marks: an invalid value stops the window service here; RECORD / ON load the
        # rule's modules here.
        from realtime.advanced_options_f0dte_management import prepare_f0dte_management

        prepare_f0dte_management()
        # G106 item 5 (Nov 23): REALTIME_V3_ALERT_LEG_MARKET_DATA (OFF / ON), the day volume and open interest of each
        # alert leg from the window's contract facts: an invalid value stops the window service here.
        from realtime.advanced_options_alert_leg_market_data import prepare_alert_leg_market_data

        prepare_alert_leg_market_data()
        # G106 O1 tuning (Nov 18): REALTIME_V3_O1_AGGRESSOR_POLICY (STRICT / CONTRADICTION_ONLY) is read by
        # o1_aggressor_side_policy() above; REALTIME_V3_OPTIONS_ALERT_CONTEXT (OFF / RECORD), RECORD loads the page's
        # exposure modules here.
        from realtime.advanced_options_alert_context import prepare_options_alert_context

        prepare_options_alert_context()
        # G106 FU4 (Nov 19): REALTIME_V3_PKG_HORIZON (OFF / RECORD): an invalid value stops the window service here;
        # RECORD reads and hashes its policy file here.
        from realtime.advanced_options_pkg_horizon import prepare_pkg_horizon

        prepare_pkg_horizon()
        # --- G106 D5 F0DTE BEGIN: the F0DTE lane is ON permanently since r189 (was REALTIME_V3_F0DTE=ON); its integer
        # thresholds (REALTIME_V3_F0DTE_*): an invalid value stops the window service here.
        from realtime.advanced_options_f0dte import f0dte_policy

        f0dte_policy()
        # --- G106 D5 F0DTE END
        # --- G106 G-SQUEEZE (Nov 23): REALTIME_V3_GSQUEEZE (OFF / RECORD; ON is refused): an invalid value stops the
        # window service here (never silently OFF); RECORD loads the lane's modules here and the service logs one
        # GSQUEEZE_SETTING line (not the health check).
        from realtime.advanced_options_gsqueeze import log_gsqueeze_setting, prepare_gsqueeze

        gsqueeze = prepare_gsqueeze()
        if service_mode:
            log_gsqueeze_setting(gsqueeze)
        # --- end G106 G-SQUEEZE
        # --- G106 F-SWEEP (D3) / F-BLOCK (D4) (Nov 23): REALTIME_V3_SWEEP_CLUSTER (OFF / RECORD; ON is refused): an
        # invalid value stops the window service here (never silently OFF); RECORD loads the lane's modules here and
        # the service logs one SWEEP_CLUSTER_SETTING line (not the health check).
        from realtime.advanced_options_sweep_cluster import log_sweep_cluster_setting, prepare_sweep_cluster

        sweep_cluster = prepare_sweep_cluster()
        if service_mode:
            log_sweep_cluster_setting(sweep_cluster)
        # --- end G106 F-SWEEP / F-BLOCK
        # --- G106 FU1 (Nov 19): REALTIME_V3_LANE_FUNNEL (OFF / RECORD): an invalid value stops the window service here.
        from realtime.advanced_options_lane_funnel import lane_funnel_mode

        lane_funnel_mode()
        # --- end G106 FU1
        # --- Nov 18 night (stream W): REALTIME_V3_VTERM (G106 D11, OFF / RECORD), REALTIME_V3_OS_DEBIT_VERTICAL (G106
        # D7, OFF / RECORD): an invalid value stops the window service here. The window input snapshot (G102 R93) and
        # the safe stop (G102 R90) are permanent since r189 (were REALTIME_V3_WINDOW_INPUT_SNAPSHOT /
        # REALTIME_V3_WINDOW_SAFE_STOP=ON).
        from realtime.advanced_options_os_debit_vertical import os_debit_vertical_mode
        from realtime.advanced_options_vterm import prepare_vterm

        prepare_vterm()
        os_debit_vertical_mode()
        # --- end Nov 18 night
        # --- G106 DIRECTIONAL_DEBIT_SPREAD (Nov 23): REALTIME_V3_OS_CHAIN_VERTICAL (OFF / RECORD; ON is refused): an
        # invalid value stops the window service here; RECORD logs one OS_CHAIN_VERTICAL_SETTING line (service mode).
        from realtime.advanced_options_os_chain_vertical import (
            log_os_chain_vertical_setting,
            prepare_os_chain_vertical,
        )

        os_chain_vertical = prepare_os_chain_vertical()
        if service_mode:
            log_os_chain_vertical_setting(os_chain_vertical)
        # --- end G106 DIRECTIONAL_DEBIT_SPREAD
        # --- G106 A2 (Nov 25): REALTIME_V3_OS_HORIZON_EXPRESSION (OFF / RECORD; ON is refused): an invalid value stops
        # the window service here; RECORD logs one OS_HORIZON_EXPRESSION_SETTING line (service mode).
        from realtime.advanced_options_os_horizon_expression import (
            log_os_horizon_expression_setting,
            prepare_os_horizon_expression,
        )

        os_horizon_expression = prepare_os_horizon_expression()
        if service_mode:
            log_os_horizon_expression_setting(os_horizon_expression)
        # --- end G106 A2
        # --- G106 RB5 (Nov 25): REALTIME_V3_OS_ACTIVITY_INPUT (OFF / RECORD / ON): an invalid value stops the window
        # service here; RECORD / ON log one OS_ACTIVITY_INPUT_SETTING line (service mode).
        from realtime.advanced_options_activity_input import (
            log_os_activity_input_setting,
            os_activity_input_mode,
        )

        os_activity_input = os_activity_input_mode()
        if service_mode:
            log_os_activity_input_setting(os_activity_input)
        # --- end G106 RB5
        # --- G106 RB5b (Nov 25): REALTIME_V3_O1_O3_ACTIVITY_SHADOW (OFF / RECORD; ON is refused: not built): an invalid
        # value stops the window service here; RECORD logs one O1_O3_ACTIVITY_SHADOW_SETTING line (service mode).
        from realtime.advanced_options_o1_o3_activity_shadow import (
            log_o1_o3_activity_shadow_setting,
            prepare_o1_o3_activity_shadow,
        )

        o1_o3_activity_shadow = prepare_o1_o3_activity_shadow()
        if service_mode:
            log_o1_o3_activity_shadow_setting(o1_o3_activity_shadow)
        # --- end G106 RB5b
        # --- G106 DQ5 (Nov 21): REALTIME_V3_O3_GEOMETRY (OFF / RECORD): an invalid value stops the window service here
        # (never silently OFF); one O3_GEOMETRY_SETTING line names the mode and policy.
        from realtime.advanced_options_o3_geometry import log_o3_geometry_setting, o3_geometry_mode

        log_o3_geometry_setting(o3_geometry_mode())
        # --- end G106 DQ5
        # --- G106 X5 (Nov 26): REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES (OFF / RECORD; ON is refused: not built). An
        # invalid value, a broken policy file, RB5 off, or (the service itself, not its health probe) no provider key
        # stops the window service here; RECORD logs one OPTIONS_REST_CUTOFF_QUOTES_SETTING line (service mode).
        from realtime.options_rest_cutoff_quotes import (
            log_rest_cutoff_quotes_setting,
            prepare_rest_cutoff_quotes,
        )

        rest_cutoff_quotes = prepare_rest_cutoff_quotes(require_provider_key=service_mode)
        if service_mode:
            log_rest_cutoff_quotes_setting(rest_cutoff_quotes)
        # --- end G106 X5
        # --- G102 R109 (Nov 21): REALTIME_V3_SLIM_REJECTED_EVIDENCE (OFF / ON): an invalid value stops the window
        # service here (never silently OFF).
        from realtime.advanced_options_slim_evidence import slim_rejected_evidence_enabled

        slim_rejected_evidence_enabled()
        # --- end G102 R109
        # --- G102 R112 (Nov 20): REALTIME_V3_EQUITY_HISTORY_BY_INSTRUMENT (OFF / ON): an invalid value stops the window
        # service here (never silently OFF).
        from realtime.equity_history import equity_history_by_instrument

        equity_history_by_instrument()
        # --- end G102 R112
        # --- G102 R105 / R106 (Nov 21): REALTIME_V3_EXCLUDED_AT_BARRIER (OFF / RECORD / ON) and
        # REALTIME_V3_ONE_NAME_BLOCK_RECORD (OFF / RECORD): an invalid value stops the window service here (never
        # silently OFF).
        from realtime.advanced_options_excluded_at_barrier import excluded_at_barrier_mode
        from realtime.advanced_options_one_name_block import one_name_block_record_mode

        excluded_at_barrier_mode()
        one_name_block_record_mode()
        # --- end G102 R105 / R106
        # --- G102 R106 degrade (Nov 22): REALTIME_V3_UNDERLYING_DEGRADE (OFF / RECORD / ON): an invalid value stops the
        # window service here (never silently OFF).
        from realtime.advanced_options_underlying_degrade import underlying_degrade_mode

        underlying_degrade_mode()
        # --- end G102 R106 degrade
        # --- Nov 25: REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD (OFF / RECORD): an invalid value stops the window service
        # here (never silently OFF).
        from realtime.advanced_options_underlying_alignment import underlying_alignment_record_mode

        underlying_alignment_record_mode()
        # --- end Nov 25 alignment record
    if kind in (AdvancedOptionsProcessKind.MARKET_STATE, AdvancedOptionsProcessKind.FLOW):
        # G102 R102 follow-up (Nov 19 night): REALTIME_V3_RESIDENT_HOLD_RECORD (OFF / RECORD) on the market-state and
        # flow roles: an invalid value stops the role service here (never silently OFF).
        from realtime.advanced_options_hold_record import resident_hold_record_mode

        resident_hold_record_mode()
        # --- G102 R67 follow-up (Nov 21, OP5 companion): REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME (OFF / ON) on the
        # market-state and flow roles: an invalid value stops the role service here (never silently OFF); the service
        # writes one CONSUMER_START_FROM_FIRST_FRAME_SETTING line with the mode (not the health check).
        from realtime.options_late_start import (
            consumer_start_from_first_frame_mode,
            log_consumer_start_from_first_frame_setting,
        )

        first_frame_mode = consumer_start_from_first_frame_mode()
        if service_mode:
            log_consumer_start_from_first_frame_setting(first_frame_mode, kind.value)
        # --- end G102 R67 follow-up
    # --- G102 R102 (Nov 21): REALTIME_V3_JOURNAL_BARRIER_SNAPSHOT (OFF / ON), read by every journal reader the role
    # builds (offsets_at: one read snapshot, final barriers kept): an invalid value stops the role service here (never
    # silently OFF); a set key logs one JOURNAL_BARRIER_SNAPSHOT_SETTING line when the service starts.
    from realtime.journal import announce_journal_barrier_snapshot, journal_barrier_snapshot_mode

    if service_mode:
        announce_journal_barrier_snapshot(kind.value)
    else:
        journal_barrier_snapshot_mode()
    # --- end G102 R102
    provider = None
    pool = None
    if args.state_source == POSTGRES_STATE_SOURCE:
        provider, pool = _provider()
    try:
        if service_mode:
            if args.continuous:
                stop = threading.Event()
                active_stop = [None]

                def request_stop(*_unused):
                    stop.set()
                    if active_stop[0] is not None:
                        active_stop[0].set()

                # G102 R90 (Nov 18 night) safe stop, permanent on the window since r189 (was
                # REALTIME_V3_WINDOW_SAFE_STOP=ON there): the handler only records the signal and a relay thread sets
                # the events (see relayed_stop_handler). The other roles keep the plain handler.
                signal_handler = request_stop
                if kind is AdvancedOptionsProcessKind.WINDOW:
                    signal_handler, _relay = relayed_stop_handler(stop, active_stop)
                signal.signal(signal.SIGINT, signal_handler)
                signal.signal(signal.SIGTERM, signal_handler)
                while not stop.is_set():
                    session_stop = threading.Event()
                    active_stop[0] = session_stop
                    state = select_options_session_state(
                        environment=os.environ,
                        provider=provider,
                        checked_at=datetime.now(UTC),
                        state_source=args.state_source,
                    )
                    try:
                        run_p8_docker_service(
                            kind,
                            None,
                            None,
                            session_state=state,
                            stop_event=session_stop,
                        )
                    except RuntimeError as error:
                        if (
                            str(error)
                            != "current PostgreSQL Options session "
                            "state is unavailable"
                        ):
                            raise
                        print(json.dumps({
                            "status": "READY_WAITING_FOR_SESSION",
                            "kind": kind.value,
                            "provider_effects": 0,
                        }, sort_keys=True), flush=True)
                    finally:
                        active_stop[0] = None
                    if not stop.is_set():
                        stop.wait(args.poll_seconds)
                return 0
            state = select_options_session_state(
                environment=os.environ,
                package_path=args.package.resolve(),
                bundle_path=args.execution_bundle.resolve(),
                state_source=args.state_source,
            )
            return run_p8_docker_service(
                kind,
                args.package,
                args.execution_bundle,
                session_state=state,
            )
        state = select_options_session_state(
            environment=os.environ,
            provider=provider,
            package_path=(
                args.package.resolve()
                if args.package is not None
                else None
            ),
            bundle_path=(
                args.execution_bundle.resolve()
                if args.execution_bundle is not None
                else None
            ),
            checked_at=datetime.now(UTC),
            state_source=args.state_source,
        )
        if args.state_source == POSTGRES_STATE_SOURCE:
            try:
                state.load_execution_bundle(
                    expected_kind=kind,
                    checked_at=datetime.now(UTC),
                )
            except RuntimeError as error:
                if (
                    str(error)
                    != "current PostgreSQL Options session "
                    "state is unavailable"
                ):
                    raise
                print(json.dumps({
                    "status": "READY_WAITING_FOR_SESSION",
                    "kind": kind.value,
                    "provider_effects": 0,
                }, sort_keys=True))
                return 0
        health = check_p8_docker_service_health(
            kind,
            args.package,
            args.execution_bundle,
            session_state=state,
        )
        print(json.dumps(health, indent=2, sort_keys=True))
        return 0
    finally:
        if pool is not None:
            pool.closeall()


def _load(path: Path) -> dict[str, object]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} must contain an object")
    return value


def _provider():
    values = dotenv_values(BACKEND_DIR / ".env")
    dsn = str(
        os.getenv("REALTIME_V2_APP_DSN")
        or values.get("REALTIME_V2_APP_DSN")
        or ""
    ).strip()
    if not dsn:
        raise RuntimeError("REALTIME_V2_APP_DSN is required")
    pool = ThreadedConnectionPool(
        1,
        4,
        dsn=dsn,
        options="-c timezone=UTC",
    )
    qualification = (
        os.environ.get("REALTIME_V3_VALIDATION_MODE")
        == "DEVELOPMENT_DIAGNOSTIC"
        and os.environ.get(
            "REALTIME_V3_PROVIDER_FREE_QUALIFICATION"
        )
        == "ENABLED"
    )
    role_prefix = (
        os.environ.get("REALTIME_V2_ROLE_PREFIX", "").strip()
        if qualification
        else EXPECTED_V2_DATABASE_NAME
    )
    if not role_prefix:
        raise RuntimeError("V3 qualification role prefix is unavailable")
    provider = V2ConnectionProvider(
        {APP_ROLE: pool},
        V2AccessConfig(
            security_mode="hardened",
            role_prefix=role_prefix,
            statement_timeout_ms=300_000,
            allow_disposable=qualification,
        ),
    )
    provider.verify()
    return provider, pool


def _write_json(path: Path, value: object) -> None:
    encoded = (
        json.dumps(value, indent=2, sort_keys=True, default=str) + "\n"
    ).encode("utf-8")
    with path.open("xb") as stream:
        stream.write(encoded)
        stream.flush()
        os.fsync(stream.fileno())


def _report(value: dict[str, object]) -> dict[str, object]:
    report = dict(value)
    report["semantic_sha256"] = canonical_sha256(report)
    return report


def _validate_pre_session_identity(package, binding, session) -> None:
    control = binding.enrollment.control_plane
    admitted_contracts = package.get("v3_admitted_contracts")
    pre_session = package.get("v3_pre_session_authority")
    selected_contracts = sorted(
        row.contract_ticker
        for row in binding.enrollment.activity_selection.contracts
    )
    history_package = package.get("v3_history_binding")
    history_payload = (
        history_package.get("binding")
        if isinstance(history_package, dict)
        else None
    )
    history_evidence = (
        history_package.get("evidence")
        if isinstance(history_package, dict)
        else None
    )
    if (
        not isinstance(history_payload, dict)
        or not isinstance(history_evidence, dict)
        or advanced_options_history_binding_payload(binding.history)
        != history_payload
        or binding.history.evidence_sha256
        != history_evidence.get("evidence_sha256")
        or binding.history.source_cohort_id
        == binding.enrollment.equity_plan.cohort_id
    ):
        raise AdvancedOptionsHistoryBindingIdentityError(
            "V3 H binding package identity is absent or divergent"
        )
    if (
        session.cohort_id != control.cohort_id
        or session.journal_generation
        != control.source_flow.journal_generation
        or session.slot_set_member_sha256
        != control.slot_set.member_sha256
        or not isinstance(pre_session, dict)
        or set(pre_session) != {
            "semantic_sha256",
            "file_sha256",
            "admission_sha256",
            "source_capture_semantic_sha256",
        }
        or any(
            not isinstance(pre_session.get(name), str)
            or len(pre_session[name]) != 64
            or any(
                character not in "0123456789abcdef"
                for character in pre_session[name]
            )
            for name in pre_session
        )
        or pre_session.get("admission_sha256")
        != session.admission_sha256
        or not isinstance(admitted_contracts, list)
        or sorted(str(value) for value in admitted_contracts)
        != selected_contracts
        or len(binding.enrollment.activity_selection.contracts)
        != len(selected_contracts)
        or control.slot_set.contract_count != len(selected_contracts)
    ):
        raise ValueError("V3 pre-open acquisition identity changed")


def _prepare(args) -> dict[str, object]:
    package = LegacyArtifactSessionStateAdapter(
        package_path=args.package_source,
        json_loader=_load,
    ).load_package()
    production = _load(args.production_binding)
    observation = _load(args.live_observation)
    binding = p8_production_binding_from_payload(production)
    authorities = package.get("v3_authorities")
    if (
        not isinstance(authorities, dict)
        or set(authorities) != {"session_acquisition"}
    ):
        raise ValueError(
            "V3 session package must contain only session acquisition authority"
        )
    session = session_acquisition_authorization_from_payload(
        authorities["session_acquisition"]
    )
    _validate_pre_session_identity(package, binding, session)
    control = binding.enrollment.control_plane
    provider, pool = _provider()
    try:
        with provider.transaction(APP_ROLE) as unit:
            verified_history = (
                verify_advanced_options_v3_history_binding_cursor(
                    unit.cursor,
                    binding=binding.history,
                    evidence=package["v3_history_binding"][
                        "evidence"
                    ],
                )
            )
            persist_advanced_options_enrollment_cursor(
                unit.cursor,
                binding.enrollment,
                history_binding=binding.history,
            )
            persist_session_acquisition_authorization_cursor(
                unit.cursor,
                session,
            )
            unit.cursor.execute(
                "SELECT count(*) FROM "
                "rt.advanced_options_window_cycle_authorizations "
                "WHERE session_authorization_id=%s",
                (str(session.authorization_id),),
            )
            if unit.cursor.fetchone()[0] != 0:
                raise ValueError(
                    "V3 prepare refuses a prewritten cycle authority"
                )
    finally:
        pool.closeall()
    args.output_directory.mkdir()
    package_path = args.output_directory / "PACKAGE.json"
    bundle_path = args.output_directory / "SESSION-BUNDLE.json"
    with package_path.open("xb") as stream:
        stream.write(args.package_source.read_bytes())
    store = P8ExecutionBundleStore(
        bundle_path,
        package=package,
        package_path=package_path,
        repository_root=REPOSITORY_ROOT,
    )
    bundle = store.write(
        observation,
        binding,
        written_at=datetime.now(UTC),
        production_binding=production,
    )
    validate_advanced_options_v3_runtime_identity(package, bundle)
    report = _report({
        "contract": "advanced-options-v3-production-prepare-v1",
        "status": "PREPARED",
        "package_sha256": package["package_sha256"],
        "bundle_sha256": bundle["bundle_sha256"],
        "enrollment_id": str(binding.enrollment.enrollment_id),
        "enrollment_sha256": binding.enrollment.enrollment_sha256,
        "cohort_id": str(control.cohort_id),
        "window_id": str(binding.window_id),
        "journal_generation": str(
            control.source_flow.journal_generation
        ),
        "history_binding": {
            "binding_sha256": (
                verified_history.binding.binding_sha256
            ),
            "evidence_sha256": (
                verified_history.binding.evidence_sha256
            ),
            "source_cohort_id": str(
                verified_history.binding.source_cohort_id
            ),
            "source_manifest_sha256": (
                verified_history.binding.source_manifest_sha256
            ),
            "source_manifest_member_sha256": (
                verified_history.evidence["source_manifest"][
                    "member_sha256"
                ]
            ),
            "known_at_utc": verified_history.evidence[
                "known_at_utc"
            ],
            "adjusted_daily_sessions": (
                verified_history.evidence["coverage"][
                    "session_count"
                ]
            ),
            "raw_daily_sessions": (
                verified_history.evidence["coverage"][
                    "raw_daily_sessions_required"
                ]
            ),
            "symbol_members": (
                verified_history.evidence["coverage"]["symbols"]
            ),
            "persisted": True,
        },
        "session_authorization_id": str(session.authorization_id),
        "window_cycle": "NOT_PREPARED",
        "stored_reads": "NOT_AUTHORIZED",
        "effects": dict(ZERO_EFFECTS),
    })
    _write_json(args.output_directory / "PREPARE-REPORT.json", report)
    return report


def _compose(args, kinds) -> dict[str, object]:
    state = LegacyArtifactSessionStateAdapter(
        package_path=args.package,
        bundle_path=args.bundle,
        json_loader=_load,
        bundle_validator=validate_p8_execution_bundle,
    )
    package = state.load_package()
    bundle = state.load_execution_bundle()
    validate_advanced_options_v3_runtime_identity(package, bundle)
    services = [P8_SERVICE_NAMES[kind] for kind in kinds]
    command = (
        str(args.docker_executable),
        "compose",
        "--file",
        str(REPOSITORY_ROOT / "docker-compose.realtime-v2.yml"),
        "--profile",
        ADVANCED_OPTIONS_V3_COMPOSE_PROFILE,
        "up",
        "--detach",
        "--no-build",
        "--wait",
        *services,
    )
    completed = subprocess.run(
        command,
        cwd=REPOSITORY_ROOT,
        env={
            **os.environ,
            "REALTIME_V2_P8_PACKAGE_PATH": str(args.package),
            "REALTIME_V2_P8_BUNDLE_PATH": str(args.bundle),
        },
        check=False,
        timeout=120,
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"V3 Compose start failed with {completed.returncode}"
        )
    return _report({
        "contract": "advanced-options-v3-production-compose-v1",
        "status": "STARTED",
        "package_sha256": package["package_sha256"],
        "bundle_sha256": bundle["bundle_sha256"],
        "roles": [kind.value for kind in kinds],
        "command_sha256": hashlib.sha256(
            "\0".join(command).encode("utf-8")
        ).hexdigest(),
        "stored_reads": "NOT_AUTHORIZED",
        "effects": dict(ZERO_EFFECTS),
    })


def _activate_session(args) -> dict[str, object]:
    package = _load(args.package_source)
    pre_session_authority = _load(args.pre_session_authority)
    acquisition = acquisition_binding_from_payload(
        _load(args.acquisition_binding)
    )
    sealed_selection = _load(args.sealed_selection)
    allocation_value = sealed_selection.get(
        "activity_momentum_allocation"
    )
    allocation = (
        None
        if allocation_value is None
        else activity_momentum_allocation_from_payload(
            allocation_value
        )
    )
    effective_active_budget = (
        900
        if allocation is None
        and args.options_active_quote_contract_budget is None
        else (
            allocation.active_contract_budget
            if allocation is not None
            else args.options_active_quote_contract_budget
        )
    )
    if effective_active_budget is None:
        raise ValueError(
            "Options active quote contract budget is unavailable"
        )
    if (
        allocation is not None
        and (
            args.options_quote_contract_ceiling
            != allocation.quote_contract_ceiling
            or (
                args.options_active_quote_contract_budget is not None
                and args.options_active_quote_contract_budget
                != allocation.active_contract_budget
            )
        )
    ):
        raise ValueError(
            "activation capacity diverges from frozen allocation"
        )
    provider, pool = _provider()
    try:
        repository = PostgresContinuousSessionStateRepository(
            provider,
            session_date=acquisition.authority.session_date,
        )
        session_binding = repository.activate_session_from_documents(
            package=package,
            pre_session_authority=pre_session_authority,
            acquisition_binding=acquisition,
            sealed_selection=sealed_selection,
            written_at=acquisition.authority.prepared_at,
            selection_capacity=C6ConnectionCapacity(
                account_alias="MASSIVE_ADVANCED",
                provider_cluster="OPTIONS",
                configured_cluster_connection_limit=(
                    args.configured_options_connection_limit
                ),
                provider_cluster_connection_limit=(
                    args.provider_options_connection_limit
                ),
                active_cluster_connections=(
                    args.active_options_connections
                ),
                proposed_physical_connections=1,
                quote_contract_ceiling=(
                    args.options_quote_contract_ceiling
                ),
                active_quote_contract_budget=(
                    effective_active_budget
                ),
                quote_slot_reserve=(
                    args.options_quote_contract_ceiling
                    - effective_active_budget
                ),
                maximum_contracts_per_logical_shard=(
                    args.maximum_contracts_per_logical_shard
                ),
            ),
            package_path_reference=args.package_path_reference,
        )
        bundle = repository.load_execution_bundle()
        selection_plan = repository.load_c6_selection_plan()
    finally:
        pool.closeall()
    return _report({
        "contract": (
            "advanced-options-v3-postgres-session-activation-v1"
        ),
        "status": "ACTIVATED",
        "session_date": acquisition.authority.session_date,
        "package_sha256": package["package_sha256"],
        "bundle_sha256": bundle["bundle_sha256"],
        "acquisition_binding_sha256": (
            acquisition.binding_sha256
        ),
        "session_binding_sha256": (
            session_binding.binding_sha256
        ),
        "state_source": POSTGRES_STATE_SOURCE,
        "selection_generation_sha256": (
            None
            if selection_plan is None
            else selection_plan.generation_sha256
        ),
        "selection_underlying_count": (
            0
            if selection_plan is None
            else len(selection_plan.broad_underlyings)
        ),
        "selection_shard_count": (
            0
            if selection_plan is None
            else len(selection_plan.shards)
        ),
        "provider_effects": 0,
        "publication_effects": 0,
        "delivery_effects": 0,
        "broker_effects": 0,
        "trading_effects": 0,
    })


def _prepare_waiting(args) -> dict[str, object]:
    state = LegacyArtifactSessionStateAdapter(
        package_path=args.package_source,
        acquisition_binding_path=args.acquisition_binding,
        json_loader=_load,
        acquisition_parser=acquisition_binding_from_payload,
    )
    package = state.load_package()
    acquisition = state.load_acquisition_binding()
    authorities = package.get("v3_authorities")
    session_payload = (
        authorities.get("session_acquisition")
        if isinstance(authorities, dict)
        else None
    )
    session = session_acquisition_authorization_from_payload(
        session_payload
    )
    history_value = package.get("v3_history_binding")
    if (
        acquisition.authority != session
        or acquisition.authority.cohort_id
        != UUID(str(package["cohort"]["cohort_id"]))
        or acquisition.contract_tickers
        != tuple(sorted(package.get("v3_admitted_contracts") or ()))
        or not isinstance(history_value, dict)
    ):
        raise ValueError("V3 waiting preparation identity changed")
    history = advanced_options_v3_history_binding_from_payload(
        history_value.get("binding")
    )
    session_binding = build_p8_preopen_session_binding(
        package=package,
        acquisition_binding=acquisition,
    )
    provider, pool = _provider()
    try:
        with provider.transaction(APP_ROLE) as unit:
            verified_history = (
                verify_advanced_options_v3_history_binding_cursor(
                    unit.cursor,
                    binding=history,
                    evidence=history_value.get("evidence"),
                )
            )
            persist_session_acquisition_authorization_cursor(
                unit.cursor,
                session,
            )
            orchestration = package["orchestration"]
            unit.cursor.execute(
                "INSERT INTO rt.service_plans ("
                "plan_id,cohort_id,session_date,stage_catalog_version,"
                "enabled_stages,config_sha256,deadline,scope_reference"
                ") VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (plan_id) DO NOTHING",
                (
                    str(session_binding.plan_id),
                    str(session_binding.cohort_id),
                    session.session_date,
                    orchestration["catalog_version"],
                    list(orchestration["stage_order"]),
                    session_binding.binding_sha256,
                    session_binding.decision_stop,
                    (
                        "advanced-options-v3-waiting:"
                        f"{session_binding.binding_id}"
                    ),
                ),
            )
            unit.cursor.execute(
                "SELECT cohort_id::text,session_date,"
                "stage_catalog_version,enabled_stages,config_sha256,"
                "deadline,scope_reference FROM rt.service_plans "
                "WHERE plan_id=%s",
                (str(session_binding.plan_id),),
            )
            if unit.cursor.fetchone() != (
                str(session_binding.cohort_id),
                session.session_date,
                orchestration["catalog_version"],
                list(orchestration["stage_order"]),
                session_binding.binding_sha256,
                session_binding.decision_stop,
                (
                    "advanced-options-v3-waiting:"
                    f"{session_binding.binding_id}"
                ),
            ):
                raise ValueError(
                    "V3 waiting service plan identity changed"
                )
            unit.cursor.execute(
                "SELECT count(*) FROM "
                "rt.advanced_options_window_cycle_authorizations "
                "WHERE session_authorization_id=%s",
                (str(session.authorization_id),),
            )
            if unit.cursor.fetchone()[0] != 0:
                raise ValueError(
                    "V3 waiting prepare refuses a prewritten cycle authority"
                )
    finally:
        pool.closeall()
    args.output_directory.mkdir()
    package_path = args.output_directory / "PACKAGE.json"
    bundle_path = args.output_directory / "SESSION-BUNDLE.json"
    with package_path.open("xb") as stream:
        stream.write(args.package_source.read_bytes())
    store = P8ExecutionBundleStore(
        bundle_path,
        package=package,
        package_path=package_path,
        repository_root=REPOSITORY_ROOT,
    )
    bundle = store.write_waiting(
        acquisition,
        written_at=datetime.now(UTC),
    )
    validate_advanced_options_v3_runtime_identity(package, bundle)
    report = _report({
        "contract": "advanced-options-v3-waiting-prepare-v1",
        "status": "READY_WAITING_FOR_E",
        "package_sha256": package["package_sha256"],
        "bundle_sha256": bundle["bundle_sha256"],
        "session_binding_sha256": (
            bundle["session_binding"]["binding_sha256"]
        ),
        "acquisition_binding_sha256": (
            acquisition.binding_sha256
        ),
        "cohort_id": str(session.cohort_id),
        "journal_generation": str(session.journal_generation),
        "history_binding_sha256": (
            verified_history.binding.binding_sha256
        ),
        "prewritten_cycle_authorities": 0,
        "publication_authority": False,
        "read_pin_authority": False,
        "effects": dict(ZERO_EFFECTS),
    })
    _write_json(args.output_directory / "PREPARE-REPORT.json", report)
    return report


def _authorize_window(
    args, *, state=None, provider=None, prepared_at=None
) -> dict[str, object]:
    state = state or LegacyArtifactSessionStateAdapter(
        package_path=args.package,
        bundle_path=args.bundle,
        json_loader=_load,
        bundle_validator=validate_p8_execution_bundle,
    )
    package = state.load_package()
    bundle = state.load_execution_bundle()
    validate_advanced_options_v3_runtime_identity(package, bundle)
    production_binding = bundle.get("production_binding")
    binding = (
        None
        if production_binding is None
        else p8_production_binding_from_payload(production_binding)
    )
    session = session_acquisition_authorization_from_payload(
        bundle["v3_authorities"]["session_acquisition"]
    )
    if binding is None:
        session_binding = state.load_preopen_session_binding(bundle)
        if session_binding is None:
            raise TypeError(
                "P8 pre-open session binding must be an object"
            )
        history = advanced_options_v3_history_binding_from_payload(
            package["v3_history_binding"]["binding"]
        )
        target_plan_id = session_binding.plan_id
        target_cohort_id = session_binding.cohort_id
        history_binding_sha256 = history.binding_sha256
    else:
        control = binding.enrollment.control_plane
        target_plan_id = control.plan_id
        target_cohort_id = control.cohort_id
        history_binding_sha256 = binding.history.binding_sha256
    pool = None
    if provider is None:
        provider, pool = _provider()
    try:
        window = PostgresOrchestrationRepository(
            provider
        ).ensure_window(
            target_plan_id,
            WindowSpec(
                cohort_id=target_cohort_id,
                provider_tier="MASSIVE_ADVANCED",
                window_key=args.window_key.strip(),
                release_at=args.options_cutoff,
                cutoff=args.options_cutoff,
                deadline=args.window_deadline,
            ),
        )
        with provider.transaction(APP_ROLE) as unit:
            unit.cursor.execute(
                "SELECT receipt.created_at,receipt.cutoff,"
                "receipt.receipt_kind,window_run.state,"
                "receipt.reference_generation,receipt.universe_sha256,"
                "receipt.input_sha256,receipt.build_id,"
                "window_run.window_id::text,window_run.cohort_id::text,"
                "(SELECT stage.state FROM rt.stage_runs AS stage "
                "WHERE stage.window_id=receipt.window_id "
                "AND stage.stage_id='EQUITY_MATERIALIZE' "
                "ORDER BY stage.attempt DESC LIMIT 1) "
                "AS materialize_state "
                "FROM rt.cycle_receipts AS receipt "
                "JOIN rt.window_runs AS window_run USING(window_id) "
                "WHERE receipt.receipt_id=%s",
                (str(args.equity_receipt_id),),
            )
            equity_receipt = unit.cursor.fetchone()
            if (
                equity_receipt is None
                or str(equity_receipt[2]) != "INPUT_READY"
                or str(equity_receipt[10]) != "COMPLETE"
            ):
                raise ValueError(
                    "V3 authorize-window requires exact materialized INPUT_READY"
                )
            equity_plan = load_advanced_equity_control_plane_plan_cursor(
                unit.cursor,
                UUID(str(equity_receipt[9])),
            )
            if equity_plan is None:
                raise ValueError(
                    "V3 authorize-window Equity source is unavailable"
                )
            equity_input = build_advanced_options_equity_input_binding(
                target_options_window_id=window.window_id,
                target_cohort_id=target_cohort_id,
                source_cohort_id=equity_plan.cohort_id,
                source_cohort_sha256=equity_plan.cohort_sha256,
                source_manifest_id=equity_plan.manifest_id,
                source_manifest_sha256=equity_plan.manifest.sha256,
                source_profile_id=equity_plan.profile_id,
                source_profile_sha256=equity_plan.profile_sha256,
                equity_window_id=UUID(str(equity_receipt[8])),
                equity_receipt_id=args.equity_receipt_id,
                equity_cutoff=equity_receipt[1],
                reference_generation=int(equity_receipt[4]),
                universe_sha256=str(equity_receipt[5]),
                input_sha256=str(equity_receipt[6]),
                build_id=str(equity_receipt[7]),
                maximum_age_seconds=300,
                authorization_reference=args.authorization_reference,
            )
            prepared_at = prepared_at or datetime.now(UTC)
            options_cutoff = args.options_cutoff
            authority = build_window_cycle_authorization(
                session,
                authorization_reference=args.authorization_reference,
                target_window_id=window.window_id,
                target_cohort_id=target_cohort_id,
                prepared_at=prepared_at,
                history_binding_sha256=(
                    history_binding_sha256
                ),
                equity_binding_sha256=(
                    equity_input.binding_sha256
                ),
                equity_receipt_id=args.equity_receipt_id,
                equity_cutoff=equity_input.equity_cutoff,
                equity_receipt_created_at=equity_receipt[0],
                options_cutoff=options_cutoff,
                age_policy=TargetWindowAgePolicy(
                    "advanced-options-e-o-age-v1",
                    300,
                ),
                evidence_sha256=canonical_sha256({
                    "schema": (
                        "advanced-options-v3-window-authority-evidence-v1"
                    ),
                    "package_sha256": package["package_sha256"],
                    "bundle_sha256": bundle["bundle_sha256"],
                    "equity_binding_sha256": (
                        equity_input.binding_sha256
                    ),
                    "equity_receipt_id": str(
                        args.equity_receipt_id
                    ),
                    "options_cutoff": options_cutoff,
                    **(
                        {}
                        if args.activity_evidence_sha256 is None
                        else {
                            "activity_evidence_sha256": (
                                args.activity_evidence_sha256
                            )
                        }
                    ),
                }),
                build_id=equity_input.build_id,
                publication_authorization_reference=(
                    args.publication_authorization_reference
                ),
            )
            persist_advanced_options_equity_input_binding_cursor(
                unit.cursor,
                equity_input,
            )
            persist_window_cycle_authorization_cursor(
                unit.cursor,
                authority,
            )
            stored = load_window_cycle_authorization_cursor(
                unit.cursor,
                target_window_id=window.window_id,
                session_authorization_id=session.authorization_id,
            )
            if stored != authority:
                raise ValueError(
                    "V3 stored window authority identity changed"
                )
    finally:
        if pool is not None:
            pool.closeall()
    return _report({
        "contract": "advanced-options-v3-window-authorization-v1",
        "status": "AUTHORIZED",
        "package_sha256": package["package_sha256"],
        "bundle_sha256": bundle["bundle_sha256"],
        "window_id": str(window.window_id),
        "window_key": window.window_key,
        "equity_receipt_id": str(args.equity_receipt_id),
        "equity_cutoff": equity_input.equity_cutoff,
        "options_cutoff": options_cutoff,
        "window_cycle_authorization_id": str(
            authority.authorization_id
        ),
        "window_cycle_authorization_sha256": (
            authority.authorization_sha256
        ),
        "publication_authorization_reference": (
            authority.publication_authorization_reference
        ),
        "activity_evidence_sha256": (
            args.activity_evidence_sha256
        ),
        "stored_reads": "NOT_AUTHORIZED",
        "effects": dict(ZERO_EFFECTS),
    })


def _status(args) -> dict[str, object]:
    state = LegacyArtifactSessionStateAdapter(
        package_path=args.package,
        bundle_path=args.bundle,
        json_loader=_load,
        bundle_validator=validate_p8_execution_bundle,
    )
    package = state.load_package()
    bundle = state.load_execution_bundle()
    validate_advanced_options_v3_runtime_identity(package, bundle)
    session = session_acquisition_authorization_from_payload(
        bundle["v3_authorities"]["session_acquisition"]
    )
    provider, pool = _provider()
    try:
        with provider.transaction(APP_ROLE, read_only=True) as unit:
            status = advanced_options_v3_session_status_cursor(
                unit.cursor,
                session_authorization_id=session.authorization_id,
            )
    finally:
        pool.closeall()
    return _report({
        "contract": "advanced-options-v3-production-status-v1",
        "status": "AVAILABLE",
        "package_sha256": package["package_sha256"],
        "bundle_sha256": bundle["bundle_sha256"],
        "session": status,
        "stored_reads": "NOT_AUTHORIZED",
        "effects": dict(ZERO_EFFECTS),
    })


def _export_session(args) -> dict[str, object]:
    provider, pool = _provider()
    try:
        repository = PostgresContinuousSessionStateRepository(
            provider,
            session_date=args.session_date,
        )
        return dict(
            repository.export_artifacts(args.output_directory)
        )
    finally:
        pool.closeall()


def main(argv=None) -> int:
    docker_result = _docker_service_main(argv)
    if docker_result is not None:
        return docker_result
    args = parse_args(argv)
    if args.command == "prepare":
        result = _prepare(args)
    elif args.command == "prepare-waiting":
        result = _prepare_waiting(args)
    elif args.command == "activate-session":
        result = _activate_session(args)
    elif args.command == "start-residents":
        result = _compose(args, RESIDENT_KINDS)
    elif args.command == "authorize-window":
        result = _authorize_window(args)
    elif args.command == "run-window":
        result = _compose(
            args,
            (AdvancedOptionsProcessKind.WINDOW,),
        )
    elif args.command == "export-session":
        result = _export_session(args)
    else:
        result = _status(args)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
