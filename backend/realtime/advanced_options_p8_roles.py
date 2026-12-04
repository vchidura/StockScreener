"""Bounded production role implementations for the four P8 Docker services."""
from __future__ import annotations

import logging

import asyncio
import hashlib
import json
import os
import time
from dataclasses import dataclass, replace as dataclass_replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

from options.config import FlowStrategyPolicy
from psycopg2.extras import execute_batch
from psycopg2.pool import ThreadedConnectionPool

from .advanced_gateway import AdvancedGateway, GatewayConfiguration
from .advanced_options_acquisition_runtime import (
    ACQUISITION_STATUS_SCHEMA,
)
from .advanced_journal_registry import (
    build_advanced_journal_registration,
    load_advanced_journal_registration_cursor,
    mark_advanced_journal_writing_cursor,
    register_advanced_journal_cursor,
    seal_advanced_journal_cursor,
    update_advanced_journal_offsets_cursor,
)
from .advanced_options_consumers import (
    AdvancedOptionsBoundedDetectorRouter,
    AdvancedOptionsDetectorRoutingState,
    AdvancedOptionsMarketStateConsumer,
    MARKET_STATE_SINGLE_PASS_IDLE,
    load_advanced_options_detector_routing_state_cursor,
    load_advanced_options_market_state_cursor,
    market_state_single_pass_mode,
    persist_advanced_options_detector_routing_state_cursor,
    persist_advanced_options_market_state_slice_cursor,
    plan_market_state_single_pass,
)
from .advanced_options_activity_momentum_c6 import (
    ACTIVITY_MOMENTUM_PROFILE_VERSION,
    activity_momentum_allocation_from_payload,
)
from .advanced_options_control_plane import (
    CANONICAL_MARKET_STATE_OWNER,
)
from .advanced_options_flow_policy import (
    AdvancedOptionsContractScope,
    AdvancedOptionsContractScopeEntry,
    load_advanced_options_flow_policy,
)
from .advanced_options_ingress import (
    AdvancedOptionsJournalPump,
    AdvancedOptionsJournalSource,
)
from .advanced_options_p8_production import (
    p8_production_binding_from_payload,
)
from .advanced_options_provider_contract import (
    MASSIVE_OPTIONS_PROVIDER_CONTRACT,
    load_default_options_exchange_reference,
)
from .advanced_options_resident_barrier import (
    ResidentCompletion,
    ResidentCompletionBarrierState,
    ResidentCompletionDivergence,
    ResidentCompletionMember,
    ResidentCompletionStatus,
    evaluate_resident_completion_barrier_cursor,
    load_ready_resident_window_targets_cursor,
    record_resident_completion_cursor,
    resident_consumer_hold_cursor,
)
from .advanced_options_native_loader import (
    AdvancedOptionsNativePreflightBlocked,
)
from .advanced_options_native_replay_pin import (  # P0-4 (Nov 28)
    NATIVE_INPUT_REPLAY_DIVERGED,
    is_native_replay_divergence,
)
from .advanced_options_mark_producer import (
    AdvancedOptionsMarkPreflightBlocked,
)
from .advanced_options_rolling_producer import (
    AdvancedOptionsRollingPreflightBlocked,
)
from .advanced_options_checkpoint_ahead import (  # G102 R102
    CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW,
    checkpoint_ahead_ends_window,
)
from .advanced_options_excluded_at_barrier import (  # G102 R104 / R105
    OPTION_HEADS_EXCLUDED_AT_BARRIER,
    excluded_above_limit_names,
    excluded_at_barrier_ends_window,
    excluded_at_barrier_line,
)
from .advanced_options_one_name_block import record_one_name_block  # G102 R106
from .advanced_options_underlying_alignment import record_underlying_alignment  # Nov 25 NOT_ALIGNED record
from .advanced_options_underlying_degrade import record_underlying_degrade  # G102 R106 degrade (Nov 22)
from .advanced_options_member_set_aside import begin_window_attempt, observe_window_block  # P1-1 (Nov 28)
from .advanced_options_reference_producer import AdvancedOptionsReferencePreflightBlocked  # r205 iso
from .advanced_options_reference_set_aside import window_reference_blocked  # r205 iso
from .fault_journal import emit_fault  # G102 R102
from .advanced_options_hold_record import ResidentHoldRecorder  # G102 R102 follow-up (Nov 19 night)
from .advanced_options_rolling_state import (
    AdvancedOptionsWindowRetryDiverged,
)
from .advanced_options_v3_authority import (
    consume_session_acquisition_authority_cursor,
    load_window_cycle_authorization_cursor,
    session_acquisition_authorization_from_payload,
)
from .advanced_options_v3_deployment import (
    validate_advanced_options_v3_runtime_identity,
)
from .advanced_options_service import AdvancedOptionsProcessKind
from .advanced_options_service import AdvancedOptionsPostgresLeasePort
from .advanced_options_selection_c6 import (
    C6ConsumerState,
    C6SelectionPlan,
    C6ShardState,
    C6SubscriptionShard,
    persist_c6_consumer_state_cursor,
    persist_c6_physical_subscription_state_cursor,
    persist_c6_shard_state_cursor,
)
from .buffer import BufferLimits, RawMessageBuffer
from .contracts import (
    AssetClass,
    MarketChannel,
    MarketFeed,
    SubscriptionManifest,
    SubscriptionMember,
    UniverseManifest,
    canonical_sha256,
)
from .database_access_v2 import (
    APP_ROLE,
    V2AccessConfig,
    V2ConnectionProvider,
)
from .materialization import MaterializerShardMap, initial_materializer_state
from .options_late_start import options_late_start_point, p8_state_at_activation_mode
from . import options_session_binding as options_session_binding_module  # r207 bind v2: budget read at call time
from .options_session_binding import (  # r207 bind (Dec 4)
    SESSION_BINDING_ON,
    SESSION_BINDING_RECORD,
    SessionTemplateRefused,
    bound_template_statements,
    build_p8_session_template,
    compare_session_template,
    is_session_template,
    load_session_binding_ledger,
    options_session_binding_mode,
    session_binding_ledger_path,
    session_template_evidence,
    session_template_fallback_reason,
    session_template_parts,
    write_session_binding_ledger,
)
from .journal import PersistentRawJournalReader, RawJournalReader
from .migrations import EXPECTED_V2_DATABASE_NAME
from .normalizer import InstrumentAdmission, NORMALIZER_VERSION
from .option_flow.conditions import load_default_live_semantics
from .option_flow.checkpoint_state import shard_map_sha256
from .option_flow.consumer import ConsumerLimits
from .option_flow.volume import BaselineKind
from .option_source_flow import (
    build_option_source_flow_identity,
    persist_option_contract_scope_cursor,
    persist_option_flow_policy_cursor,
    persist_option_source_flow_cursor,
)
from .orchestration_repository import (
    PostgresOrchestrationRepository,
    WindowRecord,
)
from .runner_environment import RunnerEnvironment
from .stage_graph import STAGE_CATALOG_VERSION_V5, STAGES_V4
from .stage_orchestrator import StageContext
from .stage_runners_options import (
    OptionsFlowSettings,
    _engine_config,
    options_flow_runner,
)
from .advanced_options_service import OPTIONS_LATE_CANARY_V4_STAGE_ORDER


# V4.1 (Nov 13): the bounded detector router runs for v2 and v4 allocations.
_ROUTED_ADMISSION_PROFILES = frozenset({
    ACTIVITY_MOMENTUM_PROFILE_VERSION,
    "c6_activity_momentum_v4",
})
UTC = timezone.utc
_LOGGER = logging.getLogger(__name__)
# V3-1 market-state loop (docs/g102/G102_V3_1_DESIGN.md, Steps 1-2). Housekeeping (registration refresh, barrier
# snapshot) at most once a second, lease renewal every 5 s (the lease is 30 s), idle wait 0.1 s growing to 0.5 s.
# G102 C9 (Nov 28): the only market-state and flow loop. The P8 loops and their switches (REALTIME_V3_MARKET_STATE_LOOP,
# REALTIME_V3_FLOW_LOOP, both V3 live since Nov 11 / Nov 12) are removed; the keys are no longer read.
V3_MARKET_STATE_HOUSEKEEPING_SECONDS = 1.0
V3_MARKET_STATE_LEASE_RENEW_SECONDS = 5.0
V3_MARKET_STATE_IDLE_WAIT_SECONDS = (0.1, 0.5)


# G102 R111 (Nov 20 16:32 UTC): the flow role's per-shard checkpoint bound. Unset = the historical 1,000,000 bytes
# (OptionsFlowSettings default). The bound is not part of the checkpoint's runtime hash, so raising it keeps every
# stored checkpoint restorable. It must stay at or below the database's rt.consumer_checkpoints payload CHECK.
FLOW_MAX_CHECKPOINT_BYTES_ENVIRONMENT = "REALTIME_V3_FLOW_MAX_CHECKPOINT_BYTES"
FLOW_MAX_CHECKPOINT_BYTES_CEILING = 16 * 1024 * 1024  # = the rt.consumer_checkpoints CHECK since migration 056


def flow_max_checkpoint_bytes(environment) -> int:
    """The flow role's checkpoint bound; anything that is not an integer in [1,000,000, 64 MiB] raises."""
    default = OptionsFlowSettings().max_checkpoint_bytes
    raw = str((environment or {}).get(FLOW_MAX_CHECKPOINT_BYTES_ENVIRONMENT, "") or "").strip()
    if not raw:
        return default
    if not raw.isdigit():
        raise ValueError(f"{FLOW_MAX_CHECKPOINT_BYTES_ENVIRONMENT} must be an integer byte count")
    value = int(raw)
    if value < default or value > FLOW_MAX_CHECKPOINT_BYTES_CEILING:
        raise ValueError(
            f"{FLOW_MAX_CHECKPOINT_BYTES_ENVIRONMENT} must be between {default} and "
            f"{FLOW_MAX_CHECKPOINT_BYTES_CEILING} bytes"
        )
    return value


def _records_after(shared, offset):
    """The shared read's records after `offset` (contiguous from offset + 1), or None when there is no shared read
    (the caller then reads for itself)."""
    if shared is None:
        return None
    return tuple(record for record in shared if record.event_offset > offset)
_EFFECTS = {
    "dispatch": False,
    "delivery": False,
    "broker": False,
    "trading": False,
}
_BLOCKED_WINDOW_RETRY_SECONDS = 5.0
# G102 R104 (Nov 21): while a window's outcome repeats unchanged, one count line about this often.
_WINDOW_ATTEMPT_REPEAT_SECONDS = 60.0


@dataclass(slots=True)
class _WindowAttemptOutcome:
    """G102 R104: a window's last logged outcome, since when (UTC), how many attempts had it, and when (monotonic) the
    last line for it was printed."""

    outcome: tuple
    since: str
    attempts: int
    reported_at: float


def _log_window_attempt(logged, window_key, result, seconds, *, excluded_above_limit=None) -> None:
    """One line per change of outcome, so a waiting window leaves a trace without
    filling the log every few seconds.

    G102 R104 (Nov 21): an attempt the per-underlying excluded limit blocked names the underlyings over it
    (`excluded_above_limit`, e.g. {"AMZN": "24/24"}; the field is absent otherwise, so every other line is as before),
    and while the same outcome repeats, one `advanced_options_window_attempt_repeat` line about every 60 s says since
    when and after how many attempts (Nov 20 E:14:35 deferred ~7 times with no line)."""
    outcome = (
        result.get("status"),
        result.get("window_state"),
        tuple(result.get("reason_codes") or ()),
    )
    names = dict(sorted(excluded_above_limit.items())) if excluded_above_limit else None
    key = outcome if names is None else (*outcome, tuple(names.items()))
    now = time.monotonic()
    held = logged.get(window_key)
    if isinstance(held, _WindowAttemptOutcome) and held.outcome == key:
        held.attempts += 1
        if now - held.reported_at >= _WINDOW_ATTEMPT_REPEAT_SECONDS:
            held.reported_at = now
            line = {
                "event": "advanced_options_window_attempt_repeat",
                "window_id": window_key,
                "status": outcome[0],
                "window_state": outcome[1],
                "reason_codes": list(outcome[2]),
                "same_since": held.since,
                "attempts": held.attempts,
                "seconds": round(seconds, 1),
            }
            if names is not None:
                line["excluded_above_limit"] = names
            print(json.dumps(line, sort_keys=True), flush=True)
        return
    logged[window_key] = _WindowAttemptOutcome(key, datetime.now(UTC).isoformat(), 1, now)
    line = {
        "event": "advanced_options_window_attempt",
        "window_id": window_key,
        "status": outcome[0],
        "window_state": outcome[1],
        "reason_codes": list(outcome[2]),
        "seconds": round(seconds, 1),
        "executed": result.get("executed") or [],
        "lane_errors": result.get("lane_errors") or {},
    }
    if names is not None:
        line["excluded_above_limit"] = names
    print(json.dumps(line, sort_keys=True), flush=True)


def _record_v3_resident_completion(
    provider,
    binding,
    *,
    bundle,
    member: ResidentCompletionMember,
    journal_generation: UUID,
    owner_epoch: int,
    ending_offset: int,
    evidence: dict[str, object],
    target_window_id: UUID | None = None,
) -> None:
    if (
        bundle.get("orchestration", {}).get("catalog_version")
        != STAGE_CATALOG_VERSION_V5
    ):
        return
    completion = ResidentCompletion(
        target_window_id=target_window_id or binding.window_id,
        target_cohort_id=binding.enrollment.control_plane.cohort_id,
        member=member,
        journal_generation=journal_generation,
        owner_epoch=owner_epoch,
        ending_offset=ending_offset,
        evidence_sha256=canonical_sha256(evidence),
        evidence=evidence,
        status=ResidentCompletionStatus.COMPLETE,
        reason_codes=(),
        completed_at=datetime.now(UTC),
    )
    with provider.transaction(APP_ROLE) as unit:
        record_resident_completion_cursor(unit.cursor, completion)


def _snapshot_v3_resident_windows(
    provider,
    binding,
    *,
    bundle,
    member: ResidentCompletionMember,
    owner_epoch: int,
    reader: RawJournalReader,
    raw_offset: int,
    normalized_offset: int,
    flow_checkpoint_offset: int | None = None,
    connection_attempts: int = 1,
    shard_map_sha256_value: str | None = None,
    shard_ids_value: tuple[int, ...] | None = None,
    evidence_ref: str | None = None,
    minimum_cutoff: datetime | None = None,
) -> int:
    if (
        bundle.get("orchestration", {}).get("catalog_version")
        != STAGE_CATALOG_VERSION_V5
    ):
        return 0
    authorities = bundle.get("v3_authorities")
    if not isinstance(authorities, dict):
        raise RuntimeError("V3 session authority is unavailable")
    session = session_acquisition_authorization_from_payload(
        authorities.get("session_acquisition")
    )
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        targets = load_ready_resident_window_targets_cursor(
            unit.cursor,
            session_authorization_id=session.authorization_id,
            member=member,
            checked_at=datetime.now(UTC),
        )
    recorded = 0
    for target in targets:
        # R67: a consumer that started late never read a window cut before its start point; leave that window missed
        # (and skip its offset lookup, whose cost grows with the events after an old cutoff).
        if minimum_cutoff is not None and target.options_cutoff <= minimum_cutoff:
            continue
        target_raw, target_event = reader.offsets_at(
            target.options_cutoff
        )
        if target_raw <= 0 or target_event <= 0:
            continue
        if member is ResidentCompletionMember.INGRESS:
            ready = (
                raw_offset >= target_raw
                and normalized_offset >= target_event
            )
            evidence = {
                "status": "COMPLETE",
                "kind": member.value,
                "raw_end_offset": target_raw,
                "normalized_end_offset": target_event,
                "connection_attempts": connection_attempts,
                "effects": dict(_EFFECTS),
            }
            ending_offset = target_event
        elif member is ResidentCompletionMember.MARKET_STATE:
            ready = normalized_offset >= target_event
            if (
                shard_map_sha256_value is None
                or shard_ids_value is None
            ):
                raise RuntimeError(
                    "V3 market-state snapshot lacks shard identity"
                )
            evidence = {
                "status": "COMPLETE",
                "kind": member.value,
                "normalized_end_offset": target_event,
                "state_sha256": canonical_sha256({
                    "target_window_id": str(target.target_window_id),
                    "journal_generation": str(
                        target.journal_generation
                    ),
                    "normalized_end_offset": target_event,
                }),
                "shard_map_sha256": shard_map_sha256_value,
                "shard_ids": list(shard_ids_value),
                "effects": dict(_EFFECTS),
            }
            ending_offset = target_event
        else:
            ready = (
                raw_offset >= target_raw
                and normalized_offset >= target_event
                and flow_checkpoint_offset is not None
                and flow_checkpoint_offset >= target_raw
            )
            if (
                evidence_ref is None
                or shard_map_sha256_value is None
                or shard_ids_value is None
            ):
                raise RuntimeError(
                    "V3 flow snapshot lacks durable evidence"
                )
            evidence = {
                "status": "COMPLETE",
                "kind": member.value,
                "raw_end_offset": target_raw,
                "normalized_end_offset": target_event,
                "checkpoint_end_offset": target_raw,
                "owner_epoch": owner_epoch,
                "evidence_ref": (
                    f"{evidence_ref}:window:{target.target_window_id}:"
                    f"{target_raw}:{target_event}"
                ),
                "shard_map_sha256": shard_map_sha256_value,
                "shard_ids": list(shard_ids_value),
                "effects": dict(_EFFECTS),
            }
            ending_offset = target_raw
        if not ready:
            continue
        _record_v3_resident_completion(
            provider,
            binding,
            bundle=bundle,
            member=member,
            journal_generation=target.journal_generation,
            owner_epoch=owner_epoch,
            ending_offset=ending_offset,
            evidence=evidence,
            target_window_id=target.target_window_id,
        )
        recorded += 1
    return recorded


def _record_v3_stream_session_cursor(
    cursor,
    acquisition,
    *,
    manifest_id: UUID,
    owner_epoch: int,
    started_at: datetime,
    subscribed_at: datetime | None,
    observed_at: datetime,
    ended_at: datetime | None,
    connection_attempts: int,
    decoded_messages: int,
    decoded_bytes: int,
    raw_offset: int,
    event_offset: int,
    event_time_watermark: datetime | None,
) -> None:
    """Acquisition owns the socket and no database state, so ingress records
    its one session from durable progress; the journal registry, the resident
    barrier and the rolling producer all read this row."""
    authority = acquisition.authority
    cursor.execute(
        "INSERT INTO rt.stream_sessions ("
        "session_id,provider,feed,manifest_id,owner_id,owner_epoch,"
        "started_at,subscribed_at,ended_at,status,journal_generation,"
        "normalizer_version,authorization_reference,budget_scope_sha256,"
        "connection_attempt,connection_ceiling,decoded_byte_ceiling,"
        "received_frame_count,received_byte_count,"
        "admitted_market_message_count,last_raw_offset,last_event_offset,"
        "event_time_watermark,heartbeat_at"
        ") VALUES (%s,'massive','OPTIONS',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"
        "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
        "ON CONFLICT (session_id) DO UPDATE SET "
        "subscribed_at=COALESCE(rt.stream_sessions.subscribed_at,"
        "EXCLUDED.subscribed_at),"
        "ended_at=EXCLUDED.ended_at,status=EXCLUDED.status,"
        "connection_attempt=EXCLUDED.connection_attempt,"
        # Nov 24: an extension of the attempts (R100c) must reach the row; it never lowers the stored ceiling.
        "connection_ceiling=GREATEST(rt.stream_sessions.connection_ceiling,"
        "EXCLUDED.connection_ceiling),"
        "received_frame_count=EXCLUDED.received_frame_count,"
        "received_byte_count=EXCLUDED.received_byte_count,"
        "admitted_market_message_count="
        "EXCLUDED.admitted_market_message_count,"
        "last_raw_offset=EXCLUDED.last_raw_offset,"
        "last_event_offset=EXCLUDED.last_event_offset,"
        "event_time_watermark=GREATEST(rt.stream_sessions.event_time_watermark,"
        "EXCLUDED.event_time_watermark),"
        "heartbeat_at=EXCLUDED.heartbeat_at",
        (
            str(acquisition.stream_session_id),
            str(manifest_id),
            str(acquisition.owner_id),
            owner_epoch,
            started_at,
            subscribed_at,
            ended_at,
            "STOPPED" if ended_at is not None else "LIVE",
            str(authority.journal_generation),
            NORMALIZER_VERSION,
            authority.authorization_reference,
            authority.provider_budget_sha256,
            max(1, connection_attempts),
            # Nov 24 incident: with the operator's attempt extension (R100c) the acquisition reached attempt 13 under
            # a binding ceiling of 12; the row's CHECK (attempt <= ceiling) is evaluated on this proposed tuple even
            # when the row exists, so the ingress crash-looped. The ceiling written is never below the attempt the
            # acquisition has durably reached. While attempts <= the binding's ceiling this is the binding's ceiling.
            max(acquisition.connection_attempt_ceiling, max(1, connection_attempts)),
            acquisition.decoded_byte_ceiling,
            decoded_messages,
            decoded_bytes,
            min(raw_offset, decoded_messages),
            raw_offset,
            event_offset,
            event_time_watermark,
            observed_at,
        ),
    )


STALE_STREAM_SESSION_SECONDS = 120


def _end_stale_v3_stream_sessions_cursor(
    cursor,
    acquisition,
    *,
    checked_at: datetime,
) -> int:
    """B14a (Nov 6): nothing ends an Options stream session at the end of its day.

    At the decision stop the runtime stops the roles, ingress takes the pause path because acquisition's own stop is
    later, and no loop is left to record the terminal status, so the row stays LIVE. The next day's registration then
    violates `uq_rt_active_stream_owner` (one active session per provider and feed) and Options cannot start without
    a manual close (Nov 6, 16:06). A new session ends any other active Options session whose heartbeat stopped more
    than `STALE_STREAM_SESSION_SECONDS` ago, at its last heartbeat, and records why. A session with a recent
    heartbeat is left alone, so a live owner is never taken over."""
    cursor.execute(
        "UPDATE rt.stream_sessions SET status='STOPPED',"
        "ended_at=GREATEST(started_at,COALESCE(heartbeat_at,started_at)),"
        "failure_code='ENDED_BY_NEXT_SESSION' "
        "WHERE provider='massive' AND feed='OPTIONS' AND session_id<>%s "
        "AND ended_at IS NULL AND status NOT IN ('STOPPED','FAILED') "
        "AND COALESCE(heartbeat_at,started_at)<%s",
        (
            str(acquisition.stream_session_id),
            checked_at - timedelta(seconds=STALE_STREAM_SESSION_SECONDS),
        ),
    )
    return max(0, int(getattr(cursor, "rowcount", 0) or 0))


def _acquisition_terminal_ended_at(status) -> datetime | None:
    if (
        status.get("socket_state") not in {"DISCONNECTED", "STOPPED"}
        or status.get("state") not in {"DRAINING", "COMPLETE"}
        or not status.get("last_market_event_at_utc")
    ):
        return None
    return datetime.fromisoformat(status["last_market_event_at_utc"])


JOURNAL_HASH_CHUNK_BYTES = 8 * 1024 * 1024


def _journal_file_sha256(path: Path) -> str:
    """The sealed journal digest: sha256 of the main SQLite file, the same value as
    `hashlib.sha256(path.read_bytes()).hexdigest()`, read in 8 MiB chunks.

    Nov 27 (fix session Nov 28, P0-5 finding): at the session end the V3 ingress observer sealed the journal with
    `path.read_bytes()` - one 10.85 GB allocation. The role grew from 168 MiB to 8.80 GiB in a minute, the VM's swap
    went from 6.0 G free to 1.6 G (18:04-18:06), the role missed its stop bound (restart 1), and the after-close API
    reads then took 45-60 s from swap. Nov 24 the same (12.05 GiB at 21:06). Same digest, bounded memory: no switch."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(JOURNAL_HASH_CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _terminal_journal_is_exact(
    registration,
    *,
    raw_offset: int,
    event_offset: int,
) -> bool:
    if registration.status not in {"DRAINING", "DRAINED"}:
        return False
    if (
        registration.raw_committed_offset != raw_offset
        or registration.normalized_committed_offset != event_offset
        or not registration.sealed_files_sha256
    ):
        raise RuntimeError("V3 terminal journal offsets changed")
    return True


def _v3_resident_dependencies(provider, binding, bundle, *, failed_as_result: bool = False):
    """`failed_as_result` (Nov 24): the continuous window loop asks for a FAILED barrier as a result
    ({"status": "FAILED", "reason_codes": ...}) so that it can end THAT window and go on; without it a FAILED
    barrier raises, as before (the single-window path)."""
    if (
        bundle.get("orchestration", {}).get("catalog_version")
        != STAGE_CATALOG_VERSION_V5
    ):
        return None
    control = binding.enrollment.control_plane
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        verdict = evaluate_resident_completion_barrier_cursor(
            unit.cursor,
            target_window_id=binding.window_id,
            target_cohort_id=control.cohort_id,
            journal_generation=control.source_flow.journal_generation,
        )
    if verdict.state is ResidentCompletionBarrierState.FAILED:
        if failed_as_result:
            return {
                "status": "FAILED",
                "reason_codes": verdict.reason_codes,
            }
        raise RuntimeError(
            "P8 V3 resident completion failed: "
            + ",".join(verdict.reason_codes)
        )
    if verdict.state is ResidentCompletionBarrierState.WAITING_INPUT:
        return {
            "status": "DEFERRED",
            "reason_codes": verdict.reason_codes,
        }
    return {
        member.member.value: dict(member.evidence)
        for member in verdict.members
    }


RESIDENT_FAILURE_ROW_ENVIRONMENT = "REALTIME_V3_RESIDENT_FAILURE_ROW"


def resident_failure_row_mode(environment=None) -> str:
    """Nov 24 incident. A resident role that dies writes a FAILED member row for the window it is bound to; the row
    is permanent, so that window can never complete - right when the role's error is about that window's data, wrong
    when it is infrastructure: a database CHECK on an unrelated row made the ingress crash-loop for 15 minutes and
    poisoned five windows, two of which the other members had already completed.
    ALWAYS (unset, the default): as before, every role exception writes the row.
    SKIP_INFRASTRUCTURE: a database error (psycopg2.Error) or an operating-system / connection error (OSError) is
    logged and NOT written; the window then waits for the member (DEFERRED) until the role is back or its deadline
    passes. Every other exception still writes the row. Any other value raises."""
    import os

    raw = (os.environ if environment is None else environment).get(RESIDENT_FAILURE_ROW_ENVIRONMENT)
    value = (raw or "").strip().upper() or "ALWAYS"
    if value not in ("ALWAYS", "SKIP_INFRASTRUCTURE"):
        raise ValueError(
            f"{RESIDENT_FAILURE_ROW_ENVIRONMENT} must be ALWAYS or SKIP_INFRASTRUCTURE, not {str(raw)[:40]!r}"
        )
    return value


def _infrastructure_error(error: BaseException) -> bool:
    from psycopg2 import Error as DatabaseError

    return isinstance(error, (DatabaseError, OSError))


def _record_v3_resident_failure(
    provider,
    binding,
    *,
    bundle,
    kind: AdvancedOptionsProcessKind,
    error: BaseException,
) -> None:
    member_by_kind = {
        AdvancedOptionsProcessKind.INGRESS: ResidentCompletionMember.INGRESS,
        AdvancedOptionsProcessKind.MARKET_STATE: (
            ResidentCompletionMember.MARKET_STATE
        ),
        AdvancedOptionsProcessKind.FLOW: ResidentCompletionMember.FLOW,
    }
    member = member_by_kind.get(kind)
    if (
        member is None
        or bundle.get("orchestration", {}).get("catalog_version")
        != STAGE_CATALOG_VERSION_V5
    ):
        return
    try:
        skip = resident_failure_row_mode() == "SKIP_INFRASTRUCTURE" and _infrastructure_error(error)
    except ValueError:
        skip = False        # an invalid switch value must not hide the role's error; the row is written as before
    if skip:
        _LOGGER.error(
            "advanced_options_resident_failure_row_skipped kind=%s window=%s role_error=%s",
            kind.value, binding.window_id, f"{type(error).__name__}: {str(error)[:200]}",
        )
        return
    try:
        _owner_id, owner_epoch = _lease(provider, bundle, kind)
    except BaseException:
        return
    reason = f"ROLE_EXCEPTION:{type(error).__name__}"
    evidence = {
        "status": "FAILED",
        "kind": kind.value,
        "reason_codes": [reason],
        "effects": dict(_EFFECTS),
    }
    completion = ResidentCompletion(
        target_window_id=binding.window_id,
        target_cohort_id=binding.enrollment.control_plane.cohort_id,
        member=member,
        journal_generation=(
            binding.enrollment.control_plane.source_flow.journal_generation
        ),
        owner_epoch=owner_epoch,
        ending_offset=0,
        evidence_sha256=canonical_sha256(evidence),
        evidence=evidence,
        status=ResidentCompletionStatus.FAILED,
        reason_codes=(reason,),
        completed_at=datetime.now(UTC),
    )
    try:
        with provider.transaction(APP_ROLE) as unit:
            record_resident_completion_cursor(unit.cursor, completion)
    except ResidentCompletionDivergence as divergence:
        # Nov 24: the bound window already has a completion row for this member (an earlier COMPLETE, or the FAILED
        # row of a previous crash). Raising here replaced the role's real error in the log; say so and let the real
        # error through.
        _LOGGER.error(
            "advanced_options_resident_failure_not_recorded kind=%s window=%s reason=%s role_error=%s",
            kind.value, binding.window_id, str(divergence)[:120], f"{type(error).__name__}: {str(error)[:200]}",
        )


def _provider(environment):
    dsn = str(environment.get("REALTIME_V2_APP_DSN", "")).strip()
    if not dsn:
        raise RuntimeError("P8 role database credential is unavailable")
    pool = ThreadedConnectionPool(
        1,
        4,
        dsn=dsn,
        options="-c timezone=UTC",
    )
    provider = V2ConnectionProvider(
        {APP_ROLE: pool},
        V2AccessConfig(
            security_mode="hardened",
            role_prefix=EXPECTED_V2_DATABASE_NAME,
            statement_timeout_ms=300_000,
        ),
    )
    provider.verify()
    return provider, pool


def _journal_root(environment) -> Path:
    root = Path(str(
        environment.get(
            "REALTIME_V2_ADVANCED_JOURNAL_DIR",
            "/var/lib/realtime-v2-advanced",
        )
    )).resolve()
    if not root.is_dir():
        raise RuntimeError("P8 journal root is unavailable")
    return root


def _journal_path(root: Path, package) -> Path:
    directory = root / "p8" / str(package["package_nonce"])
    directory.mkdir(parents=True, exist_ok=True)
    return directory / "options.sqlite"


def _service(bundle, kind):
    rows = [
        row for row in bundle["services"] if row["kind"] == kind.value
    ]
    if len(rows) != 1:
        raise ValueError("P8 role service identity is not exact")
    return rows[0]


def _lease(provider, bundle, kind):
    service = _service(bundle, kind)
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT owner_id::text,owner_epoch,lease_until "
            "FROM rt.worker_leases WHERE resource_key=%s",
            (service["lease_resource_key"],),
        )
        row = unit.cursor.fetchone()
    if (
        row is None
        or str(row[0]) != service["owner_id"]
        or int(row[1]) < 1
        or row[2] <= datetime.now(UTC)
    ):
        raise RuntimeError(f"P8 {kind.value} lease is unavailable")
    return UUID(str(row[0])), int(row[1])


def _registration(provider, generation):
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        return load_advanced_journal_registration_cursor(
            unit.cursor,
            generation,
        )


def _stop_pauses_session(bundle, stop_event, registration) -> bool:
    """A stop before the session's end leaves its journal open for a restart.
    At or past the end, or once the journal is sealing, roles drain as before."""
    if (
        not stop_event.is_set()
        or bundle.get("orchestration", {}).get("catalog_version")
        != STAGE_CATALOG_VERSION_V5
        or (
            registration is not None
            and registration.status in {"DRAINING", "DRAINED"}
        )
    ):
        return False
    session = session_acquisition_authorization_from_payload(
        bundle["v3_authorities"]["session_acquisition"]
    )
    return datetime.now(UTC) < session.acquisition_stop


def _paused_role_evidence(kind, **offsets) -> dict[str, object]:
    return {
        "status": "PAUSED",
        "kind": kind.value,
        **offsets,
        "effects": dict(_EFFECTS),
    }


def _checkpoint_flow_at_hold(consumer, hold, *, checked_at) -> None:
    """Rows and offsets only flush when something is fed, so a consumer stopped at
    the barrier would never write the checkpoint its window needs. Write it once."""
    if (
        hold is not None
        and checked_at >= hold.cutoff
        and hold.raw_offset > 0
        and consumer.fed_offset == hold.raw_offset
        and consumer.checkpointed_offset < consumer.fed_offset
    ):
        consumer.flush(reason="HOLD_BARRIER", full=True)


def _resident_hold_recorder(role, hold_controller):
    """G102 R102 follow-up: REALTIME_V3_RESIDENT_HOLD_RECORD=RECORD gives the role a hold recorder; OFF (default) or no
    hold gives None, and nothing runs. An invalid value raises here, so the role refuses to start."""
    recorder = ResidentHoldRecorder(role)
    return recorder if recorder.active and hold_controller is not None else None


class _ResidentConsumerHoldController:
    def __init__(
        self,
        provider,
        bundle,
        source,
        *,
        refresh_seconds: float = 1.0,
    ):
        authorities = bundle.get("v3_authorities")
        if not isinstance(authorities, dict):
            raise RuntimeError("V3 session authority is unavailable")
        session = session_acquisition_authorization_from_payload(
            authorities.get("session_acquisition")
        )
        self._provider = provider
        self._session_authorization_id = session.authorization_id
        self._reader = RawJournalReader(source.path)
        self._refresh_seconds = refresh_seconds
        self._next_refresh = 0.0
        self._hold = None

    def apply(self, source):
        now_monotonic = time.monotonic()
        if now_monotonic >= self._next_refresh:
            with self._provider.transaction(
                APP_ROLE,
                read_only=True,
            ) as unit:
                self._hold = resident_consumer_hold_cursor(
                    unit.cursor,
                    session_authorization_id=(
                        self._session_authorization_id
                    ),
                    reader=self._reader,
                    checked_at=datetime.now(UTC),
                )
            self._next_refresh = (
                now_monotonic + self._refresh_seconds
            )
        source.set_read_limits(
            raw_offset=(
                None
                if self._hold is None
                else self._hold.raw_offset
            ),
            event_offset=(
                None
                if self._hold is None
                else self._hold.normalized_offset
            ),
        )
        return self._hold


def _wait_registration(provider, generation, stop_event):
    while not stop_event.is_set():
        registration = _registration(provider, generation)
        if registration is not None and registration.status in {
            "WRITING",
            "DRAINING",
            "DRAINED",
        }:
            return registration
        stop_event.wait(0.25)
    raise RuntimeError("P8 role stopped before journal registration")


def _wait_v3_binding(provider, binding, bundle, stop_event):
    from .advanced_options_p8_production import (
        load_v3_pending_window_bindings,
    )

    while not stop_event.is_set():
        values = load_v3_pending_window_bindings(
            provider=provider,
            binding=binding,
            bundle=bundle,
            available_at=datetime.now(UTC),
        )
        if values:
            return values[0]
        stop_event.wait(0.1)
    raise RuntimeError("P8 role stopped before exact E binding")


_STATE_AT_ACTIVATION_KINDS = (
    AdvancedOptionsProcessKind.MARKET_STATE,
    AdvancedOptionsProcessKind.FLOW,
)


def _v3_role_binding(
    provider,
    binding,
    bundle,
    stop_event,
    kind: AdvancedOptionsProcessKind,
    *,
    state_at_activation: str = "BIND",
):
    """The binding a resident role runs with. INGRESS: the attached template at once.

    r202 optact, permanent since r205 (was REALTIME_V3_P8_STATE_AT_ACTIVATION=BIND; `state_at_activation` = BIND or ON
    names the mode in the log line only): MARKET_STATE / FLOW look once; a window already released is used exactly as
    before (a restart in the session), else they take the attached template, as INGRESS does, and start now instead of
    at that window's release. The loops are session-scoped (targets, hold and completions come from the session
    authorization; the binding gives only session-level identity: cohort, plan, journal, contracts and shard map), and
    at the session's first attach the template IS the binding the wait would return at the first release (the same
    per-E production binding of the same window). Any other kind waits for the first released window
    (`_wait_v3_binding`)."""
    if kind is AdvancedOptionsProcessKind.INGRESS:
        return binding
    if kind in _STATE_AT_ACTIVATION_KINDS:
        from .advanced_options_p8_production import (
            load_v3_pending_window_bindings,
        )

        released = load_v3_pending_window_bindings(
            provider=provider,
            binding=binding,
            bundle=bundle,
            available_at=datetime.now(UTC),
        )
        chosen = released[0] if released else binding
        _LOGGER.warning(
            "P8_STATE_AT_ACTIVATION mode=%s kind=%s bound=%s window_id=%s",
            state_at_activation,
            kind.value,
            "RELEASED_WINDOW" if released else "ATTACHED_TEMPLATE",
            chosen.window_id,
        )
        return chosen
    return _wait_v3_binding(
        provider,
        binding,
        bundle,
        stop_event,
    )


def _downstream_binding_evidence(provider, binding, bundle):
    authorities = bundle.get("v3_authorities")
    if not isinstance(authorities, dict):
        raise RuntimeError("V3 session authority is unavailable")
    session = session_acquisition_authorization_from_payload(
        authorities.get("session_acquisition")
    )
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        authority = load_window_cycle_authorization_cursor(
            unit.cursor,
            target_window_id=binding.window_id,
            session_authorization_id=session.authorization_id,
        )
    equity = binding.equity_input
    e_o_seconds = (
        authority.options_cutoff - equity.equity_cutoff
    ).total_seconds()
    if (
        authority.target_cohort_id
        != binding.enrollment.control_plane.cohort_id
        or authority.equity_binding_sha256
        != equity.binding_sha256
        or authority.equity_receipt_id != equity.equity_receipt_id
        or authority.equity_cutoff != equity.equity_cutoff
        or not 0 <= e_o_seconds <= 300
    ):
        raise RuntimeError("P8 exact per-E downstream binding changed")
    evidence = {
        "schema": "advanced-options-p8-downstream-binding-v1",
        "session_authorization_id": str(session.authorization_id),
        "target_window_id": str(binding.window_id),
        "equity_receipt_id": str(equity.equity_receipt_id),
        "equity_input_sha256": equity.input_sha256,
        "finalized_cutoff_utc": equity.equity_cutoff.isoformat(),
        "options_cutoff_utc": authority.options_cutoff.isoformat(),
        "e_o_seconds": e_o_seconds,
        "equity_binding_sha256": equity.binding_sha256,
        "window_cycle_authorization_sha256": (
            authority.authorization_sha256
        ),
    }
    evidence["binding_sha256"] = canonical_sha256(evidence)
    return evidence


def _load_acquisition_document(path: Path) -> object:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RuntimeError(
            "V3 acquisition binding is unavailable"
        ) from error


def _acquisition_document(path: Path):
    from .advanced_options_p8_runtime import (
        LegacyArtifactSessionStateAdapter,
    )

    return LegacyArtifactSessionStateAdapter(
        acquisition_binding_path=path,
        acquisition_loader=_load_acquisition_document,
    ).load_acquisition_binding()


def _run_v3_acquisition_observer(
    *,
    package,
    bundle,
    binding,
    provider,
    environment,
    stop_event,
    session_state=None,
):
    control = binding.enrollment.control_plane
    acquisition = (
        _acquisition_document(Path(str(
            environment.get(
                "REALTIME_V3_OPTIONS_ACQUISITION_BINDING_PATH",
                "/run/advanced-options-acquisition/binding.json",
            )
        )))
        if session_state is None
        else session_state.load_acquisition_binding()
    )
    authorities = bundle.get("v3_authorities")
    if not isinstance(authorities, dict):
        raise RuntimeError("V3 session authority is unavailable")
    session = session_acquisition_authorization_from_payload(
        authorities.get("session_acquisition")
    )
    contracts = tuple(sorted(
        row.contract_ticker
        for row in binding.enrollment.activity_selection.contracts
    ))
    if (
        acquisition.authority != session
        or acquisition.authority.cohort_id != control.cohort_id
        or acquisition.authority.journal_generation
        != control.source_flow.journal_generation
        or acquisition.contract_tickers != contracts
    ):
        raise RuntimeError("V3 acquisition/downstream identity changed")
    selection_plan = _selection_plan(session_state)
    _owner_id, owner_epoch = _lease(
        provider,
        bundle,
        AdvancedOptionsProcessKind.INGRESS,
    )
    root = _journal_root(environment)
    path = (
        root
        / "options-acquisition"
        / str(acquisition.authority.journal_generation)
        / "options.sqlite"
    )
    while not path.is_file() and not stop_event.is_set():
        stop_event.wait(0.1)
    if not path.is_file():
        raise RuntimeError("V3 acquisition journal is unavailable")
    shard_map = _shard_map(binding, selection_plan)
    reader = RawJournalReader(path)
    first_message = reader.read_after(0, limit=1)
    session_started_at = (
        first_message[0].received_at if first_message else datetime.now(UTC)
    )
    registration = _registration(
        provider,
        acquisition.authority.journal_generation,
    )
    if registration is None:
        registration = build_advanced_journal_registration(
            root=root,
            path=path,
            journal_generation=acquisition.authority.journal_generation,
            plan_id=control.plan_id,
            stream_session_id=acquisition.stream_session_id,
            cohort_id=control.cohort_id,
            manifest_id=control.manifest_id,
            session_date=control.session_date,
            owner_epoch=owner_epoch,
            normalizer_version=NORMALIZER_VERSION,
            shard_ids=tuple(range(shard_map.shard_count)),
            shard_map_sha256=shard_map.sha256,
        )
        with provider.transaction(APP_ROLE) as unit:
            _end_stale_v3_stream_sessions_cursor(
                unit.cursor,
                acquisition,
                checked_at=datetime.now(UTC),
            )
            _record_v3_stream_session_cursor(
                unit.cursor,
                acquisition,
                manifest_id=control.manifest_id,
                owner_epoch=owner_epoch,
                started_at=session_started_at,
                subscribed_at=None,
                observed_at=session_started_at,
                ended_at=None,
                connection_attempts=1,
                decoded_messages=0,
                decoded_bytes=0,
                raw_offset=0,
                event_offset=0,
                event_time_watermark=None,
            )
            register_advanced_journal_cursor(unit.cursor, registration)
            mark_advanced_journal_writing_cursor(
                unit.cursor,
                registration.journal_generation,
                checked_at=datetime.now(UTC),
            )
    elif (
        registration.shard_ids
        != tuple(range(shard_map.shard_count))
        or registration.shard_map_sha256 != shard_map.sha256
    ):
        raise RuntimeError(
            "V3 acquisition journal logical shard registration changed"
        )
    status_path = Path(str(environment.get(
        "REALTIME_V3_OPTIONS_ACQUISITION_STATUS_PATH",
        "/var/lib/realtime-v2-reports/options-acquisition-status.json",
    )))
    last_raw_offset = 0
    last_event_offset = 0
    connection_attempts = 0
    last_physical_signature = None
    watermark_event_offset = 0
    event_time_watermark = None
    acquisition_complete = False
    while not stop_event.is_set():
        try:
            status = json.loads(status_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            stop_event.wait(0.1)
            continue
        if (
            not isinstance(status, dict)
            or status.get("schema") != ACQUISITION_STATUS_SCHEMA
            or status.get("binding_sha256")
            != acquisition.binding_sha256
            or status.get("owner_id") != str(acquisition.owner_id)
            or status.get("journal_generation")
            != str(acquisition.authority.journal_generation)
        ):
            raise RuntimeError("V3 acquisition durable status changed")
        last_raw_offset = int(status.get("last_raw_offset", 0))
        last_event_offset = int(status.get("last_event_offset", 0))
        connection_attempts = int(
            status.get("connection_attempts", 0)
        )
        decoded_messages = int(status.get("decoded_messages", 0))
        decoded_bytes = int(status.get("decoded_bytes", 0))
        transport_gaps = tuple(
            dict(row)
            for row in (status.get("transport_gaps") or ())
        )
        physical_signature = canonical_sha256({
            "state": status.get("state"),
            "decoded_messages": decoded_messages,
            "decoded_bytes": decoded_bytes,
            "connection_attempts": connection_attempts,
            "transport_gaps": transport_gaps,
        })
        observed_at = datetime.now(UTC)
        if last_event_offset > watermark_event_offset:
            newest = reader.latest_event_at(
                after_event_offset=watermark_event_offset,
            )
            if newest is not None:
                event_time_watermark = (
                    newest
                    if event_time_watermark is None
                    else max(event_time_watermark, newest)
                )
            watermark_event_offset = last_event_offset
        with provider.transaction(APP_ROLE) as unit:
            _record_v3_stream_session_cursor(
                unit.cursor,
                acquisition,
                manifest_id=control.manifest_id,
                owner_epoch=registration.owner_epoch,
                started_at=session_started_at,
                subscribed_at=(
                    session_started_at if last_raw_offset > 0 else None
                ),
                observed_at=observed_at,
                ended_at=_acquisition_terminal_ended_at(status),
                connection_attempts=connection_attempts,
                decoded_messages=decoded_messages,
                decoded_bytes=decoded_bytes,
                raw_offset=last_raw_offset,
                event_offset=last_event_offset,
                event_time_watermark=event_time_watermark,
            )
            if not _terminal_journal_is_exact(
                registration,
                raw_offset=last_raw_offset,
                event_offset=last_event_offset,
            ):
                update_advanced_journal_offsets_cursor(
                    unit.cursor,
                    registration.journal_generation,
                    raw_committed_offset=last_raw_offset,
                    normalized_committed_offset=last_event_offset,
                    bridge_committed_offset=None,
                    checked_at=observed_at,
                )
            if (
                selection_plan is not None
                and physical_signature != last_physical_signature
            ):
                persist_c6_physical_subscription_state_cursor(
                    unit.cursor,
                    selection_generation_id=(
                        selection_plan.generation_id
                    ),
                    subscription_id=(
                        selection_plan
                        .physical_subscription
                        .subscription_id
                    ),
                    state=(
                        C6ShardState.READY
                        if status.get("state") == "COMPLETE"
                        else C6ShardState.WARMING
                    ),
                    message_count=decoded_messages,
                    byte_count=decoded_bytes,
                    reconnect_count=max(
                        len(transport_gaps),
                        connection_attempts - 1,
                    ),
                    gaps=transport_gaps,
                    reason_codes=(),
                    observed_at=observed_at,
                )
                last_physical_signature = physical_signature
        if last_raw_offset > 0 and last_event_offset > 0:
            _snapshot_v3_resident_windows(
                provider,
                binding,
                bundle=bundle,
                member=ResidentCompletionMember.INGRESS,
                owner_epoch=owner_epoch,
                reader=RawJournalReader(path),
                raw_offset=last_raw_offset,
                normalized_offset=last_event_offset,
                connection_attempts=connection_attempts,
            )
        if status.get("state") == "COMPLETE":
            acquisition_complete = True
            break
        stop_event.wait(0.1)
    if not acquisition_complete and _stop_pauses_session(
        bundle,
        stop_event,
        registration,
    ):
        return _paused_role_evidence(
            AdvancedOptionsProcessKind.INGRESS,
            raw_end_offset=last_raw_offset,
            normalized_end_offset=last_event_offset,
            connection_attempts=connection_attempts,
            journal_generation=str(
                acquisition.authority.journal_generation
            ),
        )
    if last_raw_offset <= 0 or last_event_offset <= 0:
        raise RuntimeError("V3 acquisition journal has no durable data")
    if not _terminal_journal_is_exact(
        registration,
        raw_offset=last_raw_offset,
        event_offset=last_event_offset,
    ):
        # Nov 30: hash the ~10-11 GB journal before the transaction, not inside it (minutes of I/O at the session end
        # held the seal transaction open); same digest, the transaction now only writes the seal.
        sealed_files_sha256 = _journal_file_sha256(path)
        with provider.transaction(APP_ROLE) as unit:
            seal_advanced_journal_cursor(
                unit.cursor,
                registration.journal_generation,
                raw_committed_offset=last_raw_offset,
                normalized_committed_offset=last_event_offset,
                sealed_files_sha256=sealed_files_sha256,
                checked_at=datetime.now(UTC),
            )
    return {
        "status": "COMPLETE",
        "kind": AdvancedOptionsProcessKind.INGRESS.value,
        "raw_end_offset": last_raw_offset,
        "normalized_end_offset": last_event_offset,
        "connection_attempts": connection_attempts,
        "acquisition_owner_id": str(acquisition.owner_id),
        "journal_generation": str(
            acquisition.authority.journal_generation
        ),
        "effects": dict(_EFFECTS),
    }


def _manifest(binding):
    control = binding.enrollment.control_plane
    members = (
        *(
            SubscriptionMember(
                AssetClass.EQUITY,
                ticker,
                ticker,
                MarketChannel.MINUTE_AGGREGATE,
            )
            for ticker in control.universe.equity_tickers
        ),
        *(
            SubscriptionMember(
                AssetClass.OPTION,
                row.contract_ticker,
                row.underlyer,
                channel,
                catalog_version_id=row.catalog_version_id,
            )
            for row in binding.enrollment.activity_selection.contracts
            for channel in (MarketChannel.TRADE, MarketChannel.QUOTE)
        ),
    )
    return SubscriptionManifest(
        version="advanced-options-p8-live-tq-v1",
        session_date=control.session_date,
        universe=UniverseManifest(
            "advanced-options-p8-live-tq-v1",
            control.universe.equity_tickers,
            control.universe.option_underlyings,
        ),
        capability_profile_sha256=control.profile_sha256,
        allocation_policy_sha256=control.slot_set_sha256,
        members=members,
        maximum_option_quote_contracts=len(
            binding.enrollment.activity_selection.contracts
        ),
    )


@dataclass(frozen=True, slots=True)
class _C6ShardLayout:
    shard_map: MaterializerShardMap
    persistent_shards: tuple[C6SubscriptionShard, ...]


def _selection_plan(session_state) -> C6SelectionPlan | None:
    if session_state is None:
        return None
    loader = getattr(session_state, "load_c6_selection_plan", None)
    if not callable(loader):
        return None
    plan = loader()
    if plan is not None and not isinstance(plan, C6SelectionPlan):
        raise TypeError("C6 session selection plan is invalid")
    return plan


def _shard_layout(binding, selection_plan=None) -> _C6ShardLayout:
    contracts = tuple(
        binding.enrollment.activity_selection.contracts
    )
    if selection_plan is None:
        return _C6ShardLayout(
            MaterializerShardMap(
                "advanced-options-p8-market-state-v1",
                1,
                tuple((row.instrument_id, 0) for row in contracts),
            ),
            (),
        )
    selected_tickers = {
        row.contract_ticker for row in contracts
    }
    if selected_tickers != {
        row.contract_ticker for row in selection_plan.members
    }:
        raise ValueError(
            "C6 logical shard membership diverges from enrollment"
        )
    shards = tuple(sorted(
        selection_plan.shards,
        key=lambda row: row.shard_slot,
    ))
    shard_index_by_ticker = {
        ticker: index
        for index, shard in enumerate(shards)
        for ticker in shard.contract_tickers
    }
    if set(shard_index_by_ticker) != selected_tickers:
        raise ValueError("C6 logical shard routing is incomplete")
    return _C6ShardLayout(
        MaterializerShardMap(
            "advanced-options-c6-logical-shards-v1",
            len(shards),
            tuple(
                (
                    row.instrument_id,
                    shard_index_by_ticker[row.contract_ticker],
                )
                for row in contracts
            ),
        ),
        shards,
    )


def _admissions(binding, selection_plan=None):
    shard_map = _shard_layout(binding, selection_plan).shard_map
    return {
        row.contract_ticker: InstrumentAdmission(
            row.instrument_id,
            row.contract_ticker,
            row.underlyer,
            AssetClass.OPTION,
            shard_map.shard_for(row.instrument_id),
        )
        for row in binding.enrollment.activity_selection.contracts
    }


def _shard_map(binding, selection_plan=None):
    return _shard_layout(binding, selection_plan).shard_map


def _source_timestamp_ns(value, unit):
    multipliers = {
        "s": 1_000_000_000,
        "SECOND": 1_000_000_000,
        "ms": 1_000_000,
        "MILLISECOND": 1_000_000,
        "us": 1_000,
        "MICROSECOND": 1_000,
        "ns": 1,
        "NANOSECOND": 1,
    }
    multiplier = multipliers.get(str(unit))
    return (
        None
        if type(value) is not int or multiplier is None
        else value * multiplier
    )


def _persist_c6_market_progress_cursor(
    cursor,
    *,
    selection_plan,
    layout,
    planned,
    state,
    observed_at,
):
    if selection_plan is None:
        return
    for materialized, checkpoint in zip(
        planned.states,
        planned.checkpoints,
    ):
        shard = layout.persistent_shards[materialized.shard_id]
        events = (
            *materialized.quotes,
            *materialized.trades,
        )
        event_times = tuple(row.event_at for row in events)
        watermarks = tuple(
            value
            for value in (
                _source_timestamp_ns(
                    row.source_timestamp,
                    row.source_timestamp_unit,
                )
                for row in events
            )
            if value is not None
        )
        persist_c6_shard_state_cursor(
            cursor,
            selection_generation_id=selection_plan.generation_id,
            shard_id=shard.shard_id,
            state=state,
            message_count=checkpoint.committed_offset,
            byte_count=0,
            reason_codes=(),
            observed_at=observed_at,
        )
        persist_c6_consumer_state_cursor(
            cursor,
            selection_generation_id=selection_plan.generation_id,
            shard_id=shard.shard_id,
            state=C6ConsumerState(
                consumer_name=CANONICAL_MARKET_STATE_OWNER,
                state_version=planned.shard_map.sha256,
                committed_offset=checkpoint.committed_offset,
                event_watermark_ns=(
                    None if not watermarks else max(watermarks)
                ),
                history_start=(
                    None if not event_times else min(event_times)
                ),
                history_end=(
                    None if not event_times else max(event_times)
                ),
                missing_feed_states=(),
                updated_at=observed_at,
            ),
        )


def _run_ingress(
    *,
    package,
    bundle,
    binding,
    provider,
    environment,
    stop_event,
    session_state=None,
):
    control = binding.enrollment.control_plane
    if (
        bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
    ):
        validate_advanced_options_v3_runtime_identity(package, bundle)
        return _run_v3_acquisition_observer(
            package=package,
            bundle=bundle,
            binding=binding,
            provider=provider,
            environment=environment,
            stop_event=stop_event,
            session_state=session_state,
        )
    owner_id, owner_epoch = _lease(
        provider,
        bundle,
        AdvancedOptionsProcessKind.INGRESS,
    )
    root = _journal_root(environment)
    path = _journal_path(root, package)
    shard_map = _shard_map(binding)
    registration = build_advanced_journal_registration(
        root=root,
        path=path,
        journal_generation=control.source_flow.journal_generation,
        plan_id=control.plan_id,
        stream_session_id=control.source_flow.stream_session_ids[0],
        cohort_id=control.cohort_id,
        manifest_id=control.manifest_id,
        session_date=control.session_date,
        owner_epoch=owner_epoch,
        normalizer_version=NORMALIZER_VERSION,
        shard_ids=(0,),
        shard_map_sha256=shard_map.sha256,
    )
    with provider.transaction(APP_ROLE) as unit:
        register_advanced_journal_cursor(unit.cursor, registration)
        mark_advanced_journal_writing_cursor(
            unit.cursor,
            registration.journal_generation,
            checked_at=datetime.now(UTC),
        )

    latest_progress = [None]
    attempts_state = [1]

    def progress(value):
        latest_progress[0] = value
        with provider.transaction(APP_ROLE) as unit:
            update_advanced_journal_offsets_cursor(
                unit.cursor,
                registration.journal_generation,
                raw_committed_offset=value.last_raw_offset,
                normalized_committed_offset=value.last_event_offset,
                bridge_committed_offset=None,
                checked_at=datetime.now(UTC),
            )
        _snapshot_v3_resident_windows(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.INGRESS,
            owner_epoch=owner_epoch,
            reader=RawJournalReader(path),
            raw_offset=value.last_raw_offset,
            normalized_offset=value.last_event_offset,
            connection_attempts=attempts_state[0],
        )

    limits = package["websocket_ingress"]
    buffer = RawMessageBuffer(
        BufferLimits(
            int(limits["decoded_messages"]),
            int(limits["decoded_bytes"]),
            60_000_000_000,
        ),
        monotonic_ns=time.monotonic_ns,
    )
    pump = AdvancedOptionsJournalPump(
        buffer,
        path,
        registration.journal_generation,
        _admissions(binding),
        maximum_batch_messages=500,
        maximum_batch_bytes=min(
            int(limits["maximum_frame_bytes"]) * 4,
            4 * 1024 * 1024,
        ),
        on_progress=progress,
    )
    configuration = GatewayConfiguration(
        MarketFeed.OPTIONS,
        GatewayConfiguration.options().endpoint,
        open_timeout_seconds=int(limits["open_timeout_seconds"]),
        ping_interval_seconds=int(limits["ping_interval_seconds"]),
        ping_timeout_seconds=int(limits["ping_timeout_seconds"]),
        close_timeout_seconds=int(limits["close_timeout_seconds"]),
        maximum_message_bytes=int(limits["maximum_frame_bytes"]),
        library_max_queue=int(limits["library_max_queue"]),
    )
    gateway = AdvancedGateway(
        configuration,
        _manifest(binding),
        buffer,
        api_key=str(environment["POLYGON_API_KEY"]),
        monotonic_ns=time.monotonic_ns,
        session_id_factory=lambda: registration.stream_session_id,
    )

    async def capture():
        attempts = 0
        stop = datetime.fromisoformat(package["window"]["stop_utc"])
        continuous = (
            bundle.get("orchestration", {}).get("catalog_version")
            == STAGE_CATALOG_VERSION_V5
        )
        stop_at = (
            stop
            if continuous
            else min(
                stop,
                control.receipts.options_input_ready.spec.cutoff,
            )
        )
        message_target = (
            int(limits["decoded_messages"])
            if continuous
            else min(int(limits["decoded_messages"]), 2_000)
        )
        while (
            not stop_event.is_set()
            and datetime.now(UTC) < stop_at
            and attempts < int(limits["connection_attempts"])
            and gateway.received_messages < message_target
        ):
            attempts += 1
            attempts_state[0] = attempts
            remaining = max(
                0.1,
                (stop_at - datetime.now(UTC)).total_seconds(),
            )
            try:
                await asyncio.wait_for(
                    gateway.run_session(
                        maximum_market_messages=message_target
                    ),
                    timeout=remaining,
                )
            except asyncio.TimeoutError:
                break
            if gateway.received_messages >= message_target:
                break
            if attempts < int(limits["connection_attempts"]):
                await asyncio.sleep(min(5.0 * (2 ** (attempts - 1)), 60.0))
        if continuous:
            while (
                not stop_event.is_set()
                and datetime.now(UTC) < stop_at
            ):
                value = latest_progress[0]
                if value is not None:
                    _snapshot_v3_resident_windows(
                        provider,
                        binding,
                        bundle=bundle,
                        member=ResidentCompletionMember.INGRESS,
                        owner_epoch=owner_epoch,
                        reader=RawJournalReader(path),
                        raw_offset=value.last_raw_offset,
                        normalized_offset=value.last_event_offset,
                        connection_attempts=max(1, attempts),
                    )
                await asyncio.sleep(0.1)
        return attempts

    pump.start()
    try:
        attempts = asyncio.run(capture())
    finally:
        pump.request_stop()
    final = pump.join(30)
    if final.last_raw_offset <= 0 or final.last_event_offset <= 0:
        raise RuntimeError("P8 ingress captured no canonical T/Q data")
    channels = {
        row.event_kind
        for row in RawJournalReader(path).read_normalized_after(
            0,
            limit=final.last_event_offset,
        )
    }
    if channels != {MarketChannel.TRADE, MarketChannel.QUOTE}:
        raise RuntimeError("P8 ingress did not capture exact T/Q membership")
    sealed_files_sha256 = _journal_file_sha256(path)  # Nov 30: outside the transaction (see the observer seal)
    with provider.transaction(APP_ROLE) as unit:
        seal_advanced_journal_cursor(
            unit.cursor,
            registration.journal_generation,
            raw_committed_offset=final.last_raw_offset,
            normalized_committed_offset=final.last_event_offset,
            sealed_files_sha256=sealed_files_sha256,
            checked_at=datetime.now(UTC),
        )
    evidence = {
        "status": "COMPLETE",
        "kind": AdvancedOptionsProcessKind.INGRESS.value,
        "raw_end_offset": final.last_raw_offset,
        "normalized_end_offset": final.last_event_offset,
        "connection_attempts": attempts,
        "effects": dict(_EFFECTS),
    }
    if (
        bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
    ):
        _snapshot_v3_resident_windows(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.INGRESS,
            owner_epoch=owner_epoch,
            reader=RawJournalReader(path),
            raw_offset=final.last_raw_offset,
            normalized_offset=final.last_event_offset,
            connection_attempts=attempts,
        )
    else:
        _record_v3_resident_completion(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.INGRESS,
            journal_generation=registration.journal_generation,
            owner_epoch=owner_epoch,
            ending_offset=final.last_event_offset,
            evidence=evidence,
        )
    return evidence


MARKET_STATE_SHARD_PROCESSES_ENVIRONMENT = "REALTIME_V3_MARKET_STATE_SHARD_PROCESSES"
V3_MARKET_STATE_CHILD_RESTART_SECONDS = (1.0, 30.0)
V3_MARKET_STATE_CHILD_STOP_SECONDS = 20.0


def market_state_shard_processes_mode(environment) -> str:
    """Nov 24 (DESIGN pipeline-concurrency 2.8, build step 10). OFF (unset, the default): the market-state role's one
    loop, as before. ON (the V3 loop, the only one since C9): one child process per shard, each reading only its
    own shard's journal records and writing its own shard's state under the same lease key and checkpoint row as the
    one-loop role; this process keeps the detector router and is the only writer of the window completion, from the
    shard checkpoints in rt.consumer_checkpoints. Any other value fails at first use."""
    raw = (environment or {}).get(MARKET_STATE_SHARD_PROCESSES_ENVIRONMENT)
    value = "" if raw is None else str(raw).strip().upper()
    if value in ("", "OFF"):
        return "OFF"
    if value == "ON":
        return "ON"
    raise ValueError(
        f"{MARKET_STATE_SHARD_PROCESSES_ENVIRONMENT} must be OFF or ON, not {str(raw)[:40]!r}"
    )


MARKET_STATE_ROUTER_READ_ENVIRONMENT = "REALTIME_V3_MARKET_STATE_ROUTER_READ"


def market_state_router_read_mode(environment) -> str:
    """Nov 24 (r172). Only with REALTIME_V3_MARKET_STATE_SHARD_PROCESSES=ON, where the parent reads the stream a
    second time for the detector router (61 % of the one loop's CPU in the Nov 20 replay, most of it building full
    records). FULL (unset, the default): that read as in r171. LEAN: the router is fed from
    `read_normalized_router_view_after`, the same events with only the fields the router uses. The router's state is
    the same either way. Any other value fails at first use; the one-loop role never reads this."""
    raw = (environment or {}).get(MARKET_STATE_ROUTER_READ_ENVIRONMENT)
    value = "" if raw is None else str(raw).strip().upper()
    if value in ("", "FULL"):
        return "FULL"
    if value == "LEAN":
        return "LEAN"
    raise ValueError(
        f"{MARKET_STATE_ROUTER_READ_ENVIRONMENT} must be FULL or LEAN, not {str(raw)[:40]!r}"
    )


def _market_state_shard_resource(control, journal_generation, shard_map, shard_id) -> str:
    """The shard lease key of the one-loop role (same text), so OFF and ON exclude each other per shard."""
    return (
        f"{CANONICAL_MARKET_STATE_OWNER}:{control.cohort_id}:"
        f"{journal_generation}:"
        f"{shard_map.sha256}:{shard_id}"
    )


def _market_state_shard_child_payload(
    *, bundle, binding, environment, selection_plan, layout, owner_id, journal_generation, late_point,
):
    """What a shard child needs, as one picklable mapping (children are spawned, not forked: this process holds
    database connections and threads). The binding and the selection plan do not pickle (measured on a real session:
    recursion depth, read-only mappings), and a child uses little of them: the cohort, the source-flow identity, the
    shard map and the stored shard / selection ids. Those go in as plain values and the child checks the shard map's
    hash. None when the payload does not survive a pickle round trip: the caller then runs the one-loop role."""
    import pickle

    from .journal import journal_fast_read_in_process

    control = binding.enrollment.control_plane
    payload = {
        "bundle": bundle,
        "environment": dict(environment),
        # Nov 26 (port onto main): since r189 the journal fast read is a process flag the role sets at start, not an
        # environment switch; a spawned child starts with fresh module state, so it takes the parent's setting here.
        "journal_fast_read": journal_fast_read_in_process(),
        "owner_id": owner_id,
        "journal_generation": journal_generation,
        "late_point": late_point,
        "cohort_id": control.cohort_id,
        "source_flow": control.source_flow,
        "shard_map": (layout.shard_map.version, layout.shard_map.shard_count, tuple(layout.shard_map.assignments)),
        "shard_map_sha256": layout.shard_map.sha256,
        "persistent_shard_ids": tuple(shard.shard_id for shard in layout.persistent_shards),
        "selection_generation_id": None if selection_plan is None else selection_plan.generation_id,
    }
    try:
        restored = pickle.loads(pickle.dumps(payload))
        if restored != payload or _market_state_shard_child_layout(restored).shard_map.sha256 != layout.shard_map.sha256:
            raise ValueError("the payload changed in a pickle round trip")
    except Exception as error:  # noqa: BLE001 - the one-loop role is the fallback
        _LOGGER.error(
            "advanced_options_market_state_shard_processes mode=ON inactive=PAYLOAD_NOT_PICKLABLE error=%s",
            f"{type(error).__name__}: {str(error)[:200]}",
        )
        return None
    return payload


def _market_state_shard_child_layout(payload) -> _C6ShardLayout:
    """The parent's shard layout rebuilt from the payload: the same shard map (hash checked) and, per shard, the
    stored shard id (all a child uses of a persistent shard)."""
    from types import SimpleNamespace

    version, shard_count, assignments = payload["shard_map"]
    shard_map = MaterializerShardMap(version, shard_count, tuple(tuple(row) for row in assignments))
    if shard_map.sha256 != payload["shard_map_sha256"]:
        raise RuntimeError("P8 market-state shard child received another shard map")
    return _C6ShardLayout(
        shard_map,
        tuple(SimpleNamespace(shard_id=shard_id) for shard_id in payload["persistent_shard_ids"]),
    )


def _market_state_checkpoint_offsets(provider, control, journal_generation, shard_ids) -> dict[int, int]:
    """Each shard's committed offset as stored (0 without a checkpoint): what the completion writer reads."""
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT shard_id,committed_offset FROM rt.consumer_checkpoints "
            "WHERE consumer_name=%s AND cohort_id=%s AND journal_generation=%s AND shard_id=ANY(%s)",
            (CANONICAL_MARKET_STATE_OWNER, str(control.cohort_id), str(journal_generation), list(shard_ids)),
        )
        rows = unit.cursor.fetchall()
    offsets = {shard_id: 0 for shard_id in shard_ids}
    for row in rows:
        offsets[int(row[0])] = int(row[1])
    return offsets


def _market_state_shard_child_read_mode(payload) -> bool:
    """The parent role's journal read mode in this child (before any reader is built): the fast read when the parent
    had it (r189: the market-state role always does, `scripts/run_advanced_options_v3_production.py`)."""
    if payload.get("journal_fast_read"):
        from .journal import use_journal_fast_read

        use_journal_fast_read()
        return True
    return False


def _market_state_shard_child_main(payload, shard_id, stop, finish) -> None:
    """Entry point of one shard child (a spawned process). `stop`: leave now (pause or shutdown). `finish`: the
    journal is drained and every shard has caught up; mark this shard's progress READY and leave."""
    import logging as _logging
    import os as _os

    if not _logging.getLogger().handlers:
        _logging.basicConfig(level=_logging.WARNING, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    _market_state_shard_child_read_mode(payload)
    environment = payload["environment"]
    parent = _os.getppid()
    provider, pool = _provider(environment)
    try:
        _run_market_state_shard_child(
            provider=provider, payload=payload, shard_id=shard_id, stop=stop, finish=finish,
            orphaned=lambda: _os.getppid() != parent,
        )
    finally:
        pool.closeall()


def _run_market_state_shard_child(*, provider, payload, shard_id, stop, finish, orphaned=lambda: False) -> int:
    """One shard of the market-state role: the per-shard half of `_run_market_state`'s V3 loop with the journal read
    filtered to this shard. Claims the shard lease, restores the shard checkpoint, then plans, persists and commits
    slices exactly as the one-loop role does (same transaction, same writers). Returns the committed offset."""
    from types import SimpleNamespace

    bundle, environment, owner_id = payload["bundle"], payload["environment"], payload["owner_id"]
    journal_generation, late_point = payload["journal_generation"], payload["late_point"]
    # Stand-ins carrying exactly what this loop reads of the control plane and the selection plan.
    control = SimpleNamespace(cohort_id=payload["cohort_id"], source_flow=payload["source_flow"])
    selection_plan = (
        None if payload["selection_generation_id"] is None
        else SimpleNamespace(generation_id=payload["selection_generation_id"])
    )
    registration = None
    while registration is None:
        registration = _registration(provider, journal_generation)
        if registration is None:
            if stop.is_set() or orphaned():
                return 0
            time.sleep(0.1)
    source = AdvancedOptionsJournalSource(
        root=_journal_root(environment),
        registration=registration,
        source_flow=control.source_flow,
        reader_factory=PersistentRawJournalReader,
    )
    hold_controller = (
        _ResidentConsumerHoldController(provider, bundle, source)
        if bundle.get("orchestration", {}).get("catalog_version") == STAGE_CATALOG_VERSION_V5
        else None
    )
    layout = _market_state_shard_child_layout(payload)
    leases = AdvancedOptionsPostgresLeasePort(provider)
    resource = _market_state_shard_resource(control, journal_generation, layout.shard_map, shard_id)
    consumer = None
    shard_epoch = None
    last_planned = None
    first_checkpoint_logged = False
    retry_not_before = 0.0
    next_registration_at = 0.0
    lease_renewed_at = 0.0
    idle_wait = V3_MARKET_STATE_IDLE_WAIT_SECONDS[0]
    current = registration
    _LOGGER.warning("advanced_options_market_state_shard_child shard=%s started", shard_id)
    try:
        while True:
            if stop.is_set() or orphaned():
                break
            if time.monotonic() >= next_registration_at:
                current = _registration(provider, journal_generation)
                next_registration_at = time.monotonic() + V3_MARKET_STATE_HOUSEKEEPING_SECONDS
            if current is not None:
                source.registration = current
            if hold_controller is not None:
                hold_controller.apply(source)
            made_progress = False
            if consumer is None and time.monotonic() >= retry_not_before:
                shard_epoch = leases.acquire(resource, owner_id, lease_seconds=30, now=datetime.now(UTC))
                if shard_epoch is None:
                    retry_not_before = time.monotonic() + 1.0
                else:
                    try:
                        with provider.transaction(APP_ROLE, read_only=True) as unit:
                            restored = load_advanced_options_market_state_cursor(
                                unit.cursor,
                                consumer_name=CANONICAL_MARKET_STATE_OWNER,
                                cohort_id=control.cohort_id,
                                journal_generation=journal_generation,
                                shard_map=layout.shard_map,
                                shard_ids=(shard_id,),
                            )
                        start_source = "CHECKPOINT" if restored else "FIRST_FRAME"
                        if not restored and late_point is not None:
                            restored = (dataclass_replace(
                                initial_materializer_state(layout.shard_map, shard_id),
                                scanned_offset=late_point[2],
                            ),)
                            start_source = "LATE_POINT"
                        consumer = AdvancedOptionsMarketStateConsumer(
                            source=source,
                            cohort_id=control.cohort_id,
                            shard_map=layout.shard_map,
                            owner_epoch=shard_epoch,
                            states=restored,
                            owned_shard_ids=(shard_id,),
                        )
                        lease_renewed_at = time.monotonic()
                        first_checkpoint_logged = False
                        _LOGGER.warning(
                            "advanced_options_market_state_shard_child shard=%s claimed lease_epoch=%s start=%s "
                            "start_offset=%s",
                            shard_id, shard_epoch, start_source, consumer.committed_offset,
                        )
                    except Exception:
                        leases.release(resource, owner_id, shard_epoch)
                        shard_epoch = None
                        raise
            if consumer is not None:
                observed_at = datetime.now(UTC)
                try:
                    records, scanned_through = source.read_normalized_shard_after(
                        consumer.committed_offset,
                        shard_id=shard_id,
                        limit=10_000,
                    )
                    if scanned_through > consumer.committed_offset:
                        planned = consumer.plan_slice(
                            maximum_records=10_000,
                            records=records,
                            filtered_through=scanned_through,
                        )
                        with provider.transaction(APP_ROLE) as unit:
                            persist_advanced_options_market_state_slice_cursor(
                                unit.cursor,
                                cohort_id=control.cohort_id,
                                journal_generation=journal_generation,
                                planned=planned,
                                owner_id=owner_id,
                                batch_executor=execute_batch,
                                lease_resource_key=resource,
                            )
                            _persist_c6_market_progress_cursor(
                                unit.cursor,
                                selection_plan=selection_plan,
                                layout=layout,
                                planned=planned,
                                state=C6ShardState.WARMING,
                                observed_at=observed_at,
                            )
                        consumer.commit_slice(planned)
                        last_planned = planned
                        made_progress = True
                        if not first_checkpoint_logged:
                            first_checkpoint_logged = True
                            _LOGGER.warning(
                                "advanced_options_market_state_shard_child shard=%s first_checkpoint offset=%s "
                                "records=%s",
                                shard_id, consumer.committed_offset, planned.record_count,
                            )
                    if time.monotonic() - lease_renewed_at >= V3_MARKET_STATE_LEASE_RENEW_SECONDS:
                        if not leases.renew(
                            resource, owner_id, shard_epoch, lease_seconds=30, now=datetime.now(UTC),
                        ):
                            raise RuntimeError("P8 market-state logical shard lease was lost")
                        lease_renewed_at = time.monotonic()
                except Exception as error:
                    _LOGGER.error(
                        "advanced_options_market_state_shard_child shard=%s failure=%s",
                        shard_id, f"{type(error).__name__}: {str(error)[:200]}",
                    )
                    _market_state_record_shard_failure(
                        provider, selection_plan, layout, shard_id, consumer, error, observed_at,
                    )
                    leases.release(resource, owner_id, shard_epoch)
                    consumer, shard_epoch = None, None
                    retry_not_before = time.monotonic() + 1.0
            if finish.is_set() and not made_progress:
                break
            if not made_progress:
                stop.wait(idle_wait)
                idle_wait = min(V3_MARKET_STATE_IDLE_WAIT_SECONDS[1], idle_wait * 1.5)
            else:
                idle_wait = V3_MARKET_STATE_IDLE_WAIT_SECONDS[0]
        if finish.is_set() and not stop.is_set() and last_planned is not None:
            with provider.transaction(APP_ROLE) as unit:
                _persist_c6_market_progress_cursor(
                    unit.cursor,
                    selection_plan=selection_plan,
                    layout=layout,
                    planned=last_planned,
                    state=C6ShardState.READY,
                    observed_at=datetime.now(UTC),
                )
        return 0 if consumer is None else consumer.committed_offset
    finally:
        if shard_epoch is not None:
            leases.release(resource, owner_id, shard_epoch)
        reader = getattr(source, "_reader", None)
        if isinstance(reader, PersistentRawJournalReader):
            reader.close()
        _LOGGER.warning("advanced_options_market_state_shard_child shard=%s stopped", shard_id)


def _market_state_record_shard_failure(provider, selection_plan, layout, shard_id, consumer, error, observed_at):
    """`_run_market_state`'s record_shard_failure, for a shard child (same rows)."""
    if selection_plan is None:
        raise error
    reason = ("MARKET_STATE_" + type(error).__name__.upper())[:160]
    shard = layout.persistent_shards[shard_id]
    with provider.transaction(APP_ROLE) as unit:
        persist_c6_shard_state_cursor(
            unit.cursor,
            selection_generation_id=selection_plan.generation_id,
            shard_id=shard.shard_id,
            state=C6ShardState.FAILED,
            message_count=consumer.committed_offset,
            byte_count=0,
            reason_codes=(reason,),
            observed_at=observed_at,
        )
        persist_c6_consumer_state_cursor(
            unit.cursor,
            selection_generation_id=selection_plan.generation_id,
            shard_id=shard.shard_id,
            state=C6ConsumerState(
                consumer_name=CANONICAL_MARKET_STATE_OWNER,
                state_version=layout.shard_map.sha256,
                committed_offset=consumer.committed_offset,
                event_watermark_ns=None,
                history_start=None,
                history_end=None,
                missing_feed_states=(reason,),
                updated_at=observed_at,
            ),
        )


class _SharedFlag:
    """A one-way flag the parent sets and the shard children read: one byte of shared memory, no lock.

    Not `multiprocessing.Event`: its `set()` notifies through a condition and waits for every process sleeping in
    `wait()` to answer, so a child killed while it waited (out of memory, a crash) left the parent blocked in `set()`
    for ever - found in the Nov 24 stage-2 replay, where the role could not end after two children had been killed.
    Here nothing is shared but the byte: a dead reader cannot hold anything, and `wait` is a bounded sleep."""

    def __init__(self) -> None:
        from multiprocessing.sharedctypes import RawValue

        self._value = RawValue("b", 0)

    def set(self) -> None:
        self._value.value = 1

    def is_set(self) -> bool:
        return self._value.value != 0

    def wait(self, timeout: float) -> bool:
        deadline = time.monotonic() + max(0.0, float(timeout))
        while not self.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.05, remaining))
        return self.is_set()


class _MarketStateShardChildren:
    """Starts, watches and stops the shard children. A child that exits is started again after 1 s, doubling to 30 s
    while it keeps failing, and every restart is logged with its shard and count: no silent crash loop."""

    def __init__(self, payload, shard_ids, *, target=None, context=None):
        import multiprocessing

        self._context = context or multiprocessing.get_context("spawn")
        self._target = target or _market_state_shard_child_main
        self._payload = payload
        self.shard_ids = tuple(shard_ids)
        self.stop = _SharedFlag()
        self.finish = _SharedFlag()
        self._processes = {}
        self._started_at = {}
        self._not_before = {shard_id: 0.0 for shard_id in self.shard_ids}
        self._delay = {shard_id: V3_MARKET_STATE_CHILD_RESTART_SECONDS[0] for shard_id in self.shard_ids}
        self.restarts = {shard_id: 0 for shard_id in self.shard_ids}

    def supervise(self) -> None:
        now = time.monotonic()
        for shard_id in self.shard_ids:
            process = self._processes.get(shard_id)
            if process is not None and process.is_alive():
                if now - self._started_at[shard_id] >= 60.0:
                    self._delay[shard_id] = V3_MARKET_STATE_CHILD_RESTART_SECONDS[0]
                continue
            if process is not None:
                self.restarts[shard_id] += 1
                _LOGGER.error(
                    "advanced_options_market_state_shard_child_exit shard=%s exitcode=%s restart=%s next_in=%.0fs",
                    shard_id, process.exitcode, self.restarts[shard_id], self._delay[shard_id],
                )
                process.join(timeout=0)
                self._processes[shard_id] = None
                self._not_before[shard_id] = now + self._delay[shard_id]
                self._delay[shard_id] = min(
                    V3_MARKET_STATE_CHILD_RESTART_SECONDS[1], self._delay[shard_id] * 2,
                )
            if now < self._not_before[shard_id]:
                continue
            process = self._context.Process(
                target=self._target,
                args=(self._payload, shard_id, self.stop, self.finish),
                name=f"market-state-shard-{shard_id}",
                daemon=True,
            )
            process.start()
            self._processes[shard_id] = process
            self._started_at[shard_id] = now
            _LOGGER.warning(
                "advanced_options_market_state_shard_child_start shard=%s pid=%s restart=%s",
                shard_id, process.pid, self.restarts[shard_id],
            )

    def close(self, *, finished: bool) -> dict[int, object]:
        """Ask every child to leave (after marking READY when `finished`), wait, then terminate what is left."""
        (self.finish if finished else self.stop).set()
        deadline = time.monotonic() + V3_MARKET_STATE_CHILD_STOP_SECONDS
        codes = {}
        for shard_id, process in self._processes.items():
            if process is None:
                continue
            process.join(timeout=max(0.0, deadline - time.monotonic()))
            if process.is_alive():
                _LOGGER.error("advanced_options_market_state_shard_child_terminate shard=%s", shard_id)
                self.stop.set()
                process.join(timeout=2.0)
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=5.0)
            codes[shard_id] = process.exitcode
        self.stop.set()
        return codes


def _run_market_state_shard_parent(
    *,
    payload,
    bundle,
    binding,
    provider,
    stop_event,
    owner_epoch,
    registration,
    source,
    hold_controller,
    hold_recorder,
    selection_plan,
    layout,
    detector_router,
    late_point,
    late_cutoff,
    single_pass,
    children_factory=None,
    router_read="FULL",
):
    """The market-state role with REALTIME_V3_MARKET_STATE_SHARD_PROCESSES=ON: no shard work here. This process
    supervises the shard children, runs the detector router (its own journal read, as the one-loop role does when
    there is no shared read) and is the one writer of the window completion: the barrier snapshot at the lowest shard
    checkpoint stored in rt.consumer_checkpoints, so a window completes only when every shard has reached it."""
    control = binding.enrollment.control_plane
    journal_generation = registration.journal_generation
    shard_ids = tuple(range(layout.shard_map.shard_count))
    committed_offsets = _market_state_checkpoint_offsets(provider, control, journal_generation, shard_ids)
    late_started = {"cutoff": late_cutoff}
    if late_point is not None and any(offset == 0 for offset in committed_offsets.values()):
        late_started["cutoff"] = late_point[0]  # a shard without a checkpoint starts at the late point
    _LOGGER.warning(
        "advanced_options_market_state_shard_processes mode=ON shards=%s start=%s stored_offsets=%s%s",
        len(shard_ids),
        "FIRST_FRAME offset=0" if late_point is None else (
            f"LATE_POINT offset={late_point[2]} cutoff={late_point[0].isoformat()}"
        ),
        ",".join(f"{shard_id}:{committed_offsets[shard_id]}" for shard_id in shard_ids),
        " single_pass=IGNORED" if single_pass else "",
    )
    if detector_router is not None and router_read != "FULL":
        _LOGGER.warning("advanced_options_market_state_router_read mode=%s", router_read)
    children = (children_factory or _MarketStateShardChildren)(payload, shard_ids)
    routing_retry_not_before = 0.0
    routing_failure = None
    completed_offset = 0
    snapshot_reader = PersistentRawJournalReader(source.path)
    next_registration_at = 0.0
    next_snapshot_at = 0.0
    last_snapshot_offset = -1
    idle_wait = V3_MARKET_STATE_IDLE_WAIT_SECONDS[0]
    current = None
    resident_hold = None
    finished = False

    def record_routing_failure(error, observed_at):
        if selection_plan is None:
            raise error
        reason = ("DETECTOR_ROUTING_" + type(error).__name__.upper())[:160]
        with provider.transaction(APP_ROLE) as unit:
            for shard_id, shard in enumerate(layout.persistent_shards):
                persist_c6_consumer_state_cursor(
                    unit.cursor,
                    selection_generation_id=selection_plan.generation_id,
                    shard_id=shard.shard_id,
                    state=C6ConsumerState(
                        consumer_name="advanced-options-detector-routing-v1",
                        state_version=layout.shard_map.sha256,
                        committed_offset=committed_offsets[shard_id],
                        event_watermark_ns=None,
                        history_start=None,
                        history_end=None,
                        missing_feed_states=(reason,),
                        updated_at=observed_at,
                    ),
                )
        return reason

    try:
        while True:
            if time.monotonic() >= next_registration_at:
                current = _registration(provider, journal_generation)
                next_registration_at = time.monotonic() + V3_MARKET_STATE_HOUSEKEEPING_SECONDS
            if current is not None:
                source.registration = current
            if hold_controller is not None:
                resident_hold = hold_controller.apply(source)
                if hold_recorder is not None:
                    hold_recorder.observe(resident_hold)
            now = datetime.now(UTC)
            monotonic_now = time.monotonic()
            made_progress = False
            children.supervise()
            if detector_router is not None and monotonic_now >= routing_retry_not_before:
                try:
                    routing_records = tuple((
                        source.read_normalized_router_view_after
                        if router_read == "LEAN"
                        else source.read_normalized_after
                    )(
                        detector_router.state.committed_event_offset,
                        limit=10_000,
                    ))
                    if routing_records:
                        routed = detector_router.process(routing_records)
                        with provider.transaction(APP_ROLE) as unit:
                            persist_advanced_options_detector_routing_state_cursor(
                                unit.cursor,
                                selection_generation_id=selection_plan.generation_id,
                                state=routed.state,
                                updated_at=now,
                            )
                        detector_router = AdvancedOptionsBoundedDetectorRouter(
                            allocation=detector_router.allocation,
                            state=routed.state,
                        )
                        made_progress = True
                    routing_failure = None
                except Exception as error:
                    routing_failure = record_routing_failure(error, now)
                    routing_retry_not_before = time.monotonic() + 1.0
            committed_offsets = _market_state_checkpoint_offsets(provider, control, journal_generation, shard_ids)
            completed_offset = min(committed_offsets.values())
            if hold_recorder is not None:
                hold_recorder.check_consumer(resident_hold, normalized_offset=max(committed_offsets.values()))
            if completed_offset != last_snapshot_offset or time.monotonic() >= next_snapshot_at:
                if completed_offset != last_snapshot_offset:
                    made_progress = True
                _snapshot_v3_resident_windows(
                    provider,
                    binding,
                    bundle=bundle,
                    member=ResidentCompletionMember.MARKET_STATE,
                    owner_epoch=owner_epoch,
                    reader=snapshot_reader,
                    raw_offset=0,
                    normalized_offset=completed_offset,
                    shard_map_sha256_value=layout.shard_map.sha256,
                    shard_ids_value=shard_ids,
                    minimum_cutoff=late_started["cutoff"],
                )
                last_snapshot_offset = completed_offset
                next_snapshot_at = time.monotonic() + V3_MARKET_STATE_HOUSEKEEPING_SECONDS
            if _stop_pauses_session(bundle, stop_event, current):
                return _paused_role_evidence(
                    AdvancedOptionsProcessKind.MARKET_STATE,
                    normalized_end_offset=completed_offset,
                )
            if (
                current is not None
                and current.status in {"DRAINING", "DRAINED"}
                and all(
                    offset >= current.normalized_committed_offset
                    for offset in committed_offsets.values()
                )
                and (
                    detector_router is None
                    or (
                        routing_failure is None
                        and detector_router.state.committed_event_offset
                        >= current.normalized_committed_offset
                    )
                )
            ):
                finished = True
                break
            if not made_progress:
                if stop_event.is_set():
                    time.sleep(0.05)
                else:
                    stop_event.wait(idle_wait)
                    idle_wait = min(V3_MARKET_STATE_IDLE_WAIT_SECONDS[1], idle_wait * 1.5)
            else:
                idle_wait = V3_MARKET_STATE_IDLE_WAIT_SECONDS[0]
    finally:
        exit_codes = children.close(finished=finished)
        for reader in (snapshot_reader, getattr(source, "_reader", None)):
            if isinstance(reader, PersistentRawJournalReader):
                reader.close()
    committed_offsets = _market_state_checkpoint_offsets(provider, control, journal_generation, shard_ids)
    completed_offset = min(committed_offsets.values())
    if completed_offset <= 0:
        raise RuntimeError("P8 market-state consumed no normalized data")
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        final_states = load_advanced_options_market_state_cursor(
            unit.cursor,
            consumer_name=CANONICAL_MARKET_STATE_OWNER,
            cohort_id=control.cohort_id,
            journal_generation=journal_generation,
            shard_map=layout.shard_map,
            shard_ids=shard_ids,
        )
    routing_state = None if detector_router is None else detector_router.state
    routing_duration_seconds = (
        None
        if routing_state is None
        or routing_state.first_event_ns is None
        or routing_state.last_event_ns is None
        or routing_state.last_event_ns <= routing_state.first_event_ns
        else (routing_state.last_event_ns - routing_state.first_event_ns) / 1_000_000_000
    )
    evidence = {
        "status": "COMPLETE",
        "kind": AdvancedOptionsProcessKind.MARKET_STATE.value,
        "normalized_end_offset": completed_offset,
        "state_sha256": canonical_sha256(tuple(final_states)),
        "shard_map_sha256": layout.shard_map.sha256,
        "shard_ids": list(shard_ids),
        "shard_processes": {
            "restarts": {str(shard_id): count for shard_id, count in children.restarts.items()},
            "exit_codes": {str(shard_id): code for shard_id, code in exit_codes.items()},
        },
        "detector_routing": (
            None
            if routing_state is None
            else {
                "allocation_sha256": routing_state.allocation_sha256,
                "route_entry_count": detector_router.route_entry_count,
                "scanned_event_count": routing_state.scanned_event_count,
                "processed_detail_bytes": routing_state.processed_detail_bytes,
                "detector_invocation_counts": dict(routing_state.detector_invocation_counts),
                "irrelevant_event_count": routing_state.irrelevant_event_count,
                "cadence_skip_count": routing_state.cadence_skip_count,
                "readiness_skip_count": routing_state.readiness_skip_count,
                "quote_cache_size": len(routing_state.quote_contract_tickers),
                "factual_volume_cache_size": len(routing_state.factual_volume),
                "observed_duration_seconds": routing_duration_seconds,
                "observed_events_per_second": (
                    None
                    if routing_duration_seconds is None
                    else routing_state.scanned_event_count / routing_duration_seconds
                ),
                "observed_detail_bytes_per_second": (
                    None
                    if routing_duration_seconds is None
                    else routing_state.processed_detail_bytes / routing_duration_seconds
                ),
                "checkpoint_lag_events": max(
                    0,
                    source.registration.normalized_committed_offset - routing_state.committed_event_offset,
                ),
                "safe_capacity_claimed": False,
            }
        ),
        "effects": dict(_EFFECTS),
    }
    if bundle.get("orchestration", {}).get("catalog_version") == STAGE_CATALOG_VERSION_V5:
        _snapshot_v3_resident_windows(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.MARKET_STATE,
            owner_epoch=owner_epoch,
            reader=RawJournalReader(source.path),
            raw_offset=0,
            normalized_offset=completed_offset,
            shard_map_sha256_value=layout.shard_map.sha256,
            shard_ids_value=shard_ids,
        )
    else:
        _record_v3_resident_completion(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.MARKET_STATE,
            journal_generation=journal_generation,
            owner_epoch=owner_epoch,
            ending_offset=completed_offset,
            evidence=evidence,
        )
    return evidence


def _run_market_state(
    *,
    package,
    bundle,
    binding,
    provider,
    environment,
    stop_event,
    session_state=None,
):
    control = binding.enrollment.control_plane
    owner_id, owner_epoch = _lease(
        provider,
        bundle,
        AdvancedOptionsProcessKind.MARKET_STATE,
    )
    registration = _wait_registration(
        provider,
        control.source_flow.journal_generation,
        stop_event,
    )
    # V3-1 (Nov 11, docs/g102/G102_V3_1_DESIGN.md): the V3 loop (housekeeping on timers, one shared journal read, a
    # kept-open SQLite connection, idle backoff). G102 C9 (Nov 28): the only loop; the P8 loop and its switch are gone.
    # V3-1.4 / R81 item 1 (Nov 15): REALTIME_V3_MARKET_STATE_SINGLE_PASS=ON computes every shard's next state in one
    # pass over the V3 shared read (OFF, the default: each shard consumer scans every record). Invalid value: fails here.
    single_pass = market_state_single_pass_mode(environment) == "ON"
    source = AdvancedOptionsJournalSource(
        root=_journal_root(environment),
        registration=registration,
        source_flow=control.source_flow,
        reader_factory=PersistentRawJournalReader,
    )
    hold_controller = (
        _ResidentConsumerHoldController(
            provider,
            bundle,
            source,
        )
        if bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
        else None
    )
    hold_recorder = _resident_hold_recorder("MARKET_STATE", hold_controller)  # G102 R102 follow-up
    selection_plan = _selection_plan(session_state)
    layout = _shard_layout(binding, selection_plan)
    leases = AdvancedOptionsPostgresLeasePort(provider)
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        detector_routing_state = (
            None
            if selection_plan is None
            or selection_plan.admission_profile_version
            not in _ROUTED_ADMISSION_PROFILES
            else load_advanced_options_detector_routing_state_cursor(
                unit.cursor,
                selection_generation_id=(
                    selection_plan.generation_id
                ),
            )
        )
    # R67: shards and the router that have no checkpoint start at the journal point two minutes before now instead of
    # offset 0 (see realtime/options_late_start.py). Permanent since r189 (was REALTIME_V3_OPTIONS_LATE_START=ON on
    # market-state, live since Nov 13); it applied with the V3 loop, which is the only loop since C9.
    # G102 R67 follow-up: the first-frame start (REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME) is removed in switch
    # batch 2; it never applied live, the late start always ran.
    late_point = options_late_start_point(source.path)
    if late_point is not None and late_point[2] > 0:
        _LOGGER.warning(
            "advanced_options_market_state_late_start cutoff=%s raw=%s event=%s",
            late_point[0].isoformat(), late_point[1], late_point[2],
        )
    else:
        late_point = None
    late_started = {"cutoff": None}
    detector_router = None
    if (
        selection_plan is not None
        and selection_plan.admission_profile_version
        in _ROUTED_ADMISSION_PROFILES
    ):
        routing_allocation = activity_momentum_allocation_from_payload(
            selection_plan.allocation_document
        )
        if detector_routing_state is None and late_point is not None:
            detector_routing_state = AdvancedOptionsDetectorRoutingState(
                allocation_sha256=routing_allocation.allocation_sha256,
                committed_event_offset=late_point[2],
                quote_contract_tickers=(),
                factual_volume=(),
                cadence_clocks_ns=(),
                detector_invocation_counts=(),
                scanned_event_count=0,
                processed_detail_bytes=0,
                first_event_ns=None,
                last_event_ns=None,
                irrelevant_event_count=0,
                cadence_skip_count=0,
                readiness_skip_count=0,
                suppressed_output_count=0,
            )
            late_started["cutoff"] = late_point[0]
        detector_router = AdvancedOptionsBoundedDetectorRouter(
            allocation=routing_allocation,
            state=detector_routing_state,
        )
    # Nov 24 (DESIGN pipeline-concurrency 2.8): REALTIME_V3_MARKET_STATE_SHARD_PROCESSES=ON runs one child process per
    # shard and keeps the router and the window completion here. Unset / OFF, nothing below this block differs from
    # before. An invalid value fails here.
    if market_state_shard_processes_mode(environment) == "ON":
        payload = _market_state_shard_child_payload(
            bundle=bundle, binding=binding, environment=environment, selection_plan=selection_plan,
            layout=layout, owner_id=owner_id, journal_generation=registration.journal_generation,
            late_point=late_point,
        )
        if payload is not None:
            return _run_market_state_shard_parent(
                payload=payload, bundle=bundle, binding=binding, provider=provider, stop_event=stop_event,
                owner_epoch=owner_epoch, registration=registration, source=source,
                hold_controller=hold_controller, hold_recorder=hold_recorder, selection_plan=selection_plan,
                layout=layout, detector_router=detector_router, late_point=late_point,
                late_cutoff=late_started["cutoff"], single_pass=single_pass,
                router_read=market_state_router_read_mode(environment),
            )
    shard_ids = tuple(range(layout.shard_map.shard_count))
    resources = {
        shard_id: (
            f"{CANONICAL_MARKET_STATE_OWNER}:{control.cohort_id}:"
            f"{registration.journal_generation}:"
            f"{layout.shard_map.sha256}:{shard_id}"
        )
        for shard_id in shard_ids
    }
    consumers: dict[int, AdvancedOptionsMarketStateConsumer] = {}
    shard_epochs: dict[int, int] = {}
    committed_offsets = {shard_id: 0 for shard_id in shard_ids}
    last_planned = {}
    retry_not_before = {shard_id: 0.0 for shard_id in shard_ids}
    routing_retry_not_before = 0.0
    routing_failure = None

    def claim_shard(shard_id, now):
        shard_epoch = leases.acquire(
            resources[shard_id],
            owner_id,
            lease_seconds=30,
            now=now,
        )
        if shard_epoch is None:
            return False
        try:
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                restored = load_advanced_options_market_state_cursor(
                    unit.cursor,
                    consumer_name=CANONICAL_MARKET_STATE_OWNER,
                    cohort_id=control.cohort_id,
                    journal_generation=registration.journal_generation,
                    shard_map=layout.shard_map,
                    shard_ids=(shard_id,),
                )
            if not restored and late_point is not None:
                restored = (dataclass_replace(
                    initial_materializer_state(layout.shard_map, shard_id),
                    scanned_offset=late_point[2],
                ),)
                late_started["cutoff"] = late_point[0]
            consumer = AdvancedOptionsMarketStateConsumer(
                source=source,
                cohort_id=control.cohort_id,
                shard_map=layout.shard_map,
                owner_epoch=shard_epoch,
                states=restored,
                owned_shard_ids=(shard_id,),
            )
        except Exception:
            leases.release(
                resources[shard_id],
                owner_id,
                shard_epoch,
            )
            raise
        consumers[shard_id] = consumer
        shard_epochs[shard_id] = shard_epoch
        committed_offsets[shard_id] = consumer.committed_offset
        return True

    def record_shard_failure(shard_id, consumer, error, observed_at):
        if selection_plan is None:
            raise error
        reason = (
            "MARKET_STATE_"
            + type(error).__name__.upper()
        )[:160]
        shard = layout.persistent_shards[shard_id]
        with provider.transaction(APP_ROLE) as unit:
            persist_c6_shard_state_cursor(
                unit.cursor,
                selection_generation_id=selection_plan.generation_id,
                shard_id=shard.shard_id,
                state=C6ShardState.FAILED,
                message_count=consumer.committed_offset,
                byte_count=0,
                reason_codes=(reason,),
                observed_at=observed_at,
            )
            persist_c6_consumer_state_cursor(
                unit.cursor,
                selection_generation_id=selection_plan.generation_id,
                shard_id=shard.shard_id,
                state=C6ConsumerState(
                    consumer_name=CANONICAL_MARKET_STATE_OWNER,
                    state_version=layout.shard_map.sha256,
                    committed_offset=consumer.committed_offset,
                    event_watermark_ns=None,
                    history_start=None,
                    history_end=None,
                    missing_feed_states=(reason,),
                    updated_at=observed_at,
                ),
            )

    def record_routing_failure(error, observed_at):
        if selection_plan is None:
            raise error
        reason = (
            "DETECTOR_ROUTING_"
            + type(error).__name__.upper()
        )[:160]
        with provider.transaction(APP_ROLE) as unit:
            for shard_id, shard in enumerate(
                layout.persistent_shards
            ):
                persist_c6_consumer_state_cursor(
                    unit.cursor,
                    selection_generation_id=(
                        selection_plan.generation_id
                    ),
                    shard_id=shard.shard_id,
                    state=C6ConsumerState(
                        consumer_name=(
                            "advanced-options-detector-routing-v1"
                        ),
                        state_version=layout.shard_map.sha256,
                        committed_offset=(
                            committed_offsets[shard_id]
                        ),
                        event_watermark_ns=None,
                        history_start=None,
                        history_end=None,
                        missing_feed_states=(reason,),
                        updated_at=observed_at,
                    ),
                )
        return reason

    completed_offset = 0
    # V3 loop state.
    snapshot_reader = PersistentRawJournalReader(source.path)
    next_registration_at = 0.0
    next_snapshot_at = 0.0
    last_snapshot_offset = -1
    lease_renewed_at = {shard_id: 0.0 for shard_id in shard_ids}
    idle_wait = V3_MARKET_STATE_IDLE_WAIT_SECONDS[0]
    current = None
    _LOGGER.warning("advanced_options_market_state_loop mode=%s", "V3")
    if single_pass:
        _LOGGER.warning(
            "advanced_options_market_state_single_pass mode=ON shards=%s",
            len(shard_ids),
        )
    single_pass_status = None
    try:
        while True:
            if time.monotonic() >= next_registration_at:
                current = _registration(
                    provider,
                    registration.journal_generation,
                )
                next_registration_at = (
                    time.monotonic() + V3_MARKET_STATE_HOUSEKEEPING_SECONDS
                )
            if current is not None:
                source.registration = current
            if hold_controller is not None:
                resident_hold = hold_controller.apply(source)
                if hold_recorder is not None:  # G102 R102 follow-up (RECORD only)
                    hold_recorder.observe(resident_hold)
            now = datetime.now(UTC)
            monotonic_now = time.monotonic()
            made_progress = False
            for shard_id in shard_ids:
                if (
                    shard_id not in consumers
                    and monotonic_now
                    >= retry_not_before[shard_id]
                ):
                    if not claim_shard(shard_id, now):
                        retry_not_before[shard_id] = (
                            monotonic_now + 1.0
                        )
            if selection_plan is None and not consumers:
                raise RuntimeError(
                    "P8 market-state shard lease is unavailable"
                )
            # V3: one journal read per pass for every consumer and the router, from the lowest committed offset.
            # A failed shared read falls back to each consumer reading for itself (with its own error handling).
            shared = None
            offsets = [item.committed_offset for item in consumers.values()]
            if (
                detector_router is not None
                and monotonic_now >= routing_retry_not_before
            ):
                offsets.append(
                    detector_router.state.committed_event_offset
                )
            if offsets:
                try:
                    shared = tuple(source.read_normalized_after(
                        min(offsets),
                        limit=10_000,
                    ))
                except Exception:  # noqa: BLE001 - the per-consumer read reports it
                    shared = None
            # V3-1.4: one fan-out pass for every shard, else (reason logged on change) each shard as before.
            single = None
            if single_pass and consumers:
                single, status = plan_market_state_single_pass(
                    consumers,
                    layout.shard_map,
                    shared,
                )
                if status != MARKET_STATE_SINGLE_PASS_IDLE and status != single_pass_status:
                    _LOGGER.warning(
                        "advanced_options_market_state_single_pass status=%s",
                        status,
                    )
                    single_pass_status = status
            for shard_id, consumer in tuple(consumers.items()):
                observed_at = datetime.now(UTC)
                try:
                    planned = None
                    if (
                        single is not None
                        and shard_id in single.states
                        and consumer.committed_offset == single.start_offset
                    ):
                        try:
                            planned = consumer.plan_slice(
                                maximum_records=10_000,
                                records=single.records,
                                next_states=(single.states[shard_id],),
                            )
                        except ValueError as error:
                            _LOGGER.warning(
                                "advanced_options_market_state_single_pass status=PER_SHARD_FALLBACK shard=%s reason=%s",
                                shard_id,
                                str(error)[:160],
                            )
                            single_pass_status = "PER_SHARD_FALLBACK"
                            planned = None
                    if planned is None:
                        planned = (
                            consumer.plan_slice(maximum_records=10_000)
                            if shared is None
                            else consumer.plan_slice(
                                maximum_records=10_000,
                                records=_records_after(
                                    shared,
                                    consumer.committed_offset,
                                ),
                            )
                        )
                    last_planned[shard_id] = planned
                    if planned.record_count:
                        with provider.transaction(APP_ROLE) as unit:
                            persist_advanced_options_market_state_slice_cursor(
                                unit.cursor,
                                cohort_id=control.cohort_id,
                                journal_generation=(
                                    registration.journal_generation
                                ),
                                planned=planned,
                                owner_id=owner_id,
                                batch_executor=execute_batch,
                                lease_resource_key=resources[shard_id],
                            )
                            _persist_c6_market_progress_cursor(
                                unit.cursor,
                                selection_plan=selection_plan,
                                layout=layout,
                                planned=planned,
                                state=C6ShardState.WARMING,
                                observed_at=observed_at,
                            )
                        consumer.commit_slice(planned)
                        committed_offsets[shard_id] = (
                            consumer.committed_offset
                        )
                        made_progress = True
                    if (
                        time.monotonic() - lease_renewed_at[shard_id]
                        >= V3_MARKET_STATE_LEASE_RENEW_SECONDS
                    ):
                        if not leases.renew(
                            resources[shard_id],
                            owner_id,
                            shard_epochs[shard_id],
                            lease_seconds=30,
                            now=datetime.now(UTC),
                        ):
                            raise RuntimeError(
                                "P8 market-state logical shard lease was lost"
                            )
                        lease_renewed_at[shard_id] = time.monotonic()
                except Exception as error:
                    record_shard_failure(
                        shard_id,
                        consumer,
                        error,
                        observed_at,
                    )
                    leases.release(
                        resources[shard_id],
                        owner_id,
                        shard_epochs.pop(shard_id),
                    )
                    consumers.pop(shard_id)
                    retry_not_before[shard_id] = (
                        time.monotonic() + 1.0
                    )
            if (
                detector_router is not None
                and monotonic_now >= routing_retry_not_before
            ):
                try:
                    routing_records = _records_after(
                        shared,
                        detector_router.state.committed_event_offset,
                    )
                    if routing_records is None:
                        routing_records = tuple(
                            source.read_normalized_after(
                                detector_router.state.committed_event_offset,
                                limit=10_000,
                            )
                        )
                    if routing_records:
                        routed = detector_router.process(
                            routing_records
                        )
                        with provider.transaction(APP_ROLE) as unit:
                            persist_advanced_options_detector_routing_state_cursor(
                                unit.cursor,
                                selection_generation_id=(
                                    selection_plan.generation_id
                                ),
                                state=routed.state,
                                updated_at=now,
                            )
                        detector_router = (
                            AdvancedOptionsBoundedDetectorRouter(
                                allocation=detector_router.allocation,
                                state=routed.state,
                            )
                        )
                        made_progress = True
                    routing_failure = None
                except Exception as error:
                    routing_failure = record_routing_failure(
                        error,
                        now,
                    )
                    routing_retry_not_before = (
                        time.monotonic() + 1.0
                    )
            completed_offset = min(committed_offsets.values())
            if hold_recorder is not None:  # G102 R102 follow-up (RECORD only): a consumer past the limit it applies
                hold_recorder.check_consumer(resident_hold, normalized_offset=max(committed_offsets.values()))
            # V3: the barrier snapshot when the offset moved, else once a second (a window can become ready later).
            if (
                completed_offset != last_snapshot_offset
                or time.monotonic() >= next_snapshot_at
            ):
                _snapshot_v3_resident_windows(
                    provider,
                    binding,
                    bundle=bundle,
                    member=ResidentCompletionMember.MARKET_STATE,
                    owner_epoch=owner_epoch,
                    reader=snapshot_reader,
                    raw_offset=0,
                    normalized_offset=completed_offset,
                    shard_map_sha256_value=layout.shard_map.sha256,
                    shard_ids_value=shard_ids,
                    minimum_cutoff=late_started["cutoff"],
                )
                last_snapshot_offset = completed_offset
                next_snapshot_at = (
                    time.monotonic() + V3_MARKET_STATE_HOUSEKEEPING_SECONDS
                )
            if _stop_pauses_session(bundle, stop_event, current):
                return _paused_role_evidence(
                    AdvancedOptionsProcessKind.MARKET_STATE,
                    normalized_end_offset=completed_offset,
                )
            if (
                current is not None
                and current.status in {"DRAINING", "DRAINED"}
                and all(
                    offset >= current.normalized_committed_offset
                    for offset in committed_offsets.values()
                )
                and (
                    detector_router is None
                    or (
                        routing_failure is None
                        and detector_router.state.committed_event_offset
                        >= current.normalized_committed_offset
                    )
                )
            ):
                break
            if not made_progress:
                if stop_event.is_set():
                    time.sleep(0.05)
                else:
                    # V3: back off while idle (0.1 s growing to 0.5 s); a pass that read records resets it.
                    stop_event.wait(idle_wait)
                    idle_wait = min(
                        V3_MARKET_STATE_IDLE_WAIT_SECONDS[1],
                        idle_wait * 1.5,
                    )
            else:
                idle_wait = V3_MARKET_STATE_IDLE_WAIT_SECONDS[0]
    finally:
        for shard_id, shard_epoch in tuple(shard_epochs.items()):
            leases.release(
                resources[shard_id],
                owner_id,
                shard_epoch,
            )
        for reader in (snapshot_reader, getattr(source, "_reader", None)):
            if isinstance(reader, PersistentRawJournalReader):
                reader.close()
    if (
        completed_offset <= 0
        or len(last_planned) != layout.shard_map.shard_count
    ):
        raise RuntimeError("P8 market-state consumed no normalized data")
    with provider.transaction(APP_ROLE) as unit:
        for planned in last_planned.values():
            _persist_c6_market_progress_cursor(
                unit.cursor,
                selection_plan=selection_plan,
                layout=layout,
                planned=planned,
                state=C6ShardState.READY,
                observed_at=datetime.now(UTC),
            )
    routing_state = (
        None
        if detector_router is None
        else detector_router.state
    )
    routing_duration_seconds = (
        None
        if routing_state is None
        or routing_state.first_event_ns is None
        or routing_state.last_event_ns is None
        or routing_state.last_event_ns
        <= routing_state.first_event_ns
        else (
            routing_state.last_event_ns
            - routing_state.first_event_ns
        )
        / 1_000_000_000
    )
    evidence = {
        "status": "COMPLETE",
        "kind": AdvancedOptionsProcessKind.MARKET_STATE.value,
        "normalized_end_offset": completed_offset,
        "state_sha256": canonical_sha256(tuple(
            consumer.states[0]
            for _, consumer in sorted(consumers.items())
        )),
        "shard_map_sha256": layout.shard_map.sha256,
        "shard_ids": list(shard_ids),
        "detector_routing": (
            None
            if routing_state is None
            else {
                "allocation_sha256": (
                    routing_state.allocation_sha256
                ),
                "route_entry_count": (
                    detector_router.route_entry_count
                ),
                "scanned_event_count": (
                    routing_state.scanned_event_count
                ),
                "processed_detail_bytes": (
                    routing_state.processed_detail_bytes
                ),
                "detector_invocation_counts": dict(
                    routing_state.detector_invocation_counts
                ),
                "irrelevant_event_count": (
                    routing_state.irrelevant_event_count
                ),
                "cadence_skip_count": (
                    routing_state.cadence_skip_count
                ),
                "readiness_skip_count": (
                    routing_state.readiness_skip_count
                ),
                "quote_cache_size": len(
                    routing_state.quote_contract_tickers
                ),
                "factual_volume_cache_size": len(
                    routing_state.factual_volume
                ),
                "observed_duration_seconds": (
                    routing_duration_seconds
                ),
                "observed_events_per_second": (
                    None
                    if routing_duration_seconds is None
                    else routing_state.scanned_event_count
                    / routing_duration_seconds
                ),
                "observed_detail_bytes_per_second": (
                    None
                    if routing_duration_seconds is None
                    else routing_state.processed_detail_bytes
                    / routing_duration_seconds
                ),
                "checkpoint_lag_events": max(
                    0,
                    source.registration.normalized_committed_offset
                    - routing_state.committed_event_offset,
                ),
                "safe_capacity_claimed": False,
            }
        ),
        "effects": dict(_EFFECTS),
    }
    if (
        bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
    ):
        _snapshot_v3_resident_windows(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.MARKET_STATE,
            owner_epoch=owner_epoch,
            reader=RawJournalReader(source.path),
            raw_offset=0,
            normalized_offset=completed_offset,
            shard_map_sha256_value=layout.shard_map.sha256,
            shard_ids_value=shard_ids,
        )
    else:
        _record_v3_resident_completion(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.MARKET_STATE,
            journal_generation=registration.journal_generation,
            owner_epoch=owner_epoch,
            ending_offset=completed_offset,
            evidence=evidence,
        )
    return evidence


@dataclass(frozen=True, slots=True)
class _FlowUnavailableContract:
    contract_ticker: str
    underlyer: str
    reason_code: str


@dataclass(frozen=True, slots=True)
class _FlowScopeResolution:
    scope: AdvancedOptionsContractScope | None
    unavailable: tuple[_FlowUnavailableContract, ...]


class _FlowVolumeBaselineReconciler:
    def __init__(
        self,
        *,
        session_state,
        bundle,
        source,
        refresh_seconds: float = 0.5,
    ):
        self._session_state = session_state
        self._session_binding = (
            None
            if session_state is None
            else session_state.load_preopen_session_binding(bundle)
        )
        # R69 (Nov 13): the journal point of each snapshot time computed once it is fixed (and reused).
        # Every pending baseline used to cost an `offsets_at` on a new connection on every pass; that lookup walks the
        # events after an old snapshot time, so with thousands of baselines pending (216 contracts x every window
        # since a late bind) flow read ~175 MB/s and crawled at ~4 messages/s.
        self._reader = RawJournalReader(source.path)
        self._snapshot_offsets = {}
        self.minimum_snapshot_at = None  # R69: set after a late start; older baselines are dropped
        self._refresh_seconds = refresh_seconds
        self._next_refresh = 0.0
        self._seen_sequence = 0
        self._seen_sha256 = None
        self._pending = {}
        # V3-1.F: read only the bindings after the last one seen, when the state can (the PostgreSQL session state
        # can; the legacy diagnostic artifact state reads them all). G102 C9 (Nov 28): no switch since the P8 loop went.
        self._incremental = hasattr(session_state, "load_downstream_bindings_after")

    @staticmethod
    def _baselines(downstream):
        values = downstream.production_binding.get(
            "volume_baselines"
        )
        if values is None:
            return ()
        if not isinstance(values, list):
            raise RuntimeError(
                "P8 volume baseline evidence is invalid"
            )
        baselines = []
        for value in values:
            if (
                not isinstance(value, dict)
                or set(value)
                != {
                    "contract_ticker",
                    "snapshot_volume",
                    "snapshot_at",
                    "source_sha256",
                }
                or not isinstance(value["contract_ticker"], str)
                or not value["contract_ticker"].strip()
                or type(value["snapshot_volume"]) is not int
                or value["snapshot_volume"] < 0
                or not isinstance(value["source_sha256"], str)
                or len(value["source_sha256"]) != 64
                or any(
                    character not in "0123456789abcdef"
                    for character in value["source_sha256"]
                )
            ):
                raise RuntimeError(
                    "P8 volume baseline evidence is invalid"
                )
            snapshot_at = datetime.fromisoformat(
                str(value["snapshot_at"])
            )
            if (
                snapshot_at.tzinfo is None
                or snapshot_at.utcoffset() is None
            ):
                raise RuntimeError(
                    "P8 volume baseline evidence is invalid"
                )
            baselines.append({
                **value,
                "contract_ticker": (
                    value["contract_ticker"].strip().upper()
                ),
                "snapshot_at": snapshot_at.astimezone(UTC),
            })
        if len({
            row["contract_ticker"] for row in baselines
        }) != len(baselines):
            raise RuntimeError(
                "P8 volume baseline membership is ambiguous"
            )
        return tuple(sorted(
            baselines,
            key=lambda row: row["contract_ticker"],
        ))

    def _refresh(self):
        if self._session_binding is None:
            return
        now = time.monotonic()
        if now < self._next_refresh:
            return
        if self._incremental:
            bindings = self._session_state.load_downstream_bindings_after(
                self._session_binding,
                after_sequence=self._seen_sequence,
                after_binding_sha256=self._seen_sha256,
            )
        else:
            bindings = self._session_state.load_downstream_bindings(
                self._session_binding
            )
        for binding in bindings:
            if binding.sequence <= self._seen_sequence:
                continue
            for baseline in self._baselines(binding):
                key = (
                    baseline["contract_ticker"],
                    baseline["snapshot_at"],
                )
                # R69: only the newest snapshot per contract is pending; an older one is superseded (and replaying
                # every binding since a late bind queued thousands of stale baselines that could only be rejected).
                for older in [
                    item for item in self._pending
                    if item[0] == key[0] and item[1] <= key[1]
                ]:
                    self._pending.pop(older)
                if any(
                    item[0] == key[0] and item[1] > key[1]
                    for item in self._pending
                ):
                    continue
                self._pending[key] = baseline
            self._seen_sequence = binding.sequence
            self._seen_sha256 = getattr(binding, "binding_sha256", None)
        self._next_refresh = now + self._refresh_seconds

    def _snapshot_offset(self, snapshot_at):
        cached = self._snapshot_offsets.get(snapshot_at)
        if cached is not None:
            return cached
        raw_offset = self._reader.offsets_at(snapshot_at)[0]
        # The point is fixed once later events are durable; keep it only for snapshot times well in the past.
        if snapshot_at < datetime.now(UTC) - timedelta(minutes=2):
            self._snapshot_offsets[snapshot_at] = raw_offset
            if len(self._snapshot_offsets) > 512:
                self._snapshot_offsets.pop(next(iter(self._snapshot_offsets)))
        return raw_offset

    def apply(self, consumer):
        self._refresh()
        # Nov 9: the baselines name every selected contract, the engine routes only its contract scope. A baseline
        # for a contract outside the scope has nothing to reconcile; raising on it put the flow role in a crash loop.
        for key, row in tuple(self._pending.items()):
            if not consumer.routes_contract(row["contract_ticker"]) or (
                self.minimum_snapshot_at is not None
                and row["snapshot_at"] <= self.minimum_snapshot_at
            ):
                self._pending.pop(key)
        if not self._pending:
            return ()
        ready = tuple(
            (key, row)
            for key, row in sorted(
                self._pending.items(),
                key=lambda item: (
                    item[1]["snapshot_at"],
                    item[1]["contract_ticker"],
                ),
            )
            if self._snapshot_offset(row["snapshot_at"])
            <= consumer.fed_offset
        )
        if not ready:
            return ()
        results = tuple(
            consumer.reconcile_snapshot(
                row["contract_ticker"],
                row["snapshot_volume"],
                int(row["snapshot_at"].timestamp() * 1000),
            )
            for _key, row in ready
        )
        for key, _row in ready:
            self._pending.pop(key)
        rejected = [result for result in results if not result.accepted]
        if rejected:
            # R69: a rejected snapshot leaves that contract WARMING until a newer snapshot reconciles it; log why
            # instead of stopping the role (the window's volume check still waits for every contract).
            reasons = {}
            for result in rejected:
                reasons[str(result.reason)] = reasons.get(str(result.reason), 0) + 1
            _LOGGER.warning(
                "advanced_options_flow_volume_reconcile_rejected count=%s reasons=%s",
                len(rejected), reasons,
            )
        if not self._pending and not rejected:
            if consumer.mark_reconciled():
                consumer.flush(
                    reason="SNAPSHOT_RECONCILE",
                    full=True,
                )
            else:
                _LOGGER.warning(
                    "advanced_options_flow_volume_baseline_incomplete accepted=%s", len(results),
                )
        return results


def _contract_scope_resolution(binding, policy):
    control = binding.enrollment.control_plane
    entries = []
    unavailable = []
    for row in binding.enrollment.activity_selection.contracts:
        dte = (row.expiration_date - control.session_date).days
        try:
            lane = policy.lane_for(dte)
        except ValueError:
            lane = None
        try:
            tier = policy.tier_for(row.underlyer)
        except ValueError:
            tier = None
        if lane is None or tier is None:
            unavailable.append(_FlowUnavailableContract(
                row.contract_ticker,
                row.underlyer,
                (
                    "FLOW_V1_DTE_UNAVAILABLE"
                    if 0 <= dte <= 60
                    else "FLOW_V1_DTE_OUTSIDE_POLICY"
                )
                if tier is not None
                else "FLOW_V1_UNDERLYING_UNAVAILABLE",
            ))
            continue
        entries.append(AdvancedOptionsContractScopeEntry(
            row.contract_ticker,
            row.underlyer,
            row.expiration_date,
            tier,
            lane,
        ))
    return _FlowScopeResolution(
        (
            None
            if not entries
            else AdvancedOptionsContractScope(
                version="advanced-options-contract-scope-v1",
                session_date=control.session_date,
                manifest_sha256=control.manifest_sha256,
                slot_sha256=control.slot_set_sha256,
                flow_policy_sha256=policy.sha256,
                contracts=tuple(entries),
            )
        ),
        tuple(unavailable),
    )


def _contract_scope(binding, policy):
    return _contract_scope_resolution(binding, policy).scope


def _flow_environment(provider, binding, source, owner_epoch):
    advanced_policy = load_advanced_options_flow_policy()
    semantics = load_default_live_semantics()
    exchange = load_default_options_exchange_reference()
    resolution = _contract_scope_resolution(
        binding,
        advanced_policy,
    )
    scope = resolution.scope
    if scope is None:
        return None, resolution, advanced_policy
    base_policy = FlowStrategyPolicy(
        minimum_print_notional=Decimal("50000"),
        minimum_sweep_prints=3,
        minimum_distinct_exchanges=2,
        sweep_window_seconds=180,
        minimum_volume_oi_ratio=3.0,
        maximum_candidates=20,
    )
    settings = OptionsFlowSettings(
        owner_epoch=owner_epoch,
        max_checkpoint_bytes=flow_max_checkpoint_bytes(os.environ),
        limits=ConsumerLimits(
            batch_size=500,
            max_messages=50_000,
            max_seconds=5.0,
        ),
        initial_baseline=BaselineKind.WARMING,
        advanced_flow_policy_sha256=advanced_policy.sha256,
        contract_scope_sha256=scope.sha256,
        exchange_reference_sha256=exchange.sha256,
    )
    environment = RunnerEnvironment(
        provider,
        build_id="advanced-options-p8-flow-v1",
        options_flow_source=source,
        options_flow_semantics=semantics,
        options_flow_policy=base_policy,
        options_flow_settings=settings,
        options_flow_advanced_policy=advanced_policy,
        options_flow_contract_scope=scope,
        options_flow_exchange_reference=exchange,
    )
    source_flow = build_option_source_flow_identity(
        journal_generation=source.generation,
        stream_session_ids=(
            binding.enrollment.control_plane.source_flow.stream_session_ids
        ),
        condition_semantics_sha256=semantics.semantics_sha256,
        # The flow stage compares this with its own unbound engine configuration.
        flow_policy_sha256=_engine_config(
            environment,
            settings,
            binding.enrollment.control_plane.cohort_id,
            source.generation,
            source_flow=None,
        ).policy_sha256(),
        advanced_flow_policy_sha256=advanced_policy.sha256,
        contract_scope_sha256=scope.sha256,
        provider_contract_sha256=(
            MASSIVE_OPTIONS_PROVIDER_CONTRACT.sha256
        ),
        condition_reference_sha256=semantics.pin.payload_sha256,
        exchange_reference_sha256=exchange.sha256,
    )
    source.source_flow = source_flow
    with provider.transaction(APP_ROLE) as unit:
        persist_option_flow_policy_cursor(unit.cursor, advanced_policy)
        persist_option_contract_scope_cursor(unit.cursor, scope)
        persist_option_source_flow_cursor(
            unit.cursor,
            source_flow,
            source_cohort_id=(
                binding.enrollment.control_plane.cohort_id
            ),
            contract_scope=scope,
        )
    return (
        environment,
        resolution,
        advanced_policy,
    )


def _flow_unavailable_payload(resolution):
    return [
        {
            "contract_ticker": row.contract_ticker,
            "underlyer": row.underlyer,
            "state": "UNAVAILABLE",
            "reason_code": row.reason_code,
        }
        for row in resolution.unavailable
    ]


def _persist_c6_flow_consumers_cursor(
    cursor,
    *,
    selection_plan,
    layout,
    resolution,
    committed_offset,
    policy_sha256,
    observed_at,
):
    if selection_plan is None:
        return
    eligible = (
        set()
        if resolution.scope is None
        else {
            row.contract_ticker
            for row in resolution.scope.contracts
        }
    )
    unavailable = {
        row.contract_ticker for row in resolution.unavailable
    }
    for shard in layout.persistent_shards:
        shard_contracts = set(shard.contract_tickers)
        missing = []
        if not shard_contracts & eligible:
            missing.append("FLOW_POLICY_UNAVAILABLE_FOR_SHARD")
        elif shard_contracts & unavailable:
            missing.append("FLOW_POLICY_PARTIAL_MEMBERSHIP")
        persist_c6_consumer_state_cursor(
            cursor,
            selection_generation_id=selection_plan.generation_id,
            shard_id=shard.shard_id,
            state=C6ConsumerState(
                consumer_name="advanced-options-flow-v1",
                state_version=policy_sha256,
                committed_offset=committed_offset,
                event_watermark_ns=None,
                history_start=None,
                history_end=None,
                missing_feed_states=tuple(missing),
                updated_at=observed_at,
            ),
        )


def _flow_context_cutoff(binding):
    """The cutoff of the flow role's in-memory StageContext window record (the flow stage reads only the context's plan
    and transactions; the record is never persisted): the bound per-E binding's Options input receipt cutoff, as
    before. r207 bind: a session template has no per-E receipts and gives the session's acquisition start."""
    if is_session_template(binding):
        return binding.flow_context_cutoff
    return binding.enrollment.control_plane.receipts.options_input_ready.spec.cutoff


def _run_flow(
    *,
    package,
    bundle,
    binding,
    provider,
    environment,
    stop_event,
    session_state=None,
):
    control = binding.enrollment.control_plane
    _owner_id, owner_epoch = _lease(
        provider,
        bundle,
        AdvancedOptionsProcessKind.FLOW,
    )
    registration = _wait_registration(
        provider,
        control.source_flow.journal_generation,
        stop_event,
    )
    source = AdvancedOptionsJournalSource(
        root=_journal_root(environment),
        registration=registration,
        source_flow=control.source_flow,
    )
    selection_plan = _selection_plan(session_state)
    layout = _shard_layout(binding, selection_plan)
    (
        runner_environment,
        resolution,
        advanced_policy,
    ) = _flow_environment(
        provider,
        binding,
        source,
        owner_epoch,
    )
    if runner_environment is None:
        current = registration
        unavailable = _flow_unavailable_payload(resolution)
        evidence_ref = canonical_sha256({
            "kind": AdvancedOptionsProcessKind.FLOW.value,
            "flow_state": "UNAVAILABLE",
            "flow_unavailable_contracts": unavailable,
            "policy_sha256": advanced_policy.sha256,
        })
        last_progress = None
        next_target_check = 0.0
        target_check_interval_seconds = 0.5
        flow_shard_ids = tuple(range(
            OptionsFlowSettings().shard_count
        ))
        flow_shard_map_sha256 = shard_map_sha256(
            len(flow_shard_ids)
        )
        while not stop_event.is_set():
            progress = (
                current.raw_committed_offset,
                current.normalized_committed_offset,
            )
            progress_changed = progress != last_progress
            if progress_changed:
                with provider.transaction(APP_ROLE) as unit:
                    _persist_c6_flow_consumers_cursor(
                        unit.cursor,
                        selection_plan=selection_plan,
                        layout=layout,
                        resolution=resolution,
                        committed_offset=(
                            current.normalized_committed_offset
                        ),
                        policy_sha256=advanced_policy.sha256,
                        observed_at=datetime.now(UTC),
                    )
                last_progress = progress
            now_monotonic = time.monotonic()
            if (
                bundle.get("orchestration", {}).get("catalog_version")
                == STAGE_CATALOG_VERSION_V5
                and (
                    progress_changed
                    or now_monotonic >= next_target_check
                )
            ):
                _snapshot_v3_resident_windows(
                    provider,
                    binding,
                    bundle=bundle,
                    member=ResidentCompletionMember.FLOW,
                    owner_epoch=owner_epoch,
                    reader=RawJournalReader(source.path),
                    raw_offset=current.raw_committed_offset,
                    normalized_offset=current.normalized_committed_offset,
                    flow_checkpoint_offset=current.raw_committed_offset,
                    shard_map_sha256_value=flow_shard_map_sha256,
                    shard_ids_value=flow_shard_ids,
                    evidence_ref=evidence_ref,
                )
                next_target_check = (
                    now_monotonic + target_check_interval_seconds
                )
            if current.status in {"DRAINING", "DRAINED"}:
                break
            stop_event.wait(0.1)
            observed = _registration(
                provider,
                registration.journal_generation,
            )
            if observed is not None:
                current = observed
                source.registration = observed
        committed_offset = current.raw_committed_offset
        evidence = {
            "status": "COMPLETE",
            "kind": AdvancedOptionsProcessKind.FLOW.value,
            "flow_state": "UNAVAILABLE",
            "raw_end_offset": current.raw_committed_offset,
            "normalized_end_offset": current.normalized_committed_offset,
            "checkpoint_end_offset": committed_offset,
            "shard_map_sha256": flow_shard_map_sha256,
            "shard_ids": list(flow_shard_ids),
            "flow_unavailable_contracts": unavailable,
            "effects": dict(_EFFECTS),
        }
        if (
            bundle.get("orchestration", {}).get("catalog_version")
            != STAGE_CATALOG_VERSION_V5
        ):
            _record_v3_resident_completion(
                provider,
                binding,
                bundle=bundle,
                member=ResidentCompletionMember.FLOW,
                journal_generation=registration.journal_generation,
                owner_epoch=owner_epoch,
                ending_offset=committed_offset,
                evidence=evidence,
            )
        return evidence
    hold_controller = (
        _ResidentConsumerHoldController(
            provider,
            bundle,
            source,
        )
        if bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
        else None
    )
    hold_recorder = _resident_hold_recorder("FLOW", hold_controller)  # G102 R102 follow-up
    plan = PostgresOrchestrationRepository(provider).load_plan(
        control.plan_id
    )
    context_cutoff = _flow_context_cutoff(binding)  # r207 bind: a session template has no per-E receipts
    context = StageContext(
        plan=plan,
        window=WindowRecord(
            binding.window_id,
            control.plan_id,
            control.cohort_id,
            "MASSIVE_ADVANCED",
            f"p8-{package['package_nonce']}",
            context_cutoff,
            context_cutoff,
            datetime.fromisoformat(package["window"]["stop_utc"]),
            "RUNNING",
        ),
        stage=STAGES_V4["OPTIONS_FLOW"],
        stage_run_id=uuid5(
            NAMESPACE_URL,
            f"p8-flow-role:{binding.window_id}",
        ),
        attempt=1,
        started_at=datetime.now(UTC),
        database=provider,
        fenced=False,
    )
    runner = options_flow_runner(runner_environment)
    # G102 C9 (Nov 28): the V3 flow loop (incremental binding reads) is the only one; REALTIME_V3_FLOW_LOOP is gone.
    _LOGGER.warning("advanced_options_flow_loop mode=%s", "V3")
    volume_reconciler = (
        _FlowVolumeBaselineReconciler(
            session_state=session_state,
            bundle=bundle,
            source=source,
        )
        if bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
        else None
    )
    volume_reconciliations = []
    outcome = None
    # R65 (Nov 13): one kept-open reader for the barrier snapshot and a throttle (offsets moved, else once a second), as
    # the V3 market-state loop does; a new connection per pass re-read the journal index for every pending window.
    flow_snapshot_reader = PersistentRawJournalReader(source.path)
    flow_last_snapshot = None
    flow_next_snapshot_at = 0.0
    while True:
        current = _registration(
            provider,
            registration.journal_generation,
        )
        if current is not None:
            source.registration = current
        hold = (
            None
            if hold_controller is None
            else hold_controller.apply(source)
        )
        if hold_recorder is not None:  # G102 R102 follow-up (RECORD only)
            hold_recorder.observe(hold)
        outcome = runner(context)
        if outcome.state != "COMPLETE":
            raise RuntimeError(
                "P8 canonical flow role failed: "
                + ",".join(outcome.reason_codes)
            )
        session = runner_environment.options_flow_state.session
        if (
            session is not None
            and volume_reconciler is not None
            and getattr(session, "late_cutoff", None) is not None
        ):
            volume_reconciler.minimum_snapshot_at = session.late_cutoff
        if session is not None and volume_reconciler is not None:
            volume_reconciliations.extend(
                volume_reconciler.apply(session.consumer)
            )
        if session is not None:
            _checkpoint_flow_at_hold(
                session.consumer,
                hold,
                checked_at=datetime.now(UTC),
            )
            if hold_recorder is not None:  # G102 R102 follow-up (RECORD only): fed past the limit it applies
                hold_recorder.check_consumer(hold, raw_offset=session.consumer.fed_offset)
        flow_snapshot_key = (
            None if session is None
            else (session.consumer.fed_offset, session.consumer.checkpointed_offset)
        )
        if (
            session is not None
            and outcome.evidence_ref is not None
            and (
                flow_snapshot_key != flow_last_snapshot
                or time.monotonic() >= flow_next_snapshot_at
            )
        ):
            flow_last_snapshot = flow_snapshot_key
            flow_next_snapshot_at = time.monotonic() + 1.0
            _snapshot_v3_resident_windows(
                provider,
                binding,
                bundle=bundle,
                member=ResidentCompletionMember.FLOW,
                owner_epoch=owner_epoch,
                reader=flow_snapshot_reader,
                minimum_cutoff=getattr(session, "late_cutoff", None),
                raw_offset=session.consumer.fed_offset,
                normalized_offset=(
                    source.registration.normalized_committed_offset
                ),
                flow_checkpoint_offset=(
                    session.consumer.checkpointed_offset
                ),
                shard_map_sha256_value=shard_map_sha256(
                    runner_environment.options_flow_settings.shard_count
                ),
                shard_ids_value=tuple(range(
                    runner_environment.options_flow_settings.shard_count
                )),
                evidence_ref=outcome.evidence_ref,
            )
        if _stop_pauses_session(bundle, stop_event, current):
            if session is not None:
                session.consumer.flush(reason="PAUSE", full=True)
            return _paused_role_evidence(
                AdvancedOptionsProcessKind.FLOW,
                raw_end_offset=(
                    0 if session is None else session.consumer.fed_offset
                ),
            )
        if (
            session is not None
            and current is not None
            and current.status in {"DRAINING", "DRAINED"}
            and session.consumer.backlog() == 0
            and session.consumer.fed_offset
            >= current.raw_committed_offset
        ):
            session.consumer.finish()
            break
        if stop_event.is_set():
            time.sleep(0.05)
        else:
            stop_event.wait(0.1)
    session = runner_environment.options_flow_state.session
    if session is None or session.consumer.checkpointed_offset <= 0:
        raise RuntimeError("P8 flow produced no durable checkpoint")
    evidence = {
        "status": "COMPLETE",
        "kind": AdvancedOptionsProcessKind.FLOW.value,
        "raw_end_offset": session.consumer.fed_offset,
        "normalized_end_offset": (
            source.registration.normalized_committed_offset
        ),
        "checkpoint_end_offset": session.consumer.checkpointed_offset,
        "owner_epoch": owner_epoch,
        "evidence_ref": outcome.evidence_ref,
        "shard_map_sha256": shard_map_sha256(
            runner_environment.options_flow_settings.shard_count
        ),
        "shard_ids": list(range(
            runner_environment.options_flow_settings.shard_count
        )),
        "flow_unavailable_contracts": (
            _flow_unavailable_payload(resolution)
        ),
        "volume_reconciliations": [
            {
                "contract_ticker": result.contract_ticker,
                "session_date": result.session_date.isoformat(),
                "accepted": result.accepted,
                "reason": result.reason,
                "cumulative_volume": result.cumulative_volume,
                "baseline_kind": result.baseline_kind,
            }
            for result in volume_reconciliations
        ],
        "effects": dict(_EFFECTS),
    }
    with provider.transaction(APP_ROLE) as unit:
        _persist_c6_flow_consumers_cursor(
            unit.cursor,
            selection_plan=selection_plan,
            layout=layout,
            resolution=resolution,
            committed_offset=session.consumer.checkpointed_offset,
            policy_sha256=advanced_policy.sha256,
            observed_at=datetime.now(UTC),
        )
    if (
        bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
    ):
        _snapshot_v3_resident_windows(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.FLOW,
            owner_epoch=owner_epoch,
            reader=RawJournalReader(source.path),
            raw_offset=session.consumer.fed_offset,
            normalized_offset=(
                source.registration.normalized_committed_offset
            ),
            flow_checkpoint_offset=session.consumer.checkpointed_offset,
            shard_map_sha256_value=shard_map_sha256(
                runner_environment.options_flow_settings.shard_count
            ),
            shard_ids_value=tuple(range(
                runner_environment.options_flow_settings.shard_count
            )),
            evidence_ref=outcome.evidence_ref,
        )
    else:
        _record_v3_resident_completion(
            provider,
            binding,
            bundle=bundle,
            member=ResidentCompletionMember.FLOW,
            journal_generation=registration.journal_generation,
            owner_epoch=owner_epoch,
            ending_offset=session.consumer.checkpointed_offset,
            evidence=evidence,
        )
    return evidence


def _wait_role_evidence(environment, kind, stop_event):
    directory = Path(str(
        environment.get(
            "REALTIME_V2_P8_STATUS_DIR",
            "/var/lib/realtime-v2-reports/p8",
        )
    ))
    path = directory / f"{kind.value.casefold().replace('_', '-')}.json"
    while not stop_event.is_set():
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            stop_event.wait(0.1)
            continue
        evidence = value.get("role_evidence")
        if (
            value.get("state") == "ROLE_COMPLETE"
            and isinstance(evidence, dict)
            and evidence.get("status") == "COMPLETE"
            and evidence.get("kind") == kind.value
            and evidence.get("effects") == _EFFECTS
        ):
            return evidence
        stop_event.wait(0.1)
    raise RuntimeError(
        f"P8 WINDOW stopped before {kind.value} completed"
    )


def _run_window(
    *,
    package,
    bundle,
    binding,
    provider,
    environment,
    stop_event,
    pool=None,
    binding_observer=None,
):
    catalog_version = bundle.get("orchestration", {}).get(
        "catalog_version"
    )
    if catalog_version == STAGE_CATALOG_VERSION_V5:
        validate_advanced_options_v3_runtime_identity(package, bundle)
        if pool is None:
            raise RuntimeError("V3 WINDOW publication pool is unavailable")
        from .advanced_options_p8_production import (
            fail_v3_window_attempt,
            load_v3_pending_window_bindings,
            run_v3_serial_window,
        )
        from .advanced_options_p8_window import AdvancedOptionsWindowStopRequested

        # G102 R90 (Nov 18 night): an attempt that has not claimed its window ends at the next pre-stage checkpoint
        # once a stop is requested. Permanent since r189 (was REALTIME_V3_WINDOW_SAFE_STOP=ON on the window).
        stop_before_claim = True
        # Only a stop requested before the session's end (a restart, a deploy) counts: at the session's end (the
        # service loop stops the role at the bundle's stop_utc) the role finishes its pass as before.
        session_end = None
        try:
            session_end = datetime.fromisoformat(
                str(bundle["window"]["stop_utc"]).replace("Z", "+00:00")
            )
            if session_end.tzinfo is None:
                session_end = None
        except (KeyError, TypeError, ValueError):
            session_end = None

        def stop_before_session_end() -> bool:
            return (
                stop_event.is_set()
                and session_end is not None
                and datetime.now(UTC) < session_end
            )

        attempt_extra = (
            {"stop_requested": stop_before_session_end}
            if stop_before_claim
            else {}
        )
        results: dict[str, dict[str, object]] = {}
        observed_bindings: set[UUID] = set()
        terminal_windows: set[UUID] = set()
        attempt_outcomes: dict[str, tuple] = {}
        excluded_at_barrier_recorded: set[str] = set()  # G102 R105 RECORD: windows already named (one line each)
        while not stop_event.is_set():
            windows = load_v3_pending_window_bindings(
                provider=provider,
                binding=binding,
                bundle=bundle,
                available_at=datetime.now(UTC),
            )
            if not windows:
                stop_event.wait(0.1)
                continue
            progressed = False
            blocked = False
            for window_binding in windows:
                if stop_before_session_end():
                    # G102 R90: a stop requested during this pass (before the session's end) starts no further
                    # attempt (nothing is claimed; the next container picks the window up).
                    break
                if window_binding.window_id in terminal_windows:
                    continue
                if (
                    callable(binding_observer)
                    and window_binding.window_id
                    not in observed_bindings
                ):
                    binding_observer(window_binding)
                    observed_bindings.add(window_binding.window_id)
                dependencies = _v3_resident_dependencies(
                    provider,
                    window_binding,
                    bundle,
                    failed_as_result=True,
                )
                window_key = str(window_binding.window_id)
                if (
                    dependencies is not None
                    and dependencies.get("status") == "FAILED"
                ):
                    # Nov 24 incident: a resident member recorded FAILED for this window (five windows, written by
                    # an ingress crash loop). Raising here ended the whole role; it restarted, met the same oldest
                    # window first and never reached the healthy windows behind it until that window's deadline
                    # passed. The member row is permanent, so this window cannot complete: it is left to its
                    # deadline (closed MISSED by the sweep, as an unreachable window is) and the loop goes on.
                    results[window_key] = {
                        "status": "FAILED",
                        "reason_codes": list(dependencies["reason_codes"]),
                    }
                    _log_window_attempt(
                        attempt_outcomes,
                        window_key,
                        results[window_key],
                        0.0,
                    )
                    terminal_windows.add(window_binding.window_id)
                    continue
                if (
                    dependencies is not None
                    and dependencies.get("status") == "DEFERRED"
                ):
                    results[window_key] = {
                        "status": "DEFERRED",
                        "reason_codes": list(
                            dependencies["reason_codes"]
                        ),
                    }
                    _log_window_attempt(
                        attempt_outcomes,
                        window_key,
                        results[window_key],
                        0.0,
                    )
                    continue
                attempt_started = time.monotonic()
                ended_names = None  # G102 R104: the names an R105 ending names on its attempt line
                # P1-1 (REALTIME_V3_WINDOW_SET_ASIDE): names the window whose attempt starts, so its rolling check
                # reads this window's set-aside decision (ON only; nothing is read otherwise).
                begin_window_attempt(window_key)
                try:
                    result = run_v3_serial_window(
                        provider=provider,
                        pool=pool,
                        binding=window_binding,
                        package=package,
                        bundle=bundle,
                        environment=environment,
                        dependency_evidence=dependencies,
                        **attempt_extra,
                    )
                except AdvancedOptionsWindowStopRequested as error:
                    # G102 R90 (switch ON only): the attempt ended before its claim; the window stays PENDING.
                    results[window_key] = {
                        "status": "STOPPED",
                        "reason_codes": [
                            f"STOP_REQUESTED_BEFORE_CLAIM:{error.step}"
                        ],
                    }
                    _log_window_attempt(
                        attempt_outcomes,
                        window_key,
                        results[window_key],
                        time.monotonic() - attempt_started,
                    )
                    break
                except (
                    AdvancedOptionsRollingPreflightBlocked,
                    AdvancedOptionsMarkPreflightBlocked,
                    AdvancedOptionsNativePreflightBlocked,
                ) as error:
                    # G102 R104 (logging only): the underlyings above the excluded limit, for the attempt line.
                    excluded_names = excluded_above_limit_names(error)
                    # G102 R106 (REALTIME_V3_ONE_NAME_BLOCK_RECORD=RECORD only): one line naming each stock that blocks
                    # this window on its own. OFF: nothing. Never raises.
                    record_one_name_block(window_key, error)
                    # Nov 25 (REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD=RECORD only): one line naming each stock whose
                    # price the check refused as not aligned, with the limit it broke. OFF: nothing. Never raises.
                    record_underlying_alignment(window_key, error)
                    # P1-1 (Nov 28, REALTIME_V3_WINDOW_SET_ASIDE): a name refused as not aligned (option clock more than
                    # 300 s behind its price) alone, with the residents at the barrier, for the short wait: RECORD one
                    # WOULD_SET_ASIDE line; ON the same line and the window's next attempt sets the name aside (it is
                    # UNAVAILABLE for this window, the others complete). OFF: nothing. Never raises.
                    observe_window_block(window_key, error, dependencies)
                    # G102 R106 degrade (REALTIME_V3_UNDERLYING_DEGRADE), before R102 and R105. ON sets a name above
                    # the limit aside inside the checks themselves, so a block that reaches here is above the cap (or
                    # another reason) and is handled as today. RECORD: one line saying what ON would have done with
                    # this attempt. OFF: nothing. Never raises.
                    record_underlying_degrade(window_key, error)
                    # G102 R102 (REALTIME_V3_CHECKPOINT_AHEAD=ON only): a consumer already past this window's offset
                    # never comes back, so the window ends now (FAILED) and the hold moves to the next one.
                    ends_ahead = checkpoint_ahead_ends_window(error)
                    # G102 R105 (REALTIME_V3_EXCLUDED_AT_BARRIER; after R102): consumers held at this window's barrier
                    # and the heads there leave out more than half of a name: no retry can pass. OFF: False, nothing
                    # evaluated; RECORD: one "would end" line per window, False; ON: True, the window ends now.
                    ends_excluded = not ends_ahead and excluded_at_barrier_ends_window(
                        error,
                        dependencies,
                        window_key=window_key,
                        recorded=excluded_at_barrier_recorded,
                    )
                    if not ends_ahead and not ends_excluded:
                        results[window_key] = {
                            "status": "DEFERRED",
                            "reason_codes": list(
                                error.result.reason_codes
                            ),
                        }
                        _log_window_attempt(
                            attempt_outcomes,
                            window_key,
                            results[window_key],
                            time.monotonic() - attempt_started,
                            excluded_above_limit=excluded_names,
                        )
                        blocked = True
                        continue
                    if ends_ahead:
                        result = fail_v3_window_attempt(
                            provider=provider,
                            window_id=window_binding.window_id,
                            reason=str(error),
                            checked_at=datetime.now(UTC),
                            reason_codes=(CONSUMER_CHECKPOINT_AHEAD_OF_WINDOW,),
                        )
                        emit_fault(
                            kind="WINDOW_ENDED",
                            severity="DEGRADED",
                            recoverable=True,
                            action="WINDOW_FAILED_HOLD_RELEASED",
                            service="options-window",
                            key="consumer-checkpoint-ahead",
                            message=(
                                f"window {window_key} ended: a resident consumer is past its offset "
                                f"({','.join(error.result.reason_codes)}); result {result.get('status')}/"
                                f"{result.get('window_state')}"
                            )[:300],
                            context={
                                "window_id": window_key,
                                "reason_codes": list(error.result.reason_codes),
                            },
                        )
                    else:
                        # G102 R105 ON: the same failed-attempt path as R102; the hold moves to the next window.
                        result = fail_v3_window_attempt(
                            provider=provider,
                            window_id=window_binding.window_id,
                            reason=str(error),
                            checked_at=datetime.now(UTC),
                            reason_codes=(OPTION_HEADS_EXCLUDED_AT_BARRIER,),
                        )
                        ended_names = excluded_names
                        names_text = ",".join(f"{name} {count}" for name, count in excluded_names.items())
                        emit_fault(
                            kind="WINDOW_ENDED",
                            severity="DEGRADED",
                            recoverable=True,
                            action="WINDOW_FAILED_HOLD_RELEASED",
                            service="options-window",
                            key="option-heads-excluded-at-barrier",
                            message=(
                                f"window {window_key} ended: the heads at its barrier leave out more than half of "
                                f"{names_text or 'an underlying'} and cannot change under the hold; result "
                                f"{result.get('status')}/{result.get('window_state')}"
                            )[:300],
                            context={
                                "window_id": window_key,
                                "reason_codes": list(error.result.reason_codes),
                                "excluded_above_limit": excluded_names,
                            },
                        )
                        if result.get("window_state") == "FAILED":
                            try:
                                print(json.dumps(excluded_at_barrier_line(window_key, "ON", {
                                    "reason_codes": list(error.result.reason_codes),
                                    "excluded_above_limit": excluded_names,
                                }), sort_keys=True, default=str), flush=True)
                            except Exception:  # noqa: BLE001 - a log line never fails the window
                                pass
                except AdvancedOptionsReferencePreflightBlocked as error:
                    # r205 iso: a blocked reference (a systemic valuation failure, or an OI / HV / metric / Treasury
                    # member unavailable) ended the role (P8_ROLE_FAILED, restart loop: Dec 2 14:50-15:09). The attempt
                    # now defers like a blocked rolling check; the next attempt reads the reference again. One ticker's
                    # valuation (an expiry or the whole name) is set aside inside the reference and never reaches here.
                    # REALTIME_V3_REFERENCE_SET_ASIDE=OFF (or a failed report) raises as before.
                    deferred = window_reference_blocked(window_key, error)
                    if deferred is None:
                        raise
                    results[window_key] = deferred
                    _log_window_attempt(
                        attempt_outcomes,
                        window_key,
                        results[window_key],
                        time.monotonic() - attempt_started,
                    )
                    blocked = True
                    continue
                except AdvancedOptionsWindowRetryDiverged as error:
                    result = fail_v3_window_attempt(
                        provider=provider,
                        window_id=window_binding.window_id,
                        reason=str(error),
                        checked_at=datetime.now(UTC),
                    )
                except ValueError as error:
                    # P0-4 (Nov 28; no switch: a role crash becomes a clean window ending). The native input replay
                    # of the frozen PLAN diverged before the claim (Nov 27 E:15:25, Nov 24 x3): the role used to end
                    # (P8_ROLE_FAILED, container restart) and its retry FAILED the window anyway on the persisted
                    # rolling checkpoint. The window ends now through the same failed-attempt path and the role goes
                    # on. Any other ValueError ends the role as before.
                    if not is_native_replay_divergence(error):
                        raise
                    result = fail_v3_window_attempt(
                        provider=provider,
                        window_id=window_binding.window_id,
                        reason=str(error),
                        checked_at=datetime.now(UTC),
                        reason_codes=(NATIVE_INPUT_REPLAY_DIVERGED,),
                    )
                    emit_fault(
                        kind="WINDOW_ENDED",
                        severity="DEGRADED",
                        recoverable=True,
                        action="WINDOW_FAILED_HOLD_RELEASED",
                        service="options-window",
                        key="native-input-replay-diverged",
                        message=(
                            f"window {window_key} ended: its native input replay diverged from the frozen PLAN "
                            f"(an input changed between the PLAN read and the replay); result "
                            f"{result.get('status')}/{result.get('window_state')}"
                        )[:300],
                        context={
                            "window_id": window_key,
                            "reason_codes": [NATIVE_INPUT_REPLAY_DIVERGED],
                        },
                    )
                results[window_key] = dict(result)
                _log_window_attempt(
                    attempt_outcomes,
                    window_key,
                    results[window_key],
                    time.monotonic() - attempt_started,
                    excluded_above_limit=ended_names,
                )
                # A window still leased by an earlier attempt waits as long as a
                # blocked one: each attempt writes a new reference generation.
                if result.get("status") in {"DEFERRED", "NOT_CLAIMED"}:
                    blocked = True
                    continue
                if result.get("window_state") in {
                    "COMPLETE",
                    "FAILED",
                    "MISSED",
                    "RETAINED_GAP",
                    "UNAVAILABLE",
                }:
                    terminal_windows.add(window_binding.window_id)
                progressed = progressed or (
                    result.get("status") != "NOT_CLAIMED"
                    and result.get("persisted", True) is not False
                )
            if blocked:
                # Each attempt writes a new reference generation, and a held
                # state will not change within a second.
                stop_event.wait(_BLOCKED_WINDOW_RETRY_SECONDS)
            elif not progressed:
                stop_event.wait(0.1)
        if stop_before_claim:
            # G102 R90 (switch ON only): when the role saw the stop, for the next stop's timeline.
            print(json.dumps({
                "event": "advanced_options_window_stop",
                "observed_at": datetime.now(UTC).isoformat(),
                "stopped_before_claim": sorted(
                    key for key, value in results.items()
                    if value.get("status") == "STOPPED"
                ),
            }, sort_keys=True), flush=True)
        return {
            "status": "COMPLETE",
            "kind": AdvancedOptionsProcessKind.WINDOW.value,
            "windows": results,
            "effects": dict(_EFFECTS),
        }
    dependencies = _v3_resident_dependencies(provider, binding, bundle)
    if (
        dependencies is not None
        and dependencies.get("status") == "DEFERRED"
    ):
        return {
            "status": "DEFERRED",
            "kind": AdvancedOptionsProcessKind.WINDOW.value,
            "window_id": str(binding.window_id),
            "reason_codes": list(dependencies["reason_codes"]),
            "effects": dict(_EFFECTS),
        }
    if dependencies is None:
        dependencies = {
            kind.value: _wait_role_evidence(
                environment,
                kind,
                stop_event,
            )
            for kind in (
                AdvancedOptionsProcessKind.INGRESS,
                AdvancedOptionsProcessKind.MARKET_STATE,
                AdvancedOptionsProcessKind.FLOW,
            )
        }
    from .advanced_options_p8_production import run_p8_serial_window

    result = run_p8_serial_window(
        provider=provider,
        binding=binding,
        package=package,
        environment=environment,
        dependency_evidence=dependencies,
    )
    expected_order = list(OPTIONS_LATE_CANARY_V4_STAGE_ORDER)
    if (
        result.get("status") != "FINISHED"
        or result.get("window_state") != "COMPLETE"
        or result.get("stage_order") != expected_order
    ):
        raise RuntimeError(
            "Advanced Options WINDOW did not complete its exact stages"
        )
    return {
        "status": "COMPLETE",
        "kind": AdvancedOptionsProcessKind.WINDOW.value,
        "window_id": str(binding.window_id),
        "stage_result": dict(result),
        "dependency_evidence": dependencies,
        "effects": dict(_EFFECTS),
    }


# --- r207 bind (Dec 4 2026): the session-level binding at activation (rollout/r206/SESSION_BINDING_DESIGN.md phase A) ---

_SESSION_BINDING_KINDS = (
    AdvancedOptionsProcessKind.INGRESS,
    AdvancedOptionsProcessKind.MARKET_STATE,
    AdvancedOptionsProcessKind.FLOW,
)
_SESSION_TEMPLATE_RESTART_KINDS = (
    AdvancedOptionsProcessKind.MARKET_STATE,
    AdvancedOptionsProcessKind.FLOW,
)


def _session_template_derived_parts(binding, selection_plan, acquisition) -> dict[str, object]:
    """What the roles derive from a binding's session identity, computed with the roles' own functions: the market-state
    shard layout, the flow contract scope (+ unavailable contracts), the normalizer admissions, the ingress journal
    registration inputs and the acquisition identity check of the V3 observer. Equal for a template and a per-E binding =
    every role builds the same keys (checkpoints, leases, registration) either way."""
    control = binding.enrollment.control_plane
    layout = _shard_layout(binding, selection_plan)
    resolution = _contract_scope_resolution(binding, load_advanced_options_flow_policy())
    admissions = _admissions(binding, selection_plan)
    contracts = tuple(sorted(row.contract_ticker for row in binding.enrollment.activity_selection.contracts))
    return {
        "shard_map_sha256": layout.shard_map.sha256,
        "shard_count": layout.shard_map.shard_count,
        "persistent_shard_ids": [str(shard.shard_id) for shard in layout.persistent_shards],
        "flow_contract_scope_sha256": None if resolution.scope is None else resolution.scope.sha256,
        "flow_unavailable": [[entry.contract_ticker, entry.reason_code] for entry in resolution.unavailable],
        "admissions_sha256": canonical_sha256(sorted(
            (ticker, admission.instrument_id, admission.underlying, admission.shard_id)
            for ticker, admission in admissions.items()
        )),
        "registration": {
            "journal_generation": str(control.source_flow.journal_generation),
            "plan_id": str(control.plan_id),
            "stream_session_id": str(acquisition.stream_session_id),
            "cohort_id": str(control.cohort_id),
            "manifest_id": str(control.manifest_id),
            "session_date": control.session_date.isoformat(),
            "shard_ids": list(range(layout.shard_map.shard_count)),
            "shard_map_sha256": layout.shard_map.sha256,
        },
        "acquisition_identity": {
            "cohort": acquisition.authority.cohort_id == control.cohort_id,
            "journal_generation": (
                acquisition.authority.journal_generation == control.source_flow.journal_generation
            ),
            "contract_tickers": tuple(acquisition.contract_tickers) == contracts,
        },
    }


def _session_row_age_seconds(provider, session_binding_id) -> float | None:
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        bound_template_statements(unit.cursor)
        unit.cursor.execute(
            "SELECT created_at FROM rt.advanced_options_continuous_sessions WHERE session_binding_id=%s",
            (str(session_binding_id),),
        )
        row = unit.cursor.fetchone()
    return None if row is None or row[0] is None else (datetime.now(UTC) - row[0]).total_seconds()


class _SessionTemplateCheck:
    """RECORD / ON: derive the session template at the session row (`derive`) and compare it with a per-E binding
    (`compare`). Neither raises: a failure is a logged refusal (and a FAULT under ON), and the role takes today's path."""

    def __init__(self, *, kind, mode, state, bundle, environment, session_binding, stop_event=None):
        self.kind = kind
        self.mode = mode
        self._state = state
        self._bundle = bundle
        self._environment = environment
        self._stop_event = stop_event
        self.session_binding = session_binding
        self.skipped = None  # v2: ALREADY_ATTACHED / FALLBACK: no derive, no compare (today's path)
        self.template = None
        self.expected = None
        self.refused = None
        self._selection_plan = None
        self._acquisition = None
        self.ledger_path = None
        self.ledger = {"template_failures": 0, "diverged": False}

    def _refuse(self, reason: str, detail: str = ""):
        self.refused = reason
        _LOGGER.warning(
            "P8_SESSION_TEMPLATE event=REFUSED mode=%s kind=%s reason=%s detail=%s path=TODAYS_PATH",
            self.mode, self.kind.value, reason, str(detail)[:200],
        )
        if self.mode == SESSION_BINDING_ON:
            emit_fault(
                kind="P8_SESSION_TEMPLATE_REFUSED", severity="DEGRADED", recoverable=True, action="TODAYS_PATH",
                message=f"session template refused ({reason}); {self.kind.value} binds at the first attach",
                key=f"{self.kind.value}:{reason}",
                context={"kind": self.kind.value, "reason": reason, "detail": str(detail)[:200]},
            )
        return None

    def _derive_work(self):
        """The derive itself (own short-lived pool; the builder's and the age read's statements are bounded)."""
        try:
            provider, pool = _provider(self._environment)
        except Exception as error:  # noqa: BLE001 - a refusal, never a role failure
            raise SessionTemplateRefused(
                "DATABASE_UNAVAILABLE", f"{type(error).__name__}: {str(error)[:160]}"
            ) from error
        try:
            template = build_p8_session_template(
                provider=provider, session_state=self._state, bundle=self._bundle, stop_event=self._stop_event,
            )
            selection_plan = _selection_plan(self._state)
            acquisition = self._state.load_acquisition_binding()
            expected = {
                **session_template_parts(template),
                "derived": _session_template_derived_parts(template, selection_plan, acquisition),
            }
            try:
                row_age = _session_row_age_seconds(provider, template.session_binding_id)
            except Exception:  # noqa: BLE001 - the age is evidence only
                row_age = None
            return template, expected, row_age, selection_plan, acquisition
        finally:
            pool.closeall()

    def derive(self):
        """Never raises. v2 (review Dec 3): bounded - the derive runs in a daemon thread and the role waits for it at
        most TEMPLATE_DERIVE_BUDGET_SECONDS, stop-aware (a SIGTERM ends the wait at once); its statements are bounded
        (statement / lock timeout). Over budget or stopped = REFUSED, today's path; a late result is discarded."""
        import threading

        started = time.monotonic()
        outcome = {}
        done = Event()

        def work():
            try:
                outcome["value"] = self._derive_work()
            except BaseException as error:  # noqa: BLE001 - handed to the waiting role thread
                outcome["error"] = error
            finally:
                done.set()

        threading.Thread(
            target=work, name=f"p8-session-template-derive-{self.kind.value.casefold()}", daemon=True,
        ).start()
        budget = float(options_session_binding_module.TEMPLATE_DERIVE_BUDGET_SECONDS)
        while not done.is_set():
            if self._stop_event is not None and self._stop_event.is_set():
                return self._refuse("STOPPED", "the role stopped during the derive")
            remaining = started + budget - time.monotonic()
            if remaining <= 0:
                return self._refuse("TEMPLATE_DERIVE_TIMEOUT", f"no template within {budget:.1f}s")
            done.wait(min(0.05, remaining))
        error = outcome.get("error")
        if isinstance(error, SessionTemplateRefused):
            return self._refuse(error.reason, error.detail)
        if error is not None:
            return self._refuse("TEMPLATE_BUILD_FAILED", f"{type(error).__name__}: {str(error)[:160]}")
        template, expected, row_age, self._selection_plan, self._acquisition = outcome["value"]
        self.template = template
        self.expected = expected
        _LOGGER.warning(
            "P8_SESSION_TEMPLATE event=DERIVED mode=%s kind=%s template_sha256=%s session_binding_id=%s contracts=%d "
            "shard_map_sha256=%s flow_scope_sha256=%s journal_generation=%s seconds=%.3f session_row_age_seconds=%s",
            self.mode, self.kind.value, template.template_sha256, template.session_binding_id,
            len(template.enrollment.activity_selection.contracts), expected["derived"]["shard_map_sha256"],
            expected["derived"]["flow_contract_scope_sha256"],
            template.enrollment.control_plane.source_flow.journal_generation, time.monotonic() - started,
            "NA" if row_age is None else f"{row_age:.1f}",
        )
        return template

    def compare(self, binding, *, sequence):
        """The diffs (empty = identical), or None when there is no template or the comparison itself failed."""
        if self.expected is None:
            _LOGGER.warning(
                "P8_SESSION_TEMPLATE event=COMPARED mode=%s kind=%s match=NA reason=NO_TEMPLATE refused=%s "
                "attach_sequence=%s",
                self.mode, self.kind.value, self.refused, sequence,
            )
            return None
        try:
            actual = {
                **session_template_parts(binding),
                "derived": _session_template_derived_parts(binding, self._selection_plan, self._acquisition),
            }
            diffs = compare_session_template(self.expected, actual)
        except Exception as error:  # noqa: BLE001 - evidence only
            _LOGGER.warning(
                "P8_SESSION_TEMPLATE event=COMPARE_FAILED mode=%s kind=%s attach_sequence=%s error=%s",
                self.mode, self.kind.value, sequence, f"{type(error).__name__}: {str(error)[:200]}",
            )
            return None
        _LOGGER.warning(
            "P8_SESSION_TEMPLATE event=COMPARED mode=%s kind=%s match=%s diff_count=%d diffs=%s attach_sequence=%s "
            "window_id=%s template_sha256=%s",
            self.mode, self.kind.value, "true" if not diffs else "false", len(diffs),
            json.dumps(diffs[:12]), sequence, getattr(binding, "window_id", None), self.template.template_sha256,
        )
        return diffs

    def on_template_or_none(self):
        """ON: the template to bind, or None for today's path (already attached: a restart in the session; the ledger
        says fall back; or the template is refused). Today's path still compares at the attach."""
        if self.already_attached():
            return None
        self.ledger_path = session_binding_ledger_path(self._environment, self.kind.value)
        self.ledger = load_session_binding_ledger(self.ledger_path, self.session_binding.binding_id)
        reason = session_template_fallback_reason(self.ledger)
        if reason is not None:
            _LOGGER.warning(
                "P8_SESSION_TEMPLATE event=FALLBACK mode=ON kind=%s reason=%s template_failures=%s path=TODAYS_PATH",
                self.kind.value, reason, self.ledger.get("template_failures"),
            )
            self.skipped = "FALLBACK"
            return None
        return self.derive()

    def already_attached(self) -> bool:
        """v2 (review Dec 3): a (re)start after the session's first attach takes today's path at once - no derive, no
        compare (the first start's compare is the evidence; a restart must not wait on a derive to rebind)."""
        attached = self._state.load_latest_downstream_binding(self.session_binding)
        if attached is None:
            return False
        self.skipped = "ALREADY_ATTACHED"
        _LOGGER.warning(
            "P8_SESSION_TEMPLATE event=SKIPPED mode=%s kind=%s reason=ALREADY_ATTACHED attach_sequence=%s "
            "path=TODAYS_PATH",
            self.mode, self.kind.value, attached.sequence,
        )
        return True

    def record_failure(self, error: BaseException) -> None:
        if self.ledger_path is None:
            return
        self.ledger["template_failures"] = int(self.ledger.get("template_failures") or 0) + 1
        write_session_binding_ledger(self.ledger_path, self.ledger)
        emit_fault(
            kind="P8_SESSION_TEMPLATE_ROLE_FAILED", severity="ERROR", recoverable=True, action="RESTART",
            message=f"{self.kind.value} failed while bound to the session template: {type(error).__name__}",
            key=f"{self.kind.value}:{type(error).__name__}",
            context={
                "kind": self.kind.value, "template_failures": self.ledger["template_failures"],
                "error": f"{type(error).__name__}: {str(error)[:200]}",
            },
        )

    def record_divergence(self, reason: str, diffs) -> None:
        self.ledger["diverged"] = True
        if self.ledger_path is not None:
            write_session_binding_ledger(self.ledger_path, self.ledger)
        restart = self.kind in _SESSION_TEMPLATE_RESTART_KINDS
        emit_fault(
            kind="P8_SESSION_TEMPLATE_DIVERGED", severity="ERROR", recoverable=True,
            action="RESTART_ON_PER_E_BINDING" if restart else "KEEP_RUNNING",
            message=f"session template differs from the first per-E binding ({reason}) on {self.kind.value}",
            key=f"{self.kind.value}:{reason}",
            context={"kind": self.kind.value, "reason": reason, "diffs": list(diffs or ())[:12]},
        )


def _first_attached_production_binding(provider, session_binding_id):
    from .advanced_options_p8_runtime import p8_downstream_binding_from_payload

    with provider.transaction(APP_ROLE, read_only=True) as unit:
        bound_template_statements(unit.cursor)
        unit.cursor.execute(
            "SELECT binding_document FROM rt.advanced_options_downstream_bindings "
            "WHERE session_binding_id=%s AND sequence=1",
            (str(session_binding_id),),
        )
        row = unit.cursor.fetchone()
    if row is None:
        return None
    attached = p8_downstream_binding_from_payload(row[0])
    return p8_production_binding_from_payload(dict(attached.production_binding))


class _SessionTemplateAttachWatcher:
    """ON: a role bound to the template compares it with the session's first per-E binding once that is attached (own
    connection; never touches the role's pool). A mismatch is a FAULT; market-state and flow then stop (the service
    restarts them in process and they bind the per-E binding: today's path); ingress keeps running. A comparison that
    cannot be made 3 times in a row is treated as a mismatch."""

    POLL_SECONDS = 1.0
    COMPARE_ATTEMPTS = 3

    def __init__(self, *, check, environment, stop_event):
        import threading

        self._check = check
        self._environment = environment
        self._stop_event = stop_event
        self._closed = Event()
        self.restart_requested = False
        self.result = None
        self._thread = threading.Thread(
            target=self._run, name=f"p8-session-template-{check.kind.value.casefold()}", daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._closed.set()
        self._thread.join(timeout=5.0)

    def _diverged(self, reason: str, diffs) -> None:
        self.result = reason
        self._check.record_divergence(reason, diffs)
        if self._check.kind in _SESSION_TEMPLATE_RESTART_KINDS:
            self.restart_requested = True
            _LOGGER.warning(
                "P8_SESSION_TEMPLATE event=RESTART kind=%s reason=%s next=PER_E_BINDING", self._check.kind.value, reason,
            )
            self._stop_event.set()

    def _run(self) -> None:
        try:
            provider, pool = _provider(self._environment)
        except Exception as error:  # noqa: BLE001 - the comparison is unavailable: treated as a mismatch
            _LOGGER.warning("P8_SESSION_TEMPLATE event=COMPARE_FAILED kind=%s error=%s", self._check.kind.value,
                            f"{type(error).__name__}: {str(error)[:200]}")
            self._diverged("COMPARE_UNAVAILABLE", ())
            return
        failures = 0
        try:
            while not self._closed.is_set() and not self._stop_event.is_set():
                diffs = None
                try:
                    production = _first_attached_production_binding(provider, self._check.template.session_binding_id)
                except Exception as error:  # noqa: BLE001 - counted below
                    _LOGGER.warning("P8_SESSION_TEMPLATE event=COMPARE_FAILED kind=%s error=%s",
                                    self._check.kind.value, f"{type(error).__name__}: {str(error)[:200]}")
                    production = None
                    failures += 1
                else:
                    if production is not None:
                        diffs = self._check.compare(production, sequence=1)
                        if diffs is None:
                            failures += 1
                        elif diffs:
                            self._diverged("TEMPLATE_DIVERGED", diffs)
                            return
                        else:
                            self.result = "MATCH"
                            return
                if failures >= self.COMPARE_ATTEMPTS:
                    self._diverged("COMPARE_UNAVAILABLE", ())
                    return
                self._closed.wait(self.POLL_SECONDS)
        finally:
            pool.closeall()


def _record_session_template_failure(provider, template, *, bundle, kind, error) -> None:
    """A role bound to the template failed: the FAILED member row targets the session's earliest open window (the
    window the hold controller holds the consumers at; today the role's bound window is that same first window); with
    no open window yet there is no row to write (the FAULT is the record)."""
    try:
        session = session_acquisition_authorization_from_payload(
            bundle["v3_authorities"]["session_acquisition"]
        )
        with provider.transaction(APP_ROLE, read_only=True) as unit:
            unit.cursor.execute(
                "SELECT cycle.target_window_id::text "
                "FROM rt.advanced_options_window_cycle_authorizations AS cycle "
                "JOIN rt.window_runs AS window_run ON window_run.window_id=cycle.target_window_id "
                "WHERE cycle.session_authorization_id=%s AND window_run.state IN ('PENDING','RUNNING') "
                "AND window_run.deadline>%s ORDER BY cycle.options_cutoff,cycle.target_window_id LIMIT 1",
                (str(session.authorization_id), datetime.now(UTC)),
            )
            row = unit.cursor.fetchone()
    except Exception as lookup_error:  # noqa: BLE001 - the role's own error is what propagates
        _LOGGER.error("P8_SESSION_TEMPLATE event=FAILURE_ROW_NOT_RECORDED kind=%s error=%s", kind.value,
                      f"{type(lookup_error).__name__}: {str(lookup_error)[:200]}")
        return
    if row is None:
        _LOGGER.error("P8_SESSION_TEMPLATE event=FAILURE_ROW_NOT_RECORDED kind=%s reason=NO_OPEN_WINDOW", kind.value)
        return
    _record_v3_resident_failure(
        provider,
        dataclass_replace(template, window_id=UUID(str(row[0]))),
        bundle=bundle,
        kind=kind,
        error=error,
    )


SESSION_TEMPLATE_FIRST_FRAME_WAIT_SECONDS = 60.0


def _wait_first_acquisition_frame(environment, template, stop_event, *, timeout=SESSION_TEMPLATE_FIRST_FRAME_WAIT_SECONDS):
    """ON, ingress: wait (stop-aware, bounded) until the acquisition journal holds its first frame. At the first attach
    (today) the journal always has frames, so the observer's stream session row starts at the first frame's receipt;
    bound at the session row the file can exist ~1 s before that frame. Past the bound the observer runs as it is."""
    path = (
        _journal_root(environment)
        / "options-acquisition"
        / str(template.enrollment.control_plane.source_flow.journal_generation)
        / "options.sqlite"
    )
    deadline = time.monotonic() + timeout
    while not stop_event.is_set() and time.monotonic() < deadline:
        if path.is_file():
            try:
                if RawJournalReader(path).read_after(0, limit=1):
                    return True
            except Exception:  # noqa: BLE001 - a journal still being created: look again
                pass
        stop_event.wait(0.2)
    _LOGGER.warning("P8_SESSION_TEMPLATE event=FIRST_FRAME_NOT_SEEN kind=INGRESS waited_seconds=%.0f", timeout)
    return False


def _run_p8_role_on_session_template(
    *,
    kind,
    package,
    bundle,
    environment,
    stop_event,
    state_observer,
    session_state,
    check,
):
    """ON: the resident role runs bound to the session template from the session row (design 2.2 / 3.3)."""
    template = check.template
    provider, pool = _provider(environment)
    watcher = None
    try:
        validate_advanced_options_v3_runtime_identity(package, bundle)
        if kind is AdvancedOptionsProcessKind.INGRESS:
            _wait_first_acquisition_frame(environment, template, stop_event)
        if state_observer is not None:
            state_observer(
                "BOUND_TO_SESSION",
                session_template_evidence(template, template_failures=check.ledger.get("template_failures", 0)),
            )
        _LOGGER.warning(
            "P8_SESSION_TEMPLATE event=BOUND mode=ON kind=%s template_sha256=%s template_window_id=%s contracts=%d",
            kind.value, template.template_sha256, template.window_id,
            len(template.enrollment.activity_selection.contracts),
        )
        watcher = _SessionTemplateAttachWatcher(check=check, environment=environment, stop_event=stop_event)
        watcher.start()
        arguments = {
            "package": package,
            "bundle": bundle,
            "binding": template,
            "provider": provider,
            "environment": environment,
            "stop_event": stop_event,
            "session_state": session_state,
        }
        if kind is AdvancedOptionsProcessKind.INGRESS:
            return _run_ingress(**arguments)
        if kind is AdvancedOptionsProcessKind.MARKET_STATE:
            return _run_market_state(**arguments)
        if kind is AdvancedOptionsProcessKind.FLOW:
            return _run_flow(**arguments)
        raise RuntimeError("P8 Docker role kind is invalid")
    except BaseException as error:
        if not (watcher is not None and watcher.restart_requested):
            check.record_failure(error)
            _record_session_template_failure(provider, template, bundle=bundle, kind=kind, error=error)
        raise
    finally:
        if watcher is not None:
            watcher.close()
        pool.closeall()


def run_p8_role(
    *,
    kind,
    package,
    bundle,
    environment,
    stop_event: Event,
    state_observer=None,
    session_state=None,
):
    if state_observer is not None and not callable(state_observer):
        raise TypeError("P8 role state observer is invalid")
    # r202 optact (BIND permanent since r205; the key is read for its ON mode only): read before any wait or database
    # work, so an invalid value refuses the role at its start.
    state_at_activation = (
        p8_state_at_activation_mode(environment)
        if kind in _STATE_AT_ACTIVATION_KINDS
        else None
    )
    # r207 bind: REALTIME_V3_OPTIONS_SESSION_BINDING (OFF / RECORD / ON) on the three resident roles, read before any
    # wait or database work as well (an invalid value refuses the role at its start). OFF (unset) runs nothing new.
    session_binding_mode = (
        options_session_binding_mode(environment, service=kind.value)
        if kind in _SESSION_BINDING_KINDS
        else None
    )
    session_check = None
    v3 = (
        bundle.get("orchestration", {}).get("catalog_version")
        == STAGE_CATALOG_VERSION_V5
    )
    production_binding = bundle.get("production_binding")
    attached_binding = None
    if not isinstance(production_binding, dict):
        if not v3:
            raise RuntimeError("P8 production binding is unavailable")
        from .advanced_options_p8_runtime import (
            LegacyArtifactSessionStateAdapter,
            p8_downstream_binding_payload,
        )

        state = session_state or LegacyArtifactSessionStateAdapter(
            acquisition_binding_path=Path(str(environment.get(
                "REALTIME_V3_OPTIONS_ACQUISITION_BINDING_PATH",
                "/run/advanced-options-acquisition/binding.json",
            ))),
            downstream_binding_directory=Path(str(environment.get(
                "REALTIME_V3_OPTIONS_DOWNSTREAM_BINDING_DIR",
                "/var/lib/realtime-v2-reports/downstream-bindings",
            ))),
            acquisition_loader=_load_acquisition_document,
        )
        session_state = state
        session_binding = state.load_preopen_session_binding(bundle)
        if session_binding is None:
            raise TypeError(
                "P8 pre-open session binding must be an object"
            )
        if session_binding_mode in (SESSION_BINDING_RECORD, SESSION_BINDING_ON):
            # r207 bind: RECORD derives the template here and compares it at the attach below (no other change); ON
            # runs the role on the template unless it is refused, already attached or past its failure limit.
            session_check = _SessionTemplateCheck(
                kind=kind, mode=session_binding_mode, state=state, bundle=bundle,
                environment=environment, session_binding=session_binding, stop_event=stop_event,
            )
            if session_binding_mode == SESSION_BINDING_ON:
                if session_check.on_template_or_none() is not None:
                    return _run_p8_role_on_session_template(
                        kind=kind, package=package, bundle=bundle, environment=environment,
                        stop_event=stop_event, state_observer=state_observer, session_state=state,
                        check=session_check,
                    )
            elif not session_check.already_attached():
                session_check.derive()
            if session_check.skipped is not None:
                session_check = None  # v2: a restart after the first attach / the fallback: no compare either
        while not stop_event.is_set():
            attached_binding = state.load_latest_downstream_binding(
                session_binding
            )
            if attached_binding is not None:
                production_binding = dict(
                    attached_binding.production_binding
                )
                if state_observer is not None:
                    state_observer(
                        "BOUND_TO_E",
                        p8_downstream_binding_payload(
                            attached_binding
                        ),
                    )
                break
            stop_event.wait(0.1)
        if not isinstance(production_binding, dict):
            raise RuntimeError("P8 role stopped before exact E binding")
    template_binding = p8_production_binding_from_payload(
        production_binding
    )
    if (
        template_binding.enrollment.enrollment_sha256
        != (
            template_binding.enrollment.enrollment_sha256
            if attached_binding is not None
            else bundle["enrollment"]["enrollment_sha256"]
        )
        or (
            attached_binding is None
            and str(template_binding.window_id) != bundle["window_id"]
        )
    ):
        raise RuntimeError("P8 role binding changed")
    if session_check is not None and attached_binding is not None:
        session_check.compare(template_binding, sequence=attached_binding.sequence)  # r207 bind: logs only
    provider, pool = _provider(environment)
    bound_binding = None
    try:
        if v3:
            validate_advanced_options_v3_runtime_identity(
                package,
                bundle,
            )
            if kind is AdvancedOptionsProcessKind.WINDOW:
                def observe_binding(binding):
                    nonlocal bound_binding
                    evidence = _downstream_binding_evidence(
                        provider,
                        binding,
                        bundle,
                    )
                    bound_binding = binding
                    if state_observer is not None:
                        state_observer("BOUND_TO_E", evidence)

                return _run_window(
                    package=package,
                    bundle=bundle,
                    binding=template_binding,
                    provider=provider,
                    environment=environment,
                    stop_event=stop_event,
                    pool=pool,
                    binding_observer=observe_binding,
                )
            bound_binding = _v3_role_binding(
                provider,
                template_binding,
                bundle,
                stop_event,
                kind,
                state_at_activation=state_at_activation,
            )
            if state_observer is not None:
                state_observer(
                    "BOUND_TO_E",
                    _downstream_binding_evidence(
                        provider,
                        bound_binding,
                        bundle,
                    ),
                )
        else:
            bound_binding = template_binding
        arguments = {
            "package": package,
            "bundle": bundle,
            "binding": bound_binding,
            "provider": provider,
            "environment": environment,
            "stop_event": stop_event,
        }
        if kind is AdvancedOptionsProcessKind.INGRESS:
            return _run_ingress(
                **arguments,
                session_state=session_state,
            )
        if kind is AdvancedOptionsProcessKind.MARKET_STATE:
            return _run_market_state(
                **arguments,
                session_state=session_state,
            )
        if kind is AdvancedOptionsProcessKind.FLOW:
            return _run_flow(
                **arguments,
                session_state=session_state,
            )
        if kind is AdvancedOptionsProcessKind.WINDOW:
            return _run_window(**arguments, pool=pool)
        raise RuntimeError("P8 Docker role kind is invalid")
    except BaseException as error:
        if bound_binding is not None:
            _record_v3_resident_failure(
                provider,
                bound_binding,
                bundle=bundle,
                kind=kind,
                error=error,
            )
        raise
    finally:
        pool.closeall()
