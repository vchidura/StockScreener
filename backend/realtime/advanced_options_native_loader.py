"""Canonical PostgreSQL loader for exact Advanced Options native inputs."""
from __future__ import annotations

import json
import sys
from collections import Counter
import time
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Callable, Mapping
from uuid import NAMESPACE_URL, UUID, uuid5

from equity.domain import (
    BarAvailabilityMode,
    BarSessionScope,
    BarSourceKind,
    EquityBarRevision,
)
from options.calendar import OptionExchangeCalendar
from options.dual_origin import ActivitySource
from options.stock_bar_detection import detect_canonical_stock_signals
from psycopg2 import Error as PsycopgError
from psycopg2.extras import RealDictCursor

from .advanced_options_control_plane import (
    AdvancedOptionsEnrollmentPlan,
    advanced_options_enrollment_plan_payload,
)
from .advanced_options_equity_input import (
    AdvancedOptionsEquityContextRequirement,
    E_CONTEXT_SET_ASIDE,
    advanced_options_equity_context_requirements_payload,
    load_advanced_options_equity_context_cursor,
    set_aside_incomplete_tickers,
)
from .advanced_options_native_adapters import (
    AdvancedO1Invocation,
    AdvancedOSInvocation,
    AdvancedOSParticipationInvocation,
    AdvancedOptionsLaneInputs,
    AdvancedOptionsNativeInputBundle,
    advanced_o3_invocation_document,
    decode_advanced_o3_invocation_document,
)
from .advanced_options_o1_debit_vertical import (
    O1DebitVerticalMode,
    O1DebitVerticalOutcome,
    debit_vertical_for_event,
    is_o1_debit_vertical_package,
    load_o1_vertical_inputs_cursor,
    load_o1_vertical_inputs_guarded,
    o1_debit_vertical_mode,
    o1_debit_vertical_package,
    o1_debit_vertical_policy,
)
from .advanced_options_o1_gates import (
    O1AggressorPrint,
    O1AggressorPrints,
    o1_aggressor_side_policy,
)
from .advanced_options_o3_inputs import o3_inputs_enabled
from .advanced_options_os_participation import (
    EXTENDED_5M_BARS,
    OS_REFILL_POLICY_SHA256,
    OSParticipationLaneRecord,
    OSParticipationMode,
    OSParticipationPrint,
    OSRefillMode,
    contract_participation,
    flow20_by_underlying,
    flow20_record,  # G106 DQ1: an invalid setup still records its flow20 measure
    evaluate_os_participation,
    live_signals,
    os_participation_event_id,
    os_participation_mode,
    os_participation_policy,
    os_refill_mode,
    signal_view,
)
from .advanced_options_producers import AdvancedOptionsProducerPlan
from .advanced_options_window_snapshot import window_input_snapshot_enabled  # G102 R93
from .advanced_options_o1dv_mark_tolerance import (  # G106 AL2 follow-up (Nov 19): O1DV marks RECORD
    O1DVMarkToleranceMode,
    o1dv_mark_tolerance_mode,
    record_event_tolerance,
    tolerance_inputs,
)
from .advanced_options_os_debit_vertical import (  # G106 D7 (Nov 18 night)
    OSDebitVerticalMode,
    attach_os_debit_verticals,
    os_debit_vertical_mode,
)
from .advanced_options_reference_state import AdvancedOptionsReferenceState
from .advanced_options_reference_set_aside import (  # r205 iso
    ITEM_ERRORS,
    OS_STOCK_SIGNAL_INPUT_INVALID,
    lane_item_set_aside,
    options_iso2_mode,
    reference_set_aside_mode,
    systemic_limit,
)
from .advanced_options_rolling_state import AdvancedOptionsRollingState
from .advanced_options_native_replay_pin import (  # P0-4 (Nov 28): REALTIME_V3_NATIVE_REPLAY_PIN
    NATIVE_REPLAY_DIVERGED_MESSAGE,
    NativeReplayPinMode,
    frozen_pin,
    native_replay_pin_mode,
    record_pin_difference,
)
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE, V2ConnectionProvider
from .equity_bar_repository import load_known_bar_revisions_cursor
from .option_portal_adapter import RealtimeOptionPackage
from .option_portal_repository import load_realtime_option_packages_cursor
from .option_source_flow import OptionSourceFlowIdentity
from .orchestration_repository import CycleReceiptSpec
from .preflight import DetectorFamily


NATIVE_INPUT_PLAN_VERSION = "advanced-options-native-input-plan-v2"
_RETRYABLE_POSTGRES_SQLSTATES = frozenset({"40001", "40P01"})


def _utc(value: datetime, name: str) -> datetime:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def _sha256(value: str, name: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise ValueError(f"{name} must be a SHA-256 digest")
    return value


class AdvancedOptionsNativePreflightBlocked(ValueError):
    """The window's inputs are not ready yet. A retry can pass, so the role stays up."""

    def __init__(self, result) -> None:
        self.result = result
        super().__init__(
            "P8 native input preflight blocked: "
            + ",".join(result.reason_codes)
        )


class NativeInputPlanStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True, slots=True)
class AdvancedOptionsNativeInputEvidence:
    member_kind: str
    member_key: str
    available: bool
    evidence_sha256: str
    reason_codes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        kind = self.member_kind.strip().upper()
        key = self.member_key.strip()
        reasons = tuple(sorted({
            value.strip().upper()
            for value in self.reason_codes
            if value.strip()
        }))
        if (
            not kind
            or not key
            or self.available == bool(reasons)
        ):
            raise ValueError("native input evidence availability is invalid")
        object.__setattr__(self, "member_kind", kind)
        object.__setattr__(self, "member_key", key)
        object.__setattr__(
            self,
            "evidence_sha256",
            _sha256(self.evidence_sha256, "evidence_sha256"),
        )
        object.__setattr__(self, "reason_codes", reasons)


@dataclass(frozen=True, slots=True)
class AdvancedOptionsNativeInputPlan:
    plan_id: UUID
    plan_sha256: str
    enrollment: AdvancedOptionsEnrollmentPlan
    producer_plan: AdvancedOptionsProducerPlan
    reference_state: AdvancedOptionsReferenceState
    rolling_state: AdvancedOptionsRollingState
    source_flow: OptionSourceFlowIdentity
    cutoff: datetime
    equity_input_receipt_id: UUID
    equity_input_receipt: CycleReceiptSpec
    equity_window_id: UUID
    maximum_equity_input_age_seconds: int
    loader_build_id: str
    history_source_cohort_id: UUID
    equity_context_requirements: tuple[
        AdvancedOptionsEquityContextRequirement,
        ...,
    ]
    expected_input_sha256: str | None = None
    provider_calls_authorized: bool = False
    runtime_actions_authorized: bool = False
    unmarked_instrument_ids: tuple[int, ...] = ()
    # P0-4 (Nov 28, REALTIME_V3_NATIVE_REPLAY_PIN RECORD / ON): the keys of the live Equity context rows the PLAN read
    # (see advanced_options_native_replay_pin). Not part of the PLAN identity or of equality: the frozen input identity
    # already covers those rows. None under OFF.
    equity_context_pin: tuple | None = field(default=None, compare=False, repr=False)

    @property
    def control_plane(self):
        return self.enrollment.control_plane

    @property
    def frozen(self) -> bool:
        return self.expected_input_sha256 is not None

    @property
    def zero_effect_counts(self) -> dict[str, int]:
        return {
            name: 0
            for name in (
                "provider",
                "socket",
                "service",
                "stages_v4",
                "publication",
                "delivery",
                "repair",
                "backfill",
                "replay",
                "archive",
                "retention",
            )
        }


@dataclass(frozen=True, slots=True)
class AdvancedOptionsNativeInputPreflight:
    status: NativeInputPlanStatus
    plan_id: UUID
    preflight_sha256: str
    input_sha256: str
    executor_membership_sha256: str
    bundle: AdvancedOptionsNativeInputBundle
    evidence: tuple[AdvancedOptionsNativeInputEvidence, ...]
    # P0-4 (Nov 28): the keys of the live Equity context rows this assembly read (RECORD / ON; None under OFF).
    equity_context_pin: tuple | None = field(default=None, compare=False, repr=False)
    # r209 W1 ON: pinned REST cutoff marks applied to this assembly; empty under OFF / RECORD.
    rest_cutoff_marks: tuple = field(default=(), compare=False, repr=False)

    @property
    def reason_codes(self) -> tuple[str, ...]:
        return tuple(sorted({
            reason
            for row in self.evidence
            for reason in row.reason_codes
        }))


class AdvancedOptionsNativeInputBlocked(ValueError):
    def __init__(self, result: AdvancedOptionsNativeInputPreflight) -> None:
        self.result = result
        super().__init__(
            "Advanced Options native input preflight is blocked: "
            + ",".join(result.reason_codes)
        )


def _plan_identity(
    *,
    enrollment: AdvancedOptionsEnrollmentPlan,
    producer_plan: AdvancedOptionsProducerPlan,
    reference_state: AdvancedOptionsReferenceState,
    rolling_state: AdvancedOptionsRollingState,
    source_flow: OptionSourceFlowIdentity,
    cutoff: datetime,
    equity_input_receipt_id: UUID,
    equity_input_receipt: CycleReceiptSpec,
    equity_window_id: UUID,
    maximum_equity_input_age_seconds: int,
    loader_build_id: str,
    history_source_cohort_id: UUID,
    equity_context_requirements: tuple[
        AdvancedOptionsEquityContextRequirement,
        ...,
    ],
    expected_input_sha256: str | None,
    unmarked_instrument_ids: tuple[int, ...] = (),
) -> dict[str, object]:
    control = enrollment.control_plane
    return {
        "contract": NATIVE_INPUT_PLAN_VERSION,
        "enrollment_sha256": enrollment.enrollment_sha256,
        "control_plane_plan_id": control.plan_id,
        "cohort_id": control.cohort_id,
        "cohort_sha256": control.cohort_sha256,
        "profile_id": control.profile_id,
        "profile_sha256": control.profile_sha256,
        "manifest_id": control.manifest_id,
        "manifest_sha256": control.manifest_sha256,
        "slot_set_version": control.slot_set.version,
        "slot_set_sha256": control.slot_set_sha256,
        "slot_member_sha256": control.slot_set.member_sha256,
        "producer_plan_id": producer_plan.plan_id,
        "producer_plan_sha256": producer_plan.plan_sha256,
        "reference_state_id": reference_state.state_id,
        "reference_state_sha256": reference_state.state_sha256,
        "reference_generation": reference_state.reference_generation,
        "rolling_state_id": rolling_state.state_id,
        "rolling_state_sha256": rolling_state.state_sha256,
        "rolling_owner_epoch": rolling_state.owner_epoch,
        "rolling_committed_offset": rolling_state.committed_offset,
        "source_flow_id": source_flow.source_flow_id,
        "source_flow_sha256": source_flow.source_flow_sha256,
        "journal_generation": source_flow.journal_generation,
        "cutoff": cutoff,
        "equity_cohort_id": enrollment.equity_plan.cohort_id,
        "history_source_cohort_id": history_source_cohort_id,
        "equity_manifest_id": enrollment.equity_plan.manifest_id,
        "equity_input_receipt_id": equity_input_receipt_id,
        "equity_input_receipt": equity_input_receipt,
        "equity_window_id": equity_window_id,
        "maximum_equity_input_age_seconds": (
            maximum_equity_input_age_seconds
        ),
        "loader_build_id": loader_build_id,
        "equity_context_policy": (
            advanced_options_equity_context_requirements_payload(
                equity_context_requirements
            )
        ),
        "expected_input_sha256": expected_input_sha256,
        "provider_calls_authorized": False,
        "runtime_actions_authorized": False,
        **(
            {"unmarked_instrument_ids": unmarked_instrument_ids}
            if unmarked_instrument_ids
            else {}
        ),
    }


def _validate_plan(plan: AdvancedOptionsNativeInputPlan) -> dict[str, object]:
    if not isinstance(plan, AdvancedOptionsNativeInputPlan):
        raise TypeError("Advanced Options native input plan is invalid")
    advanced_options_enrollment_plan_payload(plan.enrollment)
    control = plan.control_plane
    cutoff = _utc(plan.cutoff, "cutoff")
    advanced_options_equity_context_requirements_payload(
        plan.equity_context_requirements
    )
    binding = plan.rolling_state.producer_binding
    if (
        plan.producer_plan.control_plane_plan_id != control.plan_id
        or plan.producer_plan.clocks.market_cutoff != cutoff
        or plan.reference_state.session_date != control.session_date
        or plan.rolling_state.cohort_id != control.cohort_id
        or plan.rolling_state.session_date != control.session_date
        or plan.rolling_state.journal_generation
        != plan.source_flow.journal_generation
        or binding is None
        or binding.reference_state_id != plan.reference_state.state_id
        or binding.reference_state_sha256
        != plan.reference_state.state_sha256
        or binding.reference_generation
        != plan.reference_state.reference_generation
        or binding.source_flow_id != plan.source_flow.source_flow_id
        or binding.source_flow_sha256 != plan.source_flow.source_flow_sha256
    ):
        raise ValueError("native input generation scope changed")
    if (
        plan.source_flow.stream_session_ids
        != control.source_flow.stream_session_ids
        or plan.source_flow.journal_generation
        != control.source_flow.journal_generation
        or plan.source_flow.condition_semantics_sha256
        != control.pins.condition_semantics_sha256
    ):
        raise ValueError("native input source-flow scope changed")
    if (
        not isinstance(plan.equity_input_receipt_id, UUID)
        or not isinstance(plan.equity_window_id, UUID)
        or plan.equity_input_receipt.receipt_kind != "INPUT_READY"
        or plan.equity_input_receipt.cutoff.date() != cutoff.date()
        or plan.equity_input_receipt.cutoff > cutoff
        or plan.equity_input_receipt.advance_release
        or type(plan.maximum_equity_input_age_seconds) is not int
        or plan.maximum_equity_input_age_seconds <= 0
        or (
            cutoff - plan.equity_input_receipt.cutoff
        ).total_seconds() > plan.maximum_equity_input_age_seconds
        or not plan.loader_build_id.strip()
        or not isinstance(plan.history_source_cohort_id, UUID)
        or plan.history_source_cohort_id.int == 0
        or plan.history_source_cohort_id == control.cohort_id
        or plan.history_source_cohort_id
        == plan.enrollment.equity_plan.cohort_id
        or plan.provider_calls_authorized
        or plan.runtime_actions_authorized
    ):
        raise ValueError("native input receipt, build or authority changed")
    expected = (
        None
        if plan.expected_input_sha256 is None
        else _sha256(plan.expected_input_sha256, "expected_input_sha256")
    )
    identity = _plan_identity(
        enrollment=plan.enrollment,
        producer_plan=plan.producer_plan,
        reference_state=plan.reference_state,
        rolling_state=plan.rolling_state,
        source_flow=plan.source_flow,
        cutoff=cutoff,
        equity_input_receipt_id=plan.equity_input_receipt_id,
        equity_input_receipt=plan.equity_input_receipt,
        equity_window_id=plan.equity_window_id,
        maximum_equity_input_age_seconds=(
            plan.maximum_equity_input_age_seconds
        ),
        loader_build_id=plan.loader_build_id.strip(),
        history_source_cohort_id=plan.history_source_cohort_id,
        equity_context_requirements=plan.equity_context_requirements,
        expected_input_sha256=expected,
        unmarked_instrument_ids=plan.unmarked_instrument_ids,
    )
    digest = canonical_sha256(identity)
    identifier = uuid5(
        NAMESPACE_URL,
        f"stockscreener:advanced-options-native-input-plan:{digest}",
    )
    if plan.plan_sha256 != digest or plan.plan_id != identifier:
        raise ValueError("native input plan identity changed")
    return identity


def build_advanced_options_native_input_plan(
    *,
    enrollment: AdvancedOptionsEnrollmentPlan,
    producer_plan: AdvancedOptionsProducerPlan,
    reference_state: AdvancedOptionsReferenceState,
    rolling_state: AdvancedOptionsRollingState,
    source_flow: OptionSourceFlowIdentity,
    cutoff: datetime,
    equity_input_receipt_id: UUID,
    equity_input_receipt: CycleReceiptSpec,
    equity_window_id: UUID,
    loader_build_id: str,
    history_source_cohort_id: UUID,
    maximum_equity_input_age_seconds: int,
    equity_context_requirements: tuple[
        AdvancedOptionsEquityContextRequirement,
        ...,
    ],
    expected_input_sha256: str | None = None,
    unmarked_instrument_ids: tuple[int, ...] = (),
    equity_context_pin: tuple | None = None,
) -> AdvancedOptionsNativeInputPlan:
    normalized_cutoff = _utc(cutoff, "cutoff")
    identity = _plan_identity(
        enrollment=enrollment,
        producer_plan=producer_plan,
        reference_state=reference_state,
        rolling_state=rolling_state,
        source_flow=source_flow,
        cutoff=normalized_cutoff,
        equity_input_receipt_id=equity_input_receipt_id,
        equity_input_receipt=equity_input_receipt,
        equity_window_id=equity_window_id,
        maximum_equity_input_age_seconds=(
            maximum_equity_input_age_seconds
        ),
        loader_build_id=loader_build_id.strip(),
        history_source_cohort_id=history_source_cohort_id,
        equity_context_requirements=equity_context_requirements,
        expected_input_sha256=expected_input_sha256,
        unmarked_instrument_ids=unmarked_instrument_ids,
    )
    digest = canonical_sha256(identity)
    plan = AdvancedOptionsNativeInputPlan(
        plan_id=uuid5(
            NAMESPACE_URL,
            f"stockscreener:advanced-options-native-input-plan:{digest}",
        ),
        plan_sha256=digest,
        enrollment=enrollment,
        producer_plan=producer_plan,
        reference_state=reference_state,
        rolling_state=rolling_state,
        source_flow=source_flow,
        cutoff=normalized_cutoff,
        equity_input_receipt_id=equity_input_receipt_id,
        equity_input_receipt=equity_input_receipt,
        equity_window_id=equity_window_id,
        maximum_equity_input_age_seconds=(
            maximum_equity_input_age_seconds
        ),
        loader_build_id=loader_build_id.strip(),
        history_source_cohort_id=history_source_cohort_id,
        equity_context_requirements=equity_context_requirements,
        expected_input_sha256=expected_input_sha256,
        unmarked_instrument_ids=unmarked_instrument_ids,
        equity_context_pin=equity_context_pin,
    )
    _validate_plan(plan)
    return plan


def advanced_options_native_input_plan_payload(
    plan: AdvancedOptionsNativeInputPlan,
) -> dict[str, object]:
    return {
        "mode": "PLAN",
        "plan_id": str(plan.plan_id),
        "plan_sha256": plan.plan_sha256,
        "identity": _validate_plan(plan),
        "effect_counts": plan.zero_effect_counts,
    }


def freeze_advanced_options_native_input_plan(
    plan: AdvancedOptionsNativeInputPlan,
    preflight: AdvancedOptionsNativeInputPreflight,
) -> AdvancedOptionsNativeInputPlan:
    _validate_plan(plan)
    if plan.frozen or preflight.plan_id != plan.plan_id:
        raise ValueError("native input preflight does not match its PLAN")
    return build_advanced_options_native_input_plan(
        enrollment=plan.enrollment,
        producer_plan=plan.producer_plan,
        reference_state=plan.reference_state,
        rolling_state=plan.rolling_state,
        source_flow=plan.source_flow,
        cutoff=plan.cutoff,
        equity_input_receipt_id=plan.equity_input_receipt_id,
        equity_input_receipt=plan.equity_input_receipt,
        equity_window_id=plan.equity_window_id,
        maximum_equity_input_age_seconds=(
            plan.maximum_equity_input_age_seconds
        ),
        loader_build_id=plan.loader_build_id,
        history_source_cohort_id=plan.history_source_cohort_id,
        equity_context_requirements=plan.equity_context_requirements,
        expected_input_sha256=preflight.input_sha256,
        unmarked_instrument_ids=plan.unmarked_instrument_ids,
        # P0-4: the PLAN read's live Equity context keys travel with the frozen PLAN (None under OFF).
        equity_context_pin=preflight.equity_context_pin,
    )


def _evidence(
    kind: str,
    key: str,
    value: object,
    *,
    reasons: tuple[str, ...] = (),
) -> AdvancedOptionsNativeInputEvidence:
    return AdvancedOptionsNativeInputEvidence(
        member_kind=kind,
        member_key=key,
        available=not reasons,
        evidence_sha256=canonical_sha256(value),
        reason_codes=reasons,
    )


def _verify_scope(
    cursor,
    plan: AdvancedOptionsNativeInputPlan,
    evidence: list[AdvancedOptionsNativeInputEvidence],
) -> bool:
    control = plan.control_plane
    cursor.execute(
        "SELECT cohort.cohort_sha256,cohort.manifest_id::text,"
        "cohort.configuration_sha256,manifest.manifest_sha256,"
        "manifest.profile_id::text,profile.profile_sha256,"
        "current.version,version.member_sha256 "
        "FROM rt.cohorts AS cohort "
        "JOIN rt.subscription_manifests AS manifest "
        "ON manifest.manifest_id=cohort.manifest_id "
        "JOIN rt.capability_profiles AS profile "
        "ON profile.profile_id=manifest.profile_id "
        "JOIN rt.slot_set_current AS current "
        "ON current.cohort_id=cohort.cohort_id "
        "JOIN rt.slot_set_versions AS version "
        "ON version.cohort_id=current.cohort_id "
        "AND version.version=current.version "
        "WHERE cohort.cohort_id=%s",
        (str(control.cohort_id),),
    )
    row = cursor.fetchone()
    expected = (
        control.cohort_sha256,
        str(control.manifest_id),
        (
            plan.enrollment.enrollment_sha256
            if control.stored_identity is None
            else control.stored_identity.configuration_sha256
        ),
        control.manifest_sha256,
        str(control.profile_id),
        control.profile_sha256,
        control.slot_set.version,
        control.slot_set.member_sha256,
    )
    if row is None or tuple(row.values()) != expected:
        raise ValueError("stored native input control scope changed")
    cursor.execute(
        "SELECT member.instrument_id,member.channel,"
        "member.catalog_version_id,contract.contract_ticker "
        "FROM rt.slot_set_current AS current "
        "JOIN rt.slot_set_members AS member "
        "ON member.cohort_id=current.cohort_id "
        "AND member.version=current.version "
        "JOIN rt.instruments AS instrument "
        "ON instrument.instrument_id=member.instrument_id "
        "JOIN ref.option_contracts AS contract "
        "ON contract.contract_id=instrument.contract_id "
        "WHERE current.cohort_id=%s "
        "ORDER BY contract.contract_ticker,member.channel",
        (str(control.cohort_id),),
    )
    slots = tuple(cursor.fetchall())
    selected = plan.enrollment.activity_selection.contracts
    expected_slots = tuple(sorted(
        (
            (
                item.instrument_id,
                channel,
                item.catalog_version_id,
                item.contract_ticker,
            )
            for item in selected
            for channel in ("Q", "T")
        ),
        key=lambda row: (row[3], row[1]),
    ))
    actual_slots = tuple(
        (
            int(row["instrument_id"]),
            str(row["channel"]),
            int(row["catalog_version_id"]),
            str(row["contract_ticker"]),
        )
        for row in slots
    )
    if actual_slots != expected_slots:
        raise ValueError("stored native input slot membership changed")
    cursor.execute(
        "SELECT state_sha256 FROM rt.advanced_options_reference_states "
        "WHERE state_id=%s AND reference_generation=%s",
        (
            str(plan.reference_state.state_id),
            plan.reference_state.reference_generation,
        ),
    )
    reference = cursor.fetchone()
    cursor.execute(
        "SELECT state_sha256 FROM rt.advanced_options_rolling_checkpoints "
        "WHERE state_id=%s AND owner_epoch=%s AND committed_offset=%s",
        (
            str(plan.rolling_state.state_id),
            plan.rolling_state.owner_epoch,
            plan.rolling_state.committed_offset,
        ),
    )
    rolling = cursor.fetchone()
    if (
        reference is None
        or str(reference["state_sha256"])
        != plan.reference_state.state_sha256
        or rolling is None
        or str(rolling["state_sha256"]) != plan.rolling_state.state_sha256
    ):
        raise ValueError("stored native input reference or rolling state changed")
    cursor.execute(
        "SELECT source_flow_sha256,journal_generation::text,"
        "stream_session_ids::text[] FROM rt.option_source_flows "
        "WHERE source_flow_id=%s AND source_cohort_id=%s",
        (
            str(plan.source_flow.source_flow_id),
            str(control.cohort_id),
        ),
    )
    source = cursor.fetchone()
    if (
        source is None
        or str(source["source_flow_sha256"])
        != plan.source_flow.source_flow_sha256
        or str(source["journal_generation"])
        != str(plan.source_flow.journal_generation)
        or tuple(UUID(str(value)) for value in source["stream_session_ids"])
        != plan.source_flow.stream_session_ids
    ):
        raise ValueError("stored native input source-flow identity changed")
    cursor.execute(
        "SELECT window_id::text,cohort_id::text,receipt_kind,cutoff,"
        "reference_generation,universe_sha256,input_sha256,build_id "
        "FROM rt.cycle_receipts WHERE receipt_id=%s",
        (str(plan.equity_input_receipt_id),),
    )
    receipt = cursor.fetchone()
    expected_receipt = (
        str(plan.equity_window_id),
        str(plan.enrollment.equity_plan.cohort_id),
        plan.equity_input_receipt.receipt_kind,
        plan.equity_input_receipt.cutoff,
        plan.equity_input_receipt.reference_generation,
        plan.equity_input_receipt.universe_sha256,
        plan.equity_input_receipt.input_sha256,
        plan.equity_input_receipt.build_id,
    )
    if receipt is None or tuple(receipt.values()) != expected_receipt:
        raise ValueError("stored native input Equity receipt changed")
    evidence.append(_evidence(
        "SCOPE",
        str(control.cohort_id),
        (expected, expected_slots, expected_receipt),
    ))
    return True


def _has_unmarked_leg(
    package: RealtimeOptionPackage,
    unmarked_instrument_ids: tuple[int, ...],
) -> bool:
    """A contract left out of a window has no mark, so a package on it cannot be
    valued there. Selecting it would fail the whole window later."""
    return any(
        leg.instrument_id in unmarked_instrument_ids
        for leg in package.legs
    )


def _packages_for_events(
    cursor,
    *,
    cohort_id: UUID,
    event_ids: tuple[UUID, ...],
    unmarked_instrument_ids: tuple[int, ...] = (),
    filtered_out: dict[UUID, RealtimeOptionPackage] | None = None,
) -> dict[UUID, RealtimeOptionPackage]:
    """The stored package of each event, without those that have a leg unmarked at this window. `filtered_out`, when
    given, receives the stored packages left out for an unmarked leg (G106 AL2: such an event must not get a second
    package)."""
    if not event_ids:
        return {}
    cursor.execute(
        "SELECT event_id::text,candidate_id::text FROM rt.option_packages "
        "WHERE cohort_id=%s AND event_id=ANY(%s::uuid[]) "
        "ORDER BY event_id,candidate_id",
        (
            str(cohort_id),
            [str(value) for value in event_ids],
        ),
    )
    rows = tuple(cursor.fetchall())
    grouped: dict[UUID, list[UUID]] = {}
    for row in rows:
        grouped.setdefault(UUID(str(row["event_id"])), []).append(
            UUID(str(row["candidate_id"]))
        )
    if any(len(values) != 1 for values in grouped.values()):
        raise ValueError("native input event package mapping is ambiguous")
    packages = load_realtime_option_packages_cursor(
        cursor,
        tuple(values[0] for values in grouped.values()),
        cohort_id=cohort_id,
    )
    by_candidate = {row.candidate_id: row for row in packages}
    if filtered_out is not None:
        filtered_out.update({
            event_id: by_candidate[candidates[0]]
            for event_id, candidates in grouped.items()
            if _has_unmarked_leg(by_candidate[candidates[0]], unmarked_instrument_ids)
        })
    return {
        event_id: by_candidate[candidates[0]]
        for event_id, candidates in grouped.items()
        if not _has_unmarked_leg(
            by_candidate[candidates[0]],
            unmarked_instrument_ids,
        )
    }


OPTIONS_ALERT_V1_POLICY = "options-alert-v1-single-contract-entry-nbbo-mid-close-at-session-end"
# Legacy leg stamp: packages built before Nov 10 carried this and the window, which marks under the session's valuation
# policy, refused them (PACKAGE_ENTRY_VALUATION_POLICY_MISMATCH, Nov 9). Kept only to recognise such packages.
OPTIONS_ALERT_V1_VALUATION_SHA256 = canonical_sha256({
    "policy": OPTIONS_ALERT_V1_POLICY,
    "mark": "NBBO_MIDPOINT",
    "side": "BUY",
    "ratio": 1,
})
SESSION_VALUATION_POLICY_PATH = (
    Path(__file__).parents[1] / "options" / "policies" / "valuation_advanced_nbbo_v1.json"
)


@lru_cache(maxsize=1)
def session_valuation_policy_sha256() -> str:
    """User's decision, Nov 9: O1 packages are valued under the session's policy, the one the window marks with."""
    from options.config import load_valuation_policy

    return load_valuation_policy(SESSION_VALUATION_POLICY_PATH).policy_sha256


def options_alert_v1_candidate_id(cohort_id, event_id) -> UUID:
    return uuid5(NAMESPACE_URL, f"stockscreener:options-alert-v1:{cohort_id}:{event_id}")


def is_options_alert_v1_package(package) -> bool:
    if len(package.legs) != 1:
        return False
    if package.legs[0].valuation_policy_sha256 == OPTIONS_ALERT_V1_VALUATION_SHA256:
        return True
    candidate_id = getattr(package, "candidate_id", None)
    return candidate_id is not None and candidate_id == options_alert_v1_candidate_id(
        getattr(package, "cohort_id", None), getattr(package, "event_id", None),
    )


def options_alert_v1_event_package(row, *, cohort_id, matrix_id, session_date, unmarked_instrument_ids=()):
    """Options alerts v1 (user's rules, Nov 6): a single-contract package from the event's own contract.

    Entry is the contract's NBBO midpoint recorded with the event; the package is long one contract (BUY, ratio 1),
    capital at risk is the premium paid, and it closes at the session close (no stops or targets yet). Returns None
    when the event has no usable two-sided quote or its contract has no current mark, so the detection stays an
    observation instead of failing the window."""
    from options.domain import ContractType
    from options.strategies.domain import OptionSide

    from .option_portal_adapter import RealtimeOptionPackageLeg
    from .preflight import ProviderTier

    bid, ask = row.get("quote_bid"), row.get("quote_ask")
    if bid is None or ask is None or row.get("instrument_id") is None or row.get("version_id") is None:
        return None
    bid, ask = Decimal(str(bid)), Decimal(str(ask))
    if not bid.is_finite() or not ask.is_finite() or bid <= 0 or ask < bid:
        return None
    instrument_id = int(row["instrument_id"])
    if instrument_id in set(unmarked_instrument_ids):
        return None
    mid = (bid + ask) / 2
    multiplier = int(Decimal(str(row["multiplier"])))
    contract_type = {"C": ContractType.CALL, "P": ContractType.PUT}.get(str(row["call_put"]).upper())
    if contract_type is None or multiplier <= 0:
        return None
    event_time = row["event_time"]
    quote_time = row.get("quote_time") or event_time
    leg_time = min(quote_time, event_time)
    entry_time = max(quote_time, event_time)
    event_id = UUID(str(row["event_id"]))
    identity = {
        "policy": OPTIONS_ALERT_V1_POLICY,
        "cohort_id": str(cohort_id),
        "event_id": str(event_id),
        "contract_id": int(row["contract_id"]),
        "catalog_version_id": int(row["version_id"]),
        "entry_mark": str(mid),
        "entry_market_time": entry_time.isoformat(),
    }
    premium = mid * multiplier
    close = OptionExchangeCalendar().session_close(session_date)
    return RealtimeOptionPackage(
        candidate_id=options_alert_v1_candidate_id(cohort_id, event_id),
        event_id=event_id,
        matrix_id=matrix_id,
        candidate_identity_sha256=canonical_sha256(identity),
        cohort_id=cohort_id,
        provider_tier=ProviderTier.MASSIVE_ADVANCED,
        entry_market_time=entry_time,
        # Package premium convention (options/outcomes.py `_package_premium`): SELL +, BUY -, so a debit is negative.
        entry_net_premium=-premium,
        capital_at_risk=premium,
        exit_deadline=close if close > entry_time else None,
        legs=(RealtimeOptionPackageLeg(
            leg_index=0,
            instrument_id=instrument_id,
            contract_id=int(row["contract_id"]),
            catalog_version_id=int(row["version_id"]),
            contract_ticker=str(row["contract_ticker"]),
            side=OptionSide.BUY,
            ratio=1,
            multiplier=multiplier,
            strike=Decimal(str(row["strike"])),
            expiration_date=row["expiration"],
            contract_type=contract_type,
            entry_mark=mid,
            entry_market_time=leg_time,
            valuation_policy_sha256=session_valuation_policy_sha256(),
        ),),
    )


def _o1_debit_vertical_outcome(row, event_id, plan, inputs, inputs_reason, policy, *, use: bool):
    """G106 AL2: the event's debit vertical (RECORD: built and checked, not used; ON: the package when it qualifies).
    Returns (outcome, package to use or None). Never raises on market data: a failure is a recorded reason."""
    ticker = str(row["contract_ticker"]).strip().upper()
    result = debit_vertical_for_event(row, inputs, plan, policy=policy, inputs_reason=inputs_reason)
    if isinstance(result, str):
        return O1DebitVerticalOutcome(ticker, reason=result), None
    try:
        package = o1_debit_vertical_package(
            result,
            event_id=event_id,
            cohort_id=plan.control_plane.cohort_id,
            matrix_id=plan.rolling_state.state_id,
            session_date=plan.control_plane.session_date,
            cutoff=plan.cutoff,
            policy=policy,
            valuation_policy_sha256=session_valuation_policy_sha256(),
        )
    except (ValueError, TypeError, ArithmeticError) as error:
        return O1DebitVerticalOutcome(ticker, reason=f"O1DV_PACKAGE_INVALID:{type(error).__name__}"), None
    return O1DebitVerticalOutcome(ticker, vertical=result, used=use), (package if use else None)


def _load_o1(
    cursor,
    plan: AdvancedOptionsNativeInputPlan,
    evidence: list[AdvancedOptionsNativeInputEvidence],
    vertical_out: dict | None = None,
    rest_marks: Mapping[int, object] | None = None,
) -> tuple[AdvancedOptionsLaneInputs, object]:
    cursor.execute(
        "SELECT event.event_id::text,event.event_time,contract.contract_id,"
        "event.contract_ticker,event.underlyer,event.cumulative_volume_after,"
        "event.prior_open_interest,event.open_interest_as_of,"
        "event.source_flow_id::text,event.source_offset,event.created_at,"
        "contract.underlying_security_id::text,version.call_put,"
        "version.expiration,event.flow_policy_sha256,"
        # Options alerts v1 (Nov 6): the leg and entry quote for a single-contract package.
        "instrument.instrument_id,version.version_id,version.strike,version.multiplier,"
        "event.quote_bid,event.quote_ask,event.quote_time,"
        "array_agg(profile.profile ORDER BY profile.profile) AS profiles "
        "FROM rt.option_flow_events AS event "
        # Flow writes contract_ticker and leaves contract_id empty, so joining on the id
        # matched nothing and O1 evaluated no event at all (found Nov 5: 0 of 6,851).
        "JOIN ref.option_contracts AS contract "
        "ON contract.contract_ticker=event.contract_ticker "
        "JOIN rt.slot_set_current AS current "
        "ON current.cohort_id=event.cohort_id "
        "JOIN rt.slot_set_members AS member "
        "ON member.cohort_id=current.cohort_id "
        "AND member.version=current.version "
        "AND member.channel='T' "
        "JOIN rt.instruments AS instrument "
        "ON instrument.instrument_id=member.instrument_id "
        "AND instrument.contract_id=contract.contract_id "
        "JOIN ref.option_contract_versions AS version "
        "ON version.version_id=member.catalog_version_id "
        "AND version.contract_id=contract.contract_id "
        "JOIN rt.option_flow_event_profiles AS profile "
        "ON profile.event_id=event.event_id "
        "AND profile.event_time=event.event_time "
        "WHERE event.cohort_id=%s AND event.session_date=%s "
        "AND event.source_flow_id=%s AND event.source_offset<=%s "
        # Each window evaluates recent events, and 10 minutes covers one missed window.
        # Re-evaluating the whole day at every window timed out the stage (found Nov 5).
        "AND event.event_time<=%s AND event.event_time>%s "
        "AND event.trade_treatment='INCLUDED' "
        "GROUP BY event.event_id,event.event_time,contract.contract_id,"
        "event.contract_ticker,event.underlyer,event.cumulative_volume_after,"
        "event.prior_open_interest,event.open_interest_as_of,"
        "event.source_flow_id,event.source_offset,event.created_at,"
        "contract.underlying_security_id,version.call_put,"
        "version.expiration,event.flow_policy_sha256,"
        "instrument.instrument_id,version.version_id,version.strike,version.multiplier,"
        "event.quote_bid,event.quote_ask,event.quote_time "
        "ORDER BY event.event_time,event.event_id",
        (
            str(plan.control_plane.cohort_id),
            plan.control_plane.session_date,
            str(plan.source_flow.source_flow_id),
            plan.rolling_state.committed_offset,
            plan.cutoff,
            plan.cutoff - timedelta(minutes=10),
        ),
    )
    rows = tuple(cursor.fetchall())
    # G106 AL2: REALTIME_V3_O1_DEBIT_VERTICAL (OFF = today). An invalid value raises here, so the window fails loudly.
    vertical_mode = o1_debit_vertical_mode()
    filtered_out: dict[UUID, RealtimeOptionPackage] = {}
    packages = _packages_for_events(
        cursor,
        cohort_id=plan.control_plane.cohort_id,
        event_ids=tuple(UUID(str(row["event_id"])) for row in rows),
        unmarked_instrument_ids=plan.unmarked_instrument_ids,
        filtered_out=filtered_out,
    )
    vertical_policy = vertical_inputs = vertical_inputs_reason = None
    if vertical_mode is not O1DebitVerticalMode.OFF and rows:
        vertical_policy = o1_debit_vertical_policy()
        vertical_inputs, vertical_inputs_reason = load_o1_vertical_inputs_guarded(cursor, plan)
        if vertical_inputs is not None and rest_marks:
            from .advanced_options_o3_producer import leg_quotes_from_plan

            merged_marks = {**vertical_inputs.marks, **rest_marks}
            vertical_inputs = replace(
                vertical_inputs,
                marks=merged_marks,
                quotes=leg_quotes_from_plan(plan, vertical_inputs.contracts, merged_marks),
            )
        if vertical_out is not None and vertical_inputs is not None:
            # G106 D7 (RECORD only): the OS debit-vertical record reuses these inputs instead of reading them again.
            vertical_out["inputs"] = vertical_inputs
    # G106 AL2 follow-up (Nov 19): REALTIME_V3_O1DV_MARK_TOLERANCE (OFF = nothing). RECORD: each evaluated event's
    # vertical is built again with the window's 5 s / 15 s journal quote marks, for O1_DEBIT_VERTICAL_MARKS_RECORD only.
    vertical_tolerance = None
    if vertical_policy is not None and o1dv_mark_tolerance_mode() is O1DVMarkToleranceMode.RECORD:
        vertical_tolerance = tolerance_inputs(vertical_inputs, plan)
    # G106 FU4 (Nov 19): REALTIME_V3_PKG_HORIZON (OFF = nothing). RECORD keeps the event quotes, cutoff marks, spots and
    # valuation inputs this load already holds for the PKG_HORIZON_RECORD line (no read); never raises.
    from .advanced_options_pkg_horizon import note_pkg_horizon_inputs

    note_pkg_horizon_inputs(plan, rows, vertical_inputs)
    # G106 AL7 read: one guarded read of the session's stored prints of the contracts at O1's ratio, tallied per event
    # for the O1 identity, direction gate and alert context records. It ran under REALTIME_V3_O1_AGGRESSOR_SIDE=RECORD;
    # that lane (its gate and O1_AGGRESSOR_* lines) is retired in switch batch 2 and the key is no longer read. The read
    # stays for those three records and runs whenever one of them is on (all three are RECORD live, so it runs every
    # window as before). Never in an input identity here. The O1 episode read is retired with its lane (was
    # REALTIME_V3_O1_EPISODES=RECORD).
    aggressor_prints = None
    if rows and _o1_aggressor_read_wanted():
        aggressor_prints = load_o1_aggressor_prints_guarded(cursor, plan, rows)
    calendar = OptionExchangeCalendar()
    invocations = []
    rejected: dict[str, int] = {}
    for row in rows:
        event_id = UUID(str(row["event_id"]))
        observed_at = max(row["created_at"], row["event_time"])
        # One event the detector's contract refuses must not stop the Options window,
        # so it is left out and counted. The evidence below records the rows it read.
        try:
            source = ActivitySource(
                security_id=UUID(str(row["underlying_security_id"])),
                underlyer=str(row["underlyer"]),
                contract_id=int(row["contract_id"]),
                contract_ticker=str(row["contract_ticker"]),
                # The catalog stores C and P; the detector's input takes CALL and PUT.
                contract_type={"C": "CALL", "P": "PUT"}.get(
                    str(row["call_put"]),
                    str(row["call_put"]),
                ),
                expiration_date=row["expiration"],
                expiration_cutoff=calendar.session_close(row["expiration"]),
                snapshot_id=event_id,
                snapshot_payload_sha256=canonical_sha256(tuple(row.values())),
                batch_id=plan.source_flow.source_flow_id,
                matrix_id=plan.rolling_state.state_id,
                configuration_sha256=plan.source_flow.source_flow_sha256,
                market_policy_sha256=canonical_sha256(tuple(row["profiles"])),
                volume_session=plan.control_plane.session_date,
                day_volume=row["cumulative_volume_after"],
                open_interest=row["prior_open_interest"],
                oi_settlement_session=row["open_interest_as_of"],
                # Open interest settled before the session, so it was known by the
                # event's own receipt even when this window's reference loaded later.
                oi_observed_at=(
                    None
                    if row["prior_open_interest"] is None
                    else min(plan.reference_state.known_at, observed_at)
                ),
                market_time=row["event_time"],
                observed_at=observed_at,
                recorded_at=observed_at,
                received_at=observed_at,
            )
        except ValueError as error:
            reason = str(error).splitlines()[-1][:120] if str(error) else type(error).__name__
            rejected[reason] = rejected.get(reason, 0) + 1
            continue
        package = packages.get(event_id)
        vertical_outcome = None
        stored = filtered_out.get(event_id)
        if package is None and stored is not None and is_o1_debit_vertical_package(stored):
            # G106 AL2: a stored debit vertical with a leg unmarked at this window stays the event's only package
            # (a second package for one event makes the next read of it ambiguous); the detection is an observation.
            pass
        elif package is None:
            try:
                package = options_alert_v1_event_package(
                    row,
                    cohort_id=plan.control_plane.cohort_id,
                    matrix_id=plan.rolling_state.state_id,
                    session_date=plan.control_plane.session_date,
                    unmarked_instrument_ids=plan.unmarked_instrument_ids,
                )
            except (ValueError, TypeError, ArithmeticError) as error:
                # A package that cannot be built leaves the detection an observation; it never stops the window.
                reason = f"OPTIONS_ALERT_V1_PACKAGE:{type(error).__name__}"
                rejected[reason] = rejected.get(reason, 0) + 1
                package = None
            if vertical_policy is not None and stored is None:
                vertical_outcome, vertical_package = _o1_debit_vertical_outcome(
                    row,
                    event_id,
                    plan,
                    vertical_inputs,
                    vertical_inputs_reason,
                    vertical_policy,
                    use=vertical_mode is O1DebitVerticalMode.ON,
                )
                if vertical_package is not None:
                    package = vertical_package
                if vertical_tolerance is not None:
                    record_event_tolerance(event_id, row, vertical_outcome, vertical_inputs, plan, vertical_policy,
                                           vertical_tolerance)
        invocations.append(AdvancedO1Invocation(
            event_id,
            source,
            package,
            vertical_outcome,
            aggressor=(
                None
                if aggressor_prints is None
                else aggressor_prints.tally(source.contract_ticker, source.market_time, o1_aggressor_side_policy())
            ),
        ))
    if rejected:
        print(
            json.dumps({"event": "advanced_options_o1_events_rejected", "reasons": rejected}),
            file=sys.stderr,
            flush=True,
        )
    value = tuple(tuple(row.values()) for row in rows)
    evidence.append(_evidence("O1", "RETAINED_FLOW", value))
    identity = tuple(
        (
            str(row.event_id),
            row.source.model_dump(mode="json"),
            (
                None
                if row.package is None
                else str(row.package.candidate_id)
            ),
        )
        for row in invocations
    )
    return AdvancedOptionsLaneInputs(tuple(invocations)), identity


_O1_AGGRESSOR_PRINTS_SQL = (
    "SELECT event.contract_ticker,event.event_time,event.event_id::text AS event_id,event.premium,"
    "event.side_class,event.side_confidence "
    "FROM rt.option_flow_events AS event "
    "WHERE event.cohort_id=%s AND event.contract_ticker=ANY(%s) "
    "AND event.event_time>%s AND event.event_time<=%s "
    "AND event.session_date=%s AND event.source_flow_id=%s AND event.source_offset<=%s "
    "AND event.trade_treatment='INCLUDED' AND event.revision=1 "
    "ORDER BY event.contract_ticker,event.event_time,event.event_id"
)


def _o1_aggressor_read_wanted() -> bool:
    """Whether a record that uses the AL7 tallies is on: REALTIME_V3_O1_IDENTITY, REALTIME_V3_O1_DIRECTION_GATE or
    REALTIME_V3_OPTIONS_ALERT_CONTEXT not OFF. A value that cannot be read (the window service refuses to start with
    one) counts as on: the read is guarded and changes no decision, so it never fails the window here."""
    from .advanced_options_alert_context import AlertContextMode, options_alert_context_mode
    from .advanced_options_o1_direction_gate import O1DirectionGateMode, o1_direction_gate_mode
    from .advanced_options_o1_identity import O1IdentityMode, o1_identity_mode

    try:
        return (o1_identity_mode() is not O1IdentityMode.OFF
                or o1_direction_gate_mode() is not O1DirectionGateMode.OFF
                or options_alert_context_mode() is not AlertContextMode.OFF)
    except ValueError:
        return True


def load_o1_aggressor_prints_guarded(cursor, plan, rows) -> O1AggressorPrints:
    """G106 AL7 read: the session's stored prints (INCLUDED, revision 1; the window's cohort, source flow and committed
    offset, up to the cutoff) of the contracts whose O1 event reached O1's ratio (day volume >= 3x prior OI; no other
    event can be detected). Index (cohort_id, contract_ticker, event_time). A failed read never fails the window: every
    tally then says O1AG_INPUTS_UNAVAILABLE (the records that use the tallies say so)."""
    tickers = sorted({
        str(row["contract_ticker"]) for row in rows
        if row["prior_open_interest"] and row["cumulative_volume_after"] is not None
        and int(row["cumulative_volume_after"]) >= 3 * int(row["prior_open_interest"])
    })
    if not tickers:
        return O1AggressorPrints()
    try:
        cursor.execute("SAVEPOINT o1_aggressor_inputs")
    except Exception as error:  # noqa: BLE001
        return O1AggressorPrints(inputs_reason=f"{type(error).__name__}")
    try:
        session_start = datetime.combine(plan.control_plane.session_date, datetime.min.time(), timezone.utc)
        cursor.execute(_O1_AGGRESSOR_PRINTS_SQL, (
            str(plan.control_plane.cohort_id),
            tickers,
            session_start,
            plan.cutoff,
            plan.control_plane.session_date,
            str(plan.source_flow.source_flow_id),
            plan.rolling_state.committed_offset,
        ))
        prints = tuple(
            O1AggressorPrint(
                contract_ticker=str(row["contract_ticker"]), event_time=row["event_time"],
                event_id=str(row["event_id"]), premium=Decimal(str(row["premium"])),
                side_class=str(row["side_class"]), side_confidence=str(row["side_confidence"]),
            )
            for row in cursor.fetchall()
        )
    except Exception as error:  # noqa: BLE001
        cursor.execute("ROLLBACK TO SAVEPOINT o1_aggressor_inputs")
        return O1AggressorPrints(inputs_reason=f"{type(error).__name__}")
    cursor.execute("RELEASE SAVEPOINT o1_aggressor_inputs")
    return O1AggressorPrints(prints)


_O3_ACCEPTED_INPUTS_SQL = (
    "SELECT event.event_id::text,input.retained_input "
    "FROM rt.detector_events AS event "
    "JOIN rt.detector_versions AS version "
    "ON version.detector_sha256=event.detector_sha256 "
    "JOIN rt.detector_event_inputs AS input "
    "ON input.event_id=event.event_id "
    "AND input.input_role='O3_NATIVE_INVOCATION' "
    "WHERE event.cohort_id=%s "
    "AND version.detector_id='ADVANCED_OPTIONS_O3_INPUT' "
    "AND event.trigger_at=%s AND event.disposition='CONFIRMED' "
    "ORDER BY event.event_id"
)


_O3_NO_INPUT_SQL = (
    "SELECT event.event_id::text,event.evidence_sha256 "
    "FROM rt.detector_events AS event "
    "JOIN rt.detector_versions AS version "
    "ON version.detector_sha256=event.detector_sha256 "
    "WHERE event.cohort_id=%s "
    "AND version.detector_id='ADVANCED_OPTIONS_O3_INPUT' "
    "AND event.trigger_at=%s AND event.disposition='NO_INPUT' "
    "ORDER BY event.event_id"
)


def _o3_judged_instrument_ids(cursor, plan: AdvancedOptionsNativeInputPlan) -> tuple[int, ...]:
    """R44 design step 6 (behind `REALTIME_V3_O3_INPUTS`): the legs of the packages O3 judges at this cutoff, so one
    quiet watched contract without a mark no longer blocks the lane. No accepted input -> no leg -> the lane reports
    O3_ACCEPTED_INPUT_EVIDENCE_ABSENT, as today."""
    cursor.execute(_O3_ACCEPTED_INPUTS_SQL, (str(plan.control_plane.cohort_id), plan.cutoff))
    candidate_ids = tuple(
        UUID(str(row["retained_input"]["package_candidate_id"]))
        for row in cursor.fetchall()
    )
    if not candidate_ids:
        return ()
    packages = load_realtime_option_packages_cursor(
        cursor,
        candidate_ids,
        cohort_id=plan.control_plane.cohort_id,
    )
    return tuple(sorted({leg.instrument_id for package in packages for leg in package.legs}))


def _degraded_underlying_instrument_ids(plan) -> frozenset:
    """G102 R106 degrade: the selected contracts of the names this window set aside (the rolling state's
    `degraded_underlyings` and the names the window's mark check noted), limited to contracts the window left unmarked.
    Empty unless REALTIME_V3_UNDERLYING_DEGRADE=ON set a name aside for this window. Never raises."""
    try:
        from .advanced_options_underlying_degrade import degraded_names, window_unavailable_underlyers

        names = {
            *degraded_names(plan.rolling_state),
            *window_unavailable_underlyers(plan.control_plane.cohort_id, plan.cutoff),
        }
        if not names:
            return frozenset()
        unmarked = {int(value) for value in plan.unmarked_instrument_ids}
        return frozenset(
            int(row.instrument_id)
            for row in plan.enrollment.activity_selection.contracts
            if str(row.underlyer) in names and int(row.instrument_id) in unmarked
        )
    except Exception:  # noqa: BLE001 - not proven degraded: the lane judges every contract as today
        return frozenset()


def _block_lane_on_context(
    lane: AdvancedOptionsLaneInputs, context_reasons: tuple[str, ...],
) -> AdvancedOptionsLaneInputs:
    """r208 (Dec 4): a lane blocked by Equity context keeps no invocations.

    AdvancedOptionsLaneInputs refuses a blocked lane with invocations; r206 / r207 kept the O3 lane's invocations here, so
    a window with O3 context reasons raised ValueError at assembly instead of blocking the lane. The lane's input
    identity is computed before this step and is unchanged; windows without context reasons never reach it.
    """
    return AdvancedOptionsLaneInputs(
        invocations=(),
        blocked_reason_codes=tuple(sorted({*lane.blocked_reason_codes, *context_reasons})),
    )


def _load_o3(
    cursor,
    plan: AdvancedOptionsNativeInputPlan,
    evidence: list[AdvancedOptionsNativeInputEvidence],
    *,
    rest_marks: Mapping[int, object] | None = None,
) -> tuple[AdvancedOptionsLaneInputs, object, bool]:
    if o3_inputs_enabled():
        instrument_ids = _o3_judged_instrument_ids(cursor, plan)
    else:
        instrument_ids = tuple(sorted({
            member.instrument_id for member in plan.control_plane.slot_set.members
        }))
    cursor.execute(
        "SELECT evidence_id::text,instrument_id,contract_id,"
        "catalog_version_id,journal_generation::text,stream_session_id::text,"
        "source_offset,market_time,observed_time,mark,payload_sha256 "
        "FROM rt.option_mark_evidence WHERE provider_tier='MASSIVE_ADVANCED' "
        "AND source_kind='ADVANCED_NBBO' "
        "AND instrument_id=ANY(%s) AND market_time<=%s "
        "ORDER BY instrument_id,market_time DESC,evidence_id",
        (list(instrument_ids), plan.cutoff),
    )
    mark_rows = tuple(cursor.fetchall())
    latest_marks = {}
    for row in mark_rows:
        latest_marks.setdefault(int(row["instrument_id"]), row)
    for instrument_id, mark in (rest_marks or {}).items():
        if int(instrument_id) in instrument_ids:
            latest_marks.setdefault(int(instrument_id), mark)
    # G102 R106 degrade (REALTIME_V3_UNDERLYING_DEGRADE=ON only; empty for every other window): the contracts of a name
    # this window set aside have no mark of this window. They are not judged here, so neither a missing mark nor an
    # older session's stored mark of such a contract can block the lane or raise below; the accepted inputs with such
    # a leg are dropped further down as unmarked, as today.
    degraded_instrument_ids = _degraded_underlying_instrument_ids(plan)
    if degraded_instrument_ids:
        instrument_ids = tuple(
            value for value in instrument_ids
            if value not in degraded_instrument_ids
        )
        latest_marks = {
            key: value for key, value in latest_marks.items()
            if key not in degraded_instrument_ids
        }
    if set(latest_marks) != set(instrument_ids):
        reasons = ("CANONICAL_MARKS_UNAVAILABLE",)
        evidence.append(_evidence(
            "O3",
            "CANONICAL_MARKS",
            tuple(tuple(row.values()) for row in mark_rows),
        ))
        return AdvancedOptionsLaneInputs(
            blocked_reason_codes=reasons,
        ), {"blocked_reason_codes": reasons}, True
    # A mark's source offset is a normalized event offset, and the rolling state holds
    # the raw offset of the flow checkpoint, so they cannot be compared. The mark
    # producer already bounds each head by the market-state barrier.
    if any(
        str(row["journal_generation"]) != str(plan.source_flow.journal_generation)
        or UUID(str(row["stream_session_id"])) not in plan.source_flow.stream_session_ids
        for row in latest_marks.values()
        if isinstance(row, Mapping)
    ):
        raise ValueError("native O3 mark source generation changed")
    cursor.execute(
        _O3_ACCEPTED_INPUTS_SQL,
        (str(plan.control_plane.cohort_id), plan.cutoff),
    )
    rows = tuple(cursor.fetchall())
    if not rows and o3_inputs_enabled():
        # R44: the producer ran at this cutoff and nothing qualified (one NO_INPUT row per underlying, with reasons):
        # the lane is evaluated with zero inputs instead of having no producer. No row at all (the producer failed or
        # did not run) keeps today's ACCEPTED_INPUT_EVIDENCE_ABSENT below.
        cursor.execute(_O3_NO_INPUT_SQL, (str(plan.control_plane.cohort_id), plan.cutoff))
        no_input = tuple(cursor.fetchall())
        if no_input:
            value = tuple(tuple(row.values()) for row in no_input)
            evidence.append(_evidence("O3", "ACCEPTED_INPUTS", value))
            return AdvancedOptionsLaneInputs(()), {"o3_inputs": "NO_QUALIFYING_INPUT", "no_input": value}, False
    if not rows:
        reasons = ("O3_ACCEPTED_INPUT_EVIDENCE_ABSENT",)
        evidence.append(_evidence(
            "O3",
            "ACCEPTED_INPUTS",
            (),
            reasons=reasons,
        ))
        # No producer writes these yet, so a window with none is normal: this lane
        # is unavailable for the window, and the other lanes still run.
        return AdvancedOptionsLaneInputs(
            blocked_reason_codes=reasons,
        ), {"blocked_reason_codes": reasons}, True
    candidate_ids = tuple(
        UUID(str(row["retained_input"]["package_candidate_id"]))
        for row in rows
    )
    packages = load_realtime_option_packages_cursor(
        cursor,
        candidate_ids,
        cohort_id=plan.control_plane.cohort_id,
    )
    by_candidate = {row.candidate_id: row for row in packages}
    rows = tuple(
        row
        for row in rows
        if not _has_unmarked_leg(
            by_candidate[
                UUID(str(row["retained_input"]["package_candidate_id"]))
            ],
            plan.unmarked_instrument_ids,
        )
    )
    invocations = tuple(
        decode_advanced_o3_invocation_document(
            row["retained_input"],
            package=by_candidate[
                UUID(str(row["retained_input"]["package_candidate_id"]))
            ],
        )
        for row in rows
    )
    if any(
        row.scheduled_cycle != plan.cutoff
        or not 7 <= (
            row.candidate.expiration_date
            - row.candidate.market_data_time.date()
        ).days <= 30
        or any(
            snapshot.open_interest is None
            or snapshot.day_volume is None
            or (
                snapshot.mark_source.value
                if hasattr(snapshot.mark_source, "value")
                else str(snapshot.mark_source)
            ) != "ADVANCED_NBBO_MIDPOINT"
            for snapshot in row.snapshots
        )
        for row in invocations
    ):
        raise ValueError("native O3 accepted input scope changed")
    evidence.append(_evidence(
        "O3",
        "ACCEPTED_INPUTS",
        tuple(tuple(row.values()) for row in rows),
    ))
    identity = tuple(
        advanced_o3_invocation_document(row) for row in invocations
    )
    return AdvancedOptionsLaneInputs(invocations), identity, False


def _load_equity_context(
    cursor,
    plan: AdvancedOptionsNativeInputPlan,
    evidence: list[AdvancedOptionsNativeInputEvidence],
    *,
    live_rows_pin: Mapping | None = None,
    live_rows_out: dict | None = None,
) -> tuple[
    dict[DetectorFamily, tuple[str, ...]],
    object,
    tuple,
]:
    # r209 review fix: the O9 set-aside runs only with the iso2 gate not OFF (`options_iso2_mode`: REFERENCE_SET_ASIDE
    # not OFF and REALTIME_V2_TICKER_SET_ASIDE RECORD / ON). OFF: r208 exactly (nothing collected, contexts as read).
    # RECORD: `set_aside_incomplete_tickers` writes what ON would set aside and returns the contexts unchanged.
    incomplete = None if options_iso2_mode() == "OFF" else {}
    contexts = load_advanced_options_equity_context_cursor(
        cursor,
        equity_plan=plan.enrollment.equity_plan,
        history_source_cohort_id=plan.history_source_cohort_id,
        equity_cutoff=plan.equity_input_receipt.cutoff,
        requirements=plan.equity_context_requirements,
        underlyings=plan.control_plane.universe.option_underlyings,
        allow_shared_history_source=plan.control_plane.stored_identity is not None,
        equity_receipt_id=plan.equity_input_receipt_id,
        **(
            {}
            if live_rows_pin is None and live_rows_out is None
            else {"live_rows_pin": live_rows_pin, "live_rows_out": live_rows_out}
        ),
        **({} if incomplete is None else {"incomplete_out": incomplete}),
    )
    if incomplete is not None:
        contexts = set_aside_incomplete_tickers(
            contexts,
            underlyings=plan.control_plane.universe.option_underlyings,
            cutoff=plan.cutoff,
            incomplete=incomplete,
        )
    reasons_by_lane = {}
    identities = []
    for context in contexts:
        reasons_by_lane[context.lane] = context.reason_codes
        identity = {
            "lane": context.lane.value,
            "policy_version": context.policy_version,
            "requirements_sha256": context.requirements_sha256,
            "membership_sha256": context.membership_sha256,
            "members": tuple(
                (
                    row.ticker,
                    str(row.source_cohort_id),
                    str(row.bar_revision_id),
                    row.bar_end,
                    row.observed_at,
                    row.payload_sha256,
                )
                for row in context.members
            ),
            **({"set_aside": tuple(context.set_aside)} if getattr(context, "set_aside", ()) else {}),
        }
        identities.append(identity)
        evidence.append(_evidence(
            "EQUITY_CONTEXT",
            context.lane.value,
            identity,
            reasons=context.reason_codes,
        ))
    return reasons_by_lane, tuple(identities), contexts


def _drop_o3_context_set_aside(o3: AdvancedOptionsLaneInputs, identity, contexts):
    """Remove O3 invocations for names whose Equity context was set aside in this window."""
    context = next((row for row in contexts or () if row.lane is DetectorFamily.O3), None)
    aside = {str(ticker) for ticker, _detail in getattr(context, "set_aside", ())}
    if not aside or o3.blocked_reason_codes or not o3.invocations:
        return o3, identity
    kept = [
        index
        for index, row in enumerate(o3.invocations)
        if str(getattr(getattr(row, "candidate", None), "underlyer", "")) not in aside
    ]
    if len(kept) == len(o3.invocations):
        return o3, identity
    if not isinstance(identity, tuple) or len(identity) != len(o3.invocations):
        reasons = tuple(sorted(f"O3_{ticker}_E_CONTEXT_INCOMPLETE" for ticker in aside))
        return AdvancedOptionsLaneInputs(blocked_reason_codes=reasons), {"blocked_reason_codes": reasons}
    return (
        replace(o3, invocations=tuple(o3.invocations[index] for index in kept)),
        tuple(identity[index] for index in kept),
    )


def _equity_bar(row) -> EquityBarRevision:
    return EquityBarRevision(
        bar_revision_id=UUID(str(row["bar_revision_id"])),
        security_id=UUID(str(row["security_id"])),
        ticker=str(row["ticker"]),
        interval=str(row["interval"]),
        session_date=row["session_date"],
        bar_start=row["bar_start"],
        bar_end=row["bar_end"],
        open_price=Decimal(str(row["open_price"])),
        high_price=Decimal(str(row["high_price"])),
        low_price=Decimal(str(row["low_price"])),
        close_price=Decimal(str(row["close_price"])),
        volume=Decimal(str(row["volume"])),
        vwap=(
            None
            if row.get("vwap") is None
            else Decimal(str(row["vwap"]))
        ),
        transaction_count=row.get("transaction_count"),
        source_kind=BarSourceKind(str(row["source_kind"])),
        availability_mode=BarAvailabilityMode(
            str(row["availability_mode"])
        ),
        is_final=bool(row["is_final"]),
        system_observed_at=row["observed_at"],
        replay_available_at=row.get("replay_available_at"),
        adjusted=str(row["adjustment_basis"]) != "RAW_UNADJUSTED",
        payload_sha256=str(row["payload_sha256"]),
        quality_codes=tuple(row.get("quality_codes") or ()),
        provider_published_at=row.get("provider_published_at"),
        ingestion_segment_id=(
            None
            if row.get("ingestion_segment_id") is None
            else UUID(str(row["ingestion_segment_id"]))
        ),
        source_bar_revision_ids=tuple(
            UUID(str(value))
            for value in row.get("source_revision_ids") or ()
        ),
        supersedes_bar_revision_id=(
            None
            if row.get("supersedes_bar_revision_id") is None
            else UUID(str(row["supersedes_bar_revision_id"]))
        ),
        reconciliation_status=row.get("reconciliation_status"),
        session_scope=BarSessionScope(str(row["session_scope"])),
    )


def _report_os_membership_gap(cursor, *, detector, plan, known_by, members, rows) -> None:
    """R22 (Nov 10): OS1/OS2 have been BLOCKED with BAR_MEMBERSHIP_UNAVAILABLE in every window since Nov 6, while a
    read-only rebuild of the same membership passes. Say which members fail and why, once per lane and window;
    diagnostics only, the lane outcome is unchanged."""
    cursor.execute("SAVEPOINT os_membership_gap")
    try:
        found = {UUID(str(row["bar_revision_id"])) for row in rows}
        counts = Counter(member.bar_revision_id for member in members)
        missing = [member for member in members if member.bar_revision_id not in found]
        cursor.execute(
            "SELECT bar_revision_id::text AS id,observed_at,created_at,interval,session_date "
            "FROM rt.bar_revisions WHERE bar_revision_id=ANY(%s::uuid[])",
            ([str(member.bar_revision_id) for member in missing[:200]],),
        )
        stored = {row["id"]: row for row in cursor.fetchall()}
        samples = []
        for member in missing[:6]:
            row = stored.get(str(member.bar_revision_id))
            samples.append({
                "ticker": member.ticker, "bar_end": member.bar_end.isoformat(),
                "member_observed_at": member.observed_at.isoformat(),
                "source_cohort_id": str(member.source_cohort_id),
                "stored": None if row is None else {
                    "observed_at": row["observed_at"].isoformat(), "created_at": row["created_at"].isoformat(),
                    "interval": row["interval"], "session_date": str(row["session_date"]),
                },
            })
        print(json.dumps({
            "event": "advanced_options_os_membership_gap", "detector": detector.value,
            "cutoff": plan.cutoff.isoformat(), "equity_cutoff": plan.equity_input_receipt.cutoff.isoformat(),
            "known_by": known_by.isoformat(), "members": len(members), "distinct_members": len(counts),
            "duplicates": sum(1 for value in counts.values() if value > 1), "rows": len(rows),
            "missing": len(missing), "missing_not_stored": sum(1 for member in missing[:200]
                                                               if str(member.bar_revision_id) not in stored),
            "samples": samples,
        }, default=str), file=sys.stderr, flush=True)
        cursor.execute("RELEASE SAVEPOINT os_membership_gap")
    except Exception as error:  # noqa: BLE001 - diagnostics never change the lane outcome
        cursor.execute("ROLLBACK TO SAVEPOINT os_membership_gap")
        print(json.dumps({"event": "advanced_options_os_membership_gap_report_failed",
                          "error": f"{type(error).__name__}: {error}"[:300]}), file=sys.stderr, flush=True)


def _load_os(
    cursor,
    plan: AdvancedOptionsNativeInputPlan,
    *,
    detector: DetectorFamily,
    contexts,
    o1_inputs: AdvancedOptionsLaneInputs,
    evidence: list[AdvancedOptionsNativeInputEvidence],
    bars_out: dict | None = None,
) -> tuple[AdvancedOptionsLaneInputs, object]:
    if detector not in {DetectorFamily.OS1, DetectorFamily.OS2}:
        raise ValueError("Advanced stock-first Options lane is invalid")
    if o1_inputs.blocked_reason_codes:
        reasons = tuple(o1_inputs.blocked_reason_codes)
        return (
            AdvancedOptionsLaneInputs(blocked_reason_codes=reasons),
            {"blocked_reason_codes": reasons},
        )
    context = next(row for row in contexts if row.lane is detector)
    if context.reason_codes:
        reasons = tuple(context.reason_codes)
        return (
            AdvancedOptionsLaneInputs(blocked_reason_codes=reasons),
            {"blocked_reason_codes": reasons},
        )
    member_ids = tuple(row.bar_revision_id for row in context.members)
    # Bound by what the Equity window accepted, as the context above is: a bar is
    # always stored after it ends, so the cutoff itself would exclude the newest one.
    cursor.execute(
        "SELECT known_by FROM rt.cycle_receipts "
        "WHERE receipt_id=%s AND receipt_kind='INPUT_READY'",
        (str(plan.equity_input_receipt_id),),
    )
    receipt = cursor.fetchone()
    known_by = max(
        plan.equity_input_receipt.cutoff,
        (
            plan.equity_input_receipt.cutoff
            if receipt is None or receipt["known_by"] is None
            else receipt["known_by"]
        ),
    )
    # R22 (Nov 10): rt.bar_revisions is keyed (bar_revision_id, observed_at), and two AAPL daily
    # bars (Oct 19, Oct 20) are stored twice under one id with different observed_at (Oct 21 11:01 and
    # 11:05). Read by id alone, the history window returned one row too many and both OS lanes were
    # BLOCKED in every window since Nov 6. Each member names its observed_at, so read that exact row.
    cursor.execute(
        "SELECT revision.* FROM rt.bar_revisions AS revision "
        "JOIN unnest(%s::uuid[],%s::timestamptz[]) AS member(bar_revision_id,observed_at) "
        "ON revision.bar_revision_id=member.bar_revision_id "
        "AND revision.observed_at=member.observed_at "
        "WHERE revision.observed_at<=%s AND revision.created_at<=%s "
        "ORDER BY revision.ticker,revision.interval,revision.bar_end,"
        "revision.bar_revision_id",
        (
            [str(row.bar_revision_id) for row in context.members],
            [row.observed_at for row in context.members],
            known_by,
            known_by,
        ),
    )
    rows = tuple(cursor.fetchall())
    if (
        len(rows) != len(member_ids)
        or {UUID(str(row["bar_revision_id"])) for row in rows}
        != set(member_ids)
    ):
        reasons = (f"{detector.value}_BAR_MEMBERSHIP_UNAVAILABLE",)
        _report_os_membership_gap(
            cursor, detector=detector, plan=plan, known_by=known_by,
            members=context.members, rows=rows,
        )
        return (
            AdvancedOptionsLaneInputs(blocked_reason_codes=reasons),
            {"blocked_reason_codes": reasons},
        )
    # r205 iso: one ticker whose stored bar or stock signal raises is left out of this lane for this window (line,
    # fault, and the lane evidence names it) instead of ending the role for every name; above the systemic limit, or
    # with REALTIME_V3_REFERENCE_SET_ASIDE=OFF, the first error raises as before. Nothing changes when none raises.
    set_aside_on = reference_set_aside_mode() != "OFF"
    aside: dict[str, BaseException] = {}
    context_aside = {str(ticker) for ticker, _detail in getattr(context, "set_aside", ())}
    by_ticker = {}
    for row in rows:
        try:
            bar = _equity_bar(row)
        except ITEM_ERRORS as error:
            if not set_aside_on:
                raise
            aside.setdefault(str(row["ticker"]), error)
            continue
        by_ticker.setdefault(str(row["ticker"]), []).append(
            (bar, row["created_at"])
        )
    for ticker in aside:
        by_ticker.pop(ticker, None)
    security_ids = dict(plan.enrollment.equity_plan.security_ids)
    calendar = OptionExchangeCalendar()
    signals = []
    for ticker in plan.control_plane.universe.option_underlyings:
        if ticker in aside or ticker in context_aside:
            continue
        try:
            found = detect_canonical_stock_signals(
                security_id=security_ids[ticker],
                underlyer=ticker,
                bars=tuple(by_ticker.get(ticker, ())),
                market_cutoff=plan.equity_input_receipt.cutoff,
                decision_at=plan.cutoff,
                session_close=calendar.session_close(
                    plan.control_plane.session_date
                ),
                detector_ids=("OS1", "OS2"),
            )
        except ITEM_ERRORS as error:
            if not set_aside_on:
                raise
            aside[ticker] = error
            continue
        signals.extend(found)
    if aside:
        # Context and signal failures have separate valves. Mixing causes must not turn the base context BLOCK into
        # a signal exception (r208 review fix 3).
        if len(aside) > systemic_limit(len(plan.control_plane.universe.option_underlyings)):
            raise next(iter(aside.values()))
        for ticker, error in sorted(aside.items()):
            lane_item_set_aside(detector.value, ticker, error, reason_code=OS_STOCK_SIGNAL_INPUT_INVALID,
                                cutoff=plan.cutoff)
    if bars_out is not None:
        # G106 AL5 (REALTIME_V3_OS_PARTICIPATION RECORD/ON): the context bars (15 daily + the last 5m) and this
        # window's own signals, for the v2 evaluation. Read nothing more here; OFF passes None.
        bars_out.update(by_ticker=by_ticker, signals=tuple(signals), known_by=known_by)
        if context_aside:
            bars_out["set_aside"] = tuple(sorted(context_aside))
    invocations = []
    for signal in signals:
        if signal.detector_id != detector.value:
            continue
        matching = tuple(
            row
            for row in o1_inputs.invocations
            if row.source.underlyer == signal.underlyer
            and row.source.contract_type
            == ("CALL" if signal.direction == 1 else "PUT")
        )
        for source in matching:
            event_id = uuid5(
                NAMESPACE_URL,
                "advanced-options-stock-first:"
                f"{detector.value}:{signal.signal_id}:{source.event_id}",
            )
            invocations.append(AdvancedOSInvocation(
                event_id,
                signal,
                source.source,
                source.package,
            ))
    identity = tuple(
        (
            str(row.event_id),
            str(row.signal.signal_id),
            str(row.source.snapshot_id) if row.source is not None else None,
            (
                str(row.package.candidate_id)
                if row.package is not None
                else None
            ),
        )
        for row in invocations
    )
    evidence.append(_evidence(
        detector.value,
        "CANONICAL_STOCK_FIRST",
        (
            context.membership_sha256,
            identity,
            # r205 iso: only when a ticker was left out (the evidence is as before otherwise).
            *(
                (tuple(
                    (ticker, OS_STOCK_SIGNAL_INPUT_INVALID, type(error).__name__, str(error)[:200])
                    for ticker, error in sorted(aside.items())
                ),)
                if aside
                else ()
            ),
            *(
                ((E_CONTEXT_SET_ASIDE, tuple(sorted(context_aside))),)
                if context_aside
                else ()
            ),
        ),
    ))
    return AdvancedOptionsLaneInputs(tuple(invocations)), identity


_OS_PARTICIPATION_PRINTS_SQL = (
    "SELECT event.contract_ticker,event.underlyer,version.call_put,event.event_time,event.size,event.premium,"
    "event.side_class,event.is_multi_leg,event.cumulative_volume_after,event.prior_open_interest,"
    # flow20 (Nov 17): the side confidence and the revision of each print (RECORD/ON only; OFF reads nothing here)
    "event.side_confidence,event.revision "
    "FROM rt.option_flow_events AS event "
    "JOIN ref.option_contracts AS contract ON contract.contract_ticker=event.contract_ticker "
    "JOIN rt.slot_set_current AS current ON current.cohort_id=event.cohort_id "
    "JOIN rt.slot_set_members AS member ON member.cohort_id=current.cohort_id "
    "AND member.version=current.version AND member.channel='T' "
    "JOIN rt.instruments AS instrument ON instrument.instrument_id=member.instrument_id "
    "AND instrument.contract_id=contract.contract_id "
    "JOIN ref.option_contract_versions AS version ON version.version_id=member.catalog_version_id "
    "AND version.contract_id=contract.contract_id "
    "WHERE event.cohort_id=%s AND event.session_date=%s AND event.source_flow_id=%s AND event.source_offset<=%s "
    "AND event.event_time>%s AND event.event_time<=%s AND event.underlyer=ANY(%s) "
    "AND event.trade_treatment='INCLUDED' "
    "ORDER BY event.event_time,event.event_id"
)


def os_participation_package(contract, mark, *, event_id, cohort_id, matrix_id, session_date):
    """G106 AL5 (ON): one bought contract at the window's cutoff mark (as AL2 prices its legs); the v1 single-contract
    candidate identity, so the projection and the session alerts treat it as today's single contract."""
    from options.domain import ContractType
    from options.strategies.domain import OptionSide

    from .option_portal_adapter import RealtimeOptionPackageLeg
    from .preflight import ProviderTier

    multiplier = int(contract.multiplier)
    identity = {
        "policy": "os-participation-v2-cutoff-mark-single-contract",
        "cohort_id": str(cohort_id), "event_id": str(event_id), "contract_id": int(contract.contract_id),
        "catalog_version_id": int(contract.catalog_version_id), "entry_mark": str(mark.mark),
        "entry_market_time": mark.market_time.isoformat(), "mark_evidence_id": str(mark.evidence_id),
    }
    premium = mark.mark * multiplier
    close = OptionExchangeCalendar().session_close(session_date)
    return RealtimeOptionPackage(
        candidate_id=options_alert_v1_candidate_id(cohort_id, event_id),
        event_id=event_id,
        matrix_id=matrix_id,
        candidate_identity_sha256=canonical_sha256(identity),
        cohort_id=cohort_id,
        provider_tier=ProviderTier.MASSIVE_ADVANCED,
        entry_market_time=mark.market_time,
        entry_net_premium=-premium,
        capital_at_risk=premium,
        exit_deadline=close if close > mark.market_time else None,
        legs=(RealtimeOptionPackageLeg(
            leg_index=0,
            instrument_id=int(contract.instrument_id),
            contract_id=int(contract.contract_id),
            catalog_version_id=int(contract.catalog_version_id),
            contract_ticker=str(contract.contract_ticker),
            side=OptionSide.BUY,
            ratio=1,
            multiplier=multiplier,
            strike=contract.strike,
            expiration_date=contract.expiration,
            contract_type=ContractType.CALL if contract.call_put == "C" else ContractType.PUT,
            entry_mark=mark.mark,
            entry_market_time=mark.market_time,
            valuation_policy_sha256=session_valuation_policy_sha256(),
        ),),
    )


def _os_participation_inputs(cursor, plan, captured):
    """The v2 reads, all read-only: the last 5m bars of the session (to keep earlier signals alive), the signals alive
    now per detector, the session's prints on watched contracts of their underlyings, and the cutoff marks."""
    equity_cutoff = plan.equity_input_receipt.cutoff
    security_ids = dict(plan.enrollment.equity_plan.security_ids)
    underlyings = tuple(plan.control_plane.universe.option_underlyings)
    usable = [value for value in captured.values() if value.get("by_ticker") is not None]
    if not usable:
        return {}, (), None
    known_by = max(value["known_by"] for value in usable)
    cursor.execute(
        "SELECT instrument_id,security_id::text AS security_id FROM rt.instruments "
        "WHERE security_id=ANY(%s::uuid[]) AND contract_id IS NULL",
        ([str(security_ids[ticker]) for ticker in underlyings],),
    )
    ticker_by_security = {str(security_ids[ticker]): ticker for ticker in underlyings}
    instruments = {int(row["instrument_id"]): ticker_by_security[str(row["security_id"])] for row in cursor.fetchall()}
    cutoff_day = datetime.combine(equity_cutoff.date(), datetime.min.time(), timezone.utc)
    loaded = load_known_bar_revisions_cursor(
        cursor,
        instrument_ids=tuple(instruments),
        interval="5m",
        basis="RAW_UNADJUSTED",
        known_by=known_by,
        start=cutoff_day,
        end=equity_cutoff,
        scopes=("RTH",),
        latest=EXTENDED_5M_BARS,
    )
    intraday: dict[str, list] = {}
    for instrument_id, rows in loaded.items():
        for row in rows:
            if (row["availability_mode"] == "LIVE_OBSERVED" and row["is_final"]
                    and row["session_date"] == equity_cutoff.date()):
                intraday.setdefault(instruments[instrument_id], []).append((_equity_bar(row), row["created_at"]))
    calendar = OptionExchangeCalendar()
    session_close = calendar.session_close(plan.control_plane.session_date)
    signals: dict[str, list] = {"OS1": [], "OS2": []}
    current_ids = {
        str(signal.signal_id) for value in usable for signal in value.get("signals", ())
    }
    for ticker in underlyings:
        daily = []
        for value in usable:
            daily = [item for item in value["by_ticker"].get(ticker, ()) if item[0].interval == "1d"]
            if daily:
                break
        bars = (*daily, *intraday.get(ticker, ()))
        for signal, first_window in live_signals(
            security_id=security_ids[ticker], underlyer=ticker, bars=bars, equity_cutoff=equity_cutoff,
            decision_at=plan.cutoff, session_close=session_close, current_ids=current_ids,
        ):
            signals[signal.detector_id].append((signal, first_window))
    # G106 section 17 (Nov 30; user: correct the rules, no switch): only the OS1 signals at a setup of
    # os_setup_quality_v1 go on (OS2 dropped), with one OS_SETUP_QUALITY_RECORD line. It reads the session's 5m bars in
    # its own savepoint; a failed read raises here and the caller blocks the OS lanes for the window (fail closed).
    from .advanced_options_os_setup_quality import apply_setup_rule

    signals = apply_setup_rule(cursor, plan, captured, signals)
    aside_by_lane = {
        getattr(detector, "value", str(detector)): frozenset(value.get("set_aside", ()))
        for detector, value in captured.items()
        if value.get("set_aside")
    }
    if aside_by_lane:
        signals = {
            lane: [item for item in items if item[0].underlyer not in aside_by_lane.get(lane, ())]
            for lane, items in signals.items()
        }
    live_underlyings = sorted({signal.underlyer for items in signals.values() for signal, _ in items})
    prints = ()
    if live_underlyings:
        cursor.execute(_OS_PARTICIPATION_PRINTS_SQL, (
            str(plan.control_plane.cohort_id),
            plan.control_plane.session_date,
            str(plan.source_flow.source_flow_id),
            plan.rolling_state.committed_offset,
            cutoff_day,
            plan.cutoff,
            live_underlyings,
        ))
        prints = tuple(
            OSParticipationPrint(
                contract_ticker=str(row["contract_ticker"]), underlyer=str(row["underlyer"]),
                call_put=str(row["call_put"]).upper()[:1], event_time=row["event_time"], size=int(row["size"]),
                premium=Decimal(str(row["premium"])), side_class=str(row["side_class"]),
                multi_leg=bool(row["is_multi_leg"]),
                day_volume=None if row["cumulative_volume_after"] is None else int(row["cumulative_volume_after"]),
                open_interest=None if row["prior_open_interest"] is None else int(row["prior_open_interest"]),
                side_confidence=str(row.get("side_confidence") or "NONE"),
                revision=int(row.get("revision") or 1),
            )
            for row in cursor.fetchall()
        )
    vertical = load_o1_vertical_inputs_cursor(cursor, plan) if live_underlyings else None
    # G106 FU4 (Nov 19): REALTIME_V3_PKG_HORIZON=RECORD keeps these 5m bars (ATR5M seed) and marks; OFF: nothing.
    from .advanced_options_pkg_horizon import note_pkg_horizon_bars

    note_pkg_horizon_bars(plan.cutoff, intraday, vertical)
    # G106 DQ1: with REALTIME_V3_OS_SETUP_REVALIDATION RECORD / ON the session's 5m bars per underlying ride along for the
    # setup check; OFF returns exactly what it always did.
    from .advanced_options_os_setup_revalidation import OSSetupRevalidationMode, os_setup_revalidation_mode

    if os_setup_revalidation_mode() is OSSetupRevalidationMode.OFF:
        return signals, prints, vertical
    return signals, prints, vertical, intraday


def _apply_os_participation(cursor, plan, mode, lanes, captured):
    """G106 AL5: v2 for OS1/OS2. RECORD: the lanes as they are, plus what v2 decided (never hashed, logged by the
    executors). ON: v2's invocations replace the v1 pairings. A failed read never fails the window: RECORD keeps v1 with
    the reason recorded; ON blocks the lane with it (fail closed). REALTIME_V3_OS_REFILL (Nov 19): OFF = as before;
    RECORD = the record gains the refill; ON = v2's contract is the expression contract (and the refill policy joins
    the v2 identity)."""
    policy = os_participation_policy()
    refill_mode = os_refill_mode()
    # G106 DQ1: REALTIME_V3_OS_SETUP_REVALIDATION (OFF = nothing computed; RECORD = a setup block on each line; ON = an
    # invalid setup gets no expression). An invalid value raises (the window start already refused it).
    from .advanced_options_os_setup_revalidation import (
        OS_SETUP_IDENTITY_KEY, OS_SETUP_REVALIDATION_POLICY_SHA256, OSSetupRevalidationMode, check_signals,
        os_setup_revalidation_mode, setup_invalid_outcome, spot_times_from_rolling_state, with_setup,
    )

    setup_mode = os_setup_revalidation_mode()
    setup_on = setup_mode is OSSetupRevalidationMode.ON
    # G106 DQ1b: the spot's market time from the window's own rolling state (no read); OFF computes nothing.
    spot_times = ({} if setup_mode is OSSetupRevalidationMode.OFF
                  else spot_times_from_rolling_state(getattr(plan, "rolling_state", None)))
    # G106 DQ2 / DQ3: REALTIME_V3_OS_EXPRESSION_CATALOG (OFF / RECORD; record only).
    from .advanced_options_os_expression_record import (
        OSExpressionCatalogMode, expression_catalog_lane, os_expression_catalog_mode,
    )

    catalog_mode = os_expression_catalog_mode()
    reason = None
    signals, prints, vertical = {}, (), None
    setup_bars = {}
    try:
        cursor.execute("SAVEPOINT os_participation_inputs")
    except Exception as error:  # noqa: BLE001
        reason = f"OS_PARTICIPATION_INPUTS_UNAVAILABLE:{type(error).__name__}"
    else:
        try:
            values = _os_participation_inputs(cursor, plan, captured)
            signals, prints, vertical = values[:3]
            setup_bars = values[3] if len(values) > 3 else {}
        except Exception as error:  # noqa: BLE001
            cursor.execute("ROLLBACK TO SAVEPOINT os_participation_inputs")
            reason = f"OS_PARTICIPATION_INPUTS_UNAVAILABLE:{type(error).__name__}"
            signals, prints, vertical = {}, (), None
            setup_bars = {}
        else:
            cursor.execute("RELEASE SAVEPOINT os_participation_inputs")
    participation = contract_participation(prints, plan.cutoff)
    flow20 = flow20_by_underlying(prints, plan.cutoff)  # recorded per signal (Nov 17); a decision only with FLOW20
    unmarked = frozenset(int(value) for value in plan.unmarked_instrument_ids)

    def marked(ticker):
        if vertical is None or ticker not in vertical.by_ticker:
            return None
        from .advanced_options_o1_debit_vertical import usable_mark

        contract = vertical.by_ticker[ticker]
        return usable_mark(contract, vertical.marks, unmarked, plan.cutoff)

    # G106 FU3: the stock-only arm (None unless the confirmation is STOCK_ONLY: nothing runs). Its RECORD lane is retired
    # (switch batch 2; was REALTIME_V3_OS_STOCK_ARM=RECORD).
    from .advanced_options_os_stock_arm import STOCK_ONLY_EVENT_KEY, stock_arm_window, sticky_stock_outcome

    # G106 RB5 (Nov 25): REALTIME_V3_OS_ACTIVITY_INPUT (OFF = returns at once: nothing read, the rows as they are).
    # RECORD: the scheduler's contract activity rows are read (savepoint, own timeout, the batches committed before
    # the cutoff) and each live signal is evaluated with and without them for the window's OS_ACTIVITY_INPUT_RECORD
    # line; the lanes are untouched. ON: the lanes evaluate on the stream rows merged with the activity rows of bound
    # contracts, and the batches' identity joins the v2
    # identity. An unusable read leaves the stream rows alone; it never blocks a lane.
    from .advanced_options_activity_input import apply_os_activity_input

    activity_identity = None
    if reason is None:
        participation, activity_identity = apply_os_activity_input(
            cursor, plan, participation, signals,
            evaluate=lambda view, rows: evaluate_os_participation(
                view, rows, cutoff=plan.cutoff, policy=policy,
                packageable=lambda ticker: marked(ticker) is not None,
                flow20=flow20.get(view.underlyer), refill=refill_mode),
            # Only a bound contract can have a cutoff mark; a broad contract is recorded, never given to the lanes.
            is_bound=lambda ticker: vertical is not None and ticker in vertical.by_ticker,
        )
    stock = stock_arm_window(plan, vertical, marked, policy)
    stock_only = stock is not None and stock.applied
    # G106 section 17 (Nov 30): REALTIME_V3_INDEX_NOISE_BAND (OFF = returns at once: no read, no line). RECORD: one
    # INDEX_NOISE_BAND_RECORD line (QQQ / SPY band signal and the same-day option's cutoff mark). Never raises; the
    # lanes below do not read it.
    from .advanced_options_index_noise_band import record_index_noise_band

    record_index_noise_band(cursor, plan, captured, vertical, marked)
    result = []
    for detector in (DetectorFamily.OS1, DetectorFamily.OS2):
        lane, identity = lanes[detector]
        if lane.blocked_reason_codes:
            record = OSParticipationLaneRecord(detector.value, mode, policy, plan.cutoff, status="LANE_BLOCKED",
                                               reasons=tuple(lane.blocked_reason_codes), refill_mode=refill_mode,
                                               setup_mode=setup_mode.value)
            result.append((replace(lane, record=record), identity))
            continue
        if reason is not None:
            record = OSParticipationLaneRecord(detector.value, mode, policy, plan.cutoff, status=reason,
                                               refill_mode=refill_mode, setup_mode=setup_mode.value)
            if mode is OSParticipationMode.ON:
                result.append((AdvancedOptionsLaneInputs(blocked_reason_codes=(reason,), record=record),
                               {"blocked_reason_codes": (reason,)}))
            else:
                result.append((replace(lane, record=record), identity))
            continue
        live = signals.get(detector.value, ())
        checks = check_signals(
            live, setup_bars, spots=dict(getattr(vertical, "spots", None) or {}), mode=setup_mode,
            equity_cutoff=getattr(getattr(plan, "equity_input_receipt", None), "cutoff", None) or plan.cutoff,
            spot_times=spot_times, options_cutoff=plan.cutoff,
            session_date=getattr(getattr(plan, "control_plane", None), "session_date", None),
        )
        invalid = {key for key, check in checks.items() if not check.valid} if setup_on else set()
        outcomes = tuple(
            setup_invalid_outcome(signal_view(signal, first_window), checks[str(signal.signal_id)],
                                  flow20=flow20_record(flow20.get(signal.underlyer), int(signal.direction), policy,
                                                      plan.cutoff))
            if str(signal.signal_id) in invalid else
            evaluate_os_participation(
                signal_view(signal, first_window), participation, cutoff=plan.cutoff, policy=policy,
                packageable=lambda ticker: marked(ticker) is not None,
                flow20=flow20.get(signal.underlyer),
                refill=refill_mode,
            )
            for signal, first_window in live
        )
        if stock is not None:  # STOCK_ONLY: the arm decides
            if invalid:  # G106 DQ1 ON: an invalid setup gets no stock-only expression either
                valid_pairs = [pair for pair in live if str(pair[0].signal_id) not in invalid]
                decided = iter(stock.apply(detector.value, valid_pairs,
                                           [row for row in outcomes if row.signal.signal_id not in invalid]))
                outcomes = tuple(row if row.signal.signal_id in invalid else next(decided) for row in outcomes)
            else:
                outcomes = stock.apply(detector.value, live, outcomes)
        if checks:  # G106 DQ1 RECORD / ON: the setup block on each outcome (record only, never compared)
            outcomes = tuple(with_setup(row, checks.get(row.signal.signal_id),
                                        evaluated=row.signal.signal_id not in invalid) for row in outcomes)
        # G106 DQ2 / DQ3: REALTIME_V3_OS_EXPRESSION_CATALOG=RECORD: the chain arm and the v2 ranking beside the lane's
        # outcomes (one cached read per window; record only). OFF: nothing read.
        catalog_document = None
        if catalog_mode is OSExpressionCatalogMode.RECORD and live:
            catalog_document = expression_catalog_lane(cursor, plan, detector.value, live, outcomes, vertical)
        # G106 section 17 (Nov 30): REALTIME_V3_OS_CHAIN_PRICE (OFF = returns at once). RECORD: the chain contract each
        # live signal would need and the stream does not carry is kept for the X5 REST cutoff quote step, with one
        # OS_CHAIN_PRICE_RECORD line. Record only: the outcomes are not touched; never raises.
        from .advanced_options_os_chain_price import record_os_chain_price

        record_os_chain_price(cursor, plan, detector.value, live, outcomes, vertical)
        record = OSParticipationLaneRecord(detector.value, mode, policy, plan.cutoff, outcomes=outcomes,
                                           refill_mode=refill_mode, setup_mode=setup_mode.value,
                                           expression_catalog=catalog_document)
        if mode is not OSParticipationMode.ON:
            result.append((replace(lane, record=record), identity))
            continue
        by_signal = {str(signal.signal_id): signal for signal, _ in signals.get(detector.value, ())}
        event_ids = {
            outcome.signal.signal_id: os_participation_event_id(
                detector.value, outcome.signal.signal_id,
                STOCK_ONLY_EVENT_KEY if stock_only else outcome.confirmed_contract)
            for outcome in outcomes
        }
        held = {}  # STOCK_ONLY: a stored package unmarked at this window keeps its event (no second package)
        stored = _packages_for_events(
            cursor,
            cohort_id=plan.control_plane.cohort_id,
            event_ids=tuple(event_ids[outcome.signal.signal_id] for outcome in outcomes
                            if outcome.confirmed or stock_only),
            unmarked_instrument_ids=plan.unmarked_instrument_ids,
            **({"filtered_out": held} if stock_only else {}),
        )
        invocations = []
        for outcome in outcomes:
            event_id = event_ids[outcome.signal.signal_id]
            # One package per signal: a stored package keeps its contract (G106 DQ1 ON: not for an invalid setup).
            if stock_only and outcome.signal.signal_id not in invalid:
                outcome = sticky_stock_outcome(outcome, stored.get(event_id) or held.get(event_id))
            package = None
            if outcome.confirmed:
                package = stored.get(event_id)
                mark = marked(outcome.confirmed_contract)
                if package is None and mark is not None:
                    package = os_participation_package(
                        vertical.by_ticker[outcome.confirmed_contract], mark, event_id=event_id,
                        cohort_id=plan.control_plane.cohort_id, matrix_id=plan.rolling_state.state_id,
                        session_date=plan.control_plane.session_date,
                    )
            invocations.append(AdvancedOSParticipationInvocation(
                event_id, by_signal[outcome.signal.signal_id], outcome, package, policy.policy_sha256))
        v2_identity = tuple(
            (str(row.event_id), row.outcome.signal.signal_id, row.outcome.confirmed_contract,
             None if row.package is None else str(row.package.candidate_id), row.policy_sha256)
            for row in invocations
        )
        if refill_mode is OSRefillMode.ON:
            # The refill (ON) chose the v2 contracts, so its policy joins the v2 identity (OFF / RECORD: unchanged).
            v2_identity = (*v2_identity, ("OS_REFILL", OS_REFILL_POLICY_SHA256))
        if setup_on:  # G106 DQ1 ON: the setup check decides which signals get an expression
            v2_identity = (*v2_identity, (OS_SETUP_IDENTITY_KEY, OS_SETUP_REVALIDATION_POLICY_SHA256))
        if activity_identity is not None:  # G106 RB5 ON: the activity batches the rows came from
            v2_identity = (*v2_identity, activity_identity)
        if stock_only:  # the record shows the outcomes the invocations carry (stored contracts kept)
            record = replace(record, outcomes=tuple(row.outcome for row in invocations))
        result.append((AdvancedOptionsLaneInputs(tuple(invocations), record=record), v2_identity))
    return result[0], result[1]


def assemble_advanced_options_native_inputs_cursor(
    cursor,
    plan: AdvancedOptionsNativeInputPlan,
) -> AdvancedOptionsNativeInputPreflight:
    _validate_plan(plan)
    evidence: list[AdvancedOptionsNativeInputEvidence] = []
    _verify_scope(cursor, plan, evidence)
    # r209 W1 ON: the second assembly (after X5 pins) binds REST marks to selected instruments. OFF / RECORD return
    # before the pin read and keep r208's plan, identity and lanes exactly.
    from .options_rest_cutoff_mark import read_native_rest_marks_cursor

    native_rest = read_native_rest_marks_cursor(cursor, plan)
    if native_rest is not None:
        evidence.append(_evidence("REST_CUTOFF_MARK", "PIN", native_rest.identity))
        plan = replace(
            plan,
            unmarked_instrument_ids=tuple(
                instrument_id
                for instrument_id in plan.unmarked_instrument_ids
                if int(instrument_id) not in native_rest.marked_instrument_ids
            ),
        )
    # --- P0-4 (Nov 28): REALTIME_V3_NATIVE_REPLAY_PIN (OFF = today: nothing kept, the known-by read). RECORD / ON keep
    # the keys of the live Equity context rows read; ON: a replay of a frozen PLAN that carries them reads those rows
    # by key (advanced_options_native_replay_pin); RECORD: the replay reads as today and one line names any difference.
    # An invalid value raises (the window fails loudly; the service refuses to start with one). ---
    pin_mode = native_replay_pin_mode()
    live_rows_out = None if pin_mode is NativeReplayPinMode.OFF else {}
    live_rows_pin = (
        dict(plan.equity_context_pin)
        if pin_mode is NativeReplayPinMode.ON
        and plan.frozen
        and plan.equity_context_pin is not None
        else None
    )
    equity_context, equity_context_identity, equity_contexts = _load_equity_context(
        cursor,
        plan,
        evidence,
        **(
            {}
            if live_rows_out is None  # OFF: exactly the call of today
            else {"live_rows_pin": live_rows_pin, "live_rows_out": live_rows_out}
        ),
    )
    if (
        pin_mode is NativeReplayPinMode.RECORD
        and plan.frozen
        and plan.equity_context_pin is not None
    ):
        record_pin_difference(plan, live_rows_out)
    # --- end P0-4 ---
    # G106 D7: REALTIME_V3_OS_DEBIT_VERTICAL (OFF = today: nothing captured, nothing read). Invalid value: raises.
    os_vertical_mode = os_debit_vertical_mode()
    o1_vertical: dict | None = None
    if os_vertical_mode is OSDebitVerticalMode.OFF:
        o1, o1_identity = _load_o1(
            cursor,
            plan,
            evidence,
            rest_marks=None if native_rest is None else native_rest.marks,
        )
    else:
        o1_vertical = {}
        o1, o1_identity = _load_o1(
            cursor,
            plan,
            evidence,
            vertical_out=o1_vertical,
            rest_marks=None if native_rest is None else native_rest.marks,
        )
    # G106 O1 identity split (Nov 19): REALTIME_V3_O1_IDENTITY (OFF = the lane as it is, nothing read); RECORD = one
    # guarded read of the O1 names' 5m bars attached to the lane (never in an identity). Never raises.
    from .advanced_options_o1_identity import attach_o1_identity_inputs

    o1 = attach_o1_identity_inputs(cursor, plan, o1)
    # G106 OP3 (Nov 20): REALTIME_V3_O1_PRINT_QUALITY (OFF = the lane as it is, nothing read); RECORD = one guarded read
    # of the window's O1 events' multi-leg flags attached to the lane (never in an identity). Never raises.
    # ON (Nov 21): the same read; the gate policy and each event's print leg join the O1 input identity (they decide
    # detection). The O1 query and its hashed row tuple are untouched; OFF / RECORD: the identity as it is.
    from .advanced_options_o1_print_quality import attach_o1_print_quality_inputs, o1_print_quality_identity

    o1 = attach_o1_print_quality_inputs(cursor, plan, o1)
    o1_identity = o1_print_quality_identity(o1, o1_identity)
    # G106 13.7 direction gate (Nov 20): REALTIME_V3_O1_DIRECTION_GATE (OFF = the lane and its identity as they are,
    # nothing read). RECORD / ON: the QR6 stock inputs, read here only if the identity switch did not attach them; ON:
    # the gate policy and its inputs join the O1 input identity. An invalid value raises (the window fails loudly).
    from .advanced_options_o1_direction_gate import attach_o1_direction_gate_inputs, o1_direction_gate_identity

    o1 = attach_o1_direction_gate_inputs(cursor, plan, o1)
    o1_identity = o1_direction_gate_identity(o1, o1_identity)
    # G106 SP7 / O1 review F1 (Nov 21): REALTIME_V3_O1_ACTIVITY_OBSERVATION (OFF / RECORD: the identity as it is). ON:
    # the policy hash joins the O1 input identity (it decides selection). An invalid value raises.
    from .advanced_options_o1_activity_observation import o1_activity_observation_identity

    o1_identity = o1_activity_observation_identity(o1_identity)
    # G106 AL5: REALTIME_V3_OS_PARTICIPATION (OFF = today: nothing captured, nothing read). Invalid value: raises.
    os_mode = os_participation_mode()
    os_captured = (
        None if os_mode is OSParticipationMode.OFF
        else {DetectorFamily.OS1: {}, DetectorFamily.OS2: {}}
    )
    os1, os1_identity = _load_os(
        cursor,
        plan,
        detector=DetectorFamily.OS1,
        contexts=equity_contexts,
        o1_inputs=o1,
        evidence=evidence,
        bars_out=None if os_captured is None else os_captured[DetectorFamily.OS1],
    )
    os2, os2_identity = _load_os(
        cursor,
        plan,
        detector=DetectorFamily.OS2,
        contexts=equity_contexts,
        o1_inputs=o1,
        evidence=evidence,
        bars_out=None if os_captured is None else os_captured[DetectorFamily.OS2],
    )
    if os_captured is not None:
        (os1, os1_identity), (os2, os2_identity) = _apply_os_participation(
            cursor,
            plan,
            os_mode,
            {DetectorFamily.OS1: (os1, os1_identity), DetectorFamily.OS2: (os2, os2_identity)},
            os_captured,
        )
    if o1_vertical is not None:
        # G106 D7 RECORD: each OS invocation's debit vertical on the lane (`os_vertical`, never in an identity: the
        # identities above are already computed); a guarded read, never raises.
        attached = attach_os_debit_verticals(
            cursor, plan, {DetectorFamily.OS1: os1, DetectorFamily.OS2: os2}, o1_vertical=o1_vertical,
        )
        os1, os2 = attached[DetectorFamily.OS1], attached[DetectorFamily.OS2]
    # G106 DIRECTIONAL_DEBIT_SPREAD (the chain debit vertical, was REALTIME_V3_OS_CHAIN_VERTICAL=RECORD) is retired
    # (switch batch 2).
    # G106 A2 (Nov 25): REALTIME_V3_OS_HORIZON_EXPRESSION (OFF = returns at once: nothing read, nothing kept). RECORD:
    # each new OS signal's debit vertical at NEAR / 1-3 week / MATCHED expiries, kept for the window's
    # OS_HORIZON_EXPRESSION_RECORD line; the lanes and every identity are untouched; the DQ2 rows above are shared (no
    # read when the catalog lane ran); never raises.
    from .advanced_options_os_horizon_expression import attach_os_horizon_expressions

    attach_os_horizon_expressions(cursor, plan, {DetectorFamily.OS1: os1, DetectorFamily.OS2: os2})
    o3, o3_identity, o3_accepted_unavailable = _load_o3(
        cursor,
        plan,
        evidence,
        rest_marks=None if native_rest is None else native_rest.marks,
    )
    # --- G106 RB5b BEGIN (Nov 25): REALTIME_V3_O1_O3_ACTIVITY_SHADOW (OFF = returns at once: nothing read, nothing
    # kept). RECORD: one guarded read of the window's activity rows by RB5's stored selection (savepoint, own timeout;
    # once per cohort and cutoff), O1 participation and the O3 leg-activity gate (on the O3 producer's inputs of the
    # cutoff) re-run with them for the window's O1_O3_ACTIVITY_SHADOW_RECORD line. No lane, evidence row or identity
    # changes; never raises.
    from .advanced_options_o1_o3_activity_shadow import (
        apply_o1_rest_activity,
        attach_o1_o3_activity_shadow,
    )

    attach_o1_o3_activity_shadow(cursor, plan, o1)
    o1, o1_identity = apply_o1_rest_activity(o1, o1_identity)
    # --- G106 RB5b END
    o3_context_reasons = equity_context.get(DetectorFamily.O3, ())
    if o3_context_reasons:
        o3 = _block_lane_on_context(o3, o3_context_reasons)
    o3, o3_identity = _drop_o3_context_set_aside(o3, o3_identity, equity_contexts)
    input_identity = {
        "contract": NATIVE_INPUT_PLAN_VERSION,
        "scope": {
            "enrollment_sha256": plan.enrollment.enrollment_sha256,
            "reference_state_sha256": plan.reference_state.state_sha256,
            "rolling_state_sha256": plan.rolling_state.state_sha256,
            "source_flow_sha256": plan.source_flow.source_flow_sha256,
            "cutoff": plan.cutoff,
            "equity_input_sha256": plan.equity_input_receipt.input_sha256,
            "equity_build_id": plan.equity_input_receipt.build_id,
            "loader_build_id": plan.loader_build_id,
        },
        "O1": o1_identity,
        "O3": o3_identity,
        "OS1": os1_identity,
        "OS2": os2_identity,
        "equity_context": equity_context_identity,
        "O2": {"state": "UNAVAILABLE", "reason": "O2_MODEL_NOT_ACCEPTED"},
        **({} if native_rest is None else {"REST_CUTOFF_MARK": native_rest.identity}),
    }
    input_sha256 = canonical_sha256(input_identity)
    membership = {
        detector.value: {
            "invocation_count": len(lane.invocations),
            "blocked_reason_codes": lane.blocked_reason_codes,
        }
        for detector, lane in (
            (DetectorFamily.O1, o1),
            (DetectorFamily.O3, o3),
            (DetectorFamily.OS1, os1),
            (DetectorFamily.OS2, os2),
        )
    }
    membership_sha256 = canonical_sha256(membership)
    bundle = AdvancedOptionsNativeInputBundle(
        o1=o1,
        o3=o3,
        os1=os1,
        os2=os2,
        plan_id=plan.plan_id,
        input_sha256=input_sha256,
        executor_membership_sha256=membership_sha256,
    )
    blocking = tuple(
        row
        for row in evidence
        if not row.available and row.member_kind != "EQUITY_CONTEXT"
    )
    if o3_accepted_unavailable:
        blocking = tuple(
            row for row in blocking if row.member_kind != "O3"
        )
    status = (
        NativeInputPlanStatus.READY
        if not blocking
        else NativeInputPlanStatus.BLOCKED
    )
    result_identity = {
        "plan_id": plan.plan_id,
        "input_sha256": input_sha256,
        "executor_membership_sha256": membership_sha256,
        "status": status,
        "evidence": tuple(evidence),
    }
    result = AdvancedOptionsNativeInputPreflight(
        status=status,
        plan_id=plan.plan_id,
        preflight_sha256=canonical_sha256(result_identity),
        input_sha256=input_sha256,
        executor_membership_sha256=membership_sha256,
        bundle=bundle,
        evidence=tuple(evidence),
        equity_context_pin=frozen_pin(live_rows_out),  # P0-4: None under OFF
        rest_cutoff_marks=() if native_rest is None else tuple(native_rest.marks_by_ticker.values()),
    )
    if (
        plan.expected_input_sha256 is not None
        and result.status is NativeInputPlanStatus.READY
        and plan.expected_input_sha256 != input_sha256
    ):
        # P0-4: the text is unchanged; before the window's claim the window role ends the window on it (FAILED,
        # NATIVE_INPUT_REPLAY_DIVERGED) instead of ending the role.
        raise ValueError(NATIVE_REPLAY_DIVERGED_MESSAGE)
    return result


class PostgresAdvancedOptionsNativeInputLoader:
    def __init__(
        self,
        provider: V2ConnectionProvider,
        plan: AdvancedOptionsNativeInputPlan,
        *,
        maximum_attempts: int = 3,
        retry_initial_seconds: float = 0.05,
        wait: Callable[[float], None] = time.sleep,
    ) -> None:
        if not isinstance(provider, V2ConnectionProvider):
            raise TypeError("Advanced Options native input provider is invalid")
        _validate_plan(plan)
        if (
            type(maximum_attempts) is not int
            or maximum_attempts < 1
            or retry_initial_seconds < 0
            or not callable(wait)
        ):
            raise ValueError("Advanced Options native input retry is invalid")
        self._provider = provider
        self._plan = plan
        self._maximum_attempts = maximum_attempts
        self._retry_initial_seconds = retry_initial_seconds
        self._wait = wait

    def _pin_inputs(self) -> None:
        # G106 RB5 (review Nov 25): the assembly below is read-only, so the window's REST activity batch selection
        # is stored first, in its own short transaction (REALTIME_V3_OS_ACTIVITY_INPUT OFF: returns at once). Every
        # assembly and replay of the window then read the same batches. Never raises.
        from .advanced_options_activity_input import pin_window_selection

        pin_window_selection(self._provider, self._plan)

    def _assemble(self, unit) -> AdvancedOptionsNativeInputPreflight:
        with unit.connection.cursor(cursor_factory=RealDictCursor) as cursor:
            return assemble_advanced_options_native_inputs_cursor(
                cursor,
                self._plan,
            )

    def preflight(self) -> AdvancedOptionsNativeInputPreflight:
        self._pin_inputs()
        with self._provider.transaction(
            APP_ROLE,
            read_only=True,
            isolation_level="REPEATABLE READ",
        ) as unit:
            return self._assemble(unit)

    def load(self) -> AdvancedOptionsNativeInputBundle:
        if not self._plan.frozen:
            raise ValueError(
                "Advanced Options native input PLAN is not frozen by preflight"
            )
        # G102 R93: REALTIME_V3_WINDOW_INPUT_SNAPSHOT=ON reads the lanes' inputs in a REPEATABLE READ READ ONLY snapshot
        # (no SIRead predicate locks); OFF (default) keeps SERIALIZABLE READ ONLY as before.
        isolation = (
            "REPEATABLE READ"
            if window_input_snapshot_enabled()
            else "SERIALIZABLE"
        )
        self._pin_inputs()
        for attempt in range(1, self._maximum_attempts + 1):
            try:
                with self._provider.transaction(
                    APP_ROLE,
                    read_only=True,
                    isolation_level=isolation,
                ) as unit:
                    result = self._assemble(unit)
                    if result.status is NativeInputPlanStatus.BLOCKED:
                        raise AdvancedOptionsNativeInputBlocked(result)
                    return replace(
                        result.bundle,
                        plan_id=self._plan.plan_id,
                    )
            except PsycopgError as error:
                if (
                    error.pgcode not in _RETRYABLE_POSTGRES_SQLSTATES
                    or attempt == self._maximum_attempts
                ):
                    raise
                self._wait(
                    self._retry_initial_seconds * (2 ** (attempt - 1))
                )
        raise AssertionError("unreachable native input loader retry state")
