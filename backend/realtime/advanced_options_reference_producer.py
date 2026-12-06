"""Canonical PostgreSQL producer for one Advanced Options reference generation."""
from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from types import SimpleNamespace
from typing import Callable
from uuid import NAMESPACE_URL, UUID, uuid5

from options.calendar import OptionExchangeCalendar

from options.model_inputs import (
    DividendCashFlow,
    RiskFreeRateObservation,
    TREASURY_PRIOR_SESSION_PUBLICATION_POLICY,
    prepare_expiration_valuation_candidate,
    treasury_rate_date_for_session,
)
from psycopg2 import Error as PsycopgError
from psycopg2.extras import RealDictCursor

from .advanced_options_control_plane import (
    AdvancedOptionsEnrollmentPlan,
    advanced_options_enrollment_plan_payload,
)
from .advanced_options_flow_policy import (
    AdvancedOptionsContractScope,
    flow_contract_scope_matches_data_membership,
)
from .advanced_options_reference_repository import (
    persist_advanced_options_reference_state_cursor,
)
from .advanced_options_reference_state import (
    AdvancedOptionsAdjustedDailyBarIdentity,
    AdvancedOptionsEquityMetric,
    AdvancedOptionsOpenInterestReference,
    AdvancedOptionsReferenceState,
    EquityMetricKind,
    ReferenceAvailability,
    build_advanced_options_reference_state,
    build_historical_volatility_fact,
    dividend_coverage_reference_from_window,
    valuation_reference_from_candidate,
)
from .contracts import canonical_json, canonical_sha256
from .database_access_v2 import APP_ROLE, V2ConnectionProvider
from .equity_history import equity_history_coordinates, load_equity_history_cursor
from .reference_repository import load_dividend_reference_cursor
from .dividend_reference import dividend_coverage_validity
from .advanced_options_window_snapshot import snapshot_then_write, window_input_snapshot_enabled  # G102 R93
from .advanced_options_reference_set_aside import (  # r205 iso
    ITEM_ERRORS,
    VALUATION_EVIDENCE_KIND,
    VALUATION_INPUT_INVALID,
    VALUATION_INPUT_SET_ASIDE,
    ReferenceSetAsidePass,
    error_detail,
)
from .advanced_options_reference_set_aside import (  # r207 iso2
    HV_COVERAGE_MISSING,
    HV_EVIDENCE_KIND,
    HV_INPUT_INVALID,
    HV_INPUT_SET_ASIDE,
    HV_MEMBER,
    OI_EVIDENCE_KIND,
    OI_INPUT_SET_ASIDE,
    OI_MEMBER_PREFIX,
    OI_SCOPE_MISMATCH,
    shared_pass,
    shared_reference_pass,
)


REFERENCE_PRODUCER_VERSION = "advanced-options-reference-producer-v1"
_RETRYABLE_POSTGRES_SQLSTATES = frozenset({"40001", "40P01"})
_TREASURY_SOURCE = "us_treasury_par_yield_v1"
_TREASURY_FRESHNESS_POLICY = TREASURY_PRIOR_SESSION_PUBLICATION_POLICY
_DIVIDEND_MAXIMUM_AGE_SECONDS = 86_400


def _dividend_maximum_age_seconds() -> int:
    """Nov 24: the one dividend freshness policy. The age valuation accepts for a dividend receipt is the validity the
    coverage reader uses (REALTIME_V2_DIVIDEND_COVERAGE_VALIDITY_DAYS; unset = one day = 86,400 s as before), so a
    receipt that reads AVAILABLE is never refused by valuation as stale. The value is part of the reference plan's
    identity, so a replay of an earlier plan keeps the policy it was made under. Treasury freshness is separate."""
    return int(dividend_coverage_validity().total_seconds())
_OI_SOURCE = "massive"
_OI_DATE_BASIS = "PROVIDER_CHAIN_SNAPSHOT_PRIOR_SESSION"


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


class ReferenceProducerStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


# R52.1 (Nov 18): reason codes an AVAILABLE evidence row may carry. They report a usable but degraded input in the stored
# evidence (so the preflight identity shows it, and changes only when one is present) and block nothing: neither
# reason-code collector (the preflight's `reason_codes`, the opening loader's `missing`) nor the READY decision counts
# them. An UNAVAILABLE row still needs a blocking code. TREASURY_CURVE_STALE: R52's latest stored curve, older than the
# expected one (up to TREASURY_CURVE_MAXIMUM_STALE_SESSIONS), is used.
ADVISORY_REASON_CODES = frozenset({"TREASURY_CURVE_STALE"})


def _blocking_reasons(reasons) -> tuple[str, ...]:
    return tuple(reason for reason in reasons if reason not in ADVISORY_REASON_CODES)


@dataclass(frozen=True, slots=True)
class AdvancedOptionsReferenceProducerEvidence:
    member_kind: str
    member_key: str
    availability: ReferenceAvailability
    evidence_sha256: str
    observed_at: datetime | None = None
    known_at: datetime | None = None
    valid_until: datetime | None = None
    reason_codes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        kind = self.member_kind.strip().upper()
        key = self.member_key.strip()
        reasons = tuple(sorted({
            value.strip().upper()
            for value in self.reason_codes
            if value.strip()
        }))
        if not kind or not key:
            raise ValueError("reference producer evidence identity is invalid")
        if (
            self.availability is ReferenceAvailability.AVAILABLE
            and _blocking_reasons(reasons)
        ) or (
            self.availability is ReferenceAvailability.UNAVAILABLE
            and not _blocking_reasons(reasons)
        ):
            raise ValueError("reference producer evidence availability is invalid")
        observed = (
            None
            if self.observed_at is None
            else _utc(self.observed_at, "observed_at")
        )
        known = (
            None
            if self.known_at is None
            else _utc(self.known_at, "known_at")
        )
        valid = (
            None
            if self.valid_until is None
            else _utc(self.valid_until, "valid_until")
        )
        if (
            observed is not None
            and known is not None
            and observed > known
        ) or (
            known is not None
            and valid is not None
            and known >= valid
        ):
            raise ValueError("reference producer evidence clocks are not causal")
        object.__setattr__(self, "member_kind", kind)
        object.__setattr__(self, "member_key", key)
        object.__setattr__(
            self,
            "evidence_sha256",
            _sha256(self.evidence_sha256, "evidence_sha256"),
        )
        object.__setattr__(self, "observed_at", observed)
        object.__setattr__(self, "known_at", known)
        object.__setattr__(self, "valid_until", valid)
        object.__setattr__(self, "reason_codes", reasons)


@dataclass(frozen=True, slots=True)
class AdvancedOptionsReferenceProducerPlan:
    plan_id: UUID
    plan_sha256: str
    enrollment: AdvancedOptionsEnrollmentPlan
    contract_scope: AdvancedOptionsContractScope
    data_membership_sha256: str
    reference_generation: int
    known_at: datetime
    valid_until: datetime
    discovery_scheduled_cycle: datetime
    prior_oi_session: date
    treasury_freshness_policy: str
    dividend_maximum_age_seconds: int
    model_version: str
    reference_policy_sha256: str
    source_clocks_sha256: str
    history_source_cohort_id: UUID | None = None
    provider_calls_authorized: bool = False
    runtime_actions_authorized: bool = False

    @property
    def control_plane(self):
        return self.enrollment.control_plane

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
class AdvancedOptionsReferenceProducerPreflight:
    status: ReferenceProducerStatus
    plan_id: UUID
    preflight_sha256: str
    evidence: tuple[AdvancedOptionsReferenceProducerEvidence, ...]
    state: AdvancedOptionsReferenceState | None

    @property
    def reason_codes(self) -> tuple[str, ...]:
        """The blocking codes (advisory ones stay in the evidence only, R52.1)."""
        return tuple(sorted({
            reason
            for row in self.evidence
            if not _accepted_unavailable_metric(row)
            for reason in _blocking_reasons(row.reason_codes)
        }))


class AdvancedOptionsReferencePreflightBlocked(ValueError):
    def __init__(
        self,
        result: AdvancedOptionsReferenceProducerPreflight,
    ) -> None:
        self.result = result
        super().__init__(
            "Advanced Options reference producer preflight is blocked: "
            + ",".join(result.reason_codes)
        )


def _plan_identity(
    *,
    enrollment: AdvancedOptionsEnrollmentPlan,
    contract_scope: AdvancedOptionsContractScope,
    data_membership_sha256: str,
    reference_generation: int,
    known_at: datetime,
    valid_until: datetime,
    discovery_scheduled_cycle: datetime,
    prior_oi_session: date,
    treasury_freshness_policy: str,
    dividend_maximum_age_seconds: int,
    model_version: str,
    reference_policy_sha256: str,
    source_clocks_sha256: str,
    history_source_cohort_id: UUID | None,
) -> dict[str, object]:
    control = enrollment.control_plane
    return {
        "contract": REFERENCE_PRODUCER_VERSION,
        "enrollment_sha256": enrollment.enrollment_sha256,
        "cohort_id": control.cohort_id,
        "cohort_sha256": control.cohort_sha256,
        "manifest_id": control.manifest_id,
        "manifest_sha256": control.manifest_sha256,
        "profile_id": control.profile_id,
        "profile_sha256": control.profile_sha256,
        "slot_set_version": control.slot_set.version,
        "slot_set_sha256": control.slot_set_sha256,
        "slot_member_sha256": control.slot_set.member_sha256,
        "data_membership_sha256": data_membership_sha256,
        "contract_scope_sha256": contract_scope.sha256,
        "reference_generation": reference_generation,
        "session_date": control.session_date,
        "known_at": known_at,
        "valid_until": valid_until,
        "discovery_scheduled_cycle": discovery_scheduled_cycle,
        "prior_oi_session": prior_oi_session,
        "treasury_freshness_policy": treasury_freshness_policy,
        "dividend_maximum_age_seconds": dividend_maximum_age_seconds,
        "model_version": model_version,
        "model_bundle_sha256": control.pins.model_bundle_sha256,
        "valuation_policy_sha256": control.pins.valuation_policy_sha256,
        "reference_policy_sha256": reference_policy_sha256,
        "source_clocks_sha256": source_clocks_sha256,
        "history_source_cohort_id": history_source_cohort_id,
        "provider_calls_authorized": False,
        "runtime_actions_authorized": False,
    }


def _validate_plan(
    plan: AdvancedOptionsReferenceProducerPlan,
) -> dict[str, object]:
    if not isinstance(plan, AdvancedOptionsReferenceProducerPlan):
        raise TypeError("Advanced Options reference producer plan is invalid")
    advanced_options_enrollment_plan_payload(plan.enrollment)
    control = plan.control_plane
    if (
        plan.data_membership_sha256
        != plan.enrollment.activity_selection.selection_sha256
        or not flow_contract_scope_matches_data_membership(
            plan.contract_scope,
            plan.enrollment.activity_selection.contracts,
            session_date=control.session_date,
            manifest_sha256=control.manifest_sha256,
            slot_sha256=control.slot_set_sha256,
            flow_policy_sha256=control.pins.flow_policy_sha256,
        )
    ):
        raise ValueError("reference producer contract scope changed")
    known = _utc(plan.known_at, "known_at")
    valid = _utc(plan.valid_until, "valid_until")
    discovery = _utc(
        plan.discovery_scheduled_cycle,
        "discovery_scheduled_cycle",
    )
    if (
        type(plan.reference_generation) is not int
        or plan.reference_generation <= 0
        or not isinstance(plan.prior_oi_session, date)
        or plan.prior_oi_session >= control.session_date
        or discovery.date() != control.session_date
        or not control.planned_at <= discovery <= known < valid
        or known > plan.enrollment.activity_selection.valid_until
        or valid > control.expires_at
        or plan.treasury_freshness_policy != _TREASURY_FRESHNESS_POLICY
        or type(plan.dividend_maximum_age_seconds) is not int
        or plan.dividend_maximum_age_seconds <= 0
        or (
            plan.history_source_cohort_id is not None
            and (
                not isinstance(plan.history_source_cohort_id, UUID)
                or plan.history_source_cohort_id.int == 0
                or plan.history_source_cohort_id == control.cohort_id
            )
        )
        or not plan.model_version.strip()
        or plan.provider_calls_authorized
        or plan.runtime_actions_authorized
    ):
        raise ValueError("reference producer clocks or authority changed")
    source_clocks_sha256 = canonical_sha256({
        "session_date": control.session_date,
        "slot_effective_at": control.slot_set.effective_at,
        "discovery_scheduled_cycle": discovery,
        "prior_oi_session": plan.prior_oi_session,
        "known_at": known,
        "valid_until": valid,
    })
    reference_policy_sha256 = canonical_sha256({
        "contract": "advanced-options-reference-policy-v1",
        "enrollment_sha256": plan.enrollment.enrollment_sha256,
        "data_membership_sha256": plan.data_membership_sha256,
        "contract_scope_sha256": plan.contract_scope.sha256,
        "catalog_sha256": control.pins.catalog_sha256,
        "flow_policy_sha256": control.pins.flow_policy_sha256,
        "model_bundle_sha256": control.pins.model_bundle_sha256,
        "valuation_policy_sha256": control.pins.valuation_policy_sha256,
        "treasury_source": _TREASURY_SOURCE,
        "treasury_freshness_policy": plan.treasury_freshness_policy,
        "dividend_maximum_age_seconds": (
            plan.dividend_maximum_age_seconds
        ),
        "oi_source": _OI_SOURCE,
        "oi_date_basis": _OI_DATE_BASIS,
        "model_version": plan.model_version,
    })
    if (
        plan.source_clocks_sha256 != source_clocks_sha256
        or plan.reference_policy_sha256 != reference_policy_sha256
    ):
        raise ValueError("reference producer policy or source clocks changed")
    identity = _plan_identity(
        enrollment=plan.enrollment,
        contract_scope=plan.contract_scope,
        data_membership_sha256=plan.data_membership_sha256,
        reference_generation=plan.reference_generation,
        known_at=known,
        valid_until=valid,
        discovery_scheduled_cycle=discovery,
        prior_oi_session=plan.prior_oi_session,
        treasury_freshness_policy=plan.treasury_freshness_policy,
        dividend_maximum_age_seconds=plan.dividend_maximum_age_seconds,
        model_version=plan.model_version,
        reference_policy_sha256=reference_policy_sha256,
        source_clocks_sha256=source_clocks_sha256,
        history_source_cohort_id=plan.history_source_cohort_id,
    )
    expected_sha256 = canonical_sha256(identity)
    expected_id = uuid5(
        NAMESPACE_URL,
        f"stockscreener:advanced-options-reference-producer:{expected_sha256}",
    )
    if (
        plan.plan_sha256 != expected_sha256
        or plan.plan_id != expected_id
    ):
        raise ValueError("reference producer plan identity changed")
    return identity


def build_advanced_options_reference_producer_plan(
    *,
    enrollment: AdvancedOptionsEnrollmentPlan,
    contract_scope: AdvancedOptionsContractScope,
    reference_generation: int,
    known_at: datetime,
    valid_until: datetime,
    discovery_scheduled_cycle: datetime,
    prior_oi_session: date,
    model_version: str,
    history_source_cohort_id: UUID | None = None,
    treasury_freshness_policy: str = _TREASURY_FRESHNESS_POLICY,
    dividend_maximum_age_seconds: int | None = None,
) -> AdvancedOptionsReferenceProducerPlan:
    if dividend_maximum_age_seconds is None:
        dividend_maximum_age_seconds = _dividend_maximum_age_seconds()
    advanced_options_enrollment_plan_payload(enrollment)
    known = _utc(known_at, "known_at")
    valid = _utc(valid_until, "valid_until")
    discovery = _utc(
        discovery_scheduled_cycle,
        "discovery_scheduled_cycle",
    )
    source_clocks_sha256 = canonical_sha256({
        "session_date": enrollment.control_plane.session_date,
        "slot_effective_at": (
            enrollment.control_plane.slot_set.effective_at
        ),
        "discovery_scheduled_cycle": discovery,
        "prior_oi_session": prior_oi_session,
        "known_at": known,
        "valid_until": valid,
    })
    data_membership_sha256 = (
        enrollment.activity_selection.selection_sha256
    )
    reference_policy_sha256 = canonical_sha256({
        "contract": "advanced-options-reference-policy-v1",
        "enrollment_sha256": enrollment.enrollment_sha256,
        "data_membership_sha256": data_membership_sha256,
        "contract_scope_sha256": contract_scope.sha256,
        "catalog_sha256": enrollment.control_plane.pins.catalog_sha256,
        "flow_policy_sha256": (
            enrollment.control_plane.pins.flow_policy_sha256
        ),
        "model_bundle_sha256": (
            enrollment.control_plane.pins.model_bundle_sha256
        ),
        "valuation_policy_sha256": (
            enrollment.control_plane.pins.valuation_policy_sha256
        ),
        "treasury_source": _TREASURY_SOURCE,
        "treasury_freshness_policy": treasury_freshness_policy,
        "dividend_maximum_age_seconds": dividend_maximum_age_seconds,
        "oi_source": _OI_SOURCE,
        "oi_date_basis": _OI_DATE_BASIS,
        "model_version": model_version,
    })
    identity = _plan_identity(
        enrollment=enrollment,
        contract_scope=contract_scope,
        data_membership_sha256=data_membership_sha256,
        reference_generation=reference_generation,
        known_at=known,
        valid_until=valid,
        discovery_scheduled_cycle=discovery,
        prior_oi_session=prior_oi_session,
        treasury_freshness_policy=treasury_freshness_policy,
        dividend_maximum_age_seconds=dividend_maximum_age_seconds,
        model_version=model_version,
        reference_policy_sha256=reference_policy_sha256,
        source_clocks_sha256=source_clocks_sha256,
        history_source_cohort_id=history_source_cohort_id,
    )
    plan_sha256 = canonical_sha256(identity)
    plan = AdvancedOptionsReferenceProducerPlan(
        plan_id=uuid5(
            NAMESPACE_URL,
            f"stockscreener:advanced-options-reference-producer:{plan_sha256}",
        ),
        plan_sha256=plan_sha256,
        enrollment=enrollment,
        contract_scope=contract_scope,
        data_membership_sha256=data_membership_sha256,
        reference_generation=reference_generation,
        known_at=known,
        valid_until=valid,
        discovery_scheduled_cycle=discovery,
        prior_oi_session=prior_oi_session,
        treasury_freshness_policy=treasury_freshness_policy,
        dividend_maximum_age_seconds=dividend_maximum_age_seconds,
        model_version=model_version.strip(),
        reference_policy_sha256=reference_policy_sha256,
        source_clocks_sha256=source_clocks_sha256,
        history_source_cohort_id=history_source_cohort_id,
    )
    _validate_plan(plan)
    return plan


def advanced_options_reference_producer_plan_payload(
    plan: AdvancedOptionsReferenceProducerPlan,
) -> dict[str, object]:
    identity = _validate_plan(plan)
    return {
        "contract_version": REFERENCE_PRODUCER_VERSION,
        "plan_id": str(plan.plan_id),
        "plan_sha256": plan.plan_sha256,
        "identity": json.loads(canonical_json(identity)),
        "effect_counts": plan.zero_effect_counts,
    }


def _evidence(
    kind: str,
    key: str,
    availability: ReferenceAvailability,
    payload: object,
    *,
    observed_at: datetime | None = None,
    known_at: datetime | None = None,
    valid_until: datetime | None = None,
    reason_codes: tuple[str, ...] = (),
) -> AdvancedOptionsReferenceProducerEvidence:
    return AdvancedOptionsReferenceProducerEvidence(
        member_kind=kind,
        member_key=key,
        availability=availability,
        evidence_sha256=canonical_sha256(payload),
        observed_at=observed_at,
        known_at=known_at,
        valid_until=valid_until,
        reason_codes=reason_codes,
    )


def _accepted_unavailable_metric(
    row: AdvancedOptionsReferenceProducerEvidence,
) -> bool:
    accepted = {
        EquityMetricKind.TOTAL_FLOAT.value: "TOTAL_FLOAT_UNAVAILABLE",
        EquityMetricKind.SHORT_INTEREST_PERCENT.value: (
            "SHORT_INTEREST_PERCENT_UNAVAILABLE"
        ),
    }
    if (
        # r205 iso: an expiry or a name whose valuation inputs `_load_valuations` set aside for this pass (it carries
        # VALUATION_INPUT_SET_ASIDE, only on a non-systemic pass) blocks nothing; every other row is as before.
        row.member_kind in (VALUATION_EVIDENCE_KIND, "DIVIDEND_COVERAGE")
        and row.availability is ReferenceAvailability.UNAVAILABLE
        and VALUATION_INPUT_SET_ASIDE in row.reason_codes
    ):
        return True
    if (
        # r207 iso2: a name's HV / metrics, or one contract's dated OI, set aside for this pass (only on a non-systemic
        # pass; the code is only ever added by the shared pass) blocks nothing either.
        row.availability is ReferenceAvailability.UNAVAILABLE
        and (
            (row.member_kind == HV_EVIDENCE_KIND and HV_INPUT_SET_ASIDE in row.reason_codes)
            or (row.member_kind == OI_EVIDENCE_KIND and OI_INPUT_SET_ASIDE in row.reason_codes)
        )
    ):
        return True
    metric = row.member_key.rsplit(":", 1)[-1]
    reason = accepted.get(metric)
    return (
        row.member_kind == "EQUITY_METRIC"
        and row.availability is ReferenceAvailability.UNAVAILABLE
        and reason is not None
        and row.reason_codes == (reason,)
    )


def _result(
    plan: AdvancedOptionsReferenceProducerPlan,
    evidence: list[AdvancedOptionsReferenceProducerEvidence],
    state: AdvancedOptionsReferenceState | None,
) -> AdvancedOptionsReferenceProducerPreflight:
    ordered = tuple(sorted(
        evidence,
        key=lambda row: (row.member_kind, row.member_key),
    ))
    status = (
        ReferenceProducerStatus.READY
        if state is not None
        and all(
            row.availability is ReferenceAvailability.AVAILABLE
            or _accepted_unavailable_metric(row)
            for row in ordered
        )
        else ReferenceProducerStatus.BLOCKED
    )
    digest = canonical_sha256({
        "contract": "advanced-options-reference-preflight-v1",
        "plan_sha256": plan.plan_sha256,
        "status": status,
        "evidence": ordered,
        "state_id": None if state is None else state.state_id,
        "state_sha256": None if state is None else state.state_sha256,
    })
    return AdvancedOptionsReferenceProducerPreflight(
        status=status,
        plan_id=plan.plan_id,
        preflight_sha256=digest,
        evidence=ordered,
        state=state,
    )


def _load_active_scope(
    cursor,
    plan: AdvancedOptionsReferenceProducerPlan,
    evidence: list[AdvancedOptionsReferenceProducerEvidence],
):
    control = plan.control_plane
    cursor.execute(
        "SELECT cohort.cohort_sha256,cohort.manifest_id::text,"
        "cohort.configuration_sha256,cohort.model_bundle_sha256,"
        "cohort.valuation_sha256,cohort.mode,"
        "manifest.manifest_sha256,manifest.universe_sha256,"
        "manifest.profile_id::text,manifest.manifest_kind,"
        "manifest.option_underlying_count,profile.profile_sha256,"
        "profile.provider_tier,current.version,current.activated_at,"
        "version.member_sha256 "
        "FROM rt.cohorts AS cohort "
        "JOIN rt.subscription_manifests AS manifest "
        "ON manifest.manifest_id=cohort.manifest_id "
        "JOIN rt.capability_profiles AS profile "
        "ON profile.profile_id=manifest.profile_id "
        "LEFT JOIN rt.slot_set_current AS current "
        "ON current.cohort_id=cohort.cohort_id "
        "LEFT JOIN rt.slot_set_versions AS version "
        "ON version.cohort_id=current.cohort_id "
        "AND version.version=current.version "
        "WHERE cohort.cohort_id=%s",
        (str(control.cohort_id),),
    )
    header = cursor.fetchone()
    expected = (
        control.cohort_sha256,
        str(control.manifest_id),
        (
            plan.enrollment.enrollment_sha256
            if control.stored_identity is None
            else control.stored_identity.configuration_sha256
        ),
        control.pins.model_bundle_sha256,
        control.pins.valuation_policy_sha256,
        (
            "SHADOW"
            if control.stored_identity is None
            else control.stored_identity.mode
        ),
        control.manifest_sha256,
        control.universe.sha256,
        str(control.profile_id),
        "MARKET_OPTIONS",
        len(control.universe.option_underlyings),
        control.profile_sha256,
        "MASSIVE_ADVANCED",
        control.slot_set.version,
        control.slot_set.effective_at,
        control.slot_set.member_sha256,
    )
    actual = None if header is None else tuple(header.values())
    if actual != expected:
        raise ValueError("stored reference producer cohort or slot changed")
    evidence.append(_evidence(
        "CONTROL_PLANE",
        str(control.cohort_id),
        ReferenceAvailability.AVAILABLE,
        actual,
        observed_at=control.slot_set.effective_at,
        known_at=plan.known_at,
        valid_until=plan.valid_until,
    ))
    cursor.execute(
        "SELECT member.instrument_id,member.channel,member.purpose,"
        "member.priority,member.catalog_version_id,contract.contract_id,"
        "contract.contract_ticker,contract.underlying_security_id::text,"
        "version.expiration,version.eligibility,version.effective_from,"
        "version.effective_to,version.observed_at,version.payload_sha256 "
        "FROM rt.slot_set_current AS current "
        "JOIN rt.slot_set_members AS member "
        "ON member.cohort_id=current.cohort_id "
        "AND member.version=current.version "
        "JOIN rt.instruments AS instrument "
        "ON instrument.instrument_id=member.instrument_id "
        "JOIN ref.option_contracts AS contract "
        "ON contract.contract_id=instrument.contract_id "
        "JOIN ref.option_contract_versions AS version "
        "ON version.version_id=member.catalog_version_id "
        "AND version.contract_id=contract.contract_id "
        "WHERE current.cohort_id=%s "
        "ORDER BY contract.contract_ticker,member.channel",
        (str(control.cohort_id),),
    )
    rows = tuple(cursor.fetchall())
    selected = {
        row.contract_ticker: row
        for row in plan.enrollment.activity_selection.contracts
    }
    grouped: dict[str, list] = {}
    for row in rows:
        grouped.setdefault(str(row["contract_ticker"]), []).append(row)
    if set(grouped) != set(selected):
        raise ValueError("active reference contract membership changed")
    contracts = []
    for ticker in sorted(grouped):
        members = grouped[ticker]
        selected_row = selected[ticker]
        first = members[0]
        if (
            len(members) != 2
            or {str(row["channel"]) for row in members} != {"T", "Q"}
            or {str(row["purpose"]) for row in members} != {"PRIMARY"}
            or any(
                int(row["instrument_id"]) != selected_row.instrument_id
                or int(row["contract_id"]) != selected_row.contract_id
                or int(row["catalog_version_id"])
                != selected_row.catalog_version_id
                for row in members
            )
            or str(first["eligibility"]) != "VALIDATED_ACTIVE"
            or first["effective_from"] > plan.known_at
            or (
                first["effective_to"] is not None
                and first["effective_to"] <= plan.known_at
            )
            or first["observed_at"] > plan.known_at
        ):
            raise ValueError("active reference contract identity or clocks changed")
        contracts.append(first)
        evidence.append(_evidence(
            "ACTIVE_CONTRACT",
            ticker,
            ReferenceAvailability.AVAILABLE,
            tuple(tuple(row.values()) for row in members),
            observed_at=first["observed_at"],
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
    cursor.execute(
        "SELECT contract_scope_sha256,scope_version,session_date,"
        "manifest_sha256,slot_sha256,advanced_flow_policy_sha256 "
        "FROM rt.option_flow_contract_scopes "
        "WHERE contract_scope_sha256=%s",
        (plan.contract_scope.sha256,),
    )
    scope_header = cursor.fetchone()
    cursor.execute(
        "SELECT contract_ticker,underlyer,expiration,universe_tier,dte_lane "
        "FROM rt.option_flow_contract_scope_members "
        "WHERE contract_scope_sha256=%s ORDER BY contract_ticker",
        (plan.contract_scope.sha256,),
    )
    scope_members = tuple(cursor.fetchall())
    expected_scope_header = (
        plan.contract_scope.sha256,
        plan.contract_scope.version,
        plan.contract_scope.session_date,
        plan.contract_scope.manifest_sha256,
        plan.contract_scope.slot_sha256,
        plan.contract_scope.flow_policy_sha256,
    )
    expected_scope_members = tuple(
        (
            row.contract_ticker,
            row.underlyer,
            row.expiration,
            row.universe_tier.value,
            row.dte_lane.value,
        )
        for row in plan.contract_scope.contracts
    )
    if (
        scope_header is None
        or tuple(scope_header.values()) != expected_scope_header
        or tuple(tuple(row.values()) for row in scope_members)
        != expected_scope_members
    ):
        raise ValueError("stored reference contract scope changed")
    evidence.append(_evidence(
        "CONTRACT_SCOPE",
        plan.contract_scope.sha256,
        ReferenceAvailability.AVAILABLE,
        (expected_scope_header, expected_scope_members),
        known_at=plan.known_at,
        valid_until=plan.valid_until,
    ))
    return tuple(contracts)


_OI_SEMANTIC_FIELDS = (
    "contract_id",
    "settlement_session",
    "open_interest",
    "source",
    "date_basis",
    "observed_session",
)

_OI_SCOPE_FIELDS = tuple(
    name for name in _OI_SEMANTIC_FIELDS if name != "open_interest"
)


def _coalesce_terminal_open_interest(candidates, observed_session):
    superseded = {
        str(row["supersedes_baseline_id"])
        for row in candidates
        if row["supersedes_baseline_id"] is not None
    }
    terminal = tuple(
        row
        for row in candidates
        if str(row["baseline_id"]) not in superseded
        and row["observed_session"] == observed_session
    )
    if len(terminal) <= 1:
        return terminal
    scopes = {
        tuple(row[name] for name in _OI_SCOPE_FIELDS)
        for row in terminal
    }
    if len(scopes) != 1:
        return terminal
    latest_clock = max(
        (row["received_at"], row["observed_at"])
        for row in terminal
    )
    latest = tuple(
        row
        for row in terminal
        if (row["received_at"], row["observed_at"]) == latest_clock
    )
    if len(latest) <= 1:
        return latest
    identities = {
        tuple(row[name] for name in _OI_SEMANTIC_FIELDS)
        for row in latest
    }
    if len(identities) != 1:
        return latest
    return (max(
        latest,
        key=lambda row: str(row["baseline_id"]),
    ),)


def _load_open_interest(
    cursor,
    plan: AdvancedOptionsReferenceProducerPlan,
    contracts,
    evidence: list[AdvancedOptionsReferenceProducerEvidence],
):
    contract_ids = [int(row["contract_id"]) for row in contracts]
    cursor.execute(
        "SELECT baseline_id::text,contract_id,settlement_session,"
        "open_interest,source,date_basis,observed_session,observed_at,"
        "received_at,payload_sha256,supersedes_baseline_id::text "
        "FROM ref.oi_baselines WHERE contract_id=ANY(%s) "
        "AND observed_at<=%s AND received_at<=%s "
        "ORDER BY contract_id,received_at,observed_at,baseline_id",
        (contract_ids, plan.known_at, plan.known_at),
    )
    rows = tuple(cursor.fetchall())
    by_contract: dict[int, list] = {}
    for row in rows:
        by_contract.setdefault(int(row["contract_id"]), []).append(row)
    data_contracts = {
        row.contract_ticker: row
        for row in plan.enrollment.activity_selection.contracts
    }
    references = []
    missing = False
    # r207 iso2 (REALTIME_V3_REFERENCE_SET_ASIDE; OFF or no shared pass: as before): one contract's missing, ambiguous
    # or mismatched dated OI is set aside for the pass (its row stays with OI_INPUT_SET_ASIDE; the state has no OI for
    # that contract) instead of blocking (or ending) the window for every name; the shared pass's valve decides.
    shared = shared_pass()
    for contract in contracts:
        contract_id = int(contract["contract_id"])
        candidates = by_contract.get(contract_id, [])
        terminal = _coalesce_terminal_open_interest(
            candidates,
            plan.control_plane.session_date,
        )
        if len(terminal) != 1:
            unavailable = _evidence(
                "DATED_OPEN_INTEREST",
                str(contract_id),
                ReferenceAvailability.UNAVAILABLE,
                tuple(tuple(row.values()) for row in candidates),
                known_at=plan.known_at,
                valid_until=plan.valid_until,
                reason_codes=(
                    "DATED_OI_MISSING"
                    if not terminal
                    else "DATED_OI_AMBIGUOUS_OR_SUPERSEDED"
                ,),
            )
            entry = data_contracts.get(str(contract["contract_ticker"]))
            if shared is not None and entry is not None and shared.oi_failed(
                entry.underlyer, contract_id, None, cause=unavailable.reason_codes[0],
            ):
                shared.pending.append((unavailable, _with_set_aside_code(unavailable, OI_INPUT_SET_ASIDE)))
                continue
            missing = True
            evidence.append(unavailable)
            continue
        row = terminal[0]
        try:
            if (
                row["settlement_session"] != plan.prior_oi_session
                or str(row["source"]) != _OI_SOURCE
                or str(row["date_basis"]) != _OI_DATE_BASIS
                or not row["observed_at"] <= row["received_at"] <= plan.known_at
                or (
                    row["supersedes_baseline_id"] is not None
                    and str(row["supersedes_baseline_id"])
                    not in {str(value["baseline_id"]) for value in candidates}
                )
            ):
                raise ValueError("dated OI scope, supersession, or clocks changed")
            data_contract = data_contracts[str(contract["contract_ticker"])]
            reference = AdvancedOptionsOpenInterestReference(
                contract_id=contract_id,
                contract_ticker=str(contract["contract_ticker"]),
                underlyer=data_contract.underlyer,
                availability=ReferenceAvailability.AVAILABLE,
                known_at=plan.known_at,
                baseline_id=UUID(str(row["baseline_id"])),
                settlement_session=row["settlement_session"],
                observed_session=row["observed_session"],
                open_interest=int(row["open_interest"]),
                source=str(row["source"]),
                date_basis=str(row["date_basis"]),
                observed_at=row["observed_at"],
                received_at=row["received_at"],
                payload_sha256=str(row["payload_sha256"]),
                supersedes_baseline_id=(
                    None
                    if row["supersedes_baseline_id"] is None
                    else UUID(str(row["supersedes_baseline_id"]))
                ),
            )
        except ITEM_ERRORS as error:
            entry = data_contracts.get(str(contract["contract_ticker"]))
            if shared is None or entry is None or not shared.oi_failed(
                entry.underlyer, contract_id, error, cause=OI_SCOPE_MISMATCH,
            ):
                raise
            shared.pending.append(_set_aside_rows(
                plan, OI_EVIDENCE_KIND, str(contract_id), OI_SCOPE_MISMATCH, OI_INPUT_SET_ASIDE,
                {"contract_id": contract_id, "candidates": tuple(tuple(value.values()) for value in candidates)},
                error,
            ))
            continue
        if shared is not None:
            shared.valued.append((data_contract.underlyer, f"{OI_MEMBER_PREFIX}{contract_id}"))
        references.append(reference)
        evidence.append(_evidence(
            "DATED_OPEN_INTEREST",
            str(contract_id),
            ReferenceAvailability.AVAILABLE,
            reference,
            observed_at=reference.observed_at,
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
    if shared is not None and shared.oi_items and not references:
        shared.nothing_left = True  # no OI at all would be left: systemic (the state needs one)
    return tuple(references), missing


def _with_set_aside_code(row: AdvancedOptionsReferenceProducerEvidence, code: str):
    """r207 iso2: the same evidence row with the accepted set-aside code added (the row a set-aside keeps)."""
    return AdvancedOptionsReferenceProducerEvidence(
        member_kind=row.member_kind,
        member_key=row.member_key,
        availability=row.availability,
        evidence_sha256=row.evidence_sha256,
        observed_at=row.observed_at,
        known_at=row.known_at,
        valid_until=row.valid_until,
        reason_codes=(*row.reason_codes, code),
    )


def _set_aside_rows(plan, kind: str, key: str, blocking_code: str, accepted_code: str, payload, error):
    """r207 iso2: the (blocking, accepted) rows of an input whose step raised: the blocking one (used only when the pass
    is systemic and nothing raised, which cannot happen for a raised item) and the one a set-aside keeps. The payload
    (hashed) names the error type and text."""
    document = {**dict(payload), "cause": blocking_code, **error_detail(error)}
    return tuple(
        _evidence(
            kind,
            key,
            ReferenceAvailability.UNAVAILABLE,
            {**document, "reason_codes": codes},
            known_at=plan.known_at,
            valid_until=plan.valid_until,
            reason_codes=codes,
        )
        for codes in ((blocking_code,), (blocking_code, accepted_code))
    )


def _load_treasury_curve(
    cursor,
    plan: AdvancedOptionsReferenceProducerPlan,
    evidence: list[AdvancedOptionsReferenceProducerEvidence],
):
    cursor.execute(
        "WITH eligible AS ("
        "SELECT * FROM ref.risk_free_rate_observations "
        "WHERE source=%s AND rate_date<=%s "
        "AND source_observed_at IS NOT NULL AND received_at<=%s"
        "), latest AS (SELECT MAX(rate_date) AS rate_date FROM eligible) "
        "SELECT DISTINCT ON (tenor_days) eligible.* "
        "FROM eligible JOIN latest USING(rate_date) "
        "ORDER BY tenor_days,received_at DESC,observation_id LIMIT 65",
        (_TREASURY_SOURCE, plan.control_plane.session_date, plan.known_at),
    )
    rows = tuple(cursor.fetchall())
    if not rows:
        evidence.append(_evidence(
            "TREASURY_CURVE",
            plan.control_plane.session_date.isoformat(),
            ReferenceAvailability.UNAVAILABLE,
            (),
            known_at=plan.known_at,
            valid_until=plan.valid_until,
            reason_codes=("TREASURY_CURVE_MISSING",),
        ))
        return (), None
    rate_date = rows[0]["rate_date"]
    # Nov 12 (R52): Treasury publishes no curve on Columbus Day or Veterans Day, when Options trade; the session values
    # with the previous publication (Nov 12 2026 -> Nov 10). And a reference input is used when present, not a reason
    # to stop every window: when the expected curve is missing (late refresh, Treasury outage), the latest stored one
    # up to TREASURY_CURVE_MAXIMUM_STALE_SESSIONS older is used and reported (log line + DEGRADED fault); short-dated
    # IV and Greeks move by basis points between adjacent curves. Older than that, or newer than expected, still refuses.
    calendar = OptionExchangeCalendar()
    expected_rate_date = treasury_rate_date_for_session(
        plan.control_plane.session_date, calendar
    )
    sessions_behind = _treasury_sessions_behind(expected_rate_date, rate_date, calendar)
    if (
        len(rows) > 64
        or sessions_behind is None
        or len({int(row["tenor_days"]) for row in rows}) != len(rows)
        or any(
            row["rate_date"] != rate_date
            or str(row["source_key"])
            != f"{rate_date.isoformat()}:{int(row['tenor_days'])}d"
            or not row["source_observed_at"]
            <= row["received_at"]
            <= plan.known_at
            for row in rows
        )
    ):
        raise ValueError("Treasury curve identity, freshness, or clocks changed")
    curve = tuple(
        RiskFreeRateObservation(
            rate_observation_id=UUID(str(row["observation_id"])),
            rate_date=row["rate_date"],
            tenor_days=int(row["tenor_days"]),
            annual_rate=float(row["annual_rate"]),
            source=str(row["source"]),
            source_key=str(row["source_key"]),
            source_observed_at=row["source_observed_at"],
            first_observed_at=row["received_at"],
            availability_mode="LIVE_OBSERVED",
            replay_available_at=None,
            payload_sha256=str(row["payload_sha256"]),
        )
        for row in rows
    )
    if sessions_behind:
        import logging

        from .fault_journal import emit_fault

        message = (
            f"Treasury curve {rate_date.isoformat()} used for session {plan.control_plane.session_date.isoformat()}: "
            f"expected {expected_rate_date.isoformat()} is not stored ({sessions_behind} session(s) older)"
        )
        logging.getLogger(__name__).warning("advanced_options_treasury_curve_stale %s", message)
        emit_fault(kind="TREASURY_CURVE_STALE", severity="DEGRADED", recoverable=True, action="USED_LATEST_CURVE",
                   service="options-window", key=f"treasury-stale|{expected_rate_date.isoformat()}", message=message,
                   context={"rate_date": rate_date.isoformat(), "expected_rate_date": expected_rate_date.isoformat(),
                            "sessions_behind": sessions_behind, "matrix_row": "R52"})
    evidence.append(_evidence(
        "TREASURY_CURVE",
        rate_date.isoformat(),
        ReferenceAvailability.AVAILABLE,
        curve,
        observed_at=max(row.source_observed_at for row in curve),
        known_at=plan.known_at,
        valid_until=plan.valid_until,
        # R52.1: the stale curve is stored with its advisory code; on a normal day the row is unchanged.
        reason_codes=("TREASURY_CURVE_STALE",) if sessions_behind else (),
    ))
    return curve, rate_date


TREASURY_CURVE_MAXIMUM_STALE_SESSIONS = 5


def _treasury_sessions_behind(expected, rate_date, calendar) -> int | None:
    """How many sessions `rate_date` is older than `expected` (0 when it is the expected curve); None when it is newer
    or more than TREASURY_CURVE_MAXIMUM_STALE_SESSIONS older. Counted in XNYS sessions, so a curve published on a day
    the stock market was closed counts with the session after it."""
    if rate_date > expected:
        return None
    day, behind = expected, 0
    while day > rate_date:
        day = calendar.previous_session_date(day)
        behind += 1
        if behind > TREASURY_CURVE_MAXIMUM_STALE_SESSIONS:
            return None
    return behind


def _load_discovery_spots(
    cursor,
    plan: AdvancedOptionsReferenceProducerPlan,
    contracts,
    evidence: list[AdvancedOptionsReferenceProducerEvidence],
):
    control = plan.control_plane
    cursor.execute(
        "SELECT discovery_batch_id::text,underlying_security_id::text,"
        "profile_id::text,profile_sha256,universe_sha256,provider_tier,"
        "provider,underlyer,scheduled_cycle,expiration_from,"
        "expiration_through,spot_price,policy_sha256,started_at,"
        "completed_at,evidence_sha256 FROM rt.option_discovery_batches "
        "WHERE profile_id=%s AND scheduled_cycle=%s "
        "AND underlyer=ANY(%s) ORDER BY underlyer,discovery_batch_id",
        (
            str(control.profile_id),
            plan.discovery_scheduled_cycle,
            list(control.universe.option_underlyings),
        ),
    )
    rows = tuple(cursor.fetchall())
    if len(rows) != len(control.universe.option_underlyings):
        evidence.append(_evidence(
            "DISCOVERY_SPOT",
            "ACTIVE_UNDERLYINGS",
            ReferenceAvailability.UNAVAILABLE,
            tuple(tuple(row.values()) for row in rows),
            known_at=plan.known_at,
            valid_until=plan.valid_until,
            reason_codes=("PRE_SESSION_DISCOVERY_SCOPE_MISSING",),
        ))
        return {}
    expirations: dict[str, list[date]] = {}
    data_contracts = {
        row.contract_ticker: row
        for row in plan.enrollment.activity_selection.contracts
    }
    for contract in contracts:
        entry = data_contracts[
            str(contract["contract_ticker"])
        ]
        expirations.setdefault(entry.underlyer, []).append(
            entry.expiration_date
        )
    spots = {}
    for row in rows:
        underlyer = str(row["underlyer"])
        if (
            underlyer in spots
            or str(row["profile_id"]) != str(control.profile_id)
            or str(row["profile_sha256"]) != control.profile_sha256
            or str(row["universe_sha256"]) != control.universe.sha256
            or str(row["provider_tier"]) != "MASSIVE_ADVANCED"
            or str(row["provider"]) != "massive"
            or str(row["policy_sha256"]) != control.manifest_policy.sha256
            or row["completed_at"] > plan.known_at
            or row["expiration_from"] > min(expirations[underlyer])
            or row["expiration_through"] < max(expirations[underlyer])
        ):
            raise ValueError("pre-session discovery identity or clocks changed")
        spots[underlyer] = (
            Decimal(row["spot_price"]),
            UUID(str(row["underlying_security_id"])),
        )
        evidence.append(_evidence(
            "DISCOVERY_SPOT",
            underlyer,
            ReferenceAvailability.AVAILABLE,
            tuple(row.values()),
            observed_at=row["completed_at"],
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
    return spots


def _load_bars_and_metrics(
    cursor,
    plan: AdvancedOptionsReferenceProducerPlan,
    spots,
    evidence: list[AdvancedOptionsReferenceProducerEvidence],
):
    volatility = []
    metrics = []
    missing = False
    required_sessions = OptionExchangeCalendar().trailing_sessions_before(
        plan.control_plane.session_date,
        31,
    )
    # r207 iso2 (REALTIME_V3_REFERENCE_SET_ASIDE; OFF or no shared pass: as before): a name whose final adjusted daily
    # bars do not cover the 31 sessions, or whose HV / metric step raises, has its HV20 / HV30 and equity metrics set
    # aside together for the pass (its row stays with HV_INPUT_SET_ASIDE) instead of blocking (or ending) the window or
    # the session activation for every name; the shared pass's valve decides.
    shared = shared_pass()
    for ticker in plan.control_plane.universe.option_underlyings:
        security_id = spots[ticker][1]
        try:
            unavailable, ticker_volatility, ticker_metrics, ticker_evidence = _bars_and_metrics_for_ticker(
                cursor, plan, ticker, security_id, required_sessions,
            )
        except ITEM_ERRORS as error:
            if shared is None or not shared.hv_failed(ticker, error, cause=HV_INPUT_INVALID):
                raise
            shared.pending.append(_set_aside_rows(
                plan, HV_EVIDENCE_KIND, f"{ticker}:HV20/HV30", HV_INPUT_INVALID, HV_INPUT_SET_ASIDE,
                {"ticker": ticker}, error,
            ))
            continue
        if unavailable is not None:
            if shared is not None and shared.hv_failed(ticker, None, cause=HV_COVERAGE_MISSING):
                shared.pending.append((unavailable, _with_set_aside_code(unavailable, HV_INPUT_SET_ASIDE)))
                continue
            missing = True
            evidence.append(unavailable)
            continue
        volatility.extend(ticker_volatility)
        metrics.extend(ticker_metrics)
        evidence.extend(ticker_evidence)
        if shared is not None:
            shared.valued.append((ticker, HV_MEMBER))
    return tuple(volatility), tuple(metrics), missing


def _bars_and_metrics_for_ticker(cursor, plan, ticker: str, security_id, required_sessions):
    """One name's HV20 / HV30 and equity metrics with their evidence rows, in r206's order (r207 iso2 moved the loop
    body here unchanged): (the unavailable row, (), (), ()) when its bars do not cover the sessions, else (None,
    volatility, metrics, evidence). Raises what r206 raised."""
    volatility = []
    metrics = []
    evidence = []
    history = load_equity_history_cursor(
        cursor,
        cohort_id=(
            plan.history_source_cohort_id
            or plan.enrollment.equity_plan.cohort_id
        ),
        security_id=security_id,
        ticker=ticker,
        interval="1d",
        adjusted=True,
        sessions=required_sessions,
        checked_at=plan.known_at,
    )
    rows = history.rows
    if (
        len(rows) != 31
        or len({row["session_date"] for row in rows}) != 31
        or tuple(row["session_date"] for row in rows)
        != required_sessions
        or any(row["stale_adjustment_lineage"] for row in rows)
        or any(
            (row["bar_start"], row["bar_end"])
            != equity_history_coordinates(
                OptionExchangeCalendar(), "1d", row["session_date"],
            )[0]
            for row in rows
        )
    ):
        return _evidence(
            "HISTORICAL_VOLATILITY",
            f"{ticker}:HV20/HV30",
            ReferenceAvailability.UNAVAILABLE,
            tuple(tuple(row.values()) for row in rows),
            known_at=plan.known_at,
            valid_until=plan.valid_until,
            reason_codes=("FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING",),
        ), (), (), ()
    bars = tuple(
        AdvancedOptionsAdjustedDailyBarIdentity(
            bar_revision_id=UUID(str(row["bar_revision_id"])),
            security_id=security_id,
            ticker=ticker,
            session_date=row["session_date"],
            adjusted_close=Decimal(row["close_price"]),
            market_close_at=row["bar_end"],
            known_at=row["observed_at"],
            adjustment_lineage_sha256=canonical_sha256({
                "source_kind": row["source_kind"],
                "adjustment_basis": row["adjustment_basis"],
                "source_revision_ids": tuple(row["source_revision_ids"]),
                "supersedes_revision_id": row["supersedes_revision_id"],
            }),
            finality_sha256=canonical_sha256({
                "bar_revision_id": row["bar_revision_id"],
                "is_final": row["is_final"],
                "bar_end": row["bar_end"],
                "observed_at": row["observed_at"],
                "current_updated_at": row["updated_at"],
                "history_binding_sha256": history.binding_sha256,
            }),
            payload_sha256=str(row["payload_sha256"]),
        )
        for row in rows
    )
    for window, members in ((20, bars[-21:]), (30, bars)):
        fact = build_historical_volatility_fact(
            security_id=security_id,
            ticker=ticker,
            window_sessions=window,
            market_cutoff=members[-1].market_close_at,
            known_at=plan.known_at,
            bars=members,
        )
        volatility.append(fact)
        evidence.append(_evidence(
            "HISTORICAL_VOLATILITY",
            f"{ticker}:HV{window}",
            ReferenceAvailability.AVAILABLE,
            fact,
            observed_at=max(row.known_at for row in members),
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
    adv_rows = rows[-30:]
    adv_sessions = tuple(row["session_date"] for row in adv_rows)
    adv_member_sha256 = canonical_sha256(tuple(
        (
            row["bar_revision_id"],
            str(row["volume"]),
            row["payload_sha256"],
        )
        for row in adv_rows
    ))
    adv_metric = AdvancedOptionsEquityMetric(
        security_id=security_id,
        ticker=ticker,
        metric_kind=EquityMetricKind.AVERAGE_DAILY_VOLUME_30,
        as_of_session=adv_sessions[-1],
        availability=ReferenceAvailability.AVAILABLE,
        known_at=plan.known_at,
        value=sum(
            (Decimal(row["volume"]) for row in adv_rows),
            Decimal("0"),
        ) / Decimal("30"),
        source="rt.bar_current",
        source_key=f"{ticker}:ADJUSTED:1d:ADV30",
        observed_at=max(row["observed_at"] for row in adv_rows),
        received_at=max(row["observed_at"] for row in adv_rows),
        payload_sha256=adv_member_sha256,
        calculation_version="average-daily-volume-30-v1",
        member_sessions=adv_sessions,
        member_sha256=adv_member_sha256,
    )
    metrics.append(adv_metric)
    evidence.append(_evidence(
        "EQUITY_METRIC",
        f"{ticker}:{adv_metric.metric_kind.value}",
        ReferenceAvailability.AVAILABLE,
        adv_metric,
        observed_at=adv_metric.observed_at,
        known_at=plan.known_at,
        valid_until=plan.valid_until,
    ))
    cursor.execute(
        "SELECT revision_id::text,observed_at,payload_sha256,free_float "
        "FROM ref.security_revisions WHERE security_id=%s "
        "AND ticker=%s AND effective_from<=%s AND observed_at<=%s "
        "AND (effective_to IS NULL OR effective_to>%s) "
        "ORDER BY effective_from DESC,observed_at DESC,revision_id LIMIT 2",
        (
            str(security_id),
            ticker,
            plan.known_at,
            plan.known_at,
            plan.known_at,
        ),
    )
    security_rows = tuple(cursor.fetchall())
    float_rows = tuple(
        row for row in security_rows if row["free_float"] is not None
    )
    if not float_rows:
        metric = AdvancedOptionsEquityMetric(
            security_id=security_id,
            ticker=ticker,
            metric_kind=EquityMetricKind.TOTAL_FLOAT,
            as_of_session=adv_sessions[-1],
            availability=ReferenceAvailability.UNAVAILABLE,
            known_at=plan.known_at,
            reason_codes=("TOTAL_FLOAT_UNAVAILABLE",),
        )
        metrics.append(metric)
        evidence.append(_evidence(
            "EQUITY_METRIC",
            f"{ticker}:{EquityMetricKind.TOTAL_FLOAT.value}",
            ReferenceAvailability.UNAVAILABLE,
            metric,
            known_at=plan.known_at,
            valid_until=plan.valid_until,
            reason_codes=("TOTAL_FLOAT_UNAVAILABLE",),
        ))
    else:
        row = float_rows[0]
        metric = AdvancedOptionsEquityMetric(
            security_id=security_id,
            ticker=ticker,
            metric_kind=EquityMetricKind.TOTAL_FLOAT,
            as_of_session=adv_sessions[-1],
            availability=ReferenceAvailability.AVAILABLE,
            known_at=plan.known_at,
            value=Decimal(row["free_float"]),
            source="ref.security_revisions",
            source_key=str(row["revision_id"]),
            observed_at=row["observed_at"],
            received_at=row["observed_at"],
            payload_sha256=str(row["payload_sha256"]),
        )
        metrics.append(metric)
        evidence.append(_evidence(
            "EQUITY_METRIC",
            f"{ticker}:{metric.metric_kind.value}",
            ReferenceAvailability.AVAILABLE,
            metric,
            observed_at=metric.observed_at,
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
    cursor.execute(
        "SELECT report_id::text,observed_at,payload_sha256,"
        "metrics->>'short_interest_percent' AS value "
        "FROM ref.fundamental_reports WHERE security_id=%s "
        "AND availability_time<=%s AND observed_at<=%s "
        "AND metrics ? 'short_interest_percent' "
        "ORDER BY availability_time DESC,observed_at DESC,report_id "
        "LIMIT 2",
        (str(security_id), plan.known_at, plan.known_at),
    )
    report_rows = tuple(cursor.fetchall())
    if not report_rows:
        metric = AdvancedOptionsEquityMetric(
            security_id=security_id,
            ticker=ticker,
            metric_kind=EquityMetricKind.SHORT_INTEREST_PERCENT,
            as_of_session=adv_sessions[-1],
            availability=ReferenceAvailability.UNAVAILABLE,
            known_at=plan.known_at,
            reason_codes=("SHORT_INTEREST_PERCENT_UNAVAILABLE",),
        )
        metrics.append(metric)
        evidence.append(_evidence(
            "EQUITY_METRIC",
            f"{ticker}:{EquityMetricKind.SHORT_INTEREST_PERCENT.value}",
            ReferenceAvailability.UNAVAILABLE,
            metric,
            known_at=plan.known_at,
            valid_until=plan.valid_until,
            reason_codes=("SHORT_INTEREST_PERCENT_UNAVAILABLE",),
        ))
    else:
        row = report_rows[0]
        metric = AdvancedOptionsEquityMetric(
            security_id=security_id,
            ticker=ticker,
            metric_kind=EquityMetricKind.SHORT_INTEREST_PERCENT,
            as_of_session=adv_sessions[-1],
            availability=ReferenceAvailability.AVAILABLE,
            known_at=plan.known_at,
            value=Decimal(str(row["value"])),
            source="ref.fundamental_reports",
            source_key=str(row["report_id"]),
            observed_at=row["observed_at"],
            received_at=row["observed_at"],
            payload_sha256=str(row["payload_sha256"]),
        )
        metrics.append(metric)
        evidence.append(_evidence(
            "EQUITY_METRIC",
            f"{ticker}:{metric.metric_kind.value}",
            ReferenceAvailability.AVAILABLE,
            metric,
            observed_at=metric.observed_at,
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
    return None, tuple(volatility), tuple(metrics), tuple(evidence)


def _name_set_aside_rows(plan, ticker: str, cause: str, error):
    """r205 iso: the two possible rows of a name that cannot be valued at all (`<ticker>:ALL`): the blocking one
    (VALUATION_INPUT_INVALID, used when the pass is systemic) and the accepted one (VALUATION_INPUT_SET_ASIDE)."""
    payload = {
        "ticker": ticker,
        "cause": cause,
        **({} if error is None else error_detail(error)),
    }
    return tuple(
        _evidence(
            VALUATION_EVIDENCE_KIND,
            f"{ticker}:ALL",
            ReferenceAvailability.UNAVAILABLE,
            {**payload, "reason_code": code},
            known_at=plan.known_at,
            valid_until=plan.valid_until,
            reason_codes=(code,),
        )
        for code in (VALUATION_INPUT_INVALID, VALUATION_INPUT_SET_ASIDE)
    )


def _coverage_evidence(plan, ticker: str, window, codes) -> AdvancedOptionsReferenceProducerEvidence:
    """The DIVIDEND_COVERAGE row of a name whose coverage is not available (as before, with the given codes)."""
    return _evidence(
        "DIVIDEND_COVERAGE",
        ticker,
        ReferenceAvailability.UNAVAILABLE,
        window,
        known_at=plan.known_at,
        valid_until=plan.valid_until,
        reason_codes=tuple(codes),
    )


def _load_valuations(
    cursor,
    plan: AdvancedOptionsReferenceProducerPlan,
    contracts,
    spots,
    curve,
    rate_date,
    evidence: list[AdvancedOptionsReferenceProducerEvidence],
):
    valuations = []
    missing = False
    by_underlyer: dict[str, set[date]] = {}
    data_contracts = {
        row.contract_ticker: row
        for row in plan.enrollment.activity_selection.contracts
    }
    for contract in contracts:
        entry = data_contracts[
            str(contract["contract_ticker"])
        ]
        by_underlyer.setdefault(entry.underlyer, set()).add(
            entry.expiration_date
        )
    # r205 iso: one (ticker, expiry) that cannot be valued is set aside for this pass instead of raising for every
    # name (`advanced_options_reference_set_aside`; REALTIME_V3_REFERENCE_SET_ASIDE=OFF raises as before).
    # r207 iso2: inside a reference assembly the pass is shared with the HV / metric and OI readers (one valve).
    # r209 review fix: only when the iso2 gate is ON; OFF / RECORD keep r208's own pass (finished here).
    shared = shared_pass()
    if shared is not None and shared.iso2_mode != "ON":
        shared = None
    set_aside = shared if shared is not None else _new_set_aside_pass(plan)
    valued: list[tuple[str, str]] = []
    names_aside: list[tuple[AdvancedOptionsReferenceProducerEvidence, AdvancedOptionsReferenceProducerEvidence]] = []
    for ticker in plan.control_plane.universe.option_underlyings:
        spot, security_id = spots[ticker]
        expirations = tuple(sorted(by_underlyer[ticker]))
        maximum_expiration = max(expirations)
        try:
            window = load_dividend_reference_cursor(
                cursor,
                security_id=security_id,
                ticker=ticker,
                window_start=plan.control_plane.session_date,
                window_end=maximum_expiration,
                known_by=plan.known_at,
            )
        except ITEM_ERRORS as error:
            if not set_aside.ticker_failed(ticker, error, cause="DIVIDEND_WINDOW"):
                raise
            names_aside.append(_name_set_aside_rows(plan, ticker, "DIVIDEND_WINDOW", error))
            continue
        if window.status not in {
            "AVAILABLE",
            "KNOWN_NO_ANNOUNCED_DIVIDEND",
        }:
            coverage_codes = (
                window.reason_codes
                or ("DIVIDEND_COVERAGE_UNAVAILABLE",)
            )
            if set_aside.coverage_unavailable(ticker, coverage_codes):
                # r205 iso: no name is valued without its dividend coverage; this name's valuation inputs are set
                # aside for the pass (its row stays, with its codes plus VALUATION_INPUT_SET_ASIDE) instead of every
                # name waiting, unless the pass is systemic (then the row and `missing` are as before).
                names_aside.append((
                    _coverage_evidence(plan, ticker, window, coverage_codes),
                    _coverage_evidence(plan, ticker, window, (*coverage_codes, VALUATION_INPUT_SET_ASIDE)),
                ))
                continue
            missing = True
            evidence.append(_evidence(
                "DIVIDEND_COVERAGE",
                ticker,
                ReferenceAvailability.UNAVAILABLE,
                window,
                known_at=plan.known_at,
                valid_until=plan.valid_until,
                reason_codes=(
                    window.reason_codes
                    or ("DIVIDEND_COVERAGE_UNAVAILABLE",)
                ),
            ))
            continue
        try:
            coverage = dividend_coverage_reference_from_window(window)
            flows = tuple(
                DividendCashFlow(
                    row.ex_dividend_date,
                    row.split_adjusted_cash_amount
                    or row.original_cash_amount,
                )
                for row in window.dividends
                if (
                    row.split_adjusted_cash_amount
                    or row.original_cash_amount
                ) is not None
            )
        except ITEM_ERRORS as error:
            if not set_aside.ticker_failed(ticker, error, cause="DIVIDEND_COVERAGE"):
                raise
            names_aside.append(_name_set_aside_rows(plan, ticker, "DIVIDEND_COVERAGE", error))
            continue
        evidence.append(_evidence(
            "DIVIDEND_COVERAGE",
            ticker,
            ReferenceAvailability.AVAILABLE,
            coverage,
            observed_at=coverage.observed_at,
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
        evidence.append(_evidence(
            "CORPORATE_ACTION_COVERAGE",
            ticker,
            ReferenceAvailability.AVAILABLE,
            (
                coverage.coverage_id,
                coverage.response_sha256,
                tuple(row.sha256 for row in coverage.actions),
            ),
            observed_at=coverage.observed_at,
            known_at=plan.known_at,
            valid_until=plan.valid_until,
        ))
        ticker_valued = 0
        for expiration in expirations:
            try:
                candidate = prepare_expiration_valuation_candidate(
                    curve=curve,
                    expected_rate_date=rate_date,
                    valuation_date=plan.control_plane.session_date,
                    expiration_date=expiration,
                    spot=spot,
                    selected_at=plan.known_at,
                    # The general receipt age stays one day (it bounds a Treasury receipt under the receipt-age policy);
                    # only the dividend receipt follows the dividend policy below.
                    maximum_age_seconds=min(plan.dividend_maximum_age_seconds, _DIVIDEND_MAXIMUM_AGE_SECONDS),
                    cash_flows=tuple(
                        row for row in flows if row.ex_date <= expiration
                    ),
                    dividend_coverage_start=window.window_start,
                    dividend_coverage_end=window.window_end,
                    dividend_coverage_complete=True,
                    dividend_received_at=coverage.received_at,
                    dividend_source_key=(
                        f"{ticker}:DIVIDEND:{coverage.coverage_id}"
                    ),
                    dividend_payload_sha256=coverage.payload_sha256,
                    treasury_freshness_policy=(
                        plan.treasury_freshness_policy
                    ),
                    dividend_maximum_age_seconds=(
                        plan.dividend_maximum_age_seconds
                    ),
                )
                valuation = valuation_reference_from_candidate(
                    candidate,
                    security_id=security_id,
                    ticker=ticker,
                    curve=curve,
                    dividend_coverage=coverage,
                    model_version=plan.model_version,
                    model_bundle_sha256=(
                        plan.control_plane.pins.model_bundle_sha256
                    ),
                    valuation_policy_sha256=(
                        plan.control_plane.pins.valuation_policy_sha256
                    ),
                )
            except ITEM_ERRORS as error:
                if not set_aside.failed(ticker, expiration, error):
                    raise
                evidence.append(_evidence(
                    VALUATION_EVIDENCE_KIND,
                    f"{ticker}:{expiration.isoformat()}",
                    ReferenceAvailability.UNAVAILABLE,
                    {
                        "ticker": ticker,
                        "expiration": expiration,
                        "reason_code": VALUATION_INPUT_SET_ASIDE,
                        **error_detail(error),
                    },
                    known_at=plan.known_at,
                    valid_until=plan.valid_until,
                    reason_codes=(VALUATION_INPUT_SET_ASIDE,),
                ))
                continue
            ticker_valued += 1
            valued.append((ticker, expiration.isoformat()))
            valuations.append(valuation)
            evidence.append(_evidence(
                "VALUATION_MODEL_INPUT",
                f"{ticker}:{expiration.isoformat()}",
                ReferenceAvailability.AVAILABLE,
                valuation,
                observed_at=max(
                    coverage.observed_at,
                    *(row.observed_at for row in valuation.rate_observations),
                ),
                known_at=plan.known_at,
                valid_until=plan.valid_until,
            ))
        if not ticker_valued and set_aside.ticker_failed(ticker, None, cause="EVERY_EXPIRY"):
            # Every expiry of this name failed (each has its row above): the name has no valuation input this pass.
            names_aside.append(_name_set_aside_rows(plan, ticker, "EVERY_EXPIRY", None))
    # Systemic (more names than `systemic_limit`, or every name): the first error raises as before, or, when nothing
    # raised (dividend coverage unavailable for many names), the names block as before. Otherwise: the line and faults,
    # and the names left without a valuation input are accepted (`_accepted_unavailable_metric`).
    if shared is not None:
        # r207 iso2: the assembly finishes the shared pass once every reader ran (`_finish_shared_pass`).
        shared.valued.extend(valued)
        shared.pending.extend(names_aside)
        return tuple(valuations), missing
    accepted = set_aside.finish(valued=valued)
    for blocking, accepted_row in names_aside:
        evidence.append(accepted_row if accepted else blocking)
    if names_aside and not accepted:
        missing = True
    return tuple(valuations), missing


def _new_set_aside_pass(plan) -> ReferenceSetAsidePass:
    """The set-aside pass of one reference assembly (r205: one per valuation loop; r207 iso2: one per assembly)."""
    return ReferenceSetAsidePass(
        stage=getattr(plan, "reference_set_aside_stage", "WINDOW"),
        session_date=plan.control_plane.session_date,
        known_at=plan.known_at,
        underlyings=plan.control_plane.universe.option_underlyings,
    )


def _finish_shared_pass(set_aside: ReferenceSetAsidePass, evidence) -> bool:
    """r207 iso2: after every reader of one assembly. Decides the shared pass (r205's valve over every name that lost an
    input: valuation, HV, OI), appends each set-aside's kept row (or, systemic without an error, the blocking row as
    before) and returns whether that blocks (the caller's `missing`). Raises the first error of a systemic pass that
    raised (exactly as OFF would have).
    r209 review fix: None (iso2 OFF: no shared pass) or a RECORD pass (nothing was set aside) blocks nothing here: the
    readers already took their r208 path."""
    if set_aside is None or set_aside.iso2_mode != "ON":
        return False
    accepted = set_aside.finish()
    for blocking, accepted_row in set_aside.pending:
        evidence.append(accepted_row if accepted else blocking)
    return bool(set_aside.pending) and not accepted


def load_opening_reference_inputs_cursor(
    cursor,
    *,
    session_date: date,
    known_at: datetime,
    valid_until: datetime,
    underlyings: tuple[str, ...],
    contracts,
    spots: dict[str, tuple[Decimal, UUID]],
    history_cohort_id: UUID,
    model_bundle_sha256: str,
    valuation_policy_sha256: str,
    model_version: str = "black-scholes-merton-v1",
):
    """Read HV, valuation and metric inputs for an opening reference state.

    Session activation has no enrollment plan yet, so this supplies only the
    scope the producer's own readers use. Requires a dictionary cursor.
    """
    scope = SimpleNamespace(
        control_plane=SimpleNamespace(
            session_date=session_date,
            universe=SimpleNamespace(option_underlyings=underlyings),
            pins=SimpleNamespace(
                model_bundle_sha256=model_bundle_sha256,
                valuation_policy_sha256=valuation_policy_sha256,
            ),
        ),
        enrollment=SimpleNamespace(
            activity_selection=SimpleNamespace(contracts=contracts),
        ),
        known_at=known_at,
        valid_until=valid_until,
        history_source_cohort_id=history_cohort_id,
        treasury_freshness_policy=_TREASURY_FRESHNESS_POLICY,
        dividend_maximum_age_seconds=_dividend_maximum_age_seconds(),
        model_version=model_version,
        # r205 iso: names the lifecycle in the set-aside line and fault (the window's plan has no such field).
        reference_set_aside_stage="SESSION_ACTIVATION",
    )
    evidence: list[AdvancedOptionsReferenceProducerEvidence] = []
    # r207 iso2: one set-aside pass shared by the HV / metric and valuation readers (one valve for the activation).
    with shared_reference_pass(_new_set_aside_pass(scope)) as set_aside:
        curve, rate_date = _load_treasury_curve(cursor, scope, evidence)
        volatility, metrics, metric_missing = _load_bars_and_metrics(
            cursor,
            scope,
            spots,
            evidence,
        )
        valuations, valuation_missing = (
            _load_valuations(
                cursor,
                scope,
                tuple(
                    {"contract_ticker": row.contract_ticker}
                    for row in contracts
                ),
                spots,
                curve,
                rate_date,
                evidence,
            )
            if curve and rate_date is not None
            else ((), True)
        )
    set_aside_missing = _finish_shared_pass(set_aside, evidence)
    missing = tuple(sorted({
        reason
        for row in evidence
        if not _accepted_unavailable_metric(row)
        for reason in _blocking_reasons(row.reason_codes)
    }))
    if metric_missing or valuation_missing or set_aside_missing or not curve:
        return (), (), (), missing or ("REFERENCE_INPUTS_INCOMPLETE",)
    return volatility, valuations, metrics, missing


def assemble_advanced_options_reference_state_cursor(
    cursor,
    plan: AdvancedOptionsReferenceProducerPlan,
) -> AdvancedOptionsReferenceProducerPreflight:
    _validate_plan(plan)
    evidence: list[AdvancedOptionsReferenceProducerEvidence] = []
    # r207 iso2: one set-aside pass shared by the OI, HV / metric and valuation readers (one valve for the window).
    with shared_reference_pass(_new_set_aside_pass(plan)) as set_aside:
        contracts = _load_active_scope(cursor, plan, evidence)
        open_interest, oi_missing = _load_open_interest(
            cursor,
            plan,
            contracts,
            evidence,
        )
        curve, rate_date = _load_treasury_curve(cursor, plan, evidence)
        spots = _load_discovery_spots(cursor, plan, contracts, evidence)
        volatility, metrics, metric_missing = _load_bars_and_metrics(
            cursor,
            plan,
            spots,
            evidence,
        ) if spots else ((), (), True)
        valuations, valuation_missing = (
            _load_valuations(
                cursor,
                plan,
                contracts,
                spots,
                curve,
                rate_date,
                evidence,
            )
            if spots and curve and rate_date is not None
            else ((), True)
        )
    set_aside_missing = _finish_shared_pass(set_aside, evidence)
    if (
        oi_missing
        or not curve
        or not spots
        or metric_missing
        or valuation_missing
        or set_aside_missing
    ):
        return _result(plan, evidence, None)
    state = build_advanced_options_reference_state(
        reference_generation=plan.reference_generation,
        session_date=plan.control_plane.session_date,
        known_at=plan.known_at,
        valid_until=plan.valid_until,
        reference_policy_sha256=plan.reference_policy_sha256,
        data_membership_sha256=plan.data_membership_sha256,
        contract_scope_sha256=plan.contract_scope.sha256,
        underlyings=plan.control_plane.universe.option_underlyings,
        open_interest=open_interest,
        historical_volatility=volatility,
        valuation_inputs=valuations,
        equity_metrics=metrics,
    )
    cursor.execute(
        "SELECT state_id::text,state_sha256 FROM "
        "rt.advanced_options_reference_states "
        "WHERE reference_generation=%s",
        (plan.reference_generation,),
    )
    existing = cursor.fetchone()
    if existing is not None and (
        UUID(str(existing["state_id"])) != state.state_id
        or str(existing["state_sha256"]) != state.state_sha256
    ):
        raise ValueError("reference producer generation diverged")
    evidence.append(_evidence(
        "REFERENCE_GENERATION",
        str(plan.reference_generation),
        ReferenceAvailability.AVAILABLE,
        (
            state.state_id,
            state.state_sha256,
            plan.reference_policy_sha256,
            plan.source_clocks_sha256,
        ),
        known_at=plan.known_at,
        valid_until=plan.valid_until,
    ))
    return _result(plan, evidence, state)


class PostgresAdvancedOptionsReferenceProducer:
    def __init__(
        self,
        provider: V2ConnectionProvider,
        plan: AdvancedOptionsReferenceProducerPlan,
        *,
        maximum_attempts: int = 3,
        retry_initial_seconds: float = 0.05,
        wait: Callable[[float], None] = time.sleep,
    ) -> None:
        if not isinstance(provider, V2ConnectionProvider):
            raise TypeError("Advanced Options reference provider is invalid")
        _validate_plan(plan)
        if (
            type(maximum_attempts) is not int
            or maximum_attempts < 1
            or retry_initial_seconds < 0
            or not callable(wait)
        ):
            raise ValueError("Advanced Options reference retry is invalid")
        self._provider = provider
        self._plan = plan
        self._maximum_attempts = maximum_attempts
        self._retry_initial_seconds = retry_initial_seconds
        self._wait = wait

    def _assemble(self, unit) -> AdvancedOptionsReferenceProducerPreflight:
        with unit.connection.cursor(cursor_factory=RealDictCursor) as cursor:
            return assemble_advanced_options_reference_state_cursor(
                cursor,
                self._plan,
            )

    def preflight(self) -> AdvancedOptionsReferenceProducerPreflight:
        with self._provider.transaction(
            APP_ROLE,
            read_only=True,
            isolation_level="REPEATABLE READ",
        ) as unit:
            return self._assemble(unit)

    def _ready(self, result) -> AdvancedOptionsReferenceProducerPreflight:
        if (
            result.status is not ReferenceProducerStatus.READY
            or result.state is None
        ):
            raise AdvancedOptionsReferencePreflightBlocked(result)
        return result

    def produce(self) -> AdvancedOptionsReferenceState:
        # G102 R93: REALTIME_V3_WINDOW_INPUT_SNAPSHOT=ON assembles in a REPEATABLE READ READ ONLY snapshot and keeps
        # SERIALIZABLE for the write only; OFF (default) runs the loop below exactly as before.
        snapshot = window_input_snapshot_enabled()
        for attempt in range(1, self._maximum_attempts + 1):
            try:
                if snapshot:
                    return snapshot_then_write(
                        self._provider,
                        APP_ROLE,
                        lambda unit: self._ready(self._assemble(unit)),
                        lambda unit, result: persist_advanced_options_reference_state_cursor(
                            unit.cursor,
                            result.state,
                        ),
                    )
                with self._provider.transaction(
                    APP_ROLE,
                    isolation_level="SERIALIZABLE",
                ) as unit:
                    result = self._assemble(unit)
                    if (
                        result.status is not ReferenceProducerStatus.READY
                        or result.state is None
                    ):
                        raise AdvancedOptionsReferencePreflightBlocked(result)
                    return persist_advanced_options_reference_state_cursor(
                        unit.cursor,
                        result.state,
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
        raise AssertionError("unreachable reference producer retry state")
