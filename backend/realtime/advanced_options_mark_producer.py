"""Canonical PostgreSQL producer for Advanced NBBO option marks."""
from __future__ import annotations

import os
import time
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Callable
from uuid import NAMESPACE_URL, UUID, uuid5

from options.config import ValuationPolicy
from options.domain import MarkSource
from psycopg2 import Error as PsycopgError
from psycopg2.extras import RealDictCursor

from .advanced_options_control_plane import (
    AdvancedOptionsEnrollmentPlan,
    advanced_options_enrollment_plan_payload,
)
from .advanced_options_cutoff_quotes import QUOTE_COLUMNS as CUTOFF_QUOTE_COLUMNS
from .advanced_options_reference_state import AdvancedOptionsReferenceState
from .advanced_options_rolling_state import (
    AdvancedOptionsRollingState,
    ExcludedByUnderlying,
    OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT,
    RollingAvailability,
    excluded_contract_share_exceeded,
)
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE, V2ConnectionProvider
from .option_portal_adapter import (
    MAX_PACKAGE_QUOTE_SKEW_MS,
    RealtimeQuoteEvidence,
)
from .option_portal_repository import (
    persist_realtime_quote_evidence_cursor,
)
from .option_source_flow import OptionSourceFlowIdentity
from .advanced_options_window_snapshot import snapshot_then_write, window_input_snapshot_enabled  # G102 R93
from .advanced_options_underlying_degrade import (  # G102 R106 degrade
    OPTION_UNDERLYING_UNAVAILABLE,
    RULE_MARKS,
    RULE_ROLLING_HEADS,
    degrade_within_cap,
    degraded_names,
    underlying_degrade_mode,
)
from .advanced_options_member_set_aside import RULE_NOT_ALIGNED, not_aligned_names  # P1-1 (Nov 28)


ADVANCED_NBBO_MARK_PLAN_VERSION = "advanced-options-nbbo-mark-plan-v1"
ADVANCED_NBBO_MAXIMUM_AGE_SECONDS = 1
# R34 (Nov 10): this host's clock ran 0.4-0.6 s behind the exchange (the Windows Time service was stopped), so most
# quotes were received "before" their own event time and every contract was left unmarked as NONCAUSAL from about
# 18:40; O1 then built no package. A quote whose event time is at most this far past its receive time is taken as
# received at its event time; a larger difference is still noncausal.
ADVANCED_NBBO_CLOCK_SKEW_TOLERANCE_SECONDS = 2
_RETRYABLE_POSTGRES_SQLSTATES = frozenset({"40001", "40P01"})
# A contract left out for these has a good quote that is not fresh enough to value
# at this moment. That is a quiet contract, so it costs that contract its mark and
# does not count toward the share that says the data is broken.
_QUIET_MARK_REASONS = frozenset({
    "OPTION_NBBO_STALE_OR_NONCAUSAL",
    "OPTION_SPOT_SKEW_EXCEEDED",
    "UNDERLYING_SNAPSHOT_STALE_OR_NONCAUSAL",
})
# V3-1.5 (Nov 15): where the window's marks take their quotes (V3_1 design Step 5 note, option (b)).
#   OFF (default, unset): today's read of rt.quote_current, aged against the receive time.
#   RECORD: today's marks are published; the journal read is computed too and the differences are logged
#           (MARKS_AT_CUTOFF_RECORD), with no change to anything stored.
#   JOURNAL: the marks come from the quote set as of the barrier offset (advanced_options_cutoff_quotes), aged in
#            market time (cutoff minus the quote's event time). A missing journal keeps today's read with
#            MARKS_JOURNAL_UNAVAILABLE.
MARKS_AT_CUTOFF_SETTING = "REALTIME_V3_MARKS_AT_CUTOFF"
_CUTOFF_QUOTE_COLUMNS = frozenset(CUTOFF_QUOTE_COLUMNS)


class MarksAtCutoffMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    JOURNAL = "JOURNAL"


def marks_at_cutoff_mode(environ=None) -> MarksAtCutoffMode:
    raw = (os.environ if environ is None else environ).get(MARKS_AT_CUTOFF_SETTING)
    value = (raw or "").strip().upper() or MarksAtCutoffMode.OFF.value
    try:
        return MarksAtCutoffMode(value)
    except ValueError:
        raise ValueError(
            f"{MARKS_AT_CUTOFF_SETTING} must be OFF, RECORD or JOURNAL, not {raw!r}"
        ) from None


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


class AdvancedOptionsMarkStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True, slots=True)
class AdvancedOptionsMarkEvidence:
    instrument_id: int
    contract_ticker: str
    status: AdvancedOptionsMarkStatus
    evidence_sha256: str
    reason_codes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        ticker = self.contract_ticker.strip().upper()
        reasons = tuple(sorted({
            value.strip().upper()
            for value in self.reason_codes
            if value.strip()
        }))
        if (
            type(self.instrument_id) is not int
            or self.instrument_id <= 0
            or not ticker
            or (
                self.status is AdvancedOptionsMarkStatus.READY
                and reasons
            )
            or (
                self.status is AdvancedOptionsMarkStatus.BLOCKED
                and not reasons
            )
        ):
            raise ValueError("Advanced Options mark evidence is invalid")
        object.__setattr__(self, "contract_ticker", ticker)
        object.__setattr__(
            self,
            "evidence_sha256",
            _sha256(self.evidence_sha256, "evidence_sha256"),
        )
        object.__setattr__(self, "reason_codes", reasons)


@dataclass(frozen=True, slots=True)
class AdvancedOptionsMarkProducerPlan:
    plan_id: UUID
    plan_sha256: str
    enrollment: AdvancedOptionsEnrollmentPlan
    reference_state: AdvancedOptionsReferenceState
    rolling_state: AdvancedOptionsRollingState
    source_flow: OptionSourceFlowIdentity
    cutoff: datetime
    producer_build_id: str
    producer_build_sha256: str
    valuation_policy: ValuationPolicy
    maximum_source_age_seconds: int = ADVANCED_NBBO_MAXIMUM_AGE_SECONDS
    maximum_package_quote_skew_ms: int = MAX_PACKAGE_QUOTE_SKEW_MS
    expected_marks_sha256: str | None = None
    provider_calls_authorized: bool = False
    runtime_actions_authorized: bool = False
    market_state_committed_offset: int | None = None

    @property
    def control_plane(self):
        return self.enrollment.control_plane

    @property
    def frozen(self) -> bool:
        return self.expected_marks_sha256 is not None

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
class AdvancedOptionsMarkPreflight:
    status: AdvancedOptionsMarkStatus
    plan_id: UUID
    preflight_sha256: str
    marks_sha256: str
    marks: tuple[RealtimeQuoteEvidence, ...]
    evidence: tuple[AdvancedOptionsMarkEvidence, ...]
    # G102 R104 / R106 (Nov 21): the contracts left unmarked (not quiet) per underlying, for the window's log lines only.
    # Never compared, never hashed (`preflight_sha256` is built from the fields above); None when not built.
    excluded_by_underlying: ExcludedByUnderlying | None = field(default=None, compare=False, repr=False)
    # G102 R106 degrade (REALTIME_V3_UNDERLYING_DEGRADE=ON only): the names this check gave no mark, each
    # (underlyer, contracts unmarked for a non-quiet reason, contracts, ((reason, contracts), ...), rule). For the
    # window's log line; never compared, never hashed (the evidence rows above carry it). () otherwise.
    degraded_underlyings: tuple = field(default=(), compare=False, repr=False)

    @property
    def reason_codes(self) -> tuple[str, ...]:
        """What blocks the window. A ready result's rows name only what it left out."""
        if self.status is AdvancedOptionsMarkStatus.READY:
            return ()
        return tuple(sorted({
            reason
            for row in self.evidence
            for reason in row.reason_codes
        }))


class AdvancedOptionsMarkPreflightBlocked(ValueError):
    def __init__(self, result: AdvancedOptionsMarkPreflight) -> None:
        self.result = result
        super().__init__(
            "Advanced Options mark preflight is blocked: "
            + ",".join(result.reason_codes)
        )


def _plan_identity(
    *,
    enrollment: AdvancedOptionsEnrollmentPlan,
    reference_state: AdvancedOptionsReferenceState,
    rolling_state: AdvancedOptionsRollingState,
    source_flow: OptionSourceFlowIdentity,
    cutoff: datetime,
    producer_build_id: str,
    producer_build_sha256: str,
    valuation_policy: ValuationPolicy,
    maximum_source_age_seconds: int,
    maximum_package_quote_skew_ms: int,
    expected_marks_sha256: str | None,
    market_state_committed_offset: int | None = None,
) -> dict[str, object]:
    control = enrollment.control_plane
    return {
        "contract": ADVANCED_NBBO_MARK_PLAN_VERSION,
        "enrollment_sha256": enrollment.enrollment_sha256,
        "cohort_id": control.cohort_id,
        "cohort_sha256": control.cohort_sha256,
        "profile_id": control.profile_id,
        "profile_sha256": control.profile_sha256,
        "manifest_id": control.manifest_id,
        "manifest_sha256": control.manifest_sha256,
        "slot_set_version": control.slot_set.version,
        "slot_set_sha256": control.slot_set_sha256,
        "slot_member_sha256": control.slot_set.member_sha256,
        "reference_state_id": reference_state.state_id,
        "reference_state_sha256": reference_state.state_sha256,
        "reference_generation": reference_state.reference_generation,
        "rolling_state_id": rolling_state.state_id,
        "rolling_state_sha256": rolling_state.state_sha256,
        "rolling_owner_epoch": rolling_state.owner_epoch,
        "rolling_committed_offset": rolling_state.committed_offset,
        "market_state_checkpoint_sha256": (
            rolling_state.market_state_checkpoint_sha256
        ),
        "source_flow_id": source_flow.source_flow_id,
        "source_flow_sha256": source_flow.source_flow_sha256,
        "journal_generation": source_flow.journal_generation,
        "stream_session_ids": source_flow.stream_session_ids,
        "cutoff": cutoff,
        "producer_build_id": producer_build_id,
        "producer_build_sha256": producer_build_sha256,
        "valuation_policy_version": valuation_policy.policy_version,
        "valuation_policy_sha256": valuation_policy.policy_sha256,
        "maximum_source_age_seconds": maximum_source_age_seconds,
        "maximum_package_quote_skew_ms": maximum_package_quote_skew_ms,
        "expected_marks_sha256": expected_marks_sha256,
        "provider_calls_authorized": False,
        "runtime_actions_authorized": False,
        **(
            {}
            if market_state_committed_offset is None
            else {
                "market_state_committed_offset": (
                    market_state_committed_offset
                ),
            }
        ),
    }


def _validate_plan(
    plan: AdvancedOptionsMarkProducerPlan,
) -> dict[str, object]:
    if not isinstance(plan, AdvancedOptionsMarkProducerPlan):
        raise TypeError("Advanced Options mark producer plan is invalid")
    advanced_options_enrollment_plan_payload(plan.enrollment)
    control = plan.control_plane
    cutoff = _utc(plan.cutoff, "cutoff")
    binding = plan.rolling_state.producer_binding
    if (
        plan.reference_state.session_date != control.session_date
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
        raise ValueError("Advanced Options mark generation scope changed")
    if (
        plan.source_flow.journal_generation
        != control.source_flow.journal_generation
        or plan.source_flow.stream_session_ids
        != control.source_flow.stream_session_ids
        or plan.source_flow.condition_semantics_sha256
        != control.pins.condition_semantics_sha256
    ):
        raise ValueError("Advanced Options mark source-flow scope changed")
    policy = plan.valuation_policy
    if (
        policy.policy_sha256 != control.pins.valuation_policy_sha256
        or policy.primary_model_mark_source
        is not MarkSource.ADVANCED_NBBO_MIDPOINT
        or policy.maximum_source_age_seconds
        != ADVANCED_NBBO_MAXIMUM_AGE_SECONDS
        or MarkSource.ADVANCED_NBBO_MIDPOINT
        not in policy.allowed_entry_mark_sources
        or MarkSource.ADVANCED_NBBO_MIDPOINT
        not in policy.allowed_exit_mark_sources
    ):
        raise ValueError("Advanced Options mark valuation policy changed")
    if (
        not plan.producer_build_id.strip()
        or type(plan.maximum_source_age_seconds) is not int
        or plan.maximum_source_age_seconds
        != ADVANCED_NBBO_MAXIMUM_AGE_SECONDS
        or type(plan.maximum_package_quote_skew_ms) is not int
        or plan.maximum_package_quote_skew_ms
        != MAX_PACKAGE_QUOTE_SKEW_MS
        or not binding.known_at <= cutoff < binding.valid_until
        or not plan.reference_state.known_at
        <= cutoff
        < plan.reference_state.valid_until
        or plan.provider_calls_authorized
        or plan.runtime_actions_authorized
        or (
            plan.market_state_committed_offset is not None
            and (
                type(plan.market_state_committed_offset) is not int
                or plan.market_state_committed_offset < 0
            )
        )
    ):
        raise ValueError("Advanced Options mark clocks, bounds or authority changed")
    build_sha256 = _sha256(
        plan.producer_build_sha256,
        "producer_build_sha256",
    )
    expected = (
        None
        if plan.expected_marks_sha256 is None
        else _sha256(plan.expected_marks_sha256, "expected_marks_sha256")
    )
    identity = _plan_identity(
        enrollment=plan.enrollment,
        reference_state=plan.reference_state,
        rolling_state=plan.rolling_state,
        source_flow=plan.source_flow,
        cutoff=cutoff,
        producer_build_id=plan.producer_build_id.strip(),
        producer_build_sha256=build_sha256,
        valuation_policy=policy,
        maximum_source_age_seconds=plan.maximum_source_age_seconds,
        maximum_package_quote_skew_ms=(
            plan.maximum_package_quote_skew_ms
        ),
        expected_marks_sha256=expected,
        market_state_committed_offset=plan.market_state_committed_offset,
    )
    digest = canonical_sha256(identity)
    identifier = uuid5(
        NAMESPACE_URL,
        f"stockscreener:advanced-options-nbbo-mark-plan:{digest}",
    )
    if plan.plan_sha256 != digest or plan.plan_id != identifier:
        raise ValueError("Advanced Options mark producer plan identity changed")
    return identity


def build_advanced_options_mark_producer_plan(
    *,
    enrollment: AdvancedOptionsEnrollmentPlan,
    reference_state: AdvancedOptionsReferenceState,
    rolling_state: AdvancedOptionsRollingState,
    source_flow: OptionSourceFlowIdentity,
    cutoff: datetime,
    producer_build_id: str,
    producer_build_sha256: str,
    valuation_policy: ValuationPolicy,
    expected_marks_sha256: str | None = None,
    market_state_committed_offset: int | None = None,
) -> AdvancedOptionsMarkProducerPlan:
    normalized_cutoff = _utc(cutoff, "cutoff")
    identity = _plan_identity(
        enrollment=enrollment,
        reference_state=reference_state,
        rolling_state=rolling_state,
        source_flow=source_flow,
        cutoff=normalized_cutoff,
        producer_build_id=producer_build_id.strip(),
        producer_build_sha256=producer_build_sha256,
        valuation_policy=valuation_policy,
        maximum_source_age_seconds=ADVANCED_NBBO_MAXIMUM_AGE_SECONDS,
        maximum_package_quote_skew_ms=MAX_PACKAGE_QUOTE_SKEW_MS,
        expected_marks_sha256=expected_marks_sha256,
        market_state_committed_offset=market_state_committed_offset,
    )
    digest = canonical_sha256(identity)
    plan = AdvancedOptionsMarkProducerPlan(
        plan_id=uuid5(
            NAMESPACE_URL,
            f"stockscreener:advanced-options-nbbo-mark-plan:{digest}",
        ),
        plan_sha256=digest,
        enrollment=enrollment,
        reference_state=reference_state,
        rolling_state=rolling_state,
        source_flow=source_flow,
        cutoff=normalized_cutoff,
        producer_build_id=producer_build_id.strip(),
        producer_build_sha256=producer_build_sha256,
        valuation_policy=valuation_policy,
        expected_marks_sha256=expected_marks_sha256,
        market_state_committed_offset=market_state_committed_offset,
    )
    _validate_plan(plan)
    return plan


def advanced_options_mark_producer_plan_payload(
    plan: AdvancedOptionsMarkProducerPlan,
) -> dict[str, object]:
    return {
        "mode": "PLAN",
        "plan_id": str(plan.plan_id),
        "plan_sha256": plan.plan_sha256,
        "identity": _validate_plan(plan),
        "effect_counts": plan.zero_effect_counts,
    }


def freeze_advanced_options_mark_producer_plan(
    plan: AdvancedOptionsMarkProducerPlan,
    preflight: AdvancedOptionsMarkPreflight,
) -> AdvancedOptionsMarkProducerPlan:
    _validate_plan(plan)
    if plan.frozen or preflight.plan_id != plan.plan_id:
        raise ValueError("Advanced Options mark preflight does not match PLAN")
    return build_advanced_options_mark_producer_plan(
        enrollment=plan.enrollment,
        reference_state=plan.reference_state,
        rolling_state=plan.rolling_state,
        source_flow=plan.source_flow,
        cutoff=plan.cutoff,
        producer_build_id=plan.producer_build_id,
        producer_build_sha256=plan.producer_build_sha256,
        valuation_policy=plan.valuation_policy,
        expected_marks_sha256=preflight.marks_sha256,
        market_state_committed_offset=plan.market_state_committed_offset,
    )


def _blocked(
    row,
    *reasons: str,
) -> AdvancedOptionsMarkEvidence:
    return AdvancedOptionsMarkEvidence(
        instrument_id=int(row["instrument_id"]),
        contract_ticker=str(row["contract_ticker"]),
        status=AdvancedOptionsMarkStatus.BLOCKED,
        evidence_sha256=canonical_sha256(tuple(row.values())),
        reason_codes=tuple(reasons),
    )


def _with_cutoff_quote(row, quote: Mapping[str, object] | None) -> dict:
    """The slot row with its quote columns taken from the journal's cutoff read (None: no quote at the barrier).
    Key order is the query's, so a blocked row's evidence hash is computed the same way as today."""
    return {
        key: (
            (None if quote is None else quote[key])
            if key in _CUTOFF_QUOTE_COLUMNS
            else value
        )
        for key, value in row.items()
    }


def assemble_advanced_options_marks_cursor(
    cursor,
    plan: AdvancedOptionsMarkProducerPlan,
    *,
    cutoff_quotes: Mapping[int, Mapping[str, object]] | None = None,
    observed_quotes: dict[int, dict[str, object]] | None = None,
) -> AdvancedOptionsMarkPreflight:
    """`cutoff_quotes` (V3-1.5 JOURNAL, and the RECORD comparison): the quote heads as of the barrier offset from
    the journal, keyed by instrument id, in the `rt.quote_current` row shape; they replace the joined quote columns,
    and the quote's age is measured in market time (cutoff minus its event time) instead of against its receive
    time. None keeps today's read. `observed_quotes`, when given, receives each contract's quote facts used here
    (source offset, event and receive time) for the RECORD comparison."""
    _validate_plan(plan)
    control = plan.control_plane
    cursor.execute(
        "SELECT member.instrument_id,member.catalog_version_id,"
        "contract.contract_id,contract.contract_ticker,"
        "contract.underlying_security_id::text,version.expiration,"
        "quote.source_session,quote.source_sequence,quote.event_time_raw,"
        "quote.event_time_unit,quote.event_at,quote.received_at,"
        "quote.bid,quote.ask,quote.bid_size,quote.ask_size,"
        "quote.bid_exchange,quote.ask_exchange,quote.quality,"
        "quote.reason_codes,quote.session_id::text,"
        "quote.journal_generation::text,quote.shard_id,"
        "quote.source_offset,quote.payload_sha256 "
        "FROM rt.slot_set_current AS current "
        "JOIN rt.slot_set_members AS member "
        "ON member.cohort_id=current.cohort_id "
        "AND member.version=current.version AND member.channel='Q' "
        "JOIN rt.instruments AS instrument "
        "ON instrument.instrument_id=member.instrument_id "
        "JOIN ref.option_contracts AS contract "
        "ON contract.contract_id=instrument.contract_id "
        "JOIN ref.option_contract_versions AS version "
        "ON version.version_id=member.catalog_version_id "
        "AND version.contract_id=contract.contract_id "
        "LEFT JOIN rt.quote_current AS quote "
        "ON quote.provider='massive' "
        "AND quote.instrument_id=member.instrument_id "
        "WHERE current.cohort_id=%s "
        "ORDER BY contract.contract_ticker",
        (str(control.cohort_id),),
    )
    rows = tuple(cursor.fetchall())
    selected = plan.enrollment.activity_selection.contracts
    expected = tuple(
        (
            row.instrument_id,
            row.catalog_version_id,
            row.contract_id,
            row.contract_ticker,
        )
        for row in selected
    )
    actual = tuple(
        (
            int(row["instrument_id"]),
            int(row["catalog_version_id"]),
            int(row["contract_id"]),
            str(row["contract_ticker"]),
        )
        for row in rows
    )
    if actual != expected:
        raise ValueError("Advanced Options mark active slot identity changed")
    journal_read = cutoff_quotes is not None
    if journal_read:
        rows = tuple(
            _with_cutoff_quote(row, cutoff_quotes.get(int(row["instrument_id"])))
            for row in rows
        )
    if observed_quotes is not None:
        for row in rows:
            observed_quotes[int(row["instrument_id"])] = {
                "source_offset": row["source_offset"],
                "event_at": row["event_at"],
                "received_at": row["received_at"],
            }
    tick_by_ticker = {
        row.ticker: row for row in plan.rolling_state.underlying_ticks
    }
    evidence_rows = []
    marks = []
    sessions = set(plan.source_flow.stream_session_ids)
    underlyer_by_id = {item.instrument_id: item.underlyer for item in selected}
    # Option heads hold normalized offsets, and the rolling state's own offset is
    # the raw offset of the flow checkpoint.
    head_offset_limit = (
        plan.rolling_state.committed_offset
        if plan.market_state_committed_offset is None
        else plan.market_state_committed_offset
    )
    for row in rows:
        reasons = []
        ticker = underlyer_by_id[int(row["instrument_id"])]
        tick = tick_by_ticker.get(ticker)
        if row["journal_generation"] is None:
            reasons.append("OPTION_NBBO_ABSENT")
        elif (
            str(row["journal_generation"])
            != str(plan.source_flow.journal_generation)
        ):
            reasons.append("OPTION_NBBO_GENERATION_MISMATCH")
        elif UUID(str(row["session_id"])) not in sessions:
            reasons.append("OPTION_NBBO_SOURCE_SESSION_MISMATCH")
        elif row["source_session"] != control.session_date:
            reasons.append("OPTION_NBBO_SOURCE_DATE_MISMATCH")
        elif int(row["source_offset"]) > head_offset_limit:
            reasons.append("OPTION_NBBO_AHEAD_OF_ROLLING_CHECKPOINT")
        received_at = row["received_at"]
        if (
            row["event_at"] is not None
            and received_at is not None
            and row["event_at"] > received_at
            and (row["event_at"] - received_at).total_seconds()
            <= ADVANCED_NBBO_CLOCK_SKEW_TOLERANCE_SECONDS
        ):
            received_at = row["event_at"]
        # A quote from at or before the cutoff can arrive just after it, so the
        # event time decides whether it belongs to this window.
        if journal_read:
            # V3-1.5: the journal read is bounded by the barrier offset, so the
            # receive clock plays no part; the age is market time. A quote stamped
            # past its receive time by any skew counts as received at its event
            # time (the mark's observed time may not precede its market time).
            if (
                row["event_at"] is not None
                and received_at is not None
                and row["event_at"] > received_at
            ):
                received_at = row["event_at"]
            if row["event_at"] is not None and (
                row["event_at"] > plan.cutoff
                or (
                    plan.cutoff - row["event_at"]
                ).total_seconds() > plan.maximum_source_age_seconds
            ):
                reasons.append("OPTION_NBBO_STALE_OR_NONCAUSAL")
        elif row["event_at"] is not None and (
            row["event_at"] > received_at
            or row["event_at"] > plan.cutoff
            or (
                plan.cutoff - received_at
            ).total_seconds() > plan.maximum_source_age_seconds
        ):
            reasons.append("OPTION_NBBO_STALE_OR_NONCAUSAL")
        if row["quality"] == "CROSSED":
            reasons.append("OPTION_NBBO_CROSSED_OR_NONPOSITIVE")
        elif (
            row["quality"] != "GOOD"
            or tuple(row["reason_codes"] or ())
            or row["bid"] is None
            or row["ask"] is None
            or row["bid_size"] is None
            or row["ask_size"] is None
            or row["bid_exchange"] is None
            or row["ask_exchange"] is None
        ):
            reasons.append("OPTION_NBBO_ONE_SIDED_OR_INVALID")
        elif (
            row["bid"] <= 0
            or row["ask"] <= 0
            or row["ask"] < row["bid"]
            or int(row["bid_size"]) <= 0
            or int(row["ask_size"]) <= 0
        ):
            reasons.append("OPTION_NBBO_CROSSED_OR_NONPOSITIVE")
        from .advanced_options_underlying_snapshot import (
            UnderlyingSnapshotTick,
        )

        if isinstance(tick, UnderlyingSnapshotTick):
            if row["event_at"] is not None:
                try:
                    tick.require_usable(
                        plan.cutoff,
                        row["event_at"],
                    )
                except ValueError:
                    reasons.append(
                        "UNDERLYING_SNAPSHOT_STALE_OR_NONCAUSAL"
                    )
        elif (
            tick is None
            or tick.availability is not RollingAvailability.READY
            or tick.quote is None
            or tick.trade is None
        ):
            reasons.append("UNDERLYING_SPOT_EVIDENCE_UNAVAILABLE")
        elif row["event_at"] is not None:
            spot_time = max(tick.quote.event_at, tick.trade.event_at)
            if (
                abs((row["event_at"] - spot_time).total_seconds())
                > plan.valuation_policy.maximum_option_spot_skew_seconds
            ):
                reasons.append("OPTION_SPOT_SKEW_EXCEEDED")
        if reasons:
            evidence_rows.append(_blocked(row, *reasons))
            continue
        midpoint = (row["bid"] + row["ask"]) / Decimal(2)
        mark_identity = {
            "contract": ADVANCED_NBBO_MARK_PLAN_VERSION,
            "cohort_id": control.cohort_id,
            "instrument_id": int(row["instrument_id"]),
            "contract_id": int(row["contract_id"]),
            "catalog_version_id": int(row["catalog_version_id"]),
            "journal_generation": plan.source_flow.journal_generation,
            "stream_session_id": UUID(str(row["session_id"])),
            "source_offset": int(row["source_offset"]),
        }
        mark_sha256 = canonical_sha256({
            **mark_identity,
            "contract_ticker": str(row["contract_ticker"]),
            "source_session": row["source_session"],
            "source_sequence": row["source_sequence"],
            "event_time_raw": row["event_time_raw"],
            "event_time_unit": row["event_time_unit"],
            "market_time": row["event_at"],
            "observed_time": received_at,
            "bid": row["bid"],
            "ask": row["ask"],
            "midpoint": midpoint,
            "bid_size": int(row["bid_size"]),
            "ask_size": int(row["ask_size"]),
            "bid_exchange": int(row["bid_exchange"]),
            "ask_exchange": int(row["ask_exchange"]),
            "quote_payload_sha256": str(row["payload_sha256"]).strip(),
            "source_flow_sha256": plan.source_flow.source_flow_sha256,
            "market_state_checkpoint_sha256": (
                plan.rolling_state.market_state_checkpoint_sha256
            ),
            "rolling_state_id": plan.rolling_state.state_id,
            "rolling_state_sha256": plan.rolling_state.state_sha256,
            "reference_state_id": plan.reference_state.state_id,
            "reference_state_sha256": plan.reference_state.state_sha256,
            "producer_plan_sha256": plan.producer_build_sha256,
            "producer_build_id": plan.producer_build_id,
            "producer_build_sha256": plan.producer_build_sha256,
            "cutoff": plan.cutoff,
        })
        mark = RealtimeQuoteEvidence(
            evidence_id=uuid5(
                NAMESPACE_URL,
                "stockscreener:advanced-options-nbbo-mark:"
                f"{canonical_sha256(mark_identity)}",
            ),
            instrument_id=int(row["instrument_id"]),
            contract_id=int(row["contract_id"]),
            catalog_version_id=int(row["catalog_version_id"]),
            journal_generation=plan.source_flow.journal_generation,
            stream_session_id=UUID(str(row["session_id"])),
            source_offset=int(row["source_offset"]),
            market_time=row["event_at"],
            observed_time=received_at,
            bid=row["bid"],
            ask=row["ask"],
            midpoint=midpoint,
            payload_sha256=mark_sha256,
            bid_size=int(row["bid_size"]),
            ask_size=int(row["ask_size"]),
            bid_exchange=int(row["bid_exchange"]),
            ask_exchange=int(row["ask_exchange"]),
            quote_payload_sha256=str(row["payload_sha256"]).strip(),
            source_flow_id=plan.source_flow.source_flow_id,
            source_flow_sha256=plan.source_flow.source_flow_sha256,
            market_state_checkpoint_sha256=(
                plan.rolling_state.market_state_checkpoint_sha256
            ),
            rolling_state_id=plan.rolling_state.state_id,
            rolling_state_sha256=plan.rolling_state.state_sha256,
            reference_state_id=plan.reference_state.state_id,
            reference_state_sha256=plan.reference_state.state_sha256,
            producer_plan_sha256=plan.producer_build_sha256,
        )
        marks.append(mark)
        evidence_rows.append(AdvancedOptionsMarkEvidence(
            instrument_id=mark.instrument_id,
            contract_ticker=str(row["contract_ticker"]),
            status=AdvancedOptionsMarkStatus.READY,
            evidence_sha256=mark.payload_sha256,
        ))
    # A contract without a mark is left out for this window. Quote skew belongs to
    # the legs of one package and is checked when that package is marked, never
    # across the whole contract set.
    totals: dict[str, int] = {}
    broken: dict[str, int] = {}
    broken_reasons: dict[str, dict[str, int]] = {}  # G102 R104 / R106: the log lines' per-name reasons only
    for row in evidence_rows:
        underlyer = underlyer_by_id[row.instrument_id]
        totals[underlyer] = totals.get(underlyer, 0) + 1
        if set(row.reason_codes) - _QUIET_MARK_REASONS:
            broken[underlyer] = broken.get(underlyer, 0) + 1
            named = broken_reasons.setdefault(underlyer, {})
            for reason in set(row.reason_codes):
                named[reason] = named.get(reason, 0) + 1
    over_limit = {
        underlyer
        for underlyer, count in broken.items()
        if excluded_contract_share_exceeded(count, totals[underlyer])
    }
    # G102 R106 degrade (REALTIME_V3_UNDERLYING_DEGRADE; read only when a name is above the limit or the rolling state
    # set one aside, so any other window is the same in every mode). ON: those names, within the cap and not every
    # name, get no mark (OPTION_UNDERLYING_UNAVAILABLE on each of their contracts) and the others keep theirs.
    # Otherwise (OFF, RECORD, above the cap): today's block below.
    rolling_degraded = set(degraded_names(plan.rolling_state)) & set(totals)
    degraded: set = set()
    if (over_limit or rolling_degraded) and underlying_degrade_mode() == "ON":
        candidates = over_limit | rolling_degraded
        if degrade_within_cap(len(candidates), len(totals)):
            degraded = candidates
    # P1-1 (Nov 28): the names the rolling check set aside as not aligned (REALTIME_V3_WINDOW_SET_ASIDE=ON on the
    # window; no state of today has one) get no mark whatever R106's switch says: their tick carries their price's
    # own clock. R106's names above the limit keep R106's rule (with R106 OFF they block as today).
    not_aligned_aside = set(not_aligned_names(plan.rolling_state)) & set(totals)
    if not_aligned_aside - degraded:
        degraded = degraded | not_aligned_aside
    degraded_outcomes = ()
    if degraded:
        marks = [
            mark for mark in marks
            if underlyer_by_id[mark.instrument_id] not in degraded
        ]
        evidence_rows = [
            replace(
                row,
                status=AdvancedOptionsMarkStatus.BLOCKED,
                reason_codes=(
                    *row.reason_codes,
                    OPTION_UNDERLYING_UNAVAILABLE,
                    *(
                        (OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT,)
                        if row.reason_codes
                        and underlyer_by_id[row.instrument_id] in over_limit
                        else ()
                    ),
                ),
            )
            if underlyer_by_id[row.instrument_id] in degraded
            else row
            for row in evidence_rows
        ]
        degraded_outcomes = tuple(sorted(
            (
                str(underlyer),
                broken.get(underlyer, 0),
                totals[underlyer],
                tuple(sorted(broken_reasons.get(underlyer, {}).items())),
                RULE_NOT_ALIGNED
                if underlyer in not_aligned_aside
                else RULE_ROLLING_HEADS
                if underlyer in rolling_degraded
                else RULE_MARKS,
            )
            for underlyer in degraded
        ))
        # R106 ON within its cap: every name above the limit is in `degraded` (as before, nothing is left). P1-1 alone:
        # a name above the limit that this rule did not set aside still blocks as today.
        over_limit = over_limit - degraded
    if over_limit:
        marks = []
        evidence_rows = [
            replace(
                row,
                reason_codes=(
                    *row.reason_codes,
                    OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT,
                ),
            )
            if row.reason_codes
            and underlyer_by_id[row.instrument_id] in over_limit
            else row
            for row in evidence_rows
        ]
    marks_sha256 = canonical_sha256(tuple(
        (
            row.evidence_id,
            row.payload_sha256,
            row.instrument_id,
            row.catalog_version_id,
        )
        for row in marks
    ))
    status = (
        AdvancedOptionsMarkStatus.BLOCKED
        if over_limit
        else AdvancedOptionsMarkStatus.READY
    )
    result_identity = {
        "plan_id": plan.plan_id,
        "status": status,
        "marks_sha256": marks_sha256,
        "marks": tuple(marks),
        "evidence": tuple(evidence_rows),
    }
    result = AdvancedOptionsMarkPreflight(
        status=status,
        plan_id=plan.plan_id,
        preflight_sha256=canonical_sha256(result_identity),
        marks_sha256=marks_sha256,
        marks=tuple(marks),
        evidence=tuple(evidence_rows),
        excluded_by_underlying=ExcludedByUnderlying(
            names=tuple(sorted(
                (str(underlyer), count, totals[underlyer], tuple(sorted(broken_reasons[underlyer].items())))
                for underlyer, count in broken.items()
            )),
            over_limit=tuple(sorted(str(underlyer) for underlyer in over_limit)),
            ticks_judged=True,
            underlyings=len(totals),
        ),
        degraded_underlyings=degraded_outcomes,
    )
    if (
        plan.expected_marks_sha256 is not None
        and result.status is AdvancedOptionsMarkStatus.READY
        and plan.expected_marks_sha256 != marks_sha256
    ):
        raise ValueError("Advanced Options mark replay diverged from frozen PLAN")
    return result


class PostgresAdvancedOptionsMarkProducer:
    def __init__(
        self,
        provider: V2ConnectionProvider,
        plan: AdvancedOptionsMarkProducerPlan,
        *,
        maximum_attempts: int = 3,
        retry_initial_seconds: float = 0.05,
        wait: Callable[[float], None] = time.sleep,
        cutoff_quotes: Mapping[int, Mapping[str, object]] | None = None,
        record_observed: bool = False,
    ) -> None:
        if not isinstance(provider, V2ConnectionProvider):
            raise TypeError("Advanced Options mark provider is invalid")
        _validate_plan(plan)
        if (
            type(maximum_attempts) is not int
            or maximum_attempts < 1
            or retry_initial_seconds < 0
            or not callable(wait)
        ):
            raise ValueError("Advanced Options mark retry is invalid")
        self._provider = provider
        self._plan = plan
        self._maximum_attempts = maximum_attempts
        self._retry_initial_seconds = retry_initial_seconds
        self._wait = wait
        # V3-1.5 JOURNAL: the same cutoff quote set for preflight and produce, so the
        # frozen marks replay exactly whenever the window runs.
        self._cutoff_quotes = cutoff_quotes
        # RECORD: the quote facts each contract was judged on, for the comparison.
        self.observed_quotes: dict[int, dict[str, object]] | None = (
            {} if record_observed else None
        )

    def _assemble(self, unit) -> AdvancedOptionsMarkPreflight:
        with unit.connection.cursor(cursor_factory=RealDictCursor) as cursor:
            if self._cutoff_quotes is None and self.observed_quotes is None:
                return assemble_advanced_options_marks_cursor(cursor, self._plan)
            return assemble_advanced_options_marks_cursor(
                cursor,
                self._plan,
                cutoff_quotes=self._cutoff_quotes,
                observed_quotes=self.observed_quotes,
            )

    def preflight(self) -> AdvancedOptionsMarkPreflight:
        with self._provider.transaction(
            APP_ROLE,
            read_only=True,
            isolation_level="REPEATABLE READ",
        ) as unit:
            return self._assemble(unit)

    @staticmethod
    def _unblocked(result) -> AdvancedOptionsMarkPreflight:
        if result.status is AdvancedOptionsMarkStatus.BLOCKED:
            raise AdvancedOptionsMarkPreflightBlocked(result)
        return result

    def produce(self) -> tuple[RealtimeQuoteEvidence, ...]:
        if not self._plan.frozen:
            raise ValueError(
                "Advanced Options mark PLAN is not frozen by preflight"
            )
        # G102 R93: REALTIME_V3_WINDOW_INPUT_SNAPSHOT=ON assembles in a REPEATABLE READ READ ONLY snapshot and keeps
        # SERIALIZABLE for the write only; OFF (default) runs the loop below exactly as before.
        snapshot = window_input_snapshot_enabled()
        for attempt in range(1, self._maximum_attempts + 1):
            try:
                if snapshot:
                    return snapshot_then_write(
                        self._provider,
                        APP_ROLE,
                        lambda unit: self._unblocked(self._assemble(unit)),
                        lambda unit, result: tuple(
                            persist_realtime_quote_evidence_cursor(
                                unit.cursor,
                                mark,
                            )
                            for mark in result.marks
                        ),
                    )
                with self._provider.transaction(
                    APP_ROLE,
                    isolation_level="SERIALIZABLE",
                ) as unit:
                    result = self._assemble(unit)
                    if result.status is AdvancedOptionsMarkStatus.BLOCKED:
                        raise AdvancedOptionsMarkPreflightBlocked(result)
                    return tuple(
                        persist_realtime_quote_evidence_cursor(
                            unit.cursor,
                            mark,
                        )
                        for mark in result.marks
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
        raise AssertionError("unreachable mark producer retry state")


# V3-1.5 RECORD: how each contract's journal-read outcome differs from today's.
#   QUOTED_AFTER_BARRIER       today's head is past the barrier (the contract quoted between the cutoff and the
#                              window's run): expected, the reason for V3-1.5.
#   TODAY_HEAD_OUTSIDE_SESSION today had no head of this session (absent, older generation or session, e.g. after a
#                              late start) and the journal holds one: expected.
#   AGE_BASIS                  the same quote, judged fresh by one clock and stale by the other (receive time today,
#                              market time in the journal read): expected, measured.
#   HEAD_DIFFERS               a different quote at or before the barrier: NOT expected (fold or journal mismatch).
#   RULE_DIFFERS               the same quote with another outcome for any other reason: NOT expected.
MARKS_AT_CUTOFF_EXPECTED_CLASSES = frozenset({
    "QUOTED_AFTER_BARRIER",
    "TODAY_HEAD_OUTSIDE_SESSION",
    "AGE_BASIS",
})
_TODAY_HEAD_OUTSIDE_SESSION_REASONS = frozenset({
    "OPTION_NBBO_ABSENT",
    "OPTION_NBBO_GENERATION_MISMATCH",
    "OPTION_NBBO_SOURCE_SESSION_MISMATCH",
    "OPTION_NBBO_SOURCE_DATE_MISMATCH",
})
_AGE_REASONS = frozenset({
    "OPTION_NBBO_STALE_OR_NONCAUSAL",
    OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT,
})


def _stamp_or_none(value) -> str | None:
    return None if value is None else _utc(value, "quote time").isoformat()


def _cutoff_side(row: AdvancedOptionsMarkEvidence | None, quote: Mapping[str, object]) -> dict[str, object]:
    return {
        "status": None if row is None else row.status.value,
        "reasons": [] if row is None else list(row.reason_codes),
        "source_offset": quote.get("source_offset"),
        "event_at": _stamp_or_none(quote.get("event_at")),
    }


def classify_cutoff_mark_difference(
    today: AdvancedOptionsMarkEvidence | None,
    journal: AdvancedOptionsMarkEvidence | None,
    *,
    today_offset: int | None,
    journal_offset: int | None,
    barrier_offset: int,
) -> str | None:
    """None when both reads give the same outcome on the same quote; else the difference class."""
    if today_offset == journal_offset:
        if (
            today is not None
            and journal is not None
            and today.status is journal.status
            and today.reason_codes == journal.reason_codes
            and (
                today.status is not AdvancedOptionsMarkStatus.READY
                or today.evidence_sha256 == journal.evidence_sha256
            )
        ):
            return None
        changed = set(() if today is None else today.reason_codes) ^ set(
            () if journal is None else journal.reason_codes
        )
        if changed and changed <= _AGE_REASONS and "OPTION_NBBO_STALE_OR_NONCAUSAL" in changed:
            return "AGE_BASIS"
        return "RULE_DIFFERS"
    if today_offset is not None and int(today_offset) > barrier_offset:
        return "QUOTED_AFTER_BARRIER"
    if today_offset is None or (
        today is not None and set(today.reason_codes) & _TODAY_HEAD_OUTSIDE_SESSION_REASONS
    ):
        return "TODAY_HEAD_OUTSIDE_SESSION"
    return "HEAD_DIFFERS"


def compare_cutoff_marks(
    *,
    today: AdvancedOptionsMarkPreflight,
    journal: AdvancedOptionsMarkPreflight | None,
    today_quotes: Mapping[int, Mapping[str, object]],
    journal_quotes: Mapping[int, Mapping[str, object]],
    barrier_offset: int,
    cutoff: datetime,
    window_id: UUID | str | None = None,
    journal_status: str = "OK",
    journal_read_ms: float | None = None,
    maximum_listed: int = 250,
) -> dict[str, object]:
    """The RECORD document for one window (pure; the replay tool calls it too). `today_quotes` and `journal_quotes`
    are the quote facts each read judged (assemble's `observed_quotes`; for the journal, the cutoff quote rows)."""
    today_rows = {row.instrument_id: row for row in today.evidence}
    journal_rows = {} if journal is None else {row.instrument_id: row for row in journal.evidence}
    tickers = {
        row.instrument_id: row.contract_ticker
        for row in (*today.evidence, *(() if journal is None else journal.evidence))
    }
    classes: dict[str, int] = {}
    differences = []
    same = 0
    for instrument_id in sorted(set(today_rows) | set(journal_rows)):
        today_row = today_rows.get(instrument_id)
        journal_row = journal_rows.get(instrument_id)
        today_quote = today_quotes.get(instrument_id) or {}
        journal_quote = journal_quotes.get(instrument_id) or {}
        kind = classify_cutoff_mark_difference(
            today_row,
            journal_row,
            today_offset=today_quote.get("source_offset"),
            journal_offset=journal_quote.get("source_offset"),
            barrier_offset=barrier_offset,
        )
        if kind is None:
            same += 1
            continue
        classes[kind] = classes.get(kind, 0) + 1
        if len(differences) < maximum_listed:
            differences.append({
                "instrument_id": instrument_id,
                "contract_ticker": tickers.get(instrument_id),
                "class": kind,
                "today": _cutoff_side(today_row, today_quote),
                "journal": _cutoff_side(journal_row, journal_quote),
            })
    return {
        "contract": "marks-at-cutoff-record-v1",
        "window_id": None if window_id is None else str(window_id),
        "cutoff": _utc(cutoff, "cutoff").isoformat(),
        "barrier_offset": barrier_offset,
        "journal_status": journal_status,
        "journal_read_ms": journal_read_ms,
        "contracts": len(set(today_rows) | set(journal_rows)),
        "same": same,
        "differ": sum(classes.values()),
        "unexpected": sum(
            count for kind, count in classes.items()
            if kind not in MARKS_AT_CUTOFF_EXPECTED_CLASSES
        ),
        "classes": dict(sorted(classes.items())),
        "today": {"status": today.status.value, "marked": len(today.marks)},
        "journal": (
            None if journal is None
            else {"status": journal.status.value, "marked": len(journal.marks)}
        ),
        "differences": differences,
    }
