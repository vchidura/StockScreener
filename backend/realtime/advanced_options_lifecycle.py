"""Durable desired-state lifecycle for continuous Advanced Options sessions."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
import logging
import threading
from typing import Mapping, Protocol
from uuid import NAMESPACE_URL, UUID, uuid5

from psycopg2.extras import Json
from psycopg2 import Error as PsycopgError

from options.calendar import OptionExchangeCalendar

from .advanced_realtime_desired_state import (
    DesiredMemberKind,
    MemberPreparationStatus,
)
from .advanced_realtime_desired_state_repository import (
    load_current_desired_state_revision_cursor,
    load_desired_member_preparations_cursor,
    load_effective_desired_state_reconciliation_cursor,
    provider_excluded_members_cursor,
    reconcile_desired_state_revision_cursor,
    set_desired_member_preparation_cursor,
)
from .acquisition_ledger import (
    PriceBasis,
    ProviderRequestCompletion,
    ProviderRequestLane,
    ProviderRequestOutcome,
    ProviderRequestReservation,
    ProviderRequestState,
    RequestCompleteness,
    finish_provider_request_cursor,
    mark_stale_provider_requests_ambiguous_cursor,
)
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE, V2ConnectionProvider
# P1-1 (Nov 28, REALTIME_V3_OPEN_SET_ASIDE; OFF = nothing read, every statement as before): a name without usable
# contracts at open + N min is set aside for the day, short retries before that, dependent rows wake on completion.
from .advanced_options_member_set_aside import (
    open_own_failure_evidence,
    open_own_failure_tracking_enabled,
    open_set_aside_cursor,
    open_short_retry_at,
    wake_dependents_after_completion,
)
from .transient_retry import retry_transient
from .provider_budget import (
    ProviderBudgetExceeded,
    ProviderBudgetScope,
    reserve_coordinated_provider_request_cursor,
)


UTC = timezone.utc
_LOGGER = logging.getLogger(__name__)
# r207 small [1]: the preparation completion transaction is repeated on these SQLSTATEs (serialization failure,
# deadlock), at most this many attempts.
PREPARATION_COMPLETION_CONFLICT_ATTEMPTS = 3
_PREPARATION_CONFLICT_SQLSTATES = frozenset({"40001", "40P01"})


def _preparation_conflict(error: BaseException) -> bool:
    return str(getattr(error, "pgcode", "") or "") in _PREPARATION_CONFLICT_SQLSTATES


OPTIONS_PREPARATION_STAGES = (
    ("CATALOG_QUOTE", 10),
    ("REFERENCE_OI", 20),
    ("HISTORY", 30),
    ("CAPACITY_SHARDS", 40),
    ("SESSION_ACTIVATION", 50),
)
OPTIONS_REFRESH_INITIAL_BACKOFF_SECONDS = 30
OPTIONS_REFRESH_MAXIMUM_BACKOFF_SECONDS = 300
OPTIONS_REFRESH_OPEN_FLOOR_SECONDS = 90
_PROVIDER_FAILURE_CODE_LENGTH = 64


@dataclass(frozen=True, slots=True)
class AdvancedOptionsLifecycleStatus:
    revision_id: UUID
    session_date: date
    status: str
    current_stage: str
    option_underlyings: tuple[str, ...]
    desired_snapshot_sha256: str | None
    desired_cohort_id: UUID | None
    session_binding_id: UUID | None
    reason_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class AdvancedOptionsPreparationClaim:
    revision_id: UUID
    intent_id: UUID
    session_date: date
    ticker: str
    stage: str
    stage_order: int
    attempt: int
    owner_id: UUID
    owner_epoch: int
    lease_until: datetime
    watermark: dict[str, object]
    prior_evidence: dict[str, object]
    option_underlyings: tuple[str, ...]
    desired_snapshot_sha256: str | None
    desired_cohort_id: UUID | None
    source_equity_cohort_id: UUID


@dataclass(frozen=True, slots=True)
class AdvancedOptionsProviderRequestPlan:
    lane: ProviderRequestLane
    endpoint_class: str
    request_sha256: str
    reserved_response_bytes: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.lane, ProviderRequestLane)
            or not self.endpoint_class.strip()
            or len(self.request_sha256) != 64
            or any(
                character not in "0123456789abcdef"
                for character in self.request_sha256
            )
            or type(self.reserved_response_bytes) is not int
            or self.reserved_response_bytes <= 0
        ):
            raise ValueError("Options provider request plan is invalid")


@dataclass(frozen=True, slots=True)
class AdvancedOptionsStageProviderBudget:
    scope: ProviderBudgetScope
    requests: tuple[AdvancedOptionsProviderRequestPlan, ...]
    underlying_request_ceiling: int | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.scope, ProviderBudgetScope)
            or not self.requests
            or len(self.requests) > self.scope.request_ceiling
            or sum(
                row.reserved_response_bytes for row in self.requests
            )
            > self.scope.decoded_byte_ceiling
            or self.underlying_request_ceiling is not None
            and (
                type(self.underlying_request_ceiling) is not int
                or not len(self.requests)
                <= self.underlying_request_ceiling
                <= self.scope.request_ceiling
            )
        ):
            raise ValueError("Options stage provider budget is invalid")


@dataclass(frozen=True, slots=True)
class AdvancedOptionsProviderRequestResult:
    request_id: UUID
    response_bytes: int
    row_count: int
    pages_fetched: int = 1

    def __post_init__(self) -> None:
        if (
            not isinstance(self.request_id, UUID)
            or self.request_id.int == 0
            or any(
                type(value) is not int or value < 0
                for value in (
                    self.response_bytes,
                    self.row_count,
                    self.pages_fetched,
                )
            )
        ):
            raise ValueError("Options provider request result is invalid")


@dataclass(frozen=True, slots=True)
class AdvancedOptionsProviderRequestAttempt:
    """One real provider request made by an attempt that did not complete."""

    http_status: int | None
    response_bytes: int
    row_count: int = 0

    def __post_init__(self) -> None:
        if (
            self.http_status is not None
            and type(self.http_status) is not int
            or any(
                type(value) is not int or value < 0
                for value in (self.response_bytes, self.row_count)
            )
        ):
            raise ValueError("Options provider request attempt is invalid")

    @property
    def outcome(self) -> ProviderRequestOutcome:
        if self.http_status is None:
            return ProviderRequestOutcome.TIMEOUT
        if self.http_status == 429:
            return ProviderRequestOutcome.HTTP_429
        if self.http_status != 200:
            return ProviderRequestOutcome.HTTP_ERROR
        return ProviderRequestOutcome.INVALID


@dataclass(frozen=True, slots=True)
class AdvancedOptionsStageResult:
    watermark: dict[str, object]
    evidence: dict[str, object]
    provider_results: tuple[
        AdvancedOptionsProviderRequestResult, ...
    ] = ()
    session_binding_id: UUID | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.watermark, dict)
            or not self.watermark
            or not isinstance(self.evidence, dict)
            or not self.evidence
            or (
                self.session_binding_id is not None
                and (
                    not isinstance(self.session_binding_id, UUID)
                    or self.session_binding_id.int == 0
                )
            )
        ):
            raise ValueError("Options preparation stage result is invalid")


class AdvancedOptionsPreparationExecutor(Protocol):
    def provider_budget(
        self,
        claim: AdvancedOptionsPreparationClaim,
    ) -> AdvancedOptionsStageProviderBudget | None: ...

    def execute(
        self,
        claim: AdvancedOptionsPreparationClaim,
        *,
        provider_request_ids: tuple[UUID, ...],
    ) -> AdvancedOptionsStageResult: ...


class AdvancedOptionsPreparationRetryable(RuntimeError):
    def __init__(
        self,
        *args: object,
        retry_at: datetime | None = None,
    ) -> None:
        super().__init__(*args)
        self.retry_at = retry_at


class AdvancedOptionsPreparationProviderFailed(RuntimeError):
    """Reserved provider work failed; retried on the refresh schedule."""

    def __init__(self, reason: str) -> None:
        self.reason = reason.strip()
        if not self.reason:
            raise ValueError("Options provider failure reason is blank")
        super().__init__(self.reason)


class AdvancedOptionsPreparationRefreshRequired(RuntimeError):
    def __init__(
        self,
        reason_code: str,
        affected_underlyings: tuple[str, ...],
    ) -> None:
        reason = reason_code.strip().upper()
        underlyings = tuple(sorted({
            ticker.strip().upper()
            for ticker in affected_underlyings
            if ticker.strip()
        }))
        if not reason or not underlyings:
            raise ValueError(
                "Options preparation refresh request is invalid"
            )
        self.reason_code = reason
        self.affected_underlyings = underlyings
        super().__init__(
            f"{reason}: {','.join(underlyings)}"
        )


class AdvancedOptionsPreparationTerminal(ValueError):
    pass


class _PreparationClaimHeartbeat:
    def __init__(
        self,
        provider,
        claim,
        *,
        lease_seconds,
        clock,
    ):
        self._provider = provider
        self._claim = claim
        self._lease_seconds = lease_seconds
        self._clock = clock
        self._stop = threading.Event()
        self._lost = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name="advanced-options-preparation-lease",
            daemon=True,
        )

    @property
    def lost(self):
        return self._lost.is_set()

    def start(self):
        self._thread.start()

    def _run(self):
        interval = max(1.0, self._lease_seconds / 3)
        while not self._stop.wait(interval):
            try:
                with self._provider.transaction(APP_ROLE) as unit:
                    renewed = renew_advanced_options_preparation_cursor(
                        unit.cursor,
                        self._claim,
                        checked_at=self._clock(),
                        lease_seconds=self._lease_seconds,
                    )
            except PsycopgError:
                self._lost.set()
                return
            if renewed is None:
                self._lost.set()
                return
            self._claim = renewed

    def close(self):
        self._stop.set()
        self._thread.join(timeout=max(2.0, self._lease_seconds / 2))


def _utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _next_retry(checked_at: datetime, failure_streak: int = 0) -> datetime:
    return checked_at + timedelta(
        seconds=min(60, 2 ** min(max(failure_streak, 0), 6))
    )


def _upsert_session(
    cursor,
    *,
    revision_id: UUID,
    session_date: date,
    status: str,
    current_stage: str,
    option_underlyings: tuple[str, ...],
    checked_at: datetime,
    snapshot_sha256: str | None = None,
    cohort_id: UUID | None = None,
    session_binding_id: UUID | None = None,
    last_error: str | None = None,
    next_retry_at: datetime | None = None,
) -> None:
    retry_at = (
        _next_retry(checked_at)
        if next_retry_at is None
        else _utc(
            next_retry_at,
            "Options preparation session next_retry_at",
        )
    )
    cursor.execute(
        "INSERT INTO rt.advanced_options_preparation_sessions ("
        "revision_id,session_date,desired_snapshot_sha256,"
        "desired_cohort_id,status,current_stage,option_underlyings,"
        "next_retry_at,checked_at,activated_session_binding_id,last_error"
        ") VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
        "ON CONFLICT (revision_id) DO UPDATE SET "
        "desired_snapshot_sha256=EXCLUDED.desired_snapshot_sha256,"
        "desired_cohort_id=EXCLUDED.desired_cohort_id,"
        "status=EXCLUDED.status,current_stage=EXCLUDED.current_stage,"
        "option_underlyings=EXCLUDED.option_underlyings,"
        "next_retry_at=EXCLUDED.next_retry_at,"
        "checked_at=EXCLUDED.checked_at,"
        "activated_session_binding_id="
        "EXCLUDED.activated_session_binding_id,"
        "last_error=EXCLUDED.last_error,"
        "updated_at=clock_timestamp()",
        (
            str(revision_id),
            session_date,
            snapshot_sha256,
            None if cohort_id is None else str(cohort_id),
            status,
            current_stage,
            list(option_underlyings),
            retry_at,
            checked_at,
            (
                None
                if session_binding_id is None
                else str(session_binding_id)
            ),
            last_error,
        ),
    )


def _ensure_work(
    cursor,
    *,
    revision_id: UUID,
    option_underlyings: tuple[str, ...],
    checked_at: datetime,
) -> None:
    # G102 universe sizing (O-4, Nov 15): the underlying set may grow until the first stage completes (a name whose
    # Equity becomes READY during the morning joins). The single SESSION_ACTIVATION row keeps the ticker it was
    # created with (it only orders the work; activation reads the session's list), so growth never adds a second one.
    cursor.execute(
        "SELECT ticker FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND stage='SESSION_ACTIVATION'",
        (str(revision_id),),
    )
    existing_activation = cursor.fetchone()
    activation_ticker = (
        option_underlyings[0]
        if existing_activation is None
        else str(existing_activation[0])
    )
    for ticker in option_underlyings:
        cursor.execute(
            "SELECT intent_id::text "
            "FROM rt.realtime_desired_member_intents "
            "WHERE revision_id=%s AND ticker=%s "
            "AND member_kind='OPTION_UNDERLYING' AND enabled",
            (str(revision_id), ticker),
        )
        row = cursor.fetchone()
        if row is None:
            raise ValueError(
                f"Options desired intent is unavailable for {ticker}"
            )
        intent_id = UUID(str(row[0]))
        for stage, stage_order in OPTIONS_PREPARATION_STAGES:
            if stage == "SESSION_ACTIVATION" and ticker != activation_ticker:
                continue
            cursor.execute(
                "INSERT INTO rt.advanced_options_preparation_work ("
                "revision_id,intent_id,ticker,stage,stage_order,status,"
                "watermark,evidence,next_retry_at"
                ") VALUES (%s,%s,%s,%s,%s,'PENDING',%s,%s,%s) "
                "ON CONFLICT (revision_id,intent_id,stage) DO NOTHING",
                (
                    str(revision_id),
                    str(intent_id),
                    ticker,
                    stage,
                    stage_order,
                    Json({}),
                    Json({}),
                    checked_at,
                ),
            )


def claim_advanced_options_preparation_cursor(
    cursor,
    *,
    owner_id: UUID,
    checked_at: datetime,
    lease_seconds: int,
    stage: str | None = None,
    revision_id: UUID | None = None,
) -> AdvancedOptionsPreparationClaim | None:
    checked = _utc(checked_at, "Options preparation claim checked_at")
    if (
        not isinstance(owner_id, UUID)
        or owner_id.int == 0
        or not 10 <= lease_seconds <= 3600
        or (stage is None) != (revision_id is None)
    ):
        raise ValueError("Options preparation claim scope is invalid")
    lease_until = checked + timedelta(seconds=lease_seconds)
    # G106 OP5 (REALTIME_V3_OPTIONS_FAST_PREPARATION=ON only): the further rows of a fast batch are claimed within the
    # first row's stage and revision. Without the scope the statement and its parameters are as they were.
    scope_sql = (
        ""
        if stage is None
        else "AND work.stage=%s AND work.revision_id=%s "
    )
    scope_parameters = (
        ()
        if stage is None
        else (stage, str(revision_id))
    )
    cursor.execute(
        "WITH candidate AS ("
        "SELECT work.revision_id,work.intent_id,work.stage "
        "FROM rt.advanced_options_preparation_work AS work "
        "JOIN rt.advanced_options_preparation_sessions AS session "
        "USING(revision_id) "
        "WHERE work.next_retry_at<=%s "
        "AND session.expiration_state IS NULL "
        + scope_sql +
        "AND (work.status IN ('PENDING','RETRY') "
        "OR (work.status='RUNNING' AND work.lease_until<=%s)) "
        "AND (work.stage<>'SESSION_ACTIVATION' "
        "OR session.desired_snapshot_sha256 IS NOT NULL) "
        "AND NOT EXISTS ("
        "SELECT 1 FROM rt.advanced_options_preparation_work AS prior "
        "WHERE prior.revision_id=work.revision_id "
        "AND ("
        "(work.stage='SESSION_ACTIVATION' "
        "AND prior.stage_order<work.stage_order "
        # Review (Nov 15): only the session's own underlyings gate the activation; work left behind by an
        # underlying that left the session's list (UNAVAILABLE for the day) cannot block the others.
        "AND prior.ticker=ANY(session.option_underlyings)) "
        "OR (work.stage<>'SESSION_ACTIVATION' "
        "AND prior.intent_id=work.intent_id "
        "AND prior.stage_order<work.stage_order)"
        ") AND prior.status<>'COMPLETE'"
        ") "
        "ORDER BY session.session_date,work.stage_order,work.ticker "
        "FOR UPDATE OF work SKIP LOCKED LIMIT 1"
        ") "
        "UPDATE rt.advanced_options_preparation_work AS work SET "
        "status='RUNNING',attempts=work.attempts+1,"
        "lease_owner=%s,lease_epoch=work.lease_epoch+1,"
        "lease_until=%s,next_retry_at=%s,"
        "blocked_reason=NULL,terminal_reason=NULL,retry_reason=NULL,"
        "updated_at=clock_timestamp() "
        "FROM candidate,rt.advanced_options_preparation_sessions AS session,"
        "rt.realtime_desired_revisions AS revision "
        "WHERE work.revision_id=candidate.revision_id "
        "AND work.intent_id=candidate.intent_id "
        "AND work.stage=candidate.stage "
        "AND session.revision_id=work.revision_id "
        "AND revision.revision_id=work.revision_id "
        "RETURNING work.revision_id::text,work.intent_id::text,"
        "session.session_date,work.ticker,work.stage,work.stage_order,"
        "work.attempts,work.lease_epoch,work.lease_until,"
        "work.watermark,work.evidence,session.option_underlyings,"
        "session.desired_snapshot_sha256,"
        "session.desired_cohort_id::text,"
        "revision.source_cohort_id::text",
        (
            checked,
            *scope_parameters,
            checked,
            str(owner_id),
            lease_until,
            checked,
        ),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    return AdvancedOptionsPreparationClaim(
        revision_id=UUID(str(row[0])),
        intent_id=UUID(str(row[1])),
        session_date=row[2],
        ticker=str(row[3]),
        stage=str(row[4]),
        stage_order=int(row[5]),
        attempt=int(row[6]),
        owner_id=owner_id,
        owner_epoch=int(row[7]),
        lease_until=_utc(row[8], "stored preparation lease_until"),
        watermark=dict(row[9]),
        prior_evidence=dict(row[10]),
        option_underlyings=tuple(str(value) for value in row[11]),
        desired_snapshot_sha256=(
            None if row[12] is None else str(row[12])
        ),
        desired_cohort_id=(
            None if row[13] is None else UUID(str(row[13]))
        ),
        source_equity_cohort_id=UUID(str(row[14])),
    )


def renew_advanced_options_preparation_cursor(
    cursor,
    claim: AdvancedOptionsPreparationClaim,
    *,
    checked_at: datetime,
    lease_seconds: int,
) -> AdvancedOptionsPreparationClaim | None:
    checked = _utc(checked_at, "Options preparation renew checked_at")
    if not 10 <= lease_seconds <= 3600:
        raise ValueError("Options preparation lease duration is invalid")
    lease_until = checked + timedelta(seconds=lease_seconds)
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET "
        "lease_until=%s,updated_at=clock_timestamp() "
        "WHERE revision_id=%s AND intent_id=%s AND stage=%s "
        "AND status='RUNNING' AND lease_owner=%s AND lease_epoch=%s "
        "AND lease_until>%s RETURNING lease_until",
        (
            lease_until,
            str(claim.revision_id),
            str(claim.intent_id),
            claim.stage,
            str(claim.owner_id),
            claim.owner_epoch,
            checked,
        ),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    return replace(
        claim,
        lease_until=_utc(
            row[0],
            "stored preparation lease_until",
        ),
    )


def _complete_provider_requests_cursor(
    cursor,
    *,
    reserved_request_ids: tuple[UUID, ...],
    results: tuple[AdvancedOptionsProviderRequestResult, ...],
    checked_at: datetime,
    failure_code: str | None = None,
    attempts: tuple[AdvancedOptionsProviderRequestAttempt, ...] | None = None,
) -> None:
    by_id = {row.request_id: row for row in results}
    if (
        len(by_id) != len(results)
        or not set(by_id).issubset(reserved_request_ids)
        or attempts is not None
        and len(attempts) > len(reserved_request_ids)
    ):
        raise ValueError("Options provider results exceed reservations")
    attempt_by_id = dict(zip(reserved_request_ids, attempts or ()))
    for request_id in reserved_request_ids:
        result = by_id.get(request_id)
        attempt = attempt_by_id.get(request_id)
        if attempt is not None:
            completion = ProviderRequestCompletion(
                ProviderRequestState.FAILED,
                completed_at=checked_at,
                started_at=checked_at,
                outcome=attempt.outcome,
                http_status=attempt.http_status,
                response_bytes=attempt.response_bytes,
                row_count=attempt.row_count,
                pages_fetched=1,
                price_basis=PriceBasis.NOT_APPLICABLE,
                completeness=RequestCompleteness.INCOMPLETE,
                failure_code=failure_code or "PROVIDER_ATTEMPT_FAILED",
            )
        elif result is None:
            # Without exact attempt accounting a reservation may have been
            # spent, so it keeps the failure instead of claiming it was unused.
            completion = ProviderRequestCompletion(
                ProviderRequestState.FAILED,
                completed_at=checked_at,
                started_at=checked_at,
                outcome=ProviderRequestOutcome.INVALID,
                response_bytes=0,
                row_count=0,
                pages_fetched=0,
                price_basis=PriceBasis.NOT_APPLICABLE,
                completeness=RequestCompleteness.INCOMPLETE,
                failure_code=(
                    "RESERVATION_NOT_USED"
                    if attempts is not None
                    else failure_code or "RESERVATION_NOT_USED"
                ),
            )
        else:
            completion = ProviderRequestCompletion(
                ProviderRequestState.COMPLETE,
                completed_at=checked_at,
                started_at=checked_at,
                outcome=ProviderRequestOutcome.OK,
                response_bytes=result.response_bytes,
                row_count=result.row_count,
                pages_fetched=result.pages_fetched,
                price_basis=PriceBasis.NOT_APPLICABLE,
                completeness=RequestCompleteness.COMPLETE,
            )
        finish_provider_request_cursor(
            cursor,
            request_id,
            completion,
        )


def complete_advanced_options_preparation_cursor(
    cursor,
    claim: AdvancedOptionsPreparationClaim,
    result: AdvancedOptionsStageResult,
    *,
    provider_request_ids: tuple[UUID, ...],
    completed_at: datetime,
) -> None:
    completed = _utc(completed_at, "Options preparation completed_at")
    if not isinstance(result, AdvancedOptionsStageResult):
        raise TypeError("Options preparation result is invalid")
    result_ids = tuple(row.request_id for row in result.provider_results)
    _complete_provider_requests_cursor(
        cursor,
        reserved_request_ids=provider_request_ids,
        results=result.provider_results,
        checked_at=completed,
    )
    evidence_document = {
        "version": "advanced-options-preparation-evidence-v1",
        "revision_id": claim.revision_id,
        "intent_id": claim.intent_id,
        "ticker": claim.ticker,
        "stage": claim.stage,
        "attempt": claim.attempt,
        "watermark_before": claim.watermark,
        "watermark_after": result.watermark,
        "evidence": result.evidence,
        "provider_request_ids": provider_request_ids,
        "provider_result_ids": result_ids,
        "session_binding_id": result.session_binding_id,
    }
    evidence_sha256 = canonical_sha256(evidence_document)
    evidence_parameters = (
        str(claim.revision_id),
        str(claim.intent_id),
        claim.stage,
        claim.attempt,
        str(claim.owner_id),
        claim.owner_epoch,
        Json(claim.watermark),
        Json(result.watermark),
        Json(result.evidence),
        evidence_sha256,
        [str(value) for value in provider_request_ids],
        len(provider_request_ids),
        sum(row.response_bytes for row in result.provider_results),
        completed,
    )
    cursor.execute(
        "INSERT INTO rt.advanced_options_preparation_evidence ("
        "revision_id,intent_id,stage,attempt,owner_id,owner_epoch,"
        "watermark_before,watermark_after,evidence,evidence_sha256,"
        "provider_request_ids,provider_request_count,response_bytes,"
        "completed_at"
        ") VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"
        "%s::uuid[],%s,%s,%s) "
        "ON CONFLICT (revision_id,intent_id,stage) DO NOTHING",
        evidence_parameters,
    )
    cursor.execute(
        "INSERT INTO rt.advanced_options_preparation_evidence_history ("
        "revision_id,intent_id,stage,attempt,owner_id,owner_epoch,"
        "watermark_before,watermark_after,evidence,evidence_sha256,"
        "provider_request_ids,provider_request_count,response_bytes,"
        "completed_at"
        ") VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"
        "%s::uuid[],%s,%s,%s) "
        "ON CONFLICT (revision_id,intent_id,stage,attempt) DO NOTHING",
        evidence_parameters,
    )
    cursor.execute(
        "SELECT evidence_sha256 FROM "
        "rt.advanced_options_preparation_evidence_history "
        "WHERE revision_id=%s AND intent_id=%s AND stage=%s "
        "AND attempt=%s",
        (
            str(claim.revision_id),
            str(claim.intent_id),
            claim.stage,
            claim.attempt,
        ),
    )
    stored = cursor.fetchone()
    if stored is None or str(stored[0]) != evidence_sha256:
        raise ValueError(
            "Options preparation completion replay diverged"
        )
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET "
        "status='COMPLETE',watermark=%s,evidence=%s,"
        "provider_request_count=provider_request_count+%s,"
        "response_bytes=response_bytes+%s,"
        "lease_owner=NULL,lease_until=NULL,"
        "failure_streak=0,next_retry_at=%s,"
        "completed_at=%s,blocked_reason=NULL,terminal_reason=NULL,"
        "retry_reason=NULL,updated_at=clock_timestamp() "
        "WHERE revision_id=%s AND intent_id=%s AND stage=%s "
        "AND status='RUNNING' AND lease_owner=%s AND lease_epoch=%s "
        "AND lease_until>%s",
        (
            Json(result.watermark),
            Json(result.evidence),
            len(result.provider_results),
            sum(row.response_bytes for row in result.provider_results),
            completed,
            completed,
            str(claim.revision_id),
            str(claim.intent_id),
            claim.stage,
            str(claim.owner_id),
            claim.owner_epoch,
            completed,
        ),
    )
    if cursor.rowcount != 1:
        raise ValueError("Options preparation completion lost its fence")
    if claim.stage == "SESSION_ACTIVATION":
        if result.session_binding_id is None:
            raise ValueError(
                "session activation requires a session binding"
            )
        cursor.execute(
            "UPDATE rt.advanced_options_preparation_sessions SET "
            "status='ACTIVE',current_stage='COMPLETE',"
            "activated_session_binding_id=%s,checked_at=%s,"
            "next_retry_at=%s,last_error=NULL,"
            "updated_at=clock_timestamp() "
            "WHERE revision_id=%s",
            (
                str(result.session_binding_id),
                completed,
                completed,
                str(claim.revision_id),
            ),
        )


def fail_advanced_options_preparation_cursor(
    cursor,
    claim: AdvancedOptionsPreparationClaim,
    *,
    failed_at: datetime,
    reason: str,
    retryable: bool,
    provider_request_ids: tuple[UUID, ...] = (),
    provider_attempts: (
        tuple[AdvancedOptionsProviderRequestAttempt, ...] | None
    ) = None,
    retry_at: datetime | None = None,
) -> None:
    failed = _utc(failed_at, "Options preparation failed_at")
    normalized = reason.strip()[:160]
    if not normalized:
        raise ValueError("Options preparation failure reason is blank")
    _complete_provider_requests_cursor(
        cursor,
        reserved_request_ids=provider_request_ids,
        results=(),
        checked_at=failed,
        failure_code=normalized[:_PROVIDER_FAILURE_CODE_LENGTH],
        attempts=provider_attempts,
    )
    delay = min(300, 2 ** min(claim.attempt, 8))
    status = "RETRY" if retryable else "FAILED"
    # r207 iso2 (c): the open set-aside's durable own-failure count lives in the row's evidence. r209 review fix: only
    # when (c) can read it (`open_own_failure_tracking_enabled`: OPEN_SET_ASIDE not OFF, REFERENCE_SET_ASIDE not OFF,
    # REALTIME_V2_TICKER_SET_ASIDE=ON); otherwise the statement and its parameters are r208's (no evidence write).
    tracked = open_own_failure_tracking_enabled()
    evidence = (
        open_own_failure_evidence(
            claim.prior_evidence,
            session_date=claim.session_date,
            stage=claim.stage,
            status=status,
            reason=normalized,
            failed_at=failed,
        )
        if tracked
        else None
    )
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET "
        "status=%s,failure_streak=failure_streak+1,"
        + ("evidence=%s," if tracked else "")
        + "next_retry_at=%s,lease_owner=NULL,lease_until=NULL,"
        "terminal_reason=%s,blocked_reason=NULL,retry_reason=%s,"
        "provider_request_count=provider_request_count+%s,"
        "response_bytes=response_bytes+%s,"
        "completed_at=%s,updated_at=clock_timestamp() "
        "WHERE revision_id=%s AND intent_id=%s AND stage=%s "
        "AND status='RUNNING' AND lease_owner=%s AND lease_epoch=%s",
        (
            status,
            *((Json(evidence),) if tracked else ()),
            (
                failed + timedelta(seconds=delay)
                if retry_at is None
                else _utc(retry_at, "Options preparation retry_at")
            ),
            None if retryable else normalized,
            normalized if retryable else None,
            len(provider_attempts or ()),
            sum(row.response_bytes for row in provider_attempts or ()),
            None if retryable else failed,
            str(claim.revision_id),
            str(claim.intent_id),
            claim.stage,
            str(claim.owner_id),
            claim.owner_epoch,
        ),
    )
    if cursor.rowcount != 1:
        raise ValueError("Options preparation failure lost its fence")


def advanced_options_preparation_retry_schedule(
    *,
    session_date: date,
    requested_at: datetime,
    attempt: int,
    calendar: OptionExchangeCalendar | None = None,
) -> tuple[datetime, int]:
    requested = _utc(
        requested_at,
        "Options preparation retry requested_at",
    )
    if type(attempt) is not int or attempt < 1:
        raise ValueError("Options preparation retry attempt is invalid")
    exchange = calendar or OptionExchangeCalendar("XNYS")
    session_open = exchange.session_open(session_date)
    backoff_seconds = min(
        OPTIONS_REFRESH_MAXIMUM_BACKOFF_SECONDS,
        OPTIONS_REFRESH_INITIAL_BACKOFF_SECONDS
        * (2 ** min(attempt - 1, 4)),
    )
    retry_at = max(
        session_open + timedelta(seconds=OPTIONS_REFRESH_OPEN_FLOOR_SECONDS),
        requested + timedelta(seconds=backoff_seconds),
    )
    return retry_at, backoff_seconds


def request_advanced_options_preparation_refresh_cursor(
    cursor,
    claim: AdvancedOptionsPreparationClaim,
    *,
    affected_underlyings: tuple[str, ...],
    requested_at: datetime,
    reason_code: str,
) -> bool:
    requested = _utc(
        requested_at,
        "Options preparation refresh requested_at",
    )
    underlyings = tuple(sorted({
        ticker.strip().upper()
        for ticker in affected_underlyings
        if ticker.strip()
    }))
    reason = reason_code.strip().upper()[:160]
    if (
        claim.stage != "CAPACITY_SHARDS"
        or not underlyings
        or not set(underlyings).issubset(claim.option_underlyings)
        or not reason
    ):
        raise ValueError("Options preparation refresh scope is invalid")
    cursor.execute(
        "SELECT activated_session_binding_id FROM "
        "rt.advanced_options_preparation_sessions "
        "WHERE revision_id=%s FOR UPDATE",
        (str(claim.revision_id),),
    )
    session = cursor.fetchone()
    if session is None:
        raise ValueError("Options preparation refresh session is missing")
    cursor.execute(
        "SELECT count(*) FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND stage='CAPACITY_SHARDS' "
        "AND status='COMPLETE'",
        (str(claim.revision_id),),
    )
    frozen = cursor.fetchone()
    if session[0] is not None or frozen is None or int(frozen[0]) > 0:
        return False
    cursor.execute(
        "SELECT 1 FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND intent_id=%s AND stage=%s "
        "AND status='RUNNING' AND lease_owner=%s AND lease_epoch=%s "
        "FOR UPDATE",
        (
            str(claim.revision_id),
            str(claim.intent_id),
            claim.stage,
            str(claim.owner_id),
            claim.owner_epoch,
        ),
    )
    if cursor.fetchone() is None:
        raise ValueError("Options preparation refresh lost its fence")
    retry_at, backoff_seconds = (
        advanced_options_preparation_retry_schedule(
            session_date=claim.session_date,
            requested_at=requested,
            attempt=claim.attempt,
        )
    )
    request_id = uuid5(
        NAMESPACE_URL,
        "stockscreener:advanced-options-preparation-refresh:"
        f"{claim.revision_id}:{claim.intent_id}:{claim.attempt}",
    )
    request_document = {
        "version": "advanced-options-preparation-refresh-v1",
        "request_id": str(request_id),
        "revision_id": str(claim.revision_id),
        "source_intent_id": str(claim.intent_id),
        "source_stage": claim.stage,
        "source_attempt": claim.attempt,
        "affected_underlyings": list(underlyings),
        "reason_code": reason,
        "requested_at": requested.isoformat(),
        "retry_at": retry_at.isoformat(),
        "backoff_seconds": backoff_seconds,
        "source_watermark": claim.watermark,
        "source_evidence": claim.prior_evidence,
    }
    cursor.execute(
        "INSERT INTO rt.advanced_options_preparation_refresh_requests ("
        "request_id,revision_id,source_intent_id,source_stage,"
        "source_attempt,affected_underlyings,reason_code,"
        "request_document,request_sha256,requested_at,retry_at,"
        "backoff_seconds"
        ") VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
        "ON CONFLICT (revision_id,source_intent_id,source_attempt) "
        "DO NOTHING",
        (
            str(request_id),
            str(claim.revision_id),
            str(claim.intent_id),
            claim.stage,
            claim.attempt,
            list(underlyings),
            reason,
            Json(request_document),
            canonical_sha256(request_document),
            requested,
            retry_at,
            backoff_seconds,
        ),
    )
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET "
        "status='RETRY',watermark='{}'::jsonb,evidence='{}'::jsonb,"
        "next_retry_at=%s,lease_owner=NULL,lease_until=NULL,"
        "completed_at=NULL,terminal_reason=NULL,blocked_reason=NULL,"
        "retry_reason=%s,"
        "updated_at=clock_timestamp() "
        "WHERE revision_id=%s AND ("
        "(ticker=ANY(%s) AND stage IN ('CATALOG_QUOTE','REFERENCE_OI')) "
        "OR stage='CAPACITY_SHARDS')",
        (
            retry_at,
            reason,
            str(claim.revision_id),
            list(underlyings),
        ),
    )
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_sessions SET "
        "status='PREPARING',current_stage='CATALOG_QUOTE',"
        "next_retry_at=%s,checked_at=%s,last_error=%s,"
        "updated_at=clock_timestamp() WHERE revision_id=%s",
        (
            retry_at,
            requested,
            reason,
            str(claim.revision_id),
        ),
    )
    return True


def wait_advanced_options_preparation_budget_cursor(
    cursor,
    claim: AdvancedOptionsPreparationClaim,
    *,
    retry_at: datetime,
    checked_at: datetime,
    reason: str,
) -> None:
    checked = _utc(
        checked_at,
        "Options preparation budget checked_at",
    )
    retry = _utc(
        retry_at,
        "Options preparation budget retry_at",
    )
    normalized = reason.strip().upper()[:160]
    if retry <= checked or not normalized:
        raise ValueError("Options preparation budget wait is invalid")
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET "
        "status='RETRY',failure_streak=failure_streak+1,"
        "next_retry_at=%s,lease_owner=NULL,lease_until=NULL,"
        "terminal_reason=NULL,blocked_reason=NULL,completed_at=NULL,"
        "retry_reason=%s,"
        "updated_at=clock_timestamp() "
        "WHERE revision_id=%s AND intent_id=%s AND stage=%s "
        "AND status='RUNNING' AND lease_owner=%s AND lease_epoch=%s",
        (
            retry,
            normalized,
            str(claim.revision_id),
            str(claim.intent_id),
            claim.stage,
            str(claim.owner_id),
            claim.owner_epoch,
        ),
    )
    if cursor.rowcount != 1:
        raise ValueError("Options preparation budget wait lost its fence")
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_sessions SET "
        "status='DEGRADED',current_stage=%s,next_retry_at=%s,"
        "checked_at=%s,last_error=%s,updated_at=clock_timestamp() "
        "WHERE revision_id=%s",
        (
            claim.stage,
            retry,
            checked,
            normalized,
            str(claim.revision_id),
        ),
    )
    if cursor.rowcount != 1:
        raise ValueError("Options preparation budget session is missing")


def expire_obsolete_advanced_options_preparation_cursor(
    cursor,
    *,
    checked_at: datetime,
    calendar: OptionExchangeCalendar | None = None,
) -> tuple[dict[str, object], ...]:
    checked = _utc(
        checked_at,
        "Options preparation expiration checked_at",
    )
    exchange = calendar or OptionExchangeCalendar("XNYS")
    cursor.execute(
        "SELECT session.revision_id::text,session.session_date,"
        "(SELECT max(newest.session_date) FROM "
        "rt.advanced_options_preparation_sessions AS newest "
        "WHERE newest.expiration_state IS NULL) "
        "FROM rt.advanced_options_preparation_sessions AS session "
        "WHERE session.activated_session_binding_id IS NULL "
        "AND session.expiration_state IS NULL "
        "AND EXISTS ("
        "SELECT 1 FROM rt.advanced_options_preparation_work AS work "
        "WHERE work.revision_id=session.revision_id "
        "AND work.status IN ('PENDING','RUNNING','RETRY')) "
        "ORDER BY session.session_date,session.revision_id "
        "FOR UPDATE OF session"
    )
    candidates = tuple(cursor.fetchall())
    expired = []
    for revision_id, session_date, newest_session_date in candidates:
        expires_at = (
            exchange.session_close(session_date)
            + timedelta(minutes=5)
        )
        expiration_state = (
            "SUPERSEDED"
            if newest_session_date is not None
            and session_date < newest_session_date
            else "EXPIRED"
            if checked >= expires_at
            else None
        )
        if expiration_state is None:
            continue
        reason = (
            f"{expiration_state}_OPTIONS_PREPARATION:"
            f"{session_date.isoformat()}"
        )
        cursor.execute(
            "UPDATE rt.advanced_options_preparation_work SET "
            "status='BLOCKED',lease_owner=NULL,lease_until=NULL,"
            "retry_reason=NULL,terminal_reason=NULL,"
            "blocked_reason=%s,completed_at=%s,"
            "expiration_state=%s,expired_at=%s,"
            "expiration_reason=%s,updated_at=clock_timestamp() "
            "WHERE revision_id=%s "
            "AND status IN ('PENDING','RUNNING','RETRY')",
            (
                expiration_state,
                checked,
                expiration_state,
                checked,
                reason,
                revision_id,
            ),
        )
        expired_work_count = cursor.rowcount
        cursor.execute(
            "UPDATE rt.advanced_options_preparation_sessions SET "
            "status='DEGRADED',next_retry_at=%s,checked_at=%s,"
            "last_error=%s,expiration_state=%s,expired_at=%s,"
            "expiration_reason=%s,updated_at=clock_timestamp() "
            "WHERE revision_id=%s "
            "AND activated_session_binding_id IS NULL "
            "AND expiration_state IS NULL",
            (
                checked,
                checked,
                reason,
                expiration_state,
                checked,
                reason,
                revision_id,
            ),
        )
        if cursor.rowcount != 1 or expired_work_count <= 0:
            raise ValueError(
                "Options preparation expiration lost its scope"
            )
        expired.append({
            "revision_id": revision_id,
            "session_date": session_date.isoformat(),
            "expiration_state": expiration_state,
            "expired_work_count": expired_work_count,
        })
    return tuple(expired)


def _reserve_stage_provider_budget(
    cursor,
    claim: AdvancedOptionsPreparationClaim,
    budget: AdvancedOptionsStageProviderBudget | None,
    *,
    checked_at: datetime,
) -> tuple[UUID, ...]:
    if budget is None:
        return ()
    if budget.underlying_request_ceiling is not None:
        # Slot digests repeat across attempts, so this counts the share this
        # underlying already holds; no attempt counter is involved.
        # R12 (Nov 10, user-approved): a slot closed as RESERVATION_NOT_USED
        # was never sent and no longer holds share; reserved (in-flight) and
        # sent slots still do. Each attempt reserves the full slot set, so
        # counting unused slots let three failed attempts exhaust the share
        # after 3-9 real requests. Scope and account ceilings are unchanged.
        cursor.execute(
            "SELECT count(*) FROM rt.provider_request_ledger "
            "WHERE budget_scope_sha256=%s AND request_sha256=ANY(%s) "
            "AND failure_code IS DISTINCT FROM 'RESERVATION_NOT_USED'",
            (
                budget.scope.sha256,
                [request.request_sha256 for request in budget.requests],
            ),
        )
        if (
            int(cursor.fetchone()[0]) + len(budget.requests)
            > budget.underlying_request_ceiling
        ):
            raise ProviderBudgetExceeded(
                "provider underlying request share is exhausted"
            )
    request_ids = []
    for index, request in enumerate(budget.requests, start=1):
        request_id = uuid5(
            NAMESPACE_URL,
            "stockscreener:advanced-options-preparation-request:"
            f"{claim.revision_id}:{claim.intent_id}:{claim.stage}:"
            f"{claim.attempt}:{index}",
        )
        reservation = ProviderRequestReservation(
            request_id=request_id,
            account_alias=budget.scope.account_alias,
            lane=request.lane,
            endpoint_class=request.endpoint_class,
            request_sha256=request.request_sha256,
            reserved_at=checked_at,
            attempt=claim.attempt,
        )
        reserve_coordinated_provider_request_cursor(
            cursor,
            budget.scope,
            reservation,
            reserved_response_bytes=(
                request.reserved_response_bytes
            ),
            account_wide=True,
        )
        request_ids.append(request_id)
    return tuple(request_ids)


@dataclass(frozen=True, slots=True)
class _FastReservation:
    """G106 OP5: what the reservation step of one claim of a fast batch left behind."""

    budget: AdvancedOptionsStageProviderBudget | None
    provider_request_ids: tuple[UUID, ...]
    error: Exception | None


class _FastBatchHeartbeat:
    """G106 OP5: one thread (one pool connection) keeps the leases of every claim of a fast batch.

    Each claim gets a handle with the `close()` / `lost` of `_PreparationClaimHeartbeat`: `close()` returns only when
    no renewal of that claim is in flight and none will follow, so its completion never races its own renewal."""

    def __init__(self, provider, claims, *, lease_seconds, clock):
        self._provider = provider
        self._claims = list(claims)
        self._lease_seconds = lease_seconds
        self._clock = clock
        self._released = [False] * len(self._claims)
        self._lost = [False] * len(self._claims)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name="advanced-options-preparation-batch-lease",
            daemon=True,
        )

    def start(self):
        self._thread.start()

    def handle(self, index):
        return _FastBatchHeartbeatHandle(self, index)

    def _run(self):
        interval = max(1.0, self._lease_seconds / 3)
        while not self._stop.wait(interval):
            for index in range(len(self._claims)):
                with self._lock:
                    if self._released[index] or self._lost[index]:
                        continue
                    try:
                        with self._provider.transaction(APP_ROLE) as unit:
                            renewed = (
                                renew_advanced_options_preparation_cursor(
                                    unit.cursor,
                                    self._claims[index],
                                    checked_at=self._clock(),
                                    lease_seconds=self._lease_seconds,
                                )
                            )
                    except PsycopgError:
                        self._lost[index] = True
                        continue
                    if renewed is None:
                        self._lost[index] = True
                    else:
                        self._claims[index] = renewed

    def release(self, index):
        with self._lock:
            self._released[index] = True

    def lost(self, index):
        return self._lost[index]

    def close(self):
        self._stop.set()
        self._thread.join(timeout=max(2.0, self._lease_seconds / 2))


class _FastBatchHeartbeatHandle:
    def __init__(self, owner, index):
        self._owner = owner
        self._index = index

    @property
    def lost(self):
        return self._owner.lost(self._index)

    def close(self):
        self._owner.release(self._index)


def run_advanced_options_fast_preparation_cycle(
    provider: V2ConnectionProvider,
    executor: AdvancedOptionsPreparationExecutor,
    *,
    owner_id: UUID,
    checked_at: datetime,
    lease_seconds: int = 60,
    clock=lambda: datetime.now(UTC),
    calendar: OptionExchangeCalendar | None = None,
    batch_stages: tuple[str, ...] = ("CATALOG_QUOTE", "HISTORY"),
    batch_claims: int = 16,
    workers: int = 4,
) -> dict[str, object]:
    """G106 OP5 (REALTIME_V3_OPTIONS_FAST_PREPARATION=ON): one preparation cycle that may take several rows.

    The first row is claimed as `run_advanced_options_preparation_cycle` claims it. When its stage is one of
    `batch_stages`, the executor offers `prepare_fast_batch` and its `fast_batch_allowed(first)` (when it has one)
    agrees, up to `batch_claims` rows of that stage and revision are claimed in the same transaction, in the claim
    order (ticker). Then, for the batch:

    1. each row's provider budget is reserved, one row after another, by the single-claim code;
    2. the executor runs the read-only part of the rows on at most `workers` threads (`prepare_fast_batch`);
    3. each row is executed, completed or failed by the single-claim code, one after another in claim order.

    A row therefore ends in the state the single-claim cycle gives it for the same provider responses; an error the
    single-claim cycle would raise is raised after the other rows of the batch were finished. Any other stage, or a
    batch of one row, runs the single-claim path unchanged."""
    checked = _utc(checked_at, "Options preparation cycle checked_at")
    if (
        type(batch_claims) is not int
        or batch_claims < 1
        or type(workers) is not int
        or workers < 1
    ):
        raise ValueError("Options fast preparation scope is invalid")
    prepare = getattr(executor, "prepare_fast_batch", None)
    allowed = getattr(executor, "fast_batch_allowed", None)

    def _expire_mark_claim():
        with provider.transaction(
            APP_ROLE,
            isolation_level="SERIALIZABLE",
        ) as unit:
            expired = (
                expire_obsolete_advanced_options_preparation_cursor(
                    unit.cursor,
                    checked_at=checked,
                    calendar=calendar,
                )
            )
            mark_stale_provider_requests_ambiguous_cursor(
                unit.cursor,
                reserved_before=(
                    checked - timedelta(seconds=lease_seconds)
                ),
            )
            claimed = []
            first = claim_advanced_options_preparation_cursor(
                unit.cursor,
                owner_id=owner_id,
                checked_at=checked,
                lease_seconds=lease_seconds,
            )
            if first is not None:
                claimed.append(first)
                if (
                    prepare is not None
                    and first.stage in batch_stages
                    and (allowed is None or allowed(first))
                ):
                    while len(claimed) < batch_claims:
                        further = claim_advanced_options_preparation_cursor(
                            unit.cursor,
                            owner_id=owner_id,
                            checked_at=checked,
                            lease_seconds=lease_seconds,
                            stage=first.stage,
                            revision_id=first.revision_id,
                        )
                        if further is None:
                            break
                        claimed.append(further)
        return expired, tuple(claimed)

    expired_sessions, claims = retry_transient(
        _expire_mark_claim,
        name="preparation-expire-mark-claim",
        service="options-lifecycle",
        classify=lambda error: str(getattr(error, "pgcode", "") or "") in {"40001", "40P01"},
    )
    if not claims:
        return {
            "status": "IDLE",
            "checked_at_utc": checked.isoformat(),
            "provider_requests": 0,
            "expired_sessions": list(expired_sessions),
        }
    if len(claims) == 1:
        heartbeat = _PreparationClaimHeartbeat(
            provider,
            claims[0],
            lease_seconds=lease_seconds,
            clock=clock,
        )
        heartbeat.start()
        return _finish_claimed_preparation(
            provider,
            executor,
            claims[0],
            heartbeat,
            checked=checked,
            clock=clock,
        )
    heartbeat = _FastBatchHeartbeat(
        provider,
        claims,
        lease_seconds=lease_seconds,
        clock=clock,
    )
    heartbeat.start()
    reports: list[dict[str, object]] = []
    raised: Exception | None = None
    prepare_error: str | None = None
    try:
        reservations = []
        for claim in claims:
            budget = None
            provider_request_ids: tuple[UUID, ...] = ()
            error = None
            try:
                budget = executor.provider_budget(claim)
                with provider.transaction(
                    APP_ROLE,
                    isolation_level="SERIALIZABLE",
                ) as unit:
                    provider_request_ids = _reserve_stage_provider_budget(
                        unit.cursor,
                        claim,
                        budget,
                        checked_at=checked,
                    )
            except Exception as caught:  # noqa: BLE001 - raised again, per claim, by the single-claim code
                error = caught
            reservations.append(
                _FastReservation(budget, provider_request_ids, error)
            )
        try:
            prepare(
                tuple(
                    (claim, reservation.provider_request_ids)
                    for claim, reservation in zip(claims, reservations)
                    if reservation.error is None
                ),
                workers=workers,
            )
        except Exception as caught:  # noqa: BLE001 - the rows then do their own work, one after another
            prepare_error = type(caught).__name__
        for index, (claim, reservation) in enumerate(
            zip(claims, reservations)
        ):
            try:
                reports.append(_finish_claimed_preparation(
                    provider,
                    executor,
                    claim,
                    heartbeat.handle(index),
                    checked=checked,
                    clock=clock,
                    reserved=reservation,
                ))
            except Exception as caught:  # noqa: BLE001 - the first is raised once the batch is finished
                reports.append({
                    "status": "RAISED",
                    "stage": claim.stage,
                    "ticker": claim.ticker,
                    "reason": type(caught).__name__,
                    "provider_requests": len(
                        reservation.provider_request_ids
                    ),
                })
                if raised is None:
                    raised = caught
    finally:
        heartbeat.close()
        discard = getattr(executor, "discard_fast_batch", None)
        if discard is not None:
            discard()
    if raised is not None:
        raise raised
    return {
        "status": next(
            (
                str(report["status"])
                for report in reports
                if report["status"] != "COMPLETE"
            ),
            "COMPLETE",
        ),
        "stage": claims[0].stage,
        "ticker": claims[0].ticker,
        "provider_requests": sum(
            int(report.get("provider_requests", 0) or 0)
            for report in reports
        ),
        "response_bytes": sum(
            int(report.get("response_bytes", 0) or 0)
            for report in reports
        ),
        "session_binding_id": None,
        "fast_batch": reports,
        **(
            {}
            if prepare_error is None
            else {"fast_batch_prepare_error": prepare_error}
        ),
    }


def _observed_provider_attempts(
    executor: AdvancedOptionsPreparationExecutor,
    claim: AdvancedOptionsPreparationClaim,
) -> tuple[AdvancedOptionsProviderRequestAttempt, ...] | None:
    observed = getattr(executor, "provider_attempts", None)
    return None if observed is None else observed(claim)


def run_advanced_options_preparation_cycle(
    provider: V2ConnectionProvider,
    executor: AdvancedOptionsPreparationExecutor,
    *,
    owner_id: UUID,
    checked_at: datetime,
    lease_seconds: int = 60,
    clock=lambda: datetime.now(UTC),
    calendar: OptionExchangeCalendar | None = None,
) -> dict[str, object]:
    checked = _utc(checked_at, "Options preparation cycle checked_at")

    def _expire_mark_claim():
        with provider.transaction(
            APP_ROLE,
            isolation_level="SERIALIZABLE",
        ) as unit:
            expired = (
                expire_obsolete_advanced_options_preparation_cursor(
                    unit.cursor,
                    checked_at=checked,
                    calendar=calendar,
                )
            )
            mark_stale_provider_requests_ambiguous_cursor(
                unit.cursor,
                reserved_before=(
                    checked - timedelta(seconds=lease_seconds)
                ),
            )
            claimed = claim_advanced_options_preparation_cursor(
                unit.cursor,
                owner_id=owner_id,
                checked_at=checked,
                lease_seconds=lease_seconds,
            )
        return expired, claimed

    # R19.1 (Nov 12 21:32: the lifecycle exited on a SerializationFailure in the stale-ledger marking): this
    # transaction is one whole unit (no provider work), so a serialization failure or deadlock repeats it from the
    # start with a short backoff instead of ending the process; any other error is raised as before.
    expired_sessions, claim = retry_transient(
        _expire_mark_claim,
        name="preparation-expire-mark-claim",
        service="options-lifecycle",
        classify=lambda error: str(getattr(error, "pgcode", "") or "") in {"40001", "40P01"},
    )
    if claim is None:
        return {
            "status": "IDLE",
            "checked_at_utc": checked.isoformat(),
            "provider_requests": 0,
            "expired_sessions": list(expired_sessions),
        }
    heartbeat = _PreparationClaimHeartbeat(
        provider,
        claim,
        lease_seconds=lease_seconds,
        clock=clock,
    )
    heartbeat.start()
    return _finish_claimed_preparation(
        provider,
        executor,
        claim,
        heartbeat,
        checked=checked,
        clock=clock,
    )


def _finish_claimed_preparation(
    provider: V2ConnectionProvider,
    executor: AdvancedOptionsPreparationExecutor,
    claim: AdvancedOptionsPreparationClaim,
    heartbeat,
    *,
    checked: datetime,
    clock,
    reserved: _FastReservation | None = None,
) -> dict[str, object]:
    """One claimed row from its provider reservation to its stored outcome (the body of the preparation cycle).

    `reserved` (G106 OP5, fast batch only) is the outcome of a reservation already made for this claim: its budget,
    its request ids and the error it raised, which is raised again here so that it is handled as it always was."""
    provider_request_ids: tuple[UUID, ...] = ()
    budget: AdvancedOptionsStageProviderBudget | None = None
    try:
        if reserved is None:
            budget = executor.provider_budget(claim)
            with provider.transaction(
                APP_ROLE,
                isolation_level="SERIALIZABLE",
            ) as unit:
                provider_request_ids = _reserve_stage_provider_budget(
                    unit.cursor,
                    claim,
                    budget,
                    checked_at=checked,
                )
        else:
            budget = reserved.budget
            provider_request_ids = reserved.provider_request_ids
            if reserved.error is not None:
                raise reserved.error
        result = executor.execute(
            claim,
            provider_request_ids=provider_request_ids,
        )
    except ProviderBudgetExceeded as error:
        heartbeat.close()
        if heartbeat.lost:
            raise RuntimeError(
                "Options preparation fence was lost"
            ) from error
        retry_at, _backoff_seconds = (
            advanced_options_preparation_retry_schedule(
                session_date=claim.session_date,
                requested_at=checked,
                attempt=claim.attempt,
            )
        )
        if budget is not None:
            retry_at = max(
                retry_at,
                budget.scope.authorized_until,
            )
        with provider.transaction(
            APP_ROLE,
            isolation_level="SERIALIZABLE",
        ) as unit:
            wait_advanced_options_preparation_budget_cursor(
                unit.cursor,
                claim,
                retry_at=retry_at,
                checked_at=checked,
                reason="PROVIDER_BUDGET_EXHAUSTED",
            )
        return {
            "status": "WAITING_BUDGET",
            "stage": claim.stage,
            "ticker": claim.ticker,
            "reason": str(error),
            "retry_at_utc": retry_at.isoformat(),
            "provider_requests": 0,
        }
    except AdvancedOptionsPreparationProviderFailed as error:
        heartbeat.close()
        if heartbeat.lost:
            raise RuntimeError(
                "Options preparation fence was lost"
            ) from error
        attempts = _observed_provider_attempts(executor, claim)
        failure_clock = _utc(
            clock(),
            "Options preparation failure clock",
        )
        retry_at, _backoff_seconds = (
            advanced_options_preparation_retry_schedule(
                session_date=claim.session_date,
                requested_at=failure_clock,
                attempt=claim.attempt,
            )
        )
        # P1-1 (REALTIME_V3_OPEN_SET_ASIDE; OFF / RECORD: the schedule above): ON retries a CATALOG_QUOTE
        # NO_USABLE_CONTRACTS answer 30 s later until open + N min (the pre-open waits inflate the attempt count).
        retry_at = open_short_retry_at(
            ticker=claim.ticker,
            stage=claim.stage,
            reason=error.reason,
            requested_at=failure_clock,
            session_date=claim.session_date,
            default_retry_at=retry_at,
        )
        with provider.transaction(APP_ROLE) as unit:
            fail_advanced_options_preparation_cursor(
                unit.cursor,
                claim,
                failed_at=checked,
                reason=error.reason,
                retryable=True,
                provider_request_ids=provider_request_ids,
                provider_attempts=attempts,
                retry_at=retry_at,
            )
        return {
            "status": "RETRY",
            "stage": claim.stage,
            "ticker": claim.ticker,
            "reason": error.reason,
            "retry_at_utc": retry_at.isoformat(),
            "provider_requests": (
                len(provider_request_ids)
                if attempts is None
                else len(attempts)
            ),
            "response_bytes": sum(
                row.response_bytes for row in attempts or ()
            ),
        }
    except AdvancedOptionsPreparationTerminal as error:
        heartbeat.close()
        if heartbeat.lost:
            raise RuntimeError(
                "Options preparation fence was lost"
            ) from error
        with provider.transaction(APP_ROLE) as unit:
            fail_advanced_options_preparation_cursor(
                unit.cursor,
                claim,
                failed_at=checked,
                reason=str(error),
                retryable=False,
                provider_request_ids=provider_request_ids,
                provider_attempts=_observed_provider_attempts(
                    executor,
                    claim,
                ),
            )
        return {
            "status": "FAILED",
            "stage": claim.stage,
            "ticker": claim.ticker,
            "reason": str(error),
            "provider_requests": len(provider_request_ids),
        }
    except AdvancedOptionsPreparationRetryable as error:
        heartbeat.close()
        if heartbeat.lost:
            raise RuntimeError(
                "Options preparation fence was lost"
            ) from error
        with provider.transaction(APP_ROLE) as unit:
            fail_advanced_options_preparation_cursor(
                unit.cursor,
                claim,
                failed_at=checked,
                reason=str(error),
                retryable=True,
                provider_request_ids=provider_request_ids,
                provider_attempts=_observed_provider_attempts(
                    executor,
                    claim,
                ),
                retry_at=error.retry_at,
            )
        return {
            "status": "RETRY",
            "stage": claim.stage,
            "ticker": claim.ticker,
            "reason": str(error),
            "provider_requests": len(provider_request_ids),
        }
    except AdvancedOptionsPreparationRefreshRequired as error:
        heartbeat.close()
        if heartbeat.lost:
            raise RuntimeError(
                "Options preparation fence was lost"
            ) from error
        with provider.transaction(
            APP_ROLE,
            isolation_level="SERIALIZABLE",
        ) as unit:
            refreshed = request_advanced_options_preparation_refresh_cursor(
                unit.cursor,
                claim,
                affected_underlyings=error.affected_underlyings,
                requested_at=checked,
                reason_code=error.reason_code,
            )
            if not refreshed:
                fail_advanced_options_preparation_cursor(
                    unit.cursor,
                    claim,
                    failed_at=checked,
                    reason="ALLOCATION_ALREADY_FROZEN",
                    retryable=False,
                    provider_request_ids=provider_request_ids,
                )
        retry_at, _backoff_seconds = (
            advanced_options_preparation_retry_schedule(
                session_date=claim.session_date,
                requested_at=checked,
                attempt=claim.attempt,
            )
        )
        return {
            "status": (
                "REFRESH_REQUIRED" if refreshed else "FAILED"
            ),
            "stage": claim.stage,
            "ticker": claim.ticker,
            "reason": (
                str(error)
                if refreshed
                else "ALLOCATION_ALREADY_FROZEN"
            ),
            "affected_underlyings": list(
                error.affected_underlyings
            ),
            "retry_at_utc": (
                retry_at.isoformat() if refreshed else None
            ),
            "provider_requests": len(provider_request_ids),
        }
    except Exception as error:
        heartbeat.close()
        if heartbeat.lost:
            raise RuntimeError(
                "Options preparation fence was lost"
            ) from error
        with provider.transaction(APP_ROLE) as unit:
            fail_advanced_options_preparation_cursor(
                unit.cursor,
                claim,
                failed_at=checked,
                reason=type(error).__name__,
                retryable=True,
                provider_request_ids=provider_request_ids,
                provider_attempts=_observed_provider_attempts(
                    executor,
                    claim,
                ),
            )
        raise
    heartbeat.close()
    if heartbeat.lost:
        raise RuntimeError("Options preparation fence was lost")
    completed_at = _utc(
        clock(),
        "Options preparation completion clock",
    )

    def _complete():
        with provider.transaction(
            APP_ROLE,
            isolation_level="SERIALIZABLE",
        ) as unit:
            complete_advanced_options_preparation_cursor(
                unit.cursor,
                claim,
                result,
                provider_request_ids=provider_request_ids,
                completed_at=completed_at,
            )

    # r207 small [1]: the completion is one whole SERIALIZABLE unit (evidence rows ON CONFLICT DO NOTHING + replay
    # check, the fenced work-row update; rolled back on any error), written after the stage's work is done. A
    # serialization failure or deadlock repeats it (at most 3 attempts, one log line per retry) instead of ending the
    # process, which re-ran the whole stage after the restart (provider requests again for CATALOG_QUOTE). Other
    # errors (a lost fence included) and the last conflict are raised as before.
    retry_transient(
        _complete,
        name="preparation-complete",
        service="options-lifecycle",
        attempts=PREPARATION_COMPLETION_CONFLICT_ATTEMPTS,
        classify=_preparation_conflict,
        on_retry=lambda attempt, error, delay: _LOGGER.warning(
            "advanced_options_preparation_retry unit=completion stage=%s ticker=%s attempt=%d/%d sqlstate=%s "
            "error=%s backoff_s=%.2f",
            claim.stage,
            claim.ticker,
            attempt,
            PREPARATION_COMPLETION_CONFLICT_ATTEMPTS,
            str(getattr(error, "pgcode", "") or ""),
            type(error).__name__,
            delay,
        ),
    )
    # P1-1 (REALTIME_V3_OPEN_SET_ASIDE; OFF: nothing, no transaction): after the completion committed, the rows waiting
    # on this stage's evidence are due now (ON) or counted (RECORD), in their own transaction; never raises.
    wake_dependents_after_completion(
        provider,
        revision_id=claim.revision_id,
        stage=claim.stage,
        completed_at=completed_at,
    )
    return {
        "status": "COMPLETE",
        "stage": claim.stage,
        "ticker": claim.ticker,
        "attempt": claim.attempt,
        "owner_epoch": claim.owner_epoch,
        "provider_requests": len(result.provider_results),
        "response_bytes": sum(
            row.response_bytes for row in result.provider_results
        ),
        "session_binding_id": (
            None
            if result.session_binding_id is None
            else str(result.session_binding_id)
        ),
    }


def _supersede_date_preparation_cursor(
    cursor,
    *,
    revision_id: UUID,
    session_date: date,
    checked_at: datetime,
) -> str | None:
    """G102 design 5.1 (G90): one current Options preparation per session date (migration 049).

    When another revision's preparation for the date was never activated and is not READY, it is marked SUPERSEDED
    (its open work BLOCKED, as `expire_obsolete_advanced_options_preparation_cursor` does for an older date; nothing
    is deleted) and None is returned, so this revision prepares the date. A READY or activated preparation is never
    superseded: the date is held, the reason code is returned, and this revision waits for its next date."""
    cursor.execute(
        "SELECT revision_id::text,status,activated_session_binding_id "
        "FROM rt.advanced_options_preparation_sessions "
        "WHERE session_date=%s AND expiration_state IS NULL "
        "AND revision_id<>%s FOR UPDATE",
        (session_date, str(revision_id)),
    )
    current = cursor.fetchone()
    if current is None:
        return None
    other, status, binding = str(current[0]), str(current[1]), current[2]
    if binding is not None or status in {"READY", "ACTIVE"}:
        return f"OPTIONS_DATE_HELD_BY_REVISION:{other}:{status}"
    reason = f"SUPERSEDED_BY_REVISION:{revision_id}"
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_work SET "
        "status='BLOCKED',lease_owner=NULL,lease_until=NULL,"
        "retry_reason=NULL,terminal_reason=NULL,"
        "blocked_reason=%s,completed_at=%s,"
        "expiration_state=%s,expired_at=%s,"
        "expiration_reason=%s,updated_at=clock_timestamp() "
        "WHERE revision_id=%s "
        "AND status IN ('PENDING','RUNNING','RETRY')",
        ("SUPERSEDED", checked_at, "SUPERSEDED", checked_at, reason, other),
    )
    cursor.execute(
        "UPDATE rt.advanced_options_preparation_sessions SET "
        "status='DEGRADED',next_retry_at=%s,checked_at=%s,"
        "last_error=%s,expiration_state=%s,expired_at=%s,"
        "expiration_reason=%s,updated_at=clock_timestamp() "
        "WHERE revision_id=%s "
        "AND activated_session_binding_id IS NULL "
        "AND expiration_state IS NULL",
        (checked_at, checked_at, reason, "SUPERSEDED", checked_at, reason, other),
    )
    if cursor.rowcount != 1:
        raise ValueError("Options preparation supersede lost its scope")
    return None


def reconcile_advanced_options_lifecycle_cursor(
    cursor,
    *,
    target_session_date: date,
    checked_at: datetime,
    calendar: OptionExchangeCalendar | None = None,
) -> AdvancedOptionsLifecycleStatus | None:
    checked = _utc(checked_at, "Options lifecycle checked_at")
    exchange = calendar or OptionExchangeCalendar("XNYS")
    if exchange.session_on_or_after(target_session_date) != target_session_date:
        raise ValueError("Options lifecycle target must be an XNYS session")
    revision = load_current_desired_state_revision_cursor(cursor)
    if revision is None:
        return None
    if revision.effective_session_date != target_session_date:
        effective = load_effective_desired_state_reconciliation_cursor(
            cursor,
            session_date=target_session_date,
        )
        if effective is None:
            return None
        revision = effective.revision
    underlyings = tuple(sorted(
        member.ticker
        for member in revision.members
        if member.enabled
        and member.kind is DesiredMemberKind.OPTION_UNDERLYING
    ))
    if not underlyings:
        return None
    cursor.execute(
        "SELECT expiration_state,current_stage,expiration_reason "
        "FROM rt.advanced_options_preparation_sessions "
        "WHERE revision_id=%s AND expiration_state IS NOT NULL",
        (str(revision.revision_id),),
    )
    expired_session = cursor.fetchone()
    if expired_session is not None:
        return AdvancedOptionsLifecycleStatus(
            revision.revision_id,
            target_session_date,
            str(expired_session[0]),
            str(expired_session[1]),
            underlyings,
            None,
            None,
            None,
            (
                f"{expired_session[0]}:"
                f"{expired_session[2]}",
            ),
        )
    held = _supersede_date_preparation_cursor(
        cursor,
        revision_id=revision.revision_id,
        session_date=target_session_date,
        checked_at=checked,
    )
    if held is not None:
        return AdvancedOptionsLifecycleStatus(
            revision.revision_id,
            target_session_date,
            "WAITING_DESIRED",
            "EQUITY_READINESS",
            underlyings,
            None,
            None,
            None,
            (held,),
        )
    preparations = load_desired_member_preparations_cursor(
        cursor,
        revision.revision_id,
    )
    # Review (Nov 15): a member the provider reports inactive or delisted is left out of the session before it
    # starts, so its underlying never gets preparation work (activation applies the same exclusion).
    provider_excluded = provider_excluded_members_cursor(
        cursor, preparations, session_date=target_session_date,
    )
    base_ready = {
        row.ticker
        for row in preparations
        if row.enabled
        and row.kind in {
            DesiredMemberKind.EQUITY,
            DesiredMemberKind.SECTOR_ETF,
        }
        and row.status is MemberPreparationStatus.READY
        and row.security_id not in provider_excluded
    }
    reconciliation = load_effective_desired_state_reconciliation_cursor(
        cursor,
        session_date=target_session_date,
    )
    snapshot = (
        None
        if reconciliation is None
        or reconciliation.state != "READY"
        else reconciliation.snapshot
    )
    # G102 universe sizing (O-4, Nov 15): the session's underlyings are the configured ones whose Equity member is
    # READY (and activated, once the session's snapshot exists). The set is re-evaluated on every pass and may grow
    # until the first preparation stage completes (the catalog capture opens after the open), then it is frozen.
    # A configured underlying outside it is UNAVAILABLE for the day only; the others are prepared and run.
    configured = underlyings
    eligible = set(base_ready)
    if snapshot is not None:
        eligible &= _snapshot_equity_tickers(cursor, snapshot, preparations)
    cursor.execute(
        "SELECT ticker,bool_or(status='COMPLETE') "
        "FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s GROUP BY ticker",
        (str(revision.revision_id),),
    )
    work_rows = tuple(cursor.fetchall())
    work_tickers = {str(row[0]) for row in work_rows}
    frozen = any(bool(row[1]) for row in work_rows)
    # Review (Nov 15): an underlying whose work exists but whose Equity member is not eligible (left out at the 14:15
    # activation, or excluded since) leaves the session's list; the session's activation waits only on the work of
    # the underlyings in that list (`claim_advanced_options_preparation_cursor`), so it cannot block the others.
    candidates = work_tickers if frozen else (work_tickers | set(configured))
    effective = tuple(sorted(candidates & eligible))
    unavailable = tuple(sorted(set(configured) - set(effective)))
    # P1-1 (Nov 28, REALTIME_V3_OPEN_SET_ASIDE; OFF: () and nothing read, everything below as before): the names set
    # aside for the day (no usable contracts at open + N min, ON; or set aside earlier today) leave the session's list
    # like a name whose Equity is not eligible, so the activation waits only on the others.
    set_aside = open_set_aside_cursor(
        cursor,
        revision_id=revision.revision_id,
        session_date=target_session_date,
        underlyings=effective,
        checked_at=checked,
        calendar=exchange,
    )
    if set_aside:
        effective = tuple(
            ticker for ticker in effective if ticker not in set_aside
        )
        unavailable = tuple(sorted(set(configured) - set(effective)))
    set_aside_codes = tuple(
        f"UNDERLYING_SET_ASIDE:{ticker}" for ticker in set_aside
    )
    missing_equity = () if effective else configured
    if effective:
        underlyings = effective
    snapshot_refresh_error = None
    cursor.execute(
        "SELECT session_binding_id::text "
        "FROM rt.advanced_options_continuous_sessions "
        "WHERE session_date=%s",
        (target_session_date,),
    )
    active = cursor.fetchone()
    if active is not None:
        session_binding_id = UUID(str(active[0]))
        _upsert_session(
            cursor,
            revision_id=revision.revision_id,
            session_date=target_session_date,
            status="ACTIVE",
            current_stage="COMPLETE",
            option_underlyings=underlyings,
            checked_at=checked,
            snapshot_sha256=(
                None if snapshot is None else snapshot.snapshot_sha256
            ),
            cohort_id=(
                None if snapshot is None else snapshot.cohort_id
            ),
            session_binding_id=session_binding_id,
        )
        return AdvancedOptionsLifecycleStatus(
            revision.revision_id,
            target_session_date,
            "ACTIVE",
            "COMPLETE",
            underlyings,
            None if snapshot is None else snapshot.snapshot_sha256,
            None if snapshot is None else snapshot.cohort_id,
            session_binding_id,
            set_aside_codes,
        )
    if missing_equity:
        _upsert_session(
            cursor,
            revision_id=revision.revision_id,
            session_date=target_session_date,
            status="WAITING_EQUITY",
            current_stage="EQUITY_READINESS",
            option_underlyings=underlyings,
            checked_at=checked,
            snapshot_sha256=(
                None if snapshot is None else snapshot.snapshot_sha256
            ),
            cohort_id=(
                None if snapshot is None else snapshot.cohort_id
            ),
            last_error=(
                "Options underlyings require READY Equity: "
                + ",".join(missing_equity)
            ),
        )
        return AdvancedOptionsLifecycleStatus(
            revision.revision_id,
            target_session_date,
            "WAITING_EQUITY",
            "EQUITY_READINESS",
            underlyings,
            None if snapshot is None else snapshot.snapshot_sha256,
            None if snapshot is None else snapshot.cohort_id,
            None,
            tuple(
                f"EQUITY_NOT_READY:{ticker}"
                for ticker in missing_equity
            ),
        )
    _upsert_session(
        cursor,
        revision_id=revision.revision_id,
        session_date=target_session_date,
        status="PREPARING",
        current_stage="CATALOG_QUOTE",
        option_underlyings=underlyings,
        checked_at=checked,
        snapshot_sha256=(
            None if snapshot is None else snapshot.snapshot_sha256
        ),
        cohort_id=None if snapshot is None else snapshot.cohort_id,
    )
    _ensure_work(
        cursor,
        revision_id=revision.revision_id,
        option_underlyings=underlyings,
        checked_at=checked,
    )
    if set_aside:
        # P1-1: the session's status reads its own names' work (and the one activation row, whatever its ticker).
        cursor.execute(
            "SELECT stage,status,retry_reason,next_retry_at "
            "FROM rt.advanced_options_preparation_work "
            "WHERE revision_id=%s "
            "AND (ticker=ANY(%s) OR stage='SESSION_ACTIVATION') "
            "ORDER BY stage_order,ticker",
            (str(revision.revision_id), list(underlyings)),
        )
    else:
        cursor.execute(
            "SELECT stage,status,retry_reason,next_retry_at "
            "FROM rt.advanced_options_preparation_work "
            "WHERE revision_id=%s "
            "ORDER BY stage_order,ticker",
            (str(revision.revision_id),),
        )
    work = tuple(cursor.fetchall())
    cursor.execute(
        "SELECT ticker,bool_and(status='COMPLETE') "
        "FROM rt.advanced_options_preparation_work "
        "WHERE revision_id=%s AND stage<>'SESSION_ACTIVATION' "
        "GROUP BY ticker ORDER BY ticker",
        (str(revision.revision_id),),
    )
    readiness_rows = tuple(cursor.fetchall())
    if set_aside:
        # P1-1: a name set aside for the day never becomes READY; the desired snapshot waits only on the others.
        readiness_rows = tuple(
            row for row in readiness_rows if str(row[0]) not in set_aside
        )
    for ticker, ready in readiness_rows:
        if ready:
            set_desired_member_preparation_cursor(
                cursor,
                revision.revision_id,
                ticker=str(ticker),
                kind=DesiredMemberKind.OPTION_UNDERLYING,
                status=MemberPreparationStatus.READY,
                checked_at=checked,
            )
    if (
        snapshot is None
        and readiness_rows
        and all(bool(row[1]) for row in readiness_rows)
    ):
        try:
            refreshed = reconcile_desired_state_revision_cursor(
                cursor,
                revision.revision_id,
                materialized_at=checked,
                calendar=exchange,
                allow_partial_activation=True,
            )
        except ValueError as error:
            snapshot_refresh_error = str(error)
        else:
            if refreshed.state == "READY":
                snapshot = refreshed.snapshot
            else:
                snapshot_refresh_error = (
                    refreshed.state
                    + (
                        ":"
                        + ",".join(refreshed.reason_codes)
                        if refreshed.reason_codes
                        else ""
                    )
                )
    failed = tuple(
        str(row[0]) for row in work if str(row[1]) == "FAILED"
    )
    budget_wait = next(
        (
            (str(row[0]), str(row[2]), row[3])
            for row in work
            if str(row[1]) == "RETRY"
            and row[2] == "PROVIDER_BUDGET_EXHAUSTED"
        ),
        None,
    )
    retry_wait = next(
        (
            (str(row[0]), str(row[2]), row[3])
            for row in work
            if str(row[1]) == "RETRY"
            and row[2] is not None
        ),
        None,
    )
    scheduled_retry_at = min(
        (
            row[3]
            for row in work
            if str(row[1]) == "RETRY"
        ),
        default=None,
    )
    pending = next(
        (
            str(row[0])
            for row in work
            if str(row[1]) != "COMPLETE"
        ),
        None,
    )
    waiting_snapshot = (
        snapshot is None
        and pending == "SESSION_ACTIVATION"
        and not failed
    )
    status = (
        "DEGRADED"
        if failed or budget_wait is not None
        else "WAITING_DESIRED"
        if waiting_snapshot
        else "READY"
        if pending is None
        else "PREPARING"
    )
    current_stage = "COMPLETE" if pending is None else pending
    _upsert_session(
        cursor,
        revision_id=revision.revision_id,
        session_date=target_session_date,
        status=status,
        current_stage=current_stage,
        option_underlyings=underlyings,
        checked_at=checked,
        snapshot_sha256=(
            None if snapshot is None else snapshot.snapshot_sha256
        ),
        cohort_id=None if snapshot is None else snapshot.cohort_id,
        next_retry_at=scheduled_retry_at,
        last_error=(
            (
                snapshot_refresh_error
                or "effective desired snapshot is not READY"
            )
            if waiting_snapshot
            else "failed Options preparation stages: "
            + ",".join(sorted(set(failed)))
            if failed
            else (
                f"{budget_wait[1]}:{budget_wait[0]}:"
                f"{budget_wait[2].isoformat()}"
                if budget_wait is not None
                else f"{retry_wait[1]}:{retry_wait[0]}:"
                f"{retry_wait[2].isoformat()}"
                if retry_wait is not None
                else (
                    "Options underlyings unavailable today "
                    "(Equity not READY or not activated): "
                    + ",".join(unavailable)
                )
                if unavailable
                else None
            )
        ),
    )
    return AdvancedOptionsLifecycleStatus(
        revision.revision_id,
        target_session_date,
        status,
        current_stage,
        underlyings,
        None if snapshot is None else snapshot.snapshot_sha256,
        None if snapshot is None else snapshot.cohort_id,
        None,
        (
            ("DESIRED_SNAPSHOT_NOT_READY",)
            if waiting_snapshot
            else (
                f"WAITING_PROVIDER_BUDGET:{budget_wait[0]}",
            )
            if budget_wait is not None
            else tuple(f"FAILED_STAGE:{stage}" for stage in failed)
        ) + tuple(
            f"UNDERLYING_UNAVAILABLE:{ticker}" for ticker in unavailable
        ) + set_aside_codes,
    )


def _snapshot_equity_tickers(cursor, snapshot, preparations) -> set[str]:
    """The Equity (and sector ETF) tickers activated in the session's desired snapshot (its AM members that are not
    Options underlyings), by security."""
    ticker_by_security = {
        str(row.security_id): row.ticker
        for row in preparations
        if row.security_id is not None
        and row.kind in {
            DesiredMemberKind.EQUITY,
            DesiredMemberKind.SECTOR_ETF,
        }
    }
    cursor.execute(
        "SELECT DISTINCT instrument.security_id::text "
        "FROM rt.subscription_members AS member "
        "JOIN rt.instruments AS instrument "
        "ON instrument.instrument_id=member.instrument_id "
        "WHERE member.manifest_id=%s "
        "AND member.channel='AM' "
        "AND member.option_underlying=false",
        (str(snapshot.manifest_id),),
    )
    return {
        ticker_by_security[str(row[0])]
        for row in cursor.fetchall()
        if str(row[0]) in ticker_by_security
    }
