"""Advanced scheduling decisions over canonical V2 orchestration state."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

from .gap_repair_plan import plan_gap_repair_cursor
from .orchestration_repository import CycleReceiptSpec


ADVANCED_WINDOW_BUILD_ID = "advanced-equity-window-v2"


def bind_advanced_input_gate_build_id(
    build_id: str,
    gate_sha256: str,
) -> str:
    if (
        not build_id.strip()
        or len(gate_sha256) != 64
        or any(
            character not in "0123456789abcdef"
            for character in gate_sha256
        )
    ):
        raise ValueError("Advanced input receipt gate identity is invalid")
    bound = f"{build_id}:{gate_sha256}"
    if len(bound) > 96:
        raise ValueError("Advanced input receipt build identity is too long")
    return bound


def split_advanced_input_gate_build_id(
    build_id: str,
) -> tuple[str, str]:
    producer_build_id, separator, gate_sha256 = build_id.rpartition(":")
    if not separator:
        raise ValueError("Advanced input receipt build identity is invalid")
    bind_advanced_input_gate_build_id(producer_build_id, gate_sha256)
    return producer_build_id, gate_sha256


def advanced_input_gate_from_build_id(
    build_id: str,
    *,
    expected_build_id: str,
) -> str:
    producer_build_id, gate_sha256 = (
        split_advanced_input_gate_build_id(build_id)
    )
    if producer_build_id != expected_build_id:
        raise ValueError("Advanced input receipt build identity is invalid")
    return gate_sha256


@dataclass(frozen=True, slots=True)
class AdvancedSchedulerSession:
    scheduler_session_id: UUID
    authorization_id: UUID
    ingress_plan_id: UUID | None
    cohort_id: UUID | None
    session_date: date
    first_authorized_cutoff: datetime
    session_close_at: datetime
    drain_deadline: datetime
    status: str


@dataclass(frozen=True, slots=True)
class AdvancedSchedulerProgress:
    last_discovered_cutoff: datetime | None
    last_completed_cutoff: datetime | None


@dataclass(frozen=True, slots=True)
class AdvancedWindowRecovery:
    complete: bool
    active_window_id: UUID | None
    latest_state: str | None
    next_attempt: int
    retry_not_before: datetime
    input_receipt: CycleReceiptSpec | None
    portal_receipt: CycleReceiptSpec | None
    input_known_by: datetime | None
    input_gate_sha256: str | None


@dataclass(frozen=True, slots=True)
class AdvancedWindowRetry:
    retry_id: UUID
    scheduler_session_id: UUID
    cutoff: datetime
    attempt: int
    window_key: str
    window_id: UUID
    retry_not_before: datetime
    report_relative_path: str
    reused_input_receipt: bool
    reused_portal_receipt: bool


def _utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def order_advanced_due_windows(windows):
    """Run the latest live slot first and the oldest backlog item second."""
    rows = tuple(windows)
    if not rows:
        return ()
    cutoffs = tuple(_utc(row.cutoff, "window cutoff") for row in rows)
    if len(set(cutoffs)) != len(cutoffs):
        raise ValueError("Advanced due windows must have unique cutoffs")
    ordered = tuple(
        row
        for _cutoff, row in sorted(
            zip(cutoffs, rows),
            key=lambda item: item[0],
            reverse=True,
        )
    )
    if len(ordered) <= 2:
        return ordered
    return (ordered[0], ordered[-1], *ordered[1:-1])


def ensure_advanced_scheduler_session_cursor(
    _cursor,
    *,
    authorization_id: UUID,
    ingress_plan_id: UUID | None,
    cohort_id: UUID | None,
    session_date: date,
    first_authorized_cutoff: datetime,
    session_close_at: datetime,
    drain_deadline: datetime,
    checked_at: datetime,
) -> AdvancedSchedulerSession:
    first = _utc(first_authorized_cutoff, "first_authorized_cutoff")
    closed = _utc(session_close_at, "session_close_at")
    drain = _utc(drain_deadline, "drain_deadline")
    _utc(checked_at, "checked_at")
    scheduler_session_id = uuid5(
        NAMESPACE_URL,
        "stockscreener:advanced-scheduler:"
        f"{authorization_id}:{session_date}:{first.isoformat()}",
    )
    return AdvancedSchedulerSession(
        scheduler_session_id,
        authorization_id,
        ingress_plan_id,
        cohort_id,
        session_date,
        first,
        closed,
        drain,
        "ACTIVE",
    )


def discover_advanced_window_recovery_cursor(
    cursor,
    *,
    cohort_id: UUID,
    cutoff: datetime,
    checked_at: datetime,
    retry_initial_backoff_seconds: int = 30,
    retry_max_backoff_seconds: int = 300,
    window_kind: str = "ordinary",
) -> AdvancedWindowRecovery:
    cutoff_utc = _utc(cutoff, "cutoff")
    now = _utc(checked_at, "checked_at")
    if window_kind not in {"ordinary", "session_close"}:
        raise ValueError("Advanced window recovery kind is invalid")
    window_key = (
        f"advanced-{cutoff_utc:%Y%m%dT%H%M%SZ}"
        if window_kind == "ordinary"
        else f"advanced-session-close-{cutoff_utc:%Y%m%dT%H%M%SZ}"
    )
    cursor.execute(
        "SELECT run.window_id,run.window_key,run.state,"
        "run.lease_until,run.updated_at,"
        "receipt.receipt_kind,receipt.cutoff,"
        "receipt.reference_generation,receipt.universe_sha256,"
        "receipt.input_sha256,receipt.build_id,receipt.cohort_id,"
        "manifest.universe_sha256,service.stage_catalog_version,"
        "service.cohort_id,receipt.known_by,run.release_at "
        "FROM rt.window_runs AS run "
        "JOIN rt.cohorts AS cohort ON cohort.cohort_id=run.cohort_id "
        "JOIN rt.subscription_manifests AS manifest USING(manifest_id) "
        "JOIN rt.service_plans AS service ON service.plan_id=run.plan_id "
        "LEFT JOIN rt.cycle_receipts AS receipt "
        "ON receipt.window_id=run.window_id "
        "AND receipt.receipt_kind IN ('INPUT_READY','PORTAL_READY') "
        "WHERE run.cohort_id=%s AND run.provider_tier='MASSIVE_ADVANCED' "
        "AND run.cutoff=%s AND (run.window_key=%s OR "
        "run.window_key LIKE %s) "
        "ORDER BY run.updated_at,run.window_key,"
        "receipt.receipt_kind",
        (str(cohort_id), cutoff_utc, window_key, f"{window_key}-retry%"),
    )
    rows = tuple(cursor.fetchall())
    if not rows:
        return AdvancedWindowRecovery(
            False, None, None, 0, now, None, None, None, None
        )
    windows = {}
    receipts: dict[str, set[CycleReceiptSpec]] = {
        "INPUT_READY": set(),
        "PORTAL_READY": set(),
    }
    input_scopes: list[tuple[int, datetime, str]] = []
    for row in rows:
        windows[str(row[0])] = row[:5]
        if row[5] is None:
            continue
        spec = CycleReceiptSpec(
            str(row[5]),
            row[6],
            int(row[7]),
            str(row[8]),
            str(row[9]),
            str(row[10]),
            known_by=(
                row[15]
                if str(row[5]) == "INPUT_READY"
                else None
            ),
        )
        gate_digest = (
            split_advanced_input_gate_build_id(spec.build_id)[1]
            if spec.receipt_kind == "INPUT_READY"
            else None
        )
        if (
            spec.cutoff != cutoff_utc
            or str(row[11]) != str(cohort_id)
            or (
                spec.receipt_kind == "INPUT_READY"
                and str(row[8]) != str(row[12])
            )
            or row[13] != "stages_v3"
            or str(row[14]) != str(cohort_id)
        ):
            raise ValueError(
                "durable Advanced receipt does not match recovery scope"
            )
        receipts[spec.receipt_kind].add(spec)
        if spec.receipt_kind == "INPUT_READY":
            if row[15] is None:
                raise ValueError(
                    "durable Advanced INPUT_READY lacks its visibility seal"
                )
            marker = "-retry"
            suffix = (
                str(row[1]).rsplit(marker, 1)[1]
                if marker in str(row[1])
                else "0"
            )
            attempt = int(suffix) if suffix.isdigit() else 0
            input_scopes.append((attempt, row[15], gate_digest))
    if any(len(values) > 1 for values in receipts.values()):
        raise ValueError("durable Advanced receipts disagree")
    if receipts["INPUT_READY"] and not input_scopes:
        raise ValueError(
            "durable Advanced INPUT_READY lacks its recovery scope"
        )
    if len({row[2] for row in input_scopes}) > 1:
        raise ValueError(
            "durable Advanced INPUT_READY gate digests disagree"
        )
    input_scope = (
        min(input_scopes, key=lambda row: (row[0], row[1]))
        if input_scopes
        else None
    )
    own = tuple(windows.values())
    complete = any(row[2] == "COMPLETE" for row in own)
    latest = max(own, key=lambda row: (row[4], row[1]))
    active_window_id = (
        UUID(str(latest[0]))
        if latest[2] in {"PENDING", "RUNNING"}
        and (latest[2] != "RUNNING" or latest[3] is None or latest[3] <= now)
        else None
    )
    attempts = []
    for row in own:
        marker = "-retry"
        suffix = row[1].rsplit(marker, 1)[1] if marker in row[1] else "0"
        attempts.append(int(suffix) if suffix.isdigit() else 0)
    latest_attempt = max(attempts, default=-1)
    next_attempt = (
        latest_attempt if active_window_id is not None else latest_attempt + 1
    )
    delay = min(
        retry_max_backoff_seconds,
        retry_initial_backoff_seconds * (2 ** max(0, next_attempt - 1)),
    )
    retry_not_before = (
        latest[4] + timedelta(seconds=delay)
        if latest[2] in {"FAILED", "MISSED", "RETAINED_GAP"}
        else now
    )
    return AdvancedWindowRecovery(
        complete,
        active_window_id,
        str(latest[2]),
        next_attempt,
        retry_not_before,
        next(iter(receipts["INPUT_READY"]), None),
        next(iter(receipts["PORTAL_READY"]), None),
        None if input_scope is None else input_scope[1],
        None if input_scope is None else input_scope[2],
    )


def ensure_advanced_window_retry_cursor(
    _cursor,
    scheduler_session_id: UUID,
    *,
    cohort_id: UUID,
    cutoff: datetime,
    attempt: int,
    retry_not_before: datetime,
    input_receipt: CycleReceiptSpec | None,
    portal_receipt: CycleReceiptSpec | None,
    window_kind: str = "ordinary",
) -> AdvancedWindowRetry:
    cutoff_utc = _utc(cutoff, "cutoff")
    available = _utc(retry_not_before, "retry_not_before")
    if type(attempt) is not int or attempt < 0:
        raise ValueError("window retry attempt must be nonnegative")
    if window_kind not in {"ordinary", "session_close"}:
        raise ValueError("Advanced window retry kind is invalid")
    suffix = (
        f"-retry{attempt}"
        if window_kind == "session_close" or attempt > 0
        else ""
    )
    prefix = (
        "advanced"
        if window_kind == "ordinary"
        else "advanced-session-close"
    )
    window_key = f"{prefix}-{cutoff_utc:%Y%m%dT%H%M%SZ}{suffix}"
    window_id = uuid5(
        NAMESPACE_URL,
        f"stockscreener:window:{cohort_id}:{window_key}",
    )
    retry_id = uuid5(
        NAMESPACE_URL,
        f"stockscreener:advanced-window-retry:{scheduler_session_id}:"
        f"{cutoff_utc.isoformat()}:{attempt}"
        + (
            ""
            if window_kind == "ordinary"
            else f":{window_kind}"
        ),
    )
    return AdvancedWindowRetry(
        retry_id,
        scheduler_session_id,
        cutoff_utc,
        attempt,
        window_key,
        window_id,
        available,
        (
            f"{prefix}-window-{cutoff_utc:%Y%m%dT%H%M%SZ}"
            f"-retry{attempt}.json"
        ),
        input_receipt is not None,
        portal_receipt is not None,
    )


def set_advanced_window_retry_status_cursor(
    _cursor,
    _retry_id: UUID,
    *,
    status: str,
    reason_code: str,
    checked_at: datetime,
) -> None:
    if status not in {
        "PLANNED", "RUNNING", "COMPLETE", "FAILED", "BLOCKED", "SKIPPED"
    } or not reason_code.strip():
        raise ValueError("window retry status is invalid")
    _utc(checked_at, "checked_at")


def persist_advanced_scheduler_lifecycle_cursor(
    _cursor,
    _scheduler_session_id: UUID,
    *,
    status: str,
    reason_code: str,
    next_action: str,
    last_discovered_cutoff: datetime | None,
    checked_at: datetime,
) -> None:
    if status not in {"ACTIVE", "DRAINING", "IDLE", "BLOCKED"}:
        raise ValueError("scheduler lifecycle status is invalid")
    if not reason_code.strip() or not next_action.strip():
        raise ValueError("scheduler lifecycle evidence is invalid")
    if last_discovered_cutoff is not None:
        _utc(last_discovered_cutoff, "last_discovered_cutoff")
    _utc(checked_at, "checked_at")


def load_advanced_scheduler_scope_cursor(
    cursor,
    *,
    authorization_id: UUID,
    session_date: date,
):
    cursor.execute(
        "SELECT plan.plan_id,plan.cohort_id,plan.universe_target,"
        "plan.runtime_profile_sha256,plan.status,"
        "plan.authorized_start_at,plan.authorized_end_at "
        "FROM rt.advanced_ingress_plans AS plan "
        "WHERE plan.authorization_id=%s AND plan.session_date=%s "
        "ORDER BY plan.created_at,plan.plan_id",
        (str(authorization_id), session_date),
    )
    rows = tuple(cursor.fetchall())
    eligible = tuple(
        row for row in rows if row[4] in {"READY", "ACTIVE", "COMPLETE"}
    )
    if len(eligible) > 1:
        raise ValueError("daily scheduler scope is ambiguous")
    if not eligible:
        return None
    row = eligible[0]
    return {
        "plan_id": UUID(str(row[0])),
        "cohort_id": UUID(str(row[1])),
        "universe_target": int(row[2]),
        "runtime_profile_sha256": str(row[3]),
        "status": str(row[4]),
        "authorized_start_at": row[5],
        "authorized_end_at": row[6],
    }


def load_continuous_advanced_scheduler_scope_cursor(
    cursor,
    *,
    session_date: date,
):
    cursor.execute(
        "WITH effective AS ("
        "SELECT snapshot.manifest_id,snapshot.cohort_id "
        "FROM rt.realtime_desired_revisions AS revision "
        "JOIN rt.realtime_desired_session_snapshots AS snapshot "
        "USING(revision_id) "
        "WHERE snapshot.session_date=%s "
        "ORDER BY revision.recorded_at DESC,"
        "revision.revision_id::text DESC LIMIT 1"
        ") SELECT plan.plan_id,plan.authorization_id,plan.cohort_id,"
        "plan.universe_target,plan.runtime_profile_sha256,plan.status,"
        "plan.authorized_start_at,plan.authorized_end_at,"
        "auth.authorization_reference "
        "FROM effective "
        "JOIN rt.advanced_ingress_plans AS plan "
        "ON plan.manifest_id=effective.manifest_id "
        "AND plan.cohort_id=effective.cohort_id "
        "JOIN rt.advanced_stream_authorizations AS auth "
        "USING(authorization_id) "
        "WHERE plan.session_date=%s "
        "AND plan.status IN ('READY','ACTIVE','COMPLETE') "
        "ORDER BY plan.created_at DESC,plan.plan_id DESC",
        (session_date, session_date),
    )
    rows = tuple(cursor.fetchall())
    if len(rows) > 1:
        raise ValueError("continuous daily scheduler scope is ambiguous")
    if not rows:
        return None
    row = rows[0]
    return {
        "plan_id": UUID(str(row[0])),
        "authorization_id": UUID(str(row[1])),
        "cohort_id": UUID(str(row[2])),
        "universe_target": int(row[3]),
        "runtime_profile_sha256": str(row[4]),
        "status": str(row[5]),
        "authorized_start_at": row[6],
        "authorized_end_at": row[7],
        "authorization_reference": str(row[8]),
    }


def load_advanced_scheduler_progress_cursor(
    cursor,
    *,
    cohort_id: UUID,
    session_date: date,
    first_cutoff: datetime,
    final_cutoff: datetime,
) -> AdvancedSchedulerProgress:
    first = _utc(first_cutoff, "first_cutoff")
    final = _utc(final_cutoff, "final_cutoff")
    if (
        first > final
        or first.second
        or first.microsecond
        or final.second
        or final.microsecond
        or (final - first).total_seconds() % 300
    ):
        raise ValueError("Advanced scheduler progress scope is invalid")
    lower_key = f"advanced-{first:%Y%m%dT%H%M%SZ}"
    upper_key = (
        "advanced-"
        f"{final + timedelta(minutes=5):%Y%m%dT%H%M%SZ}"
    )
    cursor.execute(
        "WITH scoped AS ("
        "SELECT run.cutoff,run.state FROM rt.window_runs AS run "
        "WHERE run.cohort_id=%s "
        "AND run.provider_tier='MASSIVE_ADVANCED' "
        "AND run.window_key>=%s AND run.window_key<%s "
        "AND run.cutoff BETWEEN %s AND %s "
        "AND EXISTS (SELECT 1 FROM rt.service_plans AS service "
        "WHERE service.plan_id=run.plan_id "
        "AND service.cohort_id=%s AND service.session_date=%s)"
        "), completed AS ("
        "SELECT DISTINCT cutoff FROM scoped WHERE state='COMPLETE'"
        "), ordered AS ("
        "SELECT cutoff,row_number() OVER (ORDER BY cutoff) AS ordinal "
        "FROM completed"
        ") SELECT "
        "(SELECT MAX(cutoff) FROM scoped),"
        "(SELECT MAX(cutoff) FROM ordered "
        "WHERE cutoff=%s + (ordinal-1) * interval '5 minutes')",
        (
            str(cohort_id),
            lower_key,
            upper_key,
            first,
            final,
            str(cohort_id),
            session_date,
            first,
        ),
    )
    row = cursor.fetchone()
    return AdvancedSchedulerProgress(
        last_discovered_cutoff=(
            None
            if row is None or row[0] is None
            else _utc(row[0], "stored last_discovered_cutoff")
        ),
        last_completed_cutoff=(
            None
            if row is None or row[1] is None
            else _utc(row[1], "stored last_completed_cutoff")
        ),
    )


def audit_completed_session_coverage_cursor(
    cursor,
    *,
    cohort_id: UUID,
    sessions: tuple[date, ...],
    checked_at: datetime,
) -> dict:
    if not 1 <= len(sessions) <= 2:
        raise ValueError("startup coverage audit is bounded to two sessions")
    return plan_gap_repair_cursor(
        cursor,
        cohort_id=cohort_id,
        sessions=sessions,
        known_by=checked_at,
        intervals=("1m", "5m"),
    )


def prioritize_live_over_blocked_backfill_cursor(
    cursor,
    plan_id: UUID,
    *,
    checked_at: datetime,
) -> int:
    # The canonical windows remain RETAINED_GAP while live windows use their
    # own identities. No separate backfill state row is mutated.
    cursor.execute(
        "SELECT COUNT(*) FROM rt.window_runs AS run "
        "JOIN rt.service_plans AS service USING(plan_id) "
        "WHERE (service.cohort_id,service.session_date)=("
        "SELECT cohort_id,session_date FROM rt.advanced_ingress_plans "
        "WHERE plan_id=%s) "
        "AND service.scope_reference LIKE 'advanced-backfill:%%' "
        "AND run.state='RETAINED_GAP'",
        (str(plan_id),),
    )
    _utc(checked_at, "checked_at")
    return int(cursor.fetchone()[0])
