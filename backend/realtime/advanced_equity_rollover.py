"""Keep established Advanced members current once a session has completed.

Member warmup only runs for new members, so nothing else writes the adjusted bars
or refreshes the dividend coverage that the next session reads.
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
import os
from uuid import NAMESPACE_URL, UUID, uuid5

from options.calendar import OptionExchangeCalendar
from psycopg2.extras import RealDictCursor

from .acquisition_ledger import (
    ProviderRequestLane,
    ProviderRequestReservation,
)
from .advanced_equity_lifecycle import (
    AdvancedEquityLifecyclePhase,
    AdvancedEquityLifecyclePlanner,
)
from .advanced_equity_preparation import (
    EquityPreparationBlockedError,
    EquityPreparationClaim,
    EquityPreparationFetchRequest,
    EquityPreparationLimits,
    EquityPreparationSource,
    EquityPreparationSourceError,
    EquityPreparationStage,
    TICKER_CHANGE_CURRENT,
    advanced_equity_live_priority_cursor,
    load_ticker_changes_cursor,
    reconcile_equity_preparation_provider_requests_cursor,
    ticker_change_side,
    ticker_rename_history_enabled,
)
from .advanced_realtime_desired_state import DesiredMemberKind
from .advanced_realtime_desired_state_repository import (
    DESIRED_STATE_SCOPE,
    latest_security_reference_cursor,
    provider_inactive_reason_for_session,
)
from .advanced_realtime_fencing import (
    DurableRuntimeLease,
    claim_durable_runtime_lease_cursor,
    release_durable_runtime_lease_cursor,
)
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE, WriteFenceRejected
from .dividend_reference import dividend_coverage_validity
from .equity_bar_repository import persist_realtime_equity_bars_cursor
from .equity_history import (
    adjusted_period_listed,
    equity_history_coordinates,
    listing_gap_period,
    load_equity_history_cursor,
)
from .equity_portal_history import build_realtime_equity_portal_history_plan
from .provider_budget import (
    ProviderBudgetExceeded,
    ProviderBudgetScope,
    reserve_coordinated_provider_request_cursor,
)
from .reference_facts import ReferenceFactRelation
from .reference_repository import persist_reference_facts_cursor


UTC = timezone.utc
ROLLOVER_MAXIMUM_ATTEMPTS = 3
ROLLOVER_RETRY_INITIAL_SECONDS = 60
ROLLOVER_RETRY_MAXIMUM_SECONDS = 900
# dividend_reference_window treats coverage as stale after one day.
DIVIDEND_COVERAGE_VALIDITY = timedelta(days=1)
# Nov 9: every Options window reads the coverage, not only activation. The old 2 h after the open let Sunday 18:19
# coverage stand and it expired at 18:19 Monday, mid-session; cover the close and its recovery (open + 9 h).
DIVIDEND_COVERAGE_NEEDED_AFTER_OPEN = timedelta(hours=9)
# Long enough to renew on a Friday evening what would expire over the weekend.
IDENTITY_RENEWAL_MARGIN = timedelta(days=3)
# Universe sizing 3.2 (Nov 15): how often an inactive (delisted) member's provider reference is re-checked.
INACTIVE_REFERENCE_RECHECK = timedelta(hours=20)
ADJUSTED_INTERVALS = {
    "ADJUSTED_1D": "1d",
    "ADJUSTED_1WK": "1wk",
    "ADJUSTED_1MO": "1mo",
}
REFERENCE_ACTION = "REFERENCE"

# --- Nov 24 (evidence/pipeline-concurrency-20261124/DESIGN.md 2.3 / 2.4). Each unset = the rollover as it was.
# REALTIME_V2_ROLLOVER_PLAN (ALL / PER_MEMBER): ALL plans the whole universe before every action and again inside its
#   fence, so an evening's work grew with the square of the universe (24-35 s per action at 45 members). PER_MEMBER
#   keeps one universe plan for up to ROLLOVER_PLAN_REUSE_SECONDS and re-checks only the member being written.
# REALTIME_V2_ROLLOVER_ATTEMPT_KEY (REVISION / SESSION): SESSION counts an action's attempts per target session, so a
#   desired revision that lives across days does not run out of attempts (Nov 23: PANW / V / HD).
# REALTIME_V2_ROLLOVER_ORDER (MEMBER / DAILY_FIRST): DAILY_FIRST does the Options underlyings' reference first, then
#   every member's adjusted daily bar (what the close window waits for), then the rest.
# REALTIME_V2_DIVIDEND_REFRESH (DAILY / WEEKLY): DAILY refreshes as before whatever the readers' validity
#   (REALTIME_V2_DIVIDEND_COVERAGE_VALIDITY_DAYS), so a longer validity only makes a missed refresh harmless. WEEKLY
#   refreshes when the validity would run out, and once the target is the first session of a week (the evening after
#   the week's last close). WEEKLY also delays the security and split records the same action renews.
ROLLOVER_PLAN_SWITCH = "REALTIME_V2_ROLLOVER_PLAN"
ROLLOVER_ATTEMPT_KEY_SWITCH = "REALTIME_V2_ROLLOVER_ATTEMPT_KEY"
ROLLOVER_ORDER_SWITCH = "REALTIME_V2_ROLLOVER_ORDER"
DIVIDEND_REFRESH_SWITCH = "REALTIME_V2_DIVIDEND_REFRESH"
ROLLOVER_PLAN_REUSE_SECONDS = 300
# PER_MEMBER: a BLOCKED action whose reason says the plan itself no longer holds (the lease or the desired scope
# changed) drops the kept plan. Any other BLOCKED action (attempts exhausted, an unreconciled reservation, no I/O
# budget) is that action's own failure: it is held back for ROLLOVER_BLOCKED_HOLD_SECONDS and the others go on.
ROLLOVER_PLAN_INVALID_REASONS = frozenset({"ROLLOVER_LEASE_LOST", "ROLLOVER_DESIRED_SCOPE_CHANGED"})
ROLLOVER_BLOCKED_HOLD_SECONDS = 900
_ACTION_RANK = {"ADJUSTED_1D": 1, "ADJUSTED_1WK": 3, "ADJUSTED_1MO": 4}


def _choice(name: str, first: str, second: str, environ=None) -> bool:
    """True for the second value; False for the first, unset or blank; anything else raises."""
    raw = (os.environ if environ is None else environ).get(name)
    value = (raw or "").strip().upper() or first
    if value not in (first, second):
        raise ValueError(f"{name} must be {first} or {second}, not {raw!r}")
    return value == second


def rollover_plan_per_member(environ=None) -> bool:
    return _choice(ROLLOVER_PLAN_SWITCH, "ALL", "PER_MEMBER", environ)


def rollover_attempt_key_session(environ=None) -> bool:
    return _choice(ROLLOVER_ATTEMPT_KEY_SWITCH, "REVISION", "SESSION", environ)


def rollover_order_daily_first(environ=None) -> bool:
    return _choice(ROLLOVER_ORDER_SWITCH, "MEMBER", "DAILY_FIRST", environ)


def dividend_refresh_weekly(environ=None) -> bool:
    return _choice(DIVIDEND_REFRESH_SWITCH, "DAILY", "WEEKLY", environ)


def rollover_authorization_reference(plan, work, *, by_session: bool = False) -> str:
    """The ledger key an action's attempts are counted under."""
    session = f"{plan.target_session_date.isoformat()}:" if by_session else ""
    return f"advanced-equity-rollover:{plan.revision_id}:{session}{work.member.ticker}:{work.action}"


def order_rollover_work(work, option_underlyings=frozenset()):
    """DAILY_FIRST: the Options underlyings' reference, every adjusted daily bar, the other references, then weekly and
    monthly; by ticker inside each group."""
    def rank(item):
        if item.action == REFERENCE_ACTION:
            return 0 if item.member.ticker in option_underlyings else 2
        return _ACTION_RANK[item.action]
    return tuple(sorted(work, key=lambda item: (rank(item), item.member.ticker)))


def _utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def dividend_coverage_refresh_due(
    received_at: datetime | None,
    *,
    checked_at: datetime,
    session_open: datetime,
    validity: timedelta = DIVIDEND_COVERAGE_VALIDITY,
    weekly_refresh_after: datetime | None = None,
) -> bool:
    """Missing coverage is due at once; otherwise a refresh is due only when one made now would last through the
    session's close. `weekly_refresh_after` (WEEKLY, a week's first target session): also due when the coverage was
    received before that time, the close of the week before."""
    if received_at is None:
        return True
    needed_through = session_open + DIVIDEND_COVERAGE_NEEDED_AFTER_OPEN
    if checked_at + validity <= needed_through:
        return False
    if weekly_refresh_after is not None and received_at < weekly_refresh_after:
        return True
    return received_at + validity <= needed_through


@dataclass(frozen=True, slots=True)
class EquityRolloverMember:
    intent_id: UUID
    ticker: str
    member_kind: DesiredMemberKind
    security_id: UUID
    instrument_id: int


@dataclass(frozen=True, slots=True)
class EquityRolloverWork:
    member: EquityRolloverMember
    action: str
    sessions: tuple[date, ...] = ()
    renew_identity: bool = False

    @property
    def key(self) -> str:
        return f"{self.member.ticker}:{self.action}"


@dataclass(frozen=True, slots=True)
class EquityRolloverPlan:
    revision_id: UUID
    source_cohort_id: UUID
    target_session_date: date
    completed_session_date: date
    members: tuple[EquityRolloverMember, ...]
    work: tuple[EquityRolloverWork, ...]


@dataclass(frozen=True, slots=True)
class EquityRolloverResult:
    status: str
    checked_at: datetime
    target_session_date: date | None = None
    action: str | None = None
    reason: str | None = None
    remaining: int = 0
    provider_requests: int = 0
    response_bytes: int = 0
    persisted_bars: int = 0
    persisted_reference_facts: int = 0
    next_retry_at: datetime | None = None


class EquityRolloverBackoff(RuntimeError):
    def __init__(self, next_retry_at: datetime) -> None:
        super().__init__("ROLLOVER_BACKOFF")
        self.next_retry_at = next_retry_at


@dataclass(frozen=True, slots=True)
class EquityRolloverFence:
    lease: DurableRuntimeLease
    plan: EquityRolloverPlan
    work: EquityRolloverWork

    def verify(self, cursor) -> None:
        cursor.execute(
            "SELECT owner_epoch FROM rt.worker_leases "
            "WHERE resource_key=%s AND owner_id=%s AND owner_epoch=%s "
            "AND lease_until>clock_timestamp() FOR UPDATE",
            (self.lease.resource_key, str(self.lease.owner_id), self.lease.owner_epoch),
        )
        if cursor.fetchone() is None:
            raise WriteFenceRejected("ROLLOVER_LEASE_LOST")
        cursor.execute(
            "SELECT 1 FROM rt.realtime_desired_current AS current "
            "JOIN rt.realtime_desired_revisions AS revision USING(revision_id) "
            "JOIN rt.realtime_desired_member_intents AS intent USING(revision_id) "
            "JOIN rt.realtime_desired_member_bindings AS binding USING(intent_id) "
            "JOIN rt.realtime_desired_intent_readiness AS readiness USING(intent_id) "
            "WHERE current.scope_key=%s AND current.revision_id=%s "
            "AND current.effective_session_date=%s AND revision.source_cohort_id=%s "
            "AND intent.intent_id=%s AND intent.enabled AND intent.ticker=%s "
            "AND intent.member_kind=%s AND readiness.status='READY' "
            "AND binding.security_id=%s AND binding.instrument_id=%s "
            "FOR SHARE OF current,readiness",
            (
                DESIRED_STATE_SCOPE, str(self.plan.revision_id),
                self.plan.target_session_date, str(self.plan.source_cohort_id),
                str(self.work.member.intent_id), self.work.member.ticker,
                self.work.member.member_kind.value, str(self.work.member.security_id),
                self.work.member.instrument_id,
            ),
        )
        if cursor.fetchone() is None:
            raise WriteFenceRejected("ROLLOVER_DESIRED_SCOPE_CHANGED")


def _member_rows_cursor(cursor, revision_id: UUID):
    cursor.execute(
        "SELECT intent.intent_id,intent.ticker,intent.member_kind,"
        "binding.security_id,binding.instrument_id "
        "FROM rt.realtime_desired_member_intents AS intent "
        "JOIN rt.realtime_desired_member_bindings AS binding "
        "USING(intent_id) "
        "JOIN rt.realtime_desired_intent_readiness AS readiness "
        "USING(intent_id) "
        "WHERE intent.revision_id=%s AND intent.enabled "
        "AND intent.member_kind IN ('EQUITY','SECTOR_ETF') "
        "AND readiness.status='READY' "
        "ORDER BY intent.ticker",
        (str(revision_id),),
    )
    return tuple(
        EquityRolloverMember(
            UUID(str(row["intent_id"])),
            str(row["ticker"]),
            DesiredMemberKind(str(row["member_kind"])),
            UUID(str(row["security_id"])),
            int(row["instrument_id"]),
        )
        for row in cursor.fetchall()
    )


def _missing_sessions_cursor(
    cursor,
    member: EquityRolloverMember,
    *,
    cohort_id: UUID,
    interval: str,
    sessions: tuple[date, ...],
    checked_at: datetime,
    adjustments_through: date,
    calendar: OptionExchangeCalendar,
    maximum_facts_per_chunk: int,
    listing_date: date | None = None,
) -> tuple[date, ...]:
    history = load_equity_history_cursor(
        cursor,
        cohort_id=cohort_id,
        security_id=member.security_id,
        ticker=member.ticker,
        interval=interval,
        adjusted=True,
        sessions=sessions,
        checked_at=checked_at,
        adjustments_through=adjustments_through,
    )
    by_session = defaultdict(list)
    for row in history.rows:
        by_session[row["session_date"]].append(row)
    present = {
        session for session, rows in by_session.items()
        if len(rows) == 1
        and not rows[0]["stale_adjustment_lineage"]
        and (rows[0]["bar_start"], rows[0]["bar_end"])
        == equity_history_coordinates(calendar, interval, session)[0]
    }
    if listing_date is not None and by_session:
        # G86 first-trade gap (Nov 23): listed periods before the member's first stored bar that end right after the
        # listing (SNDK's when-issued weeks, SPCX's listing day) have no provider bar; preparation recorded them, so
        # they are not refetched. A stored bar (stale or not) keeps its period in the plan as before.
        first_stored = min(by_session)
        sessions = tuple(
            session for session in sessions
            if session >= first_stored
            or not listing_gap_period(calendar, interval, session, listing_date)
        )
    missing = []
    for session in sessions:
        if session in present:
            if missing:
                break
            continue
        missing.append(session)
        if len(missing) == maximum_facts_per_chunk:
            break
    return tuple(missing)


def _reference_work_cursor(
    cursor,
    member: EquityRolloverMember,
    *,
    target_session_date: date,
    session_open: datetime,
    checked_at: datetime,
    dividend_validity: timedelta = DIVIDEND_COVERAGE_VALIDITY,
    weekly_refresh_after: datetime | None = None,
) -> EquityRolloverWork | None:
    cursor.execute(
        "SELECT max(received_at) AS received_at "
        "FROM ref.corporate_action_coverage "
        "WHERE security_id=%s AND action_type='DIVIDEND' "
        "AND window_start<=%s AND window_end>=%s",
        (
            str(member.security_id),
            target_session_date,
            target_session_date + timedelta(days=45),
        ),
    )
    received_at = cursor.fetchone()["received_at"]
    cursor.execute(
        "SELECT max(effective_to) AS effective_to "
        "FROM ref.security_revisions WHERE security_id=%s AND active",
        (str(member.security_id),),
    )
    effective_to = cursor.fetchone()["effective_to"]
    renew_identity = (
        effective_to is None
        or effective_to - checked_at <= IDENTITY_RENEWAL_MARGIN
    )
    if not renew_identity and not dividend_coverage_refresh_due(
        received_at,
        checked_at=checked_at,
        session_open=session_open,
        validity=dividend_validity,
        weekly_refresh_after=weekly_refresh_after,
    ):
        return None
    return EquityRolloverWork(
        member,
        REFERENCE_ACTION,
        renew_identity=renew_identity,
    )


def plan_equity_rollover_cursor(
    cursor,
    *,
    checked_at: datetime,
    calendar: OptionExchangeCalendar,
    maximum_facts_per_chunk: int = 1000,
    ticker_rename_history: bool = False,
    only_intent_id: UUID | None = None,
    dividend_validity: timedelta = DIVIDEND_COVERAGE_VALIDITY,
    weekly_dividend_refresh: bool = False,
    daily_first: bool = False,
) -> EquityRolloverPlan | None:
    """Read-only. Requires a dictionary cursor. `only_intent_id` plans that one member (the fenced re-check of
    PER_MEMBER); the other three arguments are the Nov 24 switches, whose defaults plan as before."""
    if not 1 <= maximum_facts_per_chunk <= 1000:
        raise ValueError("rollover fact bound must be within 1-1000")
    checked = _utc(checked_at, "rollover checked_at")
    cursor.execute(
        "SELECT current.revision_id,current.effective_session_date,"
        "revision.source_cohort_id "
        "FROM rt.realtime_desired_current AS current "
        "JOIN rt.realtime_desired_revisions AS revision USING(revision_id) "
        "WHERE current.scope_key=%s",
        (DESIRED_STATE_SCOPE,),
    )
    row = cursor.fetchone()
    if row is None or row["source_cohort_id"] is None:
        return None
    revision_id = UUID(str(row["revision_id"]))
    cohort_id = UUID(str(row["source_cohort_id"]))
    target = row["effective_session_date"]
    completed = calendar.previous_session_date(target)
    members = _member_rows_cursor(cursor, revision_id)
    if only_intent_id is not None:
        members = tuple(member for member in members if member.intent_id == only_intent_id)
    # WEEKLY: once the target is the first session of its week, coverage received before the last close is renewed.
    weekly_refresh_after = (
        calendar.session_close(completed)
        if weekly_dividend_refresh and target.isocalendar()[:2] != completed.isocalendar()[:2] else None
    )
    portal_plan = build_realtime_equity_portal_history_plan(completed)
    references = latest_security_reference_cursor(
        cursor, {member.security_id for member in members},
    )
    # G86 rename (Nov 23): a member whose ticker changed inside the depth (META <- FB) keeps the periods before and
    # holding the change as preparation built them; the provider's history under the ticker before the change is
    # another security, so the rollover never asks for it.
    ticker_changes = (
        load_ticker_changes_cursor(cursor, {member.security_id for member in members})
        if ticker_rename_history else {}
    )
    work = []
    for member in members:
        stored = references.get(member.security_id)
        inactive = provider_inactive_reason_for_session(stored, target) is not None
        reference = _reference_work_cursor(
            cursor,
            member,
            target_session_date=target,
            session_open=calendar.session_open(target),
            checked_at=checked,
            dividend_validity=dividend_validity,
            weekly_refresh_after=weekly_refresh_after,
        )
        if reference is not None and not (
            # An inactive member's reference is re-checked once a day (it returns if the provider reports it active
            # again); its dividend coverage is never renewed, so without this it would be due on every pass.
            inactive
            and stored.get("observed_at") is not None
            and checked - stored["observed_at"] < INACTIVE_REFERENCE_RECHECK
        ):
            work.append(reference)
        if inactive:
            # Universe sizing 3.2 (Nov 15): an inactive (delisted) member gets no new bars. The activation leaves it out.
            continue
        listing_date = None if stored is None else stored.get("list_date")
        for action, interval, candidates in (
            ("ADJUSTED_1D", "1d", portal_plan.adjusted_sessions),
            ("ADJUSTED_1WK", "1wk", portal_plan.weekly_sessions),
            ("ADJUSTED_1MO", "1mo", portal_plan.monthly_sessions),
        ):
            missing = _missing_sessions_cursor(
                cursor,
                member,
                cohort_id=cohort_id,
                interval=interval,
                # G86 (Nov 15): periods before the listing have no bars to keep current.
                sessions=tuple(
                    session for session in candidates
                    if adjusted_period_listed(calendar, interval, session, listing_date)
                    and ticker_change_side(
                        calendar, interval, session, ticker_changes.get(member.security_id),
                    ) == TICKER_CHANGE_CURRENT
                ),
                checked_at=checked,
                adjustments_through=completed,
                calendar=calendar,
                maximum_facts_per_chunk=maximum_facts_per_chunk,
                listing_date=listing_date,
            )
            if missing:
                work.append(EquityRolloverWork(member, action, missing))
    if daily_first and only_intent_id is None and work:
        cursor.execute(
            "SELECT ticker FROM rt.realtime_desired_member_intents "
            "WHERE revision_id=%s AND enabled AND member_kind='OPTION_UNDERLYING'",
            (str(revision_id),),
        )
        work = list(order_rollover_work(work, frozenset(str(row["ticker"]) for row in cursor.fetchall())))
    return EquityRolloverPlan(
        revision_id,
        cohort_id,
        target,
        completed,
        members,
        tuple(work),
    )


class AdvancedEquityRolloverResident:
    def __init__(
        self,
        provider,
        source: EquityPreparationSource,
        *,
        owner_id: UUID,
        limits: EquityPreparationLimits = EquityPreparationLimits(),
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        calendar: OptionExchangeCalendar | None = None,
        ticker_rename_history: bool | None = None,
    ) -> None:
        self.provider = provider
        self.source = source
        self.owner_id = owner_id
        self.limits = limits
        self.clock = clock
        self.calendar = calendar or OptionExchangeCalendar("XNYS")
        self.ticker_rename_history = (
            ticker_rename_history_enabled() if ticker_rename_history is None else bool(ticker_rename_history)
        )
        if not 10 <= limits.lease_seconds <= 3600:
            raise ValueError("rollover lease duration must be within 10-3600 seconds")
        self.planner = AdvancedEquityLifecyclePlanner(
            calendar=self.calendar,
            clock=clock,
        )
        # Nov 24 switches, read once; an invalid value refuses the start. All unset = the rollover as it was.
        self.per_member = rollover_plan_per_member()
        self.attempt_key_session = rollover_attempt_key_session()
        self.daily_first = rollover_order_daily_first()
        self.weekly_dividend_refresh = dividend_refresh_weekly()
        self.dividend_validity = dividend_coverage_validity()
        self._kept_plan: EquityRolloverPlan | None = None
        self._kept_at: datetime | None = None
        self._kept_work: list[EquityRolloverWork] = []
        self._held: dict[str, tuple[datetime, str]] = {}

    def _plan_arguments(self) -> dict:
        return dict(
            maximum_facts_per_chunk=self.limits.maximum_facts_per_chunk,
            ticker_rename_history=self.ticker_rename_history,
            # How long READERS accept a query (REALTIME_V2_DIVIDEND_COVERAGE_VALIDITY_DAYS) is not how often it is
            # refreshed: the refresh stays daily, because the same action renews the security and the splits, and
            # splits are not asked for ahead. Only WEEKLY spaces the refresh out to the validity.
            dividend_validity=self.dividend_validity if self.weekly_dividend_refresh else DIVIDEND_COVERAGE_VALIDITY,
            weekly_dividend_refresh=self.weekly_dividend_refresh,
            daily_first=self.daily_first,
        )

    def _kept(self, checked: datetime, target_session_date: date) -> EquityRolloverPlan | None:
        """PER_MEMBER: the universe plan made at most ROLLOVER_PLAN_REUSE_SECONDS ago, while it still has work."""
        if (
            self._kept_plan is None or not self._kept_work or self._kept_at is None
            or not timedelta(0) <= checked - self._kept_at <= timedelta(seconds=ROLLOVER_PLAN_REUSE_SECONDS)
            or self._kept_plan.target_session_date != target_session_date
        ):
            self._kept_plan, self._kept_at, self._kept_work = None, None, []
            return None
        return self._kept_plan

    def plan(self, checked_at: datetime) -> EquityRolloverPlan | None:
        with self.provider.transaction(
            APP_ROLE,
            read_only=True,
            dict_cursor=True,
        ) as unit:
            return plan_equity_rollover_cursor(
                unit.cursor,
                checked_at=checked_at,
                calendar=self.calendar,
                **self._plan_arguments(),
            )

    def run_once(self) -> EquityRolloverResult:
        checked = _utc(self.clock(), "rollover resident clock")
        lifecycle = self.planner.plan(
            drain_seconds=30,
            finality_delay_seconds=5,
            completion_budget_seconds=300,
        )
        if lifecycle.phase not in {
            AdvancedEquityLifecyclePhase.IDLE,
            AdvancedEquityLifecyclePhase.BEFORE_OPEN,
        }:
            return EquityRolloverResult(
                "LIVE_PRIORITY",
                checked,
                reason=f"LIFECYCLE_{lifecycle.phase.value}",
            )
        with self.provider.transaction(APP_ROLE, read_only=True) as unit:
            if advanced_equity_live_priority_cursor(
                unit.cursor,
                checked_at=checked,
            ):
                return EquityRolloverResult(
                    "LIVE_PRIORITY",
                    checked,
                    reason="ACTIVE_STOCKS_INGRESS",
                )
        plan = self._kept(checked, lifecycle.target_session_date) if self.per_member else None
        if plan is not None:
            # PER_MEMBER: the next action of the kept plan. Each is re-checked for its own member inside its fence, and
            # is tried once per plan whatever its outcome, so a failing action cannot hold the others back.
            return self.run_once_kept(checked)
        plan = self.plan(checked)
        if plan is None:
            return EquityRolloverResult(
                "IDLE",
                checked,
                reason="NO_DESIRED_SOURCE_COHORT",
            )
        if plan.target_session_date != lifecycle.target_session_date:
            return EquityRolloverResult(
                "IDLE",
                checked,
                plan.target_session_date,
                reason="DESIRED_SESSION_NOT_ROLLED",
            )
        if not plan.work:
            return EquityRolloverResult(
                "IDLE",
                checked,
                plan.target_session_date,
                reason="NO_DUE_ROLLOVER_WORK",
            )
        if self.per_member:
            self._held = {key: held for key, held in self._held.items() if held[0] > checked}
            due = [work for work in plan.work if work.key not in self._held]
            if not due:
                # Every action left is one that was BLOCKED for its own reason. Say so, with the reasons, instead of
                # reporting an idle rollover: the coverage or bars they stand for are still missing.
                held = sorted(self._held)
                return EquityRolloverResult(
                    "BLOCKED", checked, plan.target_session_date, held[0],
                    reason=("ROLLOVER_HELD_ACTIONS " + ",".join(
                        f"{key}={self._held[key][1]}" for key in held))[:160],
                    remaining=len(plan.work), next_retry_at=min(self._held[key][0] for key in held),
                )
            self._kept_plan, self._kept_at, self._kept_work = plan, checked, due
            return self.run_once_kept(checked)
        deferred = None
        for work in plan.work:
            result = self._execute(plan, work, checked, len(plan.work))
            if result.reason != "ROLLOVER_BACKOFF":
                return result
            deferred = result
        assert deferred is not None
        return deferred

    def run_once_kept(self, checked: datetime) -> EquityRolloverResult:
        plan, deferred = self._kept_plan, None
        while self._kept_work:
            work = self._kept_work.pop(0)
            result = self._execute(plan, work, checked, len(self._kept_work) + 1)
            if result.status == "BUSY":
                self._kept_work.insert(0, work)  # another owner holds the rollover: nothing was tried
            elif result.status == "BLOCKED":
                if (result.reason or "") in ROLLOVER_PLAN_INVALID_REASONS:
                    self._kept_work.clear()  # the lease or the desired scope changed: plan again
                else:
                    self._held[work.key] = (
                        checked + timedelta(seconds=ROLLOVER_BLOCKED_HOLD_SECONDS), str(result.reason)[:60])
            if result.reason != "ROLLOVER_BACKOFF":
                return result
            deferred = result
        assert deferred is not None
        return deferred

    def _execute(
        self,
        plan: EquityRolloverPlan,
        work: EquityRolloverWork,
        checked: datetime,
        remaining: int,
    ) -> EquityRolloverResult:
        resource = f"advanced-equity-rollover:{plan.revision_id}"
        with self.provider.transaction(APP_ROLE) as unit:
            unit.cursor.execute(
                "SELECT owner_id,owner_epoch,lease_until FROM rt.worker_leases "
                "WHERE resource_key=%s FOR UPDATE",
                (resource,),
            )
            row = unit.cursor.fetchone()
            previous = (
                DurableRuntimeLease(resource, UUID(str(row[0])), int(row[1]), row[2])
                if row is not None else None
            )
            lease = claim_durable_runtime_lease_cursor(
                unit.cursor, resource_key=resource, owner_id=self.owner_id,
                checked_at=checked, lease_seconds=self.limits.lease_seconds,
            )
        if lease is None:
            return EquityRolloverResult(
                "BUSY", checked, plan.target_session_date, work.key,
                reason="ROLLOVER_ACTIVE_OWNER", remaining=remaining,
            )
        try:
            fence = EquityRolloverFence(lease, plan, work)
            with self.provider.transaction(APP_ROLE, fence=fence) as unit:
                fence.verify(unit.cursor)
                with unit.connection.cursor(cursor_factory=RealDictCursor) as cursor:
                    fresh = plan_equity_rollover_cursor(
                        cursor, checked_at=checked, calendar=self.calendar,
                        only_intent_id=work.member.intent_id if self.per_member else None,
                        **self._plan_arguments(),
                    )
                if fresh is None or work not in fresh.work:
                    return EquityRolloverResult(
                        "RETRY" if fresh is not None and fresh.work else "IDLE",
                        checked, plan.target_session_date, work.key,
                        reason="ROLLOVER_WORK_ALREADY_SATISFIED", remaining=remaining,
                    )
                _recover_rollover_reservations_cursor(
                    unit.cursor, plan, work, checked_at=checked, previous_lease=previous,
                    attempt_key_session=self.attempt_key_session,
                )
            return self._execute_owned(plan, work, checked, remaining, fence)
        except (WriteFenceRejected, EquityPreparationBlockedError) as error:
            return EquityRolloverResult(
                "BLOCKED", checked, plan.target_session_date, work.key,
                reason=str(error), remaining=remaining,
            )
        finally:
            with self.provider.transaction(APP_ROLE) as unit:
                release_durable_runtime_lease_cursor(
                    unit.cursor, lease, checked_at=_utc(self.clock(), "rollover release clock"),
                )

    def _execute_owned(
        self,
        plan: EquityRolloverPlan,
        work: EquityRolloverWork,
        checked: datetime,
        remaining: int,
        fence: EquityRolloverFence,
    ) -> EquityRolloverResult:
        reference = work.action == REFERENCE_ACTION
        try:
            with self.provider.transaction(APP_ROLE, fence=fence) as unit:
                fence.verify(unit.cursor)
                reservations, attempt = _reserve_rollover_requests_cursor(
                    unit.cursor,
                    plan,
                    work,
                    checked_at=checked,
                    limits=self.limits,
                    calendar=self.calendar,
                    lease=fence.lease,
                    attempt_key_session=self.attempt_key_session,
                )
        except EquityRolloverBackoff as error:
            return EquityRolloverResult(
                "RETRY", checked, plan.target_session_date, work.key,
                reason=str(error), remaining=remaining, next_retry_at=error.next_retry_at,
            )
        except (ProviderBudgetExceeded, EquityPreparationBlockedError) as error:
            return EquityRolloverResult(
                "BLOCKED",
                checked,
                plan.target_session_date,
                work.key,
                reason=str(error),
                remaining=remaining,
            )

        def before_request(timeout_seconds: float) -> None:
            now = _utc(self.clock(), "rollover provider clock")
            deadline = min(
                fence.lease.lease_until, self.calendar.session_open(plan.target_session_date),
            )
            if now + timedelta(seconds=timeout_seconds + 5) >= deadline:
                raise EquityPreparationBlockedError("ROLLOVER_IO_BUDGET_EXHAUSTED")
            with self.provider.transaction(APP_ROLE, fence=fence) as unit:
                fence.verify(unit.cursor)
                if advanced_equity_live_priority_cursor(unit.cursor, checked_at=now):
                    raise EquityPreparationBlockedError("ACTIVE_STOCKS_INGRESS")

        request = EquityPreparationFetchRequest(
            replace(
                _rollover_claim(plan, work, checked, attempt, self.owner_id),
                lease_epoch=fence.lease.owner_epoch, lease_until=fence.lease.lease_until,
            ),
            checked,
            self.limits,
            provider_reservations=reservations,
            history_sessions=work.sessions if not reference else (),
            before_provider_request=before_request,
        )
        try:
            before_request(0)
            chunk = self.source.fetch(request)
            chunk.validate(request)
            if not chunk.complete:
                raise EquityPreparationSourceError(
                    "ROLLOVER_CHUNK_INCOMPLETE",
                    provider_requests=chunk.provider_requests,
                    response_bytes=chunk.response_bytes,
                )
        except (
            EquityPreparationBlockedError,
            EquityPreparationSourceError,
        ) as error:
            completed = _utc(self.clock(), "rollover failure clock")
            with self.provider.transaction(APP_ROLE, fence=fence) as unit:
                fence.verify(unit.cursor)
                reconcile_equity_preparation_provider_requests_cursor(
                    unit.cursor,
                    reservations,
                    provider_requests=error.provider_requests,
                    response_bytes=error.response_bytes,
                    checked_at=completed,
                    success=False,
                    failure_code=str(error),
                )
            return EquityRolloverResult(
                "RETRY",
                checked,
                plan.target_session_date,
                work.key,
                reason=str(error)[:160],
                remaining=remaining,
                provider_requests=error.provider_requests,
                response_bytes=error.response_bytes,
                next_retry_at=_rollover_retry_at(completed, attempt),
            )
        # R59 / universe sizing 3.2 (Nov 15): an inactive (delisted) SECURITY revision is always recorded, so the next
        # activation leaves the member out; an active one only when the identity is due for renewal.
        facts = tuple(
            fact
            for fact in chunk.reference_facts
            if work.renew_identity
            or fact.relation is not ReferenceFactRelation.SECURITY
            or dict(fact.values).get("active") is False
        )
        with self.provider.transaction(APP_ROLE, fence=fence) as unit:
            fence.verify(unit.cursor)
            reconcile_equity_preparation_provider_requests_cursor(
                unit.cursor,
                reservations,
                provider_requests=chunk.provider_requests,
                response_bytes=chunk.response_bytes,
                checked_at=_utc(self.clock(), "rollover completion clock"),
                success=True,
            )
            if facts:
                persist_reference_facts_cursor(unit.cursor, facts)
            if not reference and chunk.bars:
                persist_realtime_equity_bars_cursor(unit.cursor, chunk.bars)
        return EquityRolloverResult(
            "PROGRESSED",
            checked,
            plan.target_session_date,
            work.key,
            remaining=remaining - 1,
            provider_requests=chunk.provider_requests,
            response_bytes=chunk.response_bytes,
            persisted_bars=len(chunk.bars),
            persisted_reference_facts=len(facts),
        )


def _rollover_claim(
    plan: EquityRolloverPlan,
    work: EquityRolloverWork,
    checked: datetime,
    attempt: int,
    owner_id: UUID,
) -> EquityPreparationClaim:
    reference = work.action == REFERENCE_ACTION
    target: dict[str, object] = {
        "contract": "advanced-equity-rollover-v1",
        "effective_session_date": plan.target_session_date.isoformat(),
        "history_through_session": plan.completed_session_date.isoformat(),
    }
    if reference:
        # Nov 9: the window started at the completed session, so the adapter fell back to 180 days and each nightly
        # refresh re-recorded any split from that span (CRWD's July split) under a coverage row too narrow for
        # screening's 283 sessions; the wide row was then older than the newest split copy and screening dropped the
        # ticker. Cover the same span as preparation, the first retained adjusted session onward.
        target["window_start"] = build_realtime_equity_portal_history_plan(
            plan.completed_session_date,
        ).adjusted_sessions[0].isoformat()
        target["window_end"] = plan.target_session_date.isoformat()
    else:
        target["interval_sessions"] = {
            ADJUSTED_INTERVALS[work.action]: [
                session.isoformat() for session in work.sessions
            ],
        }
    return EquityPreparationClaim(
        revision_id=plan.revision_id,
        intent_id=work.member.intent_id,
        security_id=work.member.security_id,
        member_kind=work.member.member_kind,
        ticker=work.member.ticker,
        stage=(
            EquityPreparationStage.REFERENCE
            if reference
            else EquityPreparationStage.ADJUSTED_DAILY
        ),
        stage_order=0,
        target=target,
        watermark={},
        coverage={},
        attempts=attempt,
        failure_streak=0,
        lease_owner=owner_id,
        lease_epoch=1,
        lease_until=checked + timedelta(minutes=5),
        source_cohort_id=plan.source_cohort_id,
        instrument_id=work.member.instrument_id,
    )


def _reserve_rollover_requests_cursor(
    cursor,
    plan: EquityRolloverPlan,
    work: EquityRolloverWork,
    *,
    checked_at: datetime,
    limits: EquityPreparationLimits,
    calendar: OptionExchangeCalendar,
    lease: DurableRuntimeLease,
    attempt_key_session: bool = False,
) -> tuple[tuple[ProviderRequestReservation, ...], int]:
    reference = work.action == REFERENCE_ACTION
    slots = 3 if reference else 1
    lane = (
        ProviderRequestLane.REFERENCE
        if reference
        else ProviderRequestLane.EQUITY_HISTORY
    )
    authorization_reference = rollover_authorization_reference(plan, work, by_session=attempt_key_session)
    cursor.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
        (authorization_reference,),
    )
    cursor.execute(
        "SELECT request_id,attempt,state,reserved_at,completed_at,request_sha256 "
        "FROM rt.provider_request_ledger WHERE authorization_reference=%s "
        "AND attempt=(SELECT max(attempt) FROM rt.provider_request_ledger "
        "WHERE authorization_reference=%s) ORDER BY request_id",
        (authorization_reference, authorization_reference),
    )
    latest = tuple(cursor.fetchall())
    if any(row[2] == "RESERVED" for row in latest):
        raise EquityPreparationBlockedError("ROLLOVER_UNRECONCILED_RESERVATION")
    attempt = max((int(row[1]) for row in latest), default=0) + 1
    if attempt > ROLLOVER_MAXIMUM_ATTEMPTS:
        raise ProviderBudgetExceeded("rollover request attempts exhausted")
    if latest:
        retry_at = _rollover_retry_at(
            max(row[4] or row[3] for row in latest), attempt - 1,
        )
        if checked_at < retry_at:
            raise EquityRolloverBackoff(retry_at)
    cursor.execute(
        "SELECT 1 FROM rt.worker_leases WHERE resource_key=%s "
        "AND owner_id=%s AND owner_epoch=%s AND lease_until>clock_timestamp()",
        (lease.resource_key, str(lease.owner_id), lease.owner_epoch),
    )
    if cursor.fetchone() is None:
        raise WriteFenceRejected("ROLLOVER_LEASE_LOST")
    scope = ProviderBudgetScope(
        account_alias="MASSIVE_ADVANCED",
        session_date=plan.target_session_date,
        authorization_reference=authorization_reference,
        provider_authorization_reference="MASSIVE_ADVANCED_ACCOUNT",
        expected_cost="EXISTING_SUBSCRIPTION",
        request_ceiling=slots * ROLLOVER_MAXIMUM_ATTEMPTS,
        decoded_byte_ceiling=(
            limits.maximum_response_bytes_per_chunk
            * ROLLOVER_MAXIMUM_ATTEMPTS
        ),
        account_request_ceiling=limits.maximum_account_requests,
        account_decoded_byte_ceiling=(
            limits.maximum_account_response_bytes
        ),
        lanes=frozenset({lane}),
        authorized_until=calendar.session_close(plan.target_session_date),
        policy_version="advanced-equity-rollover-budget-v1",
    )
    base_bytes, remainder = divmod(
        limits.maximum_response_bytes_per_chunk,
        slots,
    )
    reservations = []
    for slot in range(slots):
        reserved_bytes = base_bytes + (1 if slot < remainder else 0)
        base = ProviderRequestReservation(
            request_id=uuid5(
                NAMESPACE_URL,
                "advanced-equity-rollover-request:"
                f"{authorization_reference}:{attempt}:{slot}",
            ),
            account_alias=scope.account_alias,
            lane=lane,
            endpoint_class=f"ROLLOVER_{work.action}"[:48],
            request_sha256=_rollover_request_sha256(
                authorization_reference, attempt, slot, work,
                lease.owner_id, lease.owner_epoch,
            ),
            reserved_at=checked_at,
            attempt=attempt,
            cohort_id=plan.source_cohort_id,
        )
        reserve_coordinated_provider_request_cursor(
            cursor,
            scope,
            base,
            reserved_response_bytes=reserved_bytes,
            account_wide=True,
        )
        reservations.append(
            scope.bind(base, reserved_response_bytes=reserved_bytes)
        )
    return tuple(reservations), attempt


def _rollover_retry_at(completed_at: datetime, attempt: int) -> datetime:
    return completed_at + timedelta(seconds=min(
        ROLLOVER_RETRY_MAXIMUM_SECONDS,
        ROLLOVER_RETRY_INITIAL_SECONDS * (2 ** (attempt - 1)),
    ))


def _recover_rollover_reservations_cursor(
    cursor,
    plan: EquityRolloverPlan,
    work: EquityRolloverWork,
    *,
    checked_at: datetime,
    previous_lease: DurableRuntimeLease | None,
    attempt_key_session: bool = False,
) -> None:
    authorization_reference = rollover_authorization_reference(plan, work, by_session=attempt_key_session)
    cursor.execute(
        "SELECT attempt,request_sha256 FROM rt.provider_request_ledger "
        "WHERE state='RESERVED' AND authorization_reference=%s FOR UPDATE",
        (authorization_reference,),
    )
    reserved = tuple(cursor.fetchall())
    if not reserved:
        return
    slots = 3 if work.action == REFERENCE_ACTION else 1
    if (
        previous_lease is None
        or previous_lease.lease_until > checked_at
        or any(
            str(digest) not in {
                _rollover_request_sha256(
                    authorization_reference, int(attempt), slot, work,
                    previous_lease.owner_id, previous_lease.owner_epoch,
                )
                for slot in range(slots)
            }
            for attempt, digest in reserved
        )
    ):
        raise EquityPreparationBlockedError("ROLLOVER_UNPROVEN_RESERVATION_OWNER")
    cursor.execute(
        "UPDATE rt.provider_request_ledger "
        "SET state='AMBIGUOUS',failure_code='ROLLOVER_PROCESS_LOST' "
        "WHERE state='RESERVED' AND authorization_reference=%s",
        (authorization_reference,),
    )


def _rollover_request_sha256(
    authorization_reference: str,
    attempt: int,
    slot: int,
    work: EquityRolloverWork,
    owner_id: UUID,
    owner_epoch: int,
) -> str:
    return canonical_sha256({
        "contract": "advanced-equity-rollover-request-v2",
        "authorization_reference": authorization_reference,
        "attempt": attempt,
        "slot": slot,
        "sessions": work.sessions,
        "lease_owner": owner_id,
        "lease_epoch": owner_epoch,
    })
