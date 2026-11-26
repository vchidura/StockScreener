"""Durable V2 provider request and decoded-byte admission."""
from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from uuid import UUID

from .acquisition_ledger import (
    ProviderRequestLane,
    ProviderRequestReservation,
    reserve_provider_request_cursor,
)
from .contracts import canonical_sha256


class ProviderBudgetExceeded(RuntimeError):
    pass


# Nov 26 2026 (user): the provider's real-time data package sets no request limit on the API, so the account ceiling is
# no longer a budget. It stays only as a runaway guard (a loop that requests without end stops here): 1,000,000 requests
# per session date, against ~43,000 used on Nov 25. Was 64,000. The per-lane scope ceilings (breadth, REST trades) stay
# separate settings. A raised value can meet rows stamped with the old one in the same session date: see
# `account_provider_budget_status_cursor` (raise-only transition).
MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING = 1_000_000
# The byte guard is accounted per request (each reservation books its lane's worst-case response size: 4 MB for a
# chain page, 2 MB for a trades page), so it scales with the request guard: 4 TiB = 1,000,000 x ~4 MB. Was 512 GiB,
# which alone would have capped chain requests at ~137,000 per session.
MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING = (
    4 * 1024 * 1024 * 1024 * 1024
)


@dataclass(frozen=True, slots=True)
class ProviderBudgetScope:
    account_alias: str
    session_date: date
    authorization_reference: str
    provider_authorization_reference: str
    expected_cost: str
    request_ceiling: int
    decoded_byte_ceiling: int
    lanes: frozenset[ProviderRequestLane]
    authorized_until: datetime
    policy_version: str = "v2-provider-budget-v1"
    account_request_ceiling: int | None = None
    account_decoded_byte_ceiling: int | None = None

    def __post_init__(self) -> None:
        for name in (
            "account_alias",
            "authorization_reference",
            "provider_authorization_reference",
            "expected_cost",
            "policy_version",
        ):
            value = getattr(self, name).strip()
            if not value:
                raise ValueError(f"{name} cannot be blank")
            object.__setattr__(self, name, value)
        if not isinstance(self.session_date, date):
            raise TypeError("session_date must be a date")
        if (
            self.authorized_until.tzinfo is None
            or self.authorized_until.utcoffset() is None
        ):
            raise ValueError("authorized_until must be timezone-aware")
        object.__setattr__(
            self,
            "authorized_until",
            self.authorized_until.astimezone(timezone.utc),
        )
        if (
            type(self.request_ceiling) is not int
            or self.request_ceiling <= 0
            or type(self.decoded_byte_ceiling) is not int
            or self.decoded_byte_ceiling <= 0
            or not self.lanes
            or any(
                not isinstance(lane, ProviderRequestLane)
                for lane in self.lanes
            )
            or (
                (self.account_request_ceiling is None)
                != (self.account_decoded_byte_ceiling is None)
            )
            or self.account_request_ceiling is not None
            and (
                type(self.account_request_ceiling) is not int
                or type(self.account_decoded_byte_ceiling) is not int
                or self.account_request_ceiling < self.request_ceiling
                or self.account_decoded_byte_ceiling
                < self.decoded_byte_ceiling
            )
        ):
            raise ValueError("provider budget limits or lanes are invalid")

    @property
    def effective_account_request_ceiling(self) -> int:
        return (
            self.request_ceiling
            if self.account_request_ceiling is None
            else self.account_request_ceiling
        )

    @property
    def effective_account_decoded_byte_ceiling(self) -> int:
        return (
            self.decoded_byte_ceiling
            if self.account_decoded_byte_ceiling is None
            else self.account_decoded_byte_ceiling
        )

    @property
    def sha256(self) -> str:
        identity = {
            "policy_version": self.policy_version,
            "account_alias": self.account_alias,
            "session_date": self.session_date,
            "authorization_reference": self.authorization_reference,
            "provider_authorization_reference": (
                self.provider_authorization_reference
            ),
            "expected_cost": self.expected_cost,
            "request_ceiling": self.request_ceiling,
            "decoded_byte_ceiling": self.decoded_byte_ceiling,
            "lanes": tuple(sorted(lane.value for lane in self.lanes)),
            "authorized_until": self.authorized_until,
        }
        if self.account_request_ceiling is not None:
            identity["account_request_ceiling"] = (
                self.account_request_ceiling
            )
            identity["account_decoded_byte_ceiling"] = (
                self.account_decoded_byte_ceiling
            )
        return canonical_sha256(identity)

    def bind(
        self,
        reservation: ProviderRequestReservation,
        *,
        reserved_response_bytes: int,
    ) -> ProviderRequestReservation:
        if reservation.account_alias != self.account_alias:
            raise ValueError("request account does not match its budget scope")
        if reservation.lane not in self.lanes:
            raise ValueError("request lane is outside its budget scope")
        return replace(
            reservation,
            budget_scope_sha256=self.sha256,
            budget_session_date=self.session_date,
            authorization_reference=self.authorization_reference,
            reserved_response_bytes=reserved_response_bytes,
            account_request_ceiling=(
                self.effective_account_request_ceiling
            ),
            account_decoded_byte_ceiling=(
                self.effective_account_decoded_byte_ceiling
            ),
        )


@dataclass(frozen=True, slots=True)
class ProviderBudgetStatus:
    account_alias: str
    session_date: date
    request_ceiling: int
    decoded_byte_ceiling: int
    requests_reserved: int
    bytes_reserved: int
    reserved: int
    complete: int
    failed: int
    ambiguous: int

    @property
    def requests_remaining(self) -> int:
        return self.request_ceiling - self.requests_reserved

    @property
    def bytes_remaining(self) -> int:
        return self.decoded_byte_ceiling - self.bytes_reserved


@dataclass(frozen=True, slots=True)
class ProviderBudgetAdmission:
    request_id: UUID
    newly_reserved: bool
    state: str
    status: ProviderBudgetStatus


def _budget_status_cursor(
    cursor,
    *,
    account_alias: str,
    session_date: date,
    expected_scope_sha256: str,
    expected_request_ceiling: int,
    expected_byte_ceiling: int,
    expected_account_request_ceiling: int,
    expected_account_byte_ceiling: int,
) -> ProviderBudgetStatus:
    cursor.execute(
        "SELECT COUNT(*), COALESCE(SUM(reserved_response_bytes),0), "
        "COUNT(*) FILTER (WHERE state='RESERVED'), "
        "COUNT(*) FILTER (WHERE state='COMPLETE'), "
        "COUNT(*) FILTER (WHERE state='FAILED'), "
        "COUNT(*) FILTER (WHERE state='AMBIGUOUS'), "
        "MIN(account_request_ceiling), MAX(account_request_ceiling), "
        "MIN(account_decoded_byte_ceiling), MAX(account_decoded_byte_ceiling) "
        "FROM rt.provider_request_ledger "
        "WHERE account_alias=%s AND budget_session_date=%s "
        "AND budget_scope_sha256=%s",
        (account_alias, session_date, expected_scope_sha256),
    )
    (
        requests_reserved,
        bytes_reserved,
        reserved,
        complete,
        failed,
        ambiguous,
        minimum_requests,
        maximum_requests,
        minimum_bytes,
        maximum_bytes,
    ) = cursor.fetchone()
    if requests_reserved and (
        minimum_requests != expected_account_request_ceiling
        or maximum_requests != expected_account_request_ceiling
        or minimum_bytes != expected_account_byte_ceiling
        or maximum_bytes != expected_account_byte_ceiling
    ):
        raise ValueError(
            "provider budget ceilings conflict for this authorization scope"
        )
    return ProviderBudgetStatus(
        account_alias,
        session_date,
        expected_request_ceiling,
        expected_byte_ceiling,
        int(requests_reserved),
        int(bytes_reserved),
        int(reserved),
        int(complete),
        int(failed),
        int(ambiguous),
    )


def provider_budget_status_cursor(
    cursor,
    scope: ProviderBudgetScope,
) -> ProviderBudgetStatus:
    return _budget_status_cursor(
        cursor,
        account_alias=scope.account_alias,
        session_date=scope.session_date,
        expected_scope_sha256=scope.sha256,
        expected_request_ceiling=scope.request_ceiling,
        expected_byte_ceiling=scope.decoded_byte_ceiling,
        expected_account_request_ceiling=(
            scope.effective_account_request_ceiling
        ),
        expected_account_byte_ceiling=(
            scope.effective_account_decoded_byte_ceiling
        ),
    )


def account_provider_budget_status_cursor(
    cursor,
    scope: ProviderBudgetScope,
) -> ProviderBudgetStatus:
    cursor.execute(
        "SELECT COUNT(*),COALESCE(SUM(reserved_response_bytes),0),"
        "COUNT(*) FILTER (WHERE state='RESERVED'),"
        "COUNT(*) FILTER (WHERE state='COMPLETE'),"
        "COUNT(*) FILTER (WHERE state='FAILED'),"
        "COUNT(*) FILTER (WHERE state='AMBIGUOUS'),"
        "MIN(account_request_ceiling),MAX(account_request_ceiling),"
        "MIN(account_decoded_byte_ceiling),"
        "MAX(account_decoded_byte_ceiling) "
        "FROM rt.provider_request_ledger "
        "WHERE account_alias=%s AND budget_session_date=%s "
        "AND budget_scope_sha256 IS NOT NULL",
        (scope.account_alias, scope.session_date),
    )
    row = cursor.fetchone()
    values = tuple(int(value) for value in row[:6])
    # Nov 26 2026: a session date may already hold rows stamped with a LOWER account ceiling (e.g. the evening
    # rollover reserved under 64,000 before the services moved to 1,000,000). A raise is accepted: every row counts
    # against the current, higher ceiling. A lower ceiling than one already stamped is still refused, so an older
    # process can never undercut a newer one.
    if values[0] and (
        row[6] is None
        or row[8] is None
        or row[7] > scope.effective_account_request_ceiling
        or row[9] > scope.effective_account_decoded_byte_ceiling
    ):
        raise ValueError(
            "provider account ceilings conflict for this session"
        )
    return ProviderBudgetStatus(
        scope.account_alias,
        scope.session_date,
        scope.effective_account_request_ceiling,
        scope.effective_account_decoded_byte_ceiling,
        *values,
    )


# Nov 26 2026: counting the ledger once per reservation made every request cost O(session rows) under the account-wide
# advisory lock: on Nov 25 one account count took ~185 ms on 43,000 rows, the REST trade pass's six workers queued on
# it and its passes grew from ~7 s (14:00 UTC) to ~31 s (20:00 UTC), nearly all of it ledger time. The ceilings are
# now runaway guards (see above), so a process keeps its own running count and re-counts exactly only every
# _RESYNC_RESERVATIONS reservations, every _RESYNC_SECONDS, and on every reservation that comes within
# _NEAR_CEILING_MARGIN of a ceiling (where the decision must be exact). Between re-counts another process's
# reservations are not seen yet: the guard is approximate by at most their volume in _RESYNC_SECONDS, far below any
# ceiling's margin. REALTIME_V2_PROVIDER_BUDGET_COUNT_MODE=EXACT restores the per-reservation count (no rebuild).
PROVIDER_BUDGET_COUNT_MODE_SETTING = "REALTIME_V2_PROVIDER_BUDGET_COUNT_MODE"
_COUNT_MODES = ("CACHED", "EXACT")
_RESYNC_RESERVATIONS = 250
_RESYNC_SECONDS = 30.0
_NEAR_CEILING_SHARE = 0.02
_NEAR_CEILING_MINIMUM = 500
_COUNT_LOCK = threading.Lock()
_COUNTS: dict[tuple, list] = {}  # key -> [status, reservations since the exact count, monotonic time of that count]


def provider_budget_count_mode(environ=None) -> str:
    """CACHED (default; unset or blank) or EXACT. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(PROVIDER_BUDGET_COUNT_MODE_SETTING)
    value = (raw or "").strip().upper() or "CACHED"
    if value not in _COUNT_MODES:
        raise ValueError(f"{PROVIDER_BUDGET_COUNT_MODE_SETTING} must be CACHED or EXACT, not {raw!r}")
    return value


def reset_provider_budget_counts() -> None:
    """Forget every running count (tests; a process that wants an exact count next time)."""
    with _COUNT_LOCK:
        _COUNTS.clear()


def _near(used: int, incoming: int, ceiling: int) -> bool:
    margin = max(_NEAR_CEILING_MINIMUM, int(ceiling * _NEAR_CEILING_SHARE))
    return used + incoming + margin >= ceiling


def _counted_status(key, exact_status, *, request_ceiling: int, byte_ceiling: int, incoming_bytes: int,
                    exact: bool) -> ProviderBudgetStatus:
    if exact:
        return exact_status()
    with _COUNT_LOCK:
        entry = _COUNTS.get(key)
        if (
            entry is None
            or entry[1] >= _RESYNC_RESERVATIONS
            or time.monotonic() - entry[2] >= _RESYNC_SECONDS
            or _near(entry[0].requests_reserved, 1, request_ceiling)
            or _near(entry[0].bytes_reserved, incoming_bytes, byte_ceiling)
        ):
            status = exact_status()
            _COUNTS[key] = [status, 0, time.monotonic()]
            return status
        return entry[0]


def _count_reservation(key, reserved_bytes: int) -> None:
    with _COUNT_LOCK:
        entry = _COUNTS.get(key)
        if entry is None:
            return
        status = entry[0]
        entry[0] = replace(
            status,
            requests_reserved=status.requests_reserved + 1,
            bytes_reserved=status.bytes_reserved + reserved_bytes,
            reserved=status.reserved + 1,
        )
        entry[1] += 1


def reserve_coordinated_provider_request_cursor(
    cursor,
    scope: ProviderBudgetScope,
    reservation: ProviderRequestReservation,
    *,
    reserved_response_bytes: int,
    account_wide: bool = False,
) -> ProviderBudgetAdmission:
    if scope.account_alias == "MASSIVE_ADVANCED" and not account_wide:
        raise ValueError(
            "MASSIVE_ADVANCED reservations require account-wide enforcement"
        )
    coordinated = scope.bind(
        reservation,
        reserved_response_bytes=reserved_response_bytes,
    )
    cursor.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
        (
            "v2-provider-budget:"
            f"{scope.account_alias}:{scope.session_date.isoformat()}",
        ),
    )
    cursor.execute(
        "SELECT state FROM rt.provider_request_ledger WHERE request_id=%s",
        (str(coordinated.request_id),),
    )
    existing = cursor.fetchone()
    if existing is not None:
        reserve_provider_request_cursor(cursor, coordinated)
        return ProviderBudgetAdmission(
            coordinated.request_id,
            False,
            str(existing[0]),
            (
                account_provider_budget_status_cursor(cursor, scope)
                if account_wide
                else provider_budget_status_cursor(cursor, scope)
            ),
        )
    exact = provider_budget_count_mode() == "EXACT"
    scope_key = ("scope", scope.account_alias, scope.session_date, scope.sha256)
    scope_status = _counted_status(
        scope_key,
        lambda: provider_budget_status_cursor(cursor, scope),
        request_ceiling=scope.request_ceiling,
        byte_ceiling=scope.decoded_byte_ceiling,
        incoming_bytes=coordinated.reserved_response_bytes,
        exact=exact,
    )
    if scope_status.requests_reserved + 1 > scope.request_ceiling:
        raise ProviderBudgetExceeded(
            "provider scope request ceiling is exhausted"
        )
    if (
        scope_status.bytes_reserved + coordinated.reserved_response_bytes
        > scope.decoded_byte_ceiling
    ):
        raise ProviderBudgetExceeded(
            "provider scope decoded-byte ceiling is exhausted"
        )
    status = scope_status
    account_key = ("account", scope.account_alias, scope.session_date)
    if account_wide:
        account_status = _counted_status(
            account_key,
            lambda: account_provider_budget_status_cursor(cursor, scope),
            request_ceiling=scope.effective_account_request_ceiling,
            byte_ceiling=scope.effective_account_decoded_byte_ceiling,
            incoming_bytes=coordinated.reserved_response_bytes,
            exact=exact,
        )
        if (
            account_status.requests_reserved + 1
            > scope.effective_account_request_ceiling
        ):
            raise ProviderBudgetExceeded(
                "provider account request ceiling is exhausted"
            )
        if (
            account_status.bytes_reserved
            + coordinated.reserved_response_bytes
            > scope.effective_account_decoded_byte_ceiling
        ):
            raise ProviderBudgetExceeded(
                "provider account decoded-byte ceiling is exhausted"
            )
        status = account_status
    reserve_provider_request_cursor(cursor, coordinated)
    if not exact:
        _count_reservation(scope_key, coordinated.reserved_response_bytes)
        if account_wide:
            _count_reservation(account_key, coordinated.reserved_response_bytes)
    return ProviderBudgetAdmission(
        coordinated.request_id,
        True,
        "RESERVED",
        ProviderBudgetStatus(
            status.account_alias,
            status.session_date,
            status.request_ceiling,
            status.decoded_byte_ceiling,
            status.requests_reserved + 1,
            status.bytes_reserved + coordinated.reserved_response_bytes,
            status.reserved + 1,
            status.complete,
            status.failed,
            status.ambiguous,
        ),
    )
