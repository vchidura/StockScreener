"""Which stored publication the portal serves when a reader names no cohort.

A cohort remains the integrity identity of every stored row and every explicit
read. Each session has its own cohort, so "latest" is resolved here from durable
state instead of being compiled into a client. The pointer moves only when a
release exists, so a new session never blanks the prior session's publication.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from uuid import UUID

import exchange_calendars

from .session_close_run import MODE_ON, session_close_run_mode


PORTAL_IDENTITY_CONTRACT = "realtime-portal-current-v1"
PORTAL_IDENTITY_SESSION_LIMIT = 32
CURRENT = "CURRENT"
PRIOR_SESSION = "PRIOR_SESSION"
AWAITING_FIRST_RELEASE = "AWAITING_FIRST_RELEASE"
CLOSING_PENDING = "CLOSING_PENDING"


def _utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class PortalPublicationIdentity:
    cohort_id: UUID
    session_date: date
    status: str
    latest_session_date: date
    release_id: UUID | None = None
    cutoff: datetime | None = None

    def payload(self) -> dict[str, object]:
        return {
            "cohort_id": str(self.cohort_id),
            "session_date": self.session_date.isoformat(),
            "status": self.status,
            "latest_session_date": self.latest_session_date.isoformat(),
            "release_id": (
                None if self.release_id is None else str(self.release_id)
            ),
            "cutoff": None if self.cutoff is None else self.cutoff.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class PortalIdentity:
    equity: PortalPublicationIdentity | None
    options: PortalPublicationIdentity | None
    session_cohorts: Mapping[str, UUID]
    options_session_cohorts: Mapping[str, UUID] = field(
        default_factory=dict,
    )

    def payload(
        self,
        available_by: datetime,
        *,
        options_reads_enabled: bool,
    ) -> dict[str, object]:
        return {
            "contract": PORTAL_IDENTITY_CONTRACT,
            "available_by": available_by.isoformat(),
            "equity": None if self.equity is None else self.equity.payload(),
            "options": (
                None
                if self.options is None or not options_reads_enabled
                else self.options.payload()
            ),
            "options_reads_enabled": options_reads_enabled,
            "session_cohorts": {
                session: str(cohort)
                for session, cohort in sorted(self.session_cohorts.items())
            },
            "options_session_cohorts": (
                {}
                if not options_reads_enabled
                else {
                    session: str(cohort)
                    for session, cohort in sorted(
                        self.options_session_cohorts.items()
                    )
                }
            ),
            "provider_fetch_performed": False,
        }


def _row(row, names: tuple[str, ...]) -> dict[str, object]:
    if isinstance(row, Mapping):
        return {name: row[name] for name in names}
    return dict(zip(names, row, strict=True))


_EQUITY_NAMES = (
    "cohort_id",
    "session_date",
    "release_id",
    "cutoff",
    "release_session_date",
)
_EQUITY_CLOSE_NAMES = (*_EQUITY_NAMES, "session_close_published")
_OPTIONS_NAMES = ("cohort_id", "release_id", "cutoff", "session_date")


def load_portal_identity_cursor(
    cursor,
    *,
    available_by: datetime,
) -> PortalIdentity:
    """Only desired-state cohorts are served; one-shot and diagnostic cohorts are
    reachable solely by naming them."""
    available = _utc(available_by, "available_by")
    split_close = session_close_run_mode() == MODE_ON
    close_status = (
        ",EXISTS (SELECT 1 FROM rt.portal_releases AS closing "
        "WHERE closing.cohort_id=snapshot.cohort_id "
        "AND closing.provider_tier='MASSIVE_ADVANCED' "
        "AND closing.release_class='SESSION_CLOSE' "
        "AND closing.session_date=snapshot.session_date "
        "AND closing.created_at<=%s) AS session_close_published "
        if split_close
        else " "
    )
    cursor.execute(
        "SELECT snapshot.cohort_id::text AS cohort_id,snapshot.session_date,"
        "pointer.release_id::text AS release_id,pointer.cutoff,"
        "pointer.session_date AS release_session_date"
        + close_status
        + "FROM rt.realtime_desired_session_snapshots AS snapshot "
        "LEFT JOIN rt.portal_release_current AS pointer "
        "ON pointer.cohort_id=snapshot.cohort_id "
        "AND pointer.provider_tier='MASSIVE_ADVANCED' "
        "AND pointer.cutoff<=%s "
        "WHERE snapshot.materialized_at<=%s "
        "ORDER BY snapshot.session_date DESC,snapshot.materialized_at DESC,"
        "snapshot.cohort_id LIMIT %s",
        (
            *((available,) if split_close else ()),
            available,
            available,
            PORTAL_IDENTITY_SESSION_LIMIT,
        ),
    )
    equity_names = _EQUITY_CLOSE_NAMES if split_close else _EQUITY_NAMES
    rows = tuple(_row(row, equity_names) for row in cursor.fetchall())
    session_cohorts: dict[str, UUID] = {}
    for row in rows:
        session_cohorts.setdefault(
            row["session_date"].isoformat(),
            UUID(str(row["cohort_id"])),
        )
    equity = None
    if rows:
        latest = rows[0]["session_date"]
        published = next(
            (row for row in rows if row["release_id"] is not None),
            None,
        )
        equity = (
            PortalPublicationIdentity(
                cohort_id=UUID(str(rows[0]["cohort_id"])),
                session_date=latest,
                status=AWAITING_FIRST_RELEASE,
                latest_session_date=latest,
            )
            if published is None
            else _published_equity_identity(
                published,
                latest=latest,
                split_close=split_close,
            )
        )
    # Options readers require an enabled read pin, so only a pinned release
    # can be served; the pin is also what the Options API role may read.
    cursor.execute(
        "SELECT pin.cohort_id::text AS cohort_id,"
        "pin.release_id::text AS release_id,pin.release_cutoff AS cutoff,"
        "release.session_date "
        "FROM rt.advanced_options_read_pins AS pin "
        "JOIN rt.portal_releases AS release "
        "ON release.release_id=pin.release_id "
        "AND release.cutoff=pin.release_cutoff "
        "WHERE pin.enabled AND pin.release_cutoff<=%s "
        "ORDER BY pin.release_cutoff DESC,pin.cohort_id LIMIT %s",
        (available, PORTAL_IDENTITY_SESSION_LIMIT),
    )
    pinned = tuple(
        _row(row, _OPTIONS_NAMES)
        for row in cursor.fetchall()
    )
    options_session_cohorts: dict[str, UUID] = {}
    for row in pinned:
        options_session_cohorts.setdefault(
            row["session_date"].isoformat(),
            UUID(str(row["cohort_id"])),
        )
    options = None
    if pinned:
        row = pinned[0]
        options = PortalPublicationIdentity(
            cohort_id=UUID(str(row["cohort_id"])),
            session_date=row["session_date"],
            status=CURRENT,
            latest_session_date=row["session_date"],
            release_id=UUID(str(row["release_id"])),
            cutoff=_utc(row["cutoff"], "Options release cutoff"),
        )
    return PortalIdentity(
        equity,
        options,
        session_cohorts,
        options_session_cohorts,
    )


def _published_equity_identity(
    published: Mapping[str, object],
    *,
    latest: date,
    split_close: bool,
) -> PortalPublicationIdentity:
    cutoff = _utc(published["cutoff"], "release cutoff")
    status = (
        CURRENT
        if published["session_date"] == latest
        else PRIOR_SESSION
    )
    if status == CURRENT and split_close:
        close = exchange_calendars.get_calendar("XNYS").session_close(
            str(published["session_date"])
        ).to_pydatetime()
        if (
            cutoff >= close
            and not published["session_close_published"]
        ):
            status = CLOSING_PENDING
    return PortalPublicationIdentity(
        cohort_id=UUID(str(published["cohort_id"])),
        session_date=published["release_session_date"],
        status=status,
        latest_session_date=latest,
        release_id=UUID(str(published["release_id"])),
        cutoff=cutoff,
    )


class PortalIdentityRepository:
    def __init__(self, cursor_factory: Callable) -> None:
        if not callable(cursor_factory):
            raise TypeError("portal identity cursor factory is invalid")
        self._cursor_factory = cursor_factory

    def current(self, *, available_by: datetime) -> PortalIdentity:
        with self._cursor_factory() as cursor:
            return load_portal_identity_cursor(
                cursor,
                available_by=available_by,
            )
