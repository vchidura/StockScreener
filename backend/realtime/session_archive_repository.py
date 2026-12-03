"""PostgreSQL repository for the session archive worker (rt schema of the v2 baseline).

Every read of one session runs in one repeatable-read, read-only transaction, so the
archive is a consistent snapshot and never blocks a writer. Detach and drop use their own
autocommit connection. Rows are read with SELECT * so a stored row is archived exactly as
it is stored, including any column added later.
"""
from __future__ import annotations

import json
import logging
import os
import re
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from typing import Any, Callable, Iterator, Mapping, Sequence
from uuid import NAMESPACE_URL, UUID, uuid5

import psycopg2.errors
from psycopg2 import sql
from psycopg2.extensions import ISOLATION_LEVEL_REPEATABLE_READ
from psycopg2.extras import RealDictCursor

from .session_archive import (
    DETECTOR_EVALUATIONS,
    OPTION_ALERTS,
    OPTION_FLOW_CLUSTERS,
    OPTION_FLOW_EVENTS,
    STOCK_ALERTS,
    ArchiveRecord,
    ArchiveRow,
    to_jsonable,
)
from .session_archive_worker import AlertHorizon, PartitionHealth, PartitionInfo, PartitionPolicy

LOGGER = logging.getLogger(__name__)

MARKET_TIME_ZONE = "America/New_York"
TERMINAL_STATUSES = ("TARGET", "STOP", "EXPIRED")

# r206 maint (row 3, Dec 3 2026). A pending detach is completed with DETACH PARTITION ... FINALIZE, which first takes
# SHARE UPDATE EXCLUSIVE on the parent and ACCESS EXCLUSIVE on the partition and then waits for EVERY transaction of the
# database that holds a snapshot (PostgreSQL WaitForOlderSnapshots: any table, any role), each wait cut at lock_timeout.
# One transaction of another service holding a snapshot for >= 10 s (a backup, a long repeatable-read read) therefore
# fails it every cycle, while DETACH ... CONCURRENTLY waits only for the lockers of the parent (Dec 1 20:34 - Dec 2 09:43:
# PARTITION_DROP_FAILED / LockNotAvailable each cycle; the same FINALIZE without a lock_timeout by hand passed).
# REALTIME_V2_RETENTION_FINALIZE_DRAIN: OFF (unset / blank) = the DDL path exactly as before; RECORD = the same DDL, and on
# a lock timeout the transactions that held it are named (log line + alarm detail) and watched, holding no lock, until
# they end or the budget runs out (what ON would wait for); ON = before FINALIZE, wait holding NO lock until every
# transaction that held a snapshot when the wait began has ended (bounded), then FINALIZE with the same 10 s
# lock_timeout, retried within the budget; a CONCURRENTLY whose second step timed out is finalized the same way in the
# same cycle. A real holder past the budget leaves the partition pending: one clear line, the alarm names it, the next
# cycle retries.
FINALIZE_DRAIN_SETTING = "REALTIME_V2_RETENTION_FINALIZE_DRAIN"
FINALIZE_DRAIN_OFF = "OFF"
FINALIZE_DRAIN_RECORD = "RECORD"
FINALIZE_DRAIN_ON = "ON"
FINALIZE_DRAIN_MODES = (FINALIZE_DRAIN_OFF, FINALIZE_DRAIN_RECORD, FINALIZE_DRAIN_ON)
FINALIZE_DRAIN_BUDGET_SECONDS = 90.0
FINALIZE_DRAIN_POLL_SECONDS = 0.5
FINALIZE_DRAIN_ATTEMPTS = 3
# lock_not_available 55P03 (lock_timeout) and query_canceled 57014 (statement_timeout): the DDL waited on another
# transaction.
_LOCK_WAIT_ERRORS = (psycopg2.errors.LockNotAvailable, psycopg2.errors.QueryCanceled)
# Every other transaction of this database that holds a snapshot, with the virtual transaction FINALIZE would wait on.
# backend_xmin, pid, application_name and the virtualxid lock are visible to any role; backend_type / state / xact_start
# only to a role with pg_read_all_stats (NULL otherwise). Autovacuum is excluded as FINALIZE excludes it.
_SNAPSHOT_HOLDERS = (
    "SELECT a.pid, l.virtualxid, coalesce(a.application_name, ''), coalesce(a.backend_type, ''), "
    "coalesce(a.state, ''), extract(epoch FROM clock_timestamp() - a.xact_start)::float8 "
    "FROM pg_stat_activity a JOIN pg_locks l ON l.pid = a.pid AND l.locktype = 'virtualxid' AND l.granted "
    "AND l.virtualxid = l.virtualtransaction "
    "WHERE a.datname = current_database() AND a.pid <> pg_backend_pid() AND a.backend_xmin IS NOT NULL "
    "AND a.backend_type IS DISTINCT FROM 'autovacuum worker' ORDER BY a.pid"
)
_OPEN_VIRTUAL_TRANSACTIONS = (
    "SELECT pid, virtualxid FROM pg_locks WHERE locktype = 'virtualxid' AND granted "
    "AND virtualxid = virtualtransaction AND pid = ANY(%s)"
)
_PARENT_LOCKERS = (
    "SELECT DISTINCT l.pid, coalesce(a.application_name, '') FROM pg_locks l "
    "LEFT JOIN pg_stat_activity a ON a.pid = l.pid "
    "WHERE l.locktype = 'relation' AND l.granted AND l.relation = to_regclass(%s) AND l.pid <> pg_backend_pid() "
    "ORDER BY l.pid"
)


def finalize_drain_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V2_RETENTION_FINALIZE_DRAIN`: OFF (unset, blank), RECORD or ON; anything else raises."""
    raw = (os.environ if environ is None else environ).get(FINALIZE_DRAIN_SETTING)
    value = (raw or "").strip().upper()
    if value in ("", FINALIZE_DRAIN_OFF):
        return FINALIZE_DRAIN_OFF
    if value in (FINALIZE_DRAIN_RECORD, FINALIZE_DRAIN_ON):
        return value
    raise ValueError(f"{FINALIZE_DRAIN_SETTING} must be OFF, RECORD or ON, not {raw!r}")


@dataclass(frozen=True, slots=True)
class SnapshotHolder:
    """A transaction of another backend that held a snapshot when the drain began."""
    pid: int
    virtualxid: str
    application_name: str
    backend_type: str
    state: str
    transaction_age_seconds: float | None  # None when the role may not read xact_start

    def as_dict(self, seen_seconds: float | None = None) -> dict[str, object]:
        payload: dict[str, object] = {
            "pid": self.pid, "virtualxid": self.virtualxid, "application_name": self.application_name,
            "backend_type": self.backend_type or None, "state": self.state or None,
            "transaction_age_seconds": (None if self.transaction_age_seconds is None
                                        else round(self.transaction_age_seconds, 1)),
        }
        if seen_seconds is not None:
            payload["seen_seconds"] = round(seen_seconds, 1)
        return payload


@dataclass(frozen=True, slots=True)
class SnapshotDrain:
    """What a lock-free drain saw: the holders at its start, how long each stayed, and those still open at its end."""
    waited_seconds: float
    holders: tuple[SnapshotHolder, ...]
    seen_seconds: Mapping[tuple[int, str], float]
    still_open: tuple[SnapshotHolder, ...]

    @property
    def drained(self) -> bool:
        return not self.still_open

    def blockers(self, minimum_seconds: float) -> tuple[SnapshotHolder, ...]:
        """Holders that stayed open at least `minimum_seconds` (the ones worth naming), longest first."""
        found = [holder for holder in self.holders
                 if self.seen_seconds.get((holder.pid, holder.virtualxid), 0.0) >= minimum_seconds]
        return tuple(sorted(found, key=lambda holder: (-self.seen_seconds[(holder.pid, holder.virtualxid)],
                                                        holder.pid)))

    def as_dict(self, minimum_seconds: float = 0.0) -> dict[str, object]:
        return {
            "waited_seconds": round(self.waited_seconds, 1),
            "holders_at_start": len(self.holders),
            "drained": self.drained,
            "blockers": [holder.as_dict(self.seen_seconds.get((holder.pid, holder.virtualxid)))
                         for holder in self.blockers(minimum_seconds)],
            "still_open": [holder.pid for holder in self.still_open],
        }


class DetachFinalizeBlocked(RuntimeError):
    """The pending detach could not be finalized within the budget; the partition stays pending for the next cycle."""


def _is_lock_wait(error: BaseException) -> bool:
    return isinstance(error, _LOCK_WAIT_ERRORS)


def _holder_summary(holders: Sequence[SnapshotHolder], seen: Mapping[tuple[int, str], float], limit: int = 2) -> str:
    parts = [
        f"pid {holder.pid} {holder.application_name or holder.backend_type or '?'} "
        f"{seen.get((holder.pid, holder.virtualxid), 0.0):.0f}s"
        for holder in holders[:limit]
    ]
    if len(holders) > limit:
        parts.append(f"+{len(holders) - limit} more")
    return ", ".join(parts) if parts else "none seen"
_HORIZON_COLUMN = "__horizon_close_date"
_BOUND_PATTERN = re.compile(r"^FOR VALUES FROM \('([^']+)'\) TO \('([^']+)'\)$")


def _archive_id(record: ArchiveRecord) -> UUID:
    return uuid5(NAMESPACE_URL, (
        f"realtime-session-archive:{record.session_date}:{record.kind}:"
        f"{record.horizon_close_date}:{record.sha256}:{record.build_id}"
    ))


def _session_window(column: str) -> str:
    """Rows whose timestamp falls on the exchange session's ET calendar day."""
    return (
        f"{column} >= (%(session)s::date)::timestamp AT TIME ZONE '{MARKET_TIME_ZONE}' "
        f"AND {column} < ((%(session)s::date + 1))::timestamp AT TIME ZONE '{MARKET_TIME_ZONE}'"
    )


# An alert belongs to the exchange session (ET calendar day) of its as_of time.
_ALERT_WINDOW = _session_window("a.as_of")
_ALERT_FILTER = f"a.alert_kind = %(alert_kind)s AND {_ALERT_WINDOW}"
_SESSION_EVALUATION_EVENTS = (
    "SELECT v.event_id FROM rt.detector_evaluations v "
    "JOIN rt.detector_datasets d ON d.dataset_id = v.dataset_id WHERE d.session_date = %(session)s"
)
_ALERT_EVENTS = f"SELECT a.event_id FROM rt.alert_current a WHERE {_ALERT_FILTER}"
_ALERT_KINDS = {STOCK_ALERTS: "STOCK", OPTION_ALERTS: "OPTION"}
# The session date of a row of a partitioned relation, for the drop-time coverage check.
_PARTITION_SESSION_DATE = {
    "rt.option_flow_events": f"(x.event_time AT TIME ZONE '{MARKET_TIME_ZONE}')::date",
    "rt.option_flow_event_profiles": "x.session_date",
    "rt.option_flow_clusters": "x.session_date",
    "rt.option_flow_cluster_members": "x.session_date",
}


@dataclass(frozen=True, slots=True)
class _Extract:
    relation: str
    key_columns: tuple[str, ...]
    source: str  # FROM ... WHERE ... naming the selected row alias
    alias: str = "x"


_EXTRACTS: Mapping[str, tuple[_Extract, ...]] = {
    **{
        kind: (
            _Extract("rt.alert_current", ("alert_id",),
                     f"FROM rt.alert_current a WHERE {_ALERT_FILTER}", alias="a"),
            _Extract("rt.detector_events", ("event_id",),
                     f"FROM rt.detector_events x WHERE x.event_id IN ({_ALERT_EVENTS})"),
            _Extract("rt.detector_event_inputs", ("event_id", "input_role", "input_key"),
                     f"FROM rt.detector_event_inputs x WHERE x.event_id IN ({_ALERT_EVENTS})"),
        )
        for kind in _ALERT_KINDS
    },
    DETECTOR_EVALUATIONS: (
        _Extract("rt.detector_datasets", ("dataset_id",),
                 "FROM rt.detector_datasets x WHERE x.session_date = %(session)s"),
        _Extract("rt.detector_evaluations", ("evaluation_id",),
                 "FROM rt.detector_evaluations x WHERE x.dataset_id IN "
                 "(SELECT d.dataset_id FROM rt.detector_datasets d WHERE d.session_date = %(session)s)"),
        _Extract("rt.detector_events", ("event_id",),
                 f"FROM rt.detector_events x WHERE x.event_id IN ({_SESSION_EVALUATION_EVENTS})"),
        _Extract("rt.detector_event_inputs", ("event_id", "input_role", "input_key"),
                 f"FROM rt.detector_event_inputs x WHERE x.event_id IN ({_SESSION_EVALUATION_EVENTS})"),
    ),
    # Every revision is archived: a cancel is a later revision row, never an edit.
    OPTION_FLOW_EVENTS: (
        _Extract("rt.option_flow_events", ("event_time", "contract_ticker", "source_seq", "revision", "event_id"),
                 f"FROM rt.option_flow_events x WHERE {_session_window('x.event_time')}"),
        _Extract(
            "rt.option_flow_event_profiles",
            ("event_time", "event_id", "profile"),
            "FROM rt.option_flow_event_profiles x "
            "WHERE x.session_date = %(session)s",
        ),
    ),
    OPTION_FLOW_CLUSTERS: (
        _Extract("rt.option_flow_clusters", ("window_start", "cluster_id", "revision"),
                 "FROM rt.option_flow_clusters x WHERE x.session_date = %(session)s"),
        _Extract(
            "rt.option_flow_cluster_members",
            ("cluster_id", "revision", "profile", "event_time", "event_id"),
            "FROM rt.option_flow_cluster_members x "
            "WHERE x.session_date = %(session)s",
        ),
    ),
}

# Per alert of the session, the ET date of its first terminal assessment (its horizon close).
_CLOSING_CTE = (
    "WITH closing AS ("
    "SELECT a.alert_id, ((min(m.assessed_at) FILTER (WHERE m.status IN ('TARGET', 'STOP', 'EXPIRED'))) "
    f"AT TIME ZONE '{MARKET_TIME_ZONE}')::date AS horizon_close_date "
    "FROM rt.alert_current a LEFT JOIN rt.alert_management_assessments m ON m.alert_id = a.alert_id "
    f"WHERE {_ALERT_WINDOW} GROUP BY a.alert_id)"
)


def _key_part(value: object) -> str:
    """A key column as text whose string order is its natural order (fixed-width forms)."""
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return f"{value:020d}"
    if isinstance(value, (datetime, date)):
        return str(to_jsonable(value))
    return str(value)


@lru_cache(maxsize=1)
def _calendar():
    import exchange_calendars

    return exchange_calendars.get_calendar("XNYS")


def _bound_date(text: str, key_type: str) -> date:
    if key_type == "date":
        return date.fromisoformat(text)
    stamp = datetime.fromisoformat(text)
    if stamp.tzinfo is None:
        raise ValueError("partition timestamp bound has no time zone")
    return stamp.astimezone(timezone.utc).date()


class PostgresSessionArchiveRepository:
    """`connect` returns a new psycopg2 connection each call (the caller owns credentials)."""

    def __init__(
        self,
        connect: Callable[[], Any],
        *,
        statement_timeout: str = "300s",
        finalize_drain: str = FINALIZE_DRAIN_OFF,
        drain_budget_seconds: float = FINALIZE_DRAIN_BUDGET_SECONDS,
        drain_poll_seconds: float = FINALIZE_DRAIN_POLL_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if finalize_drain not in FINALIZE_DRAIN_MODES:
            raise ValueError(f"finalize_drain must be one of {FINALIZE_DRAIN_MODES}")
        if drain_budget_seconds <= 0 or drain_poll_seconds <= 0:
            raise ValueError("the drain budget and poll interval must be positive")
        self._connect = connect
        self._statement_timeout = statement_timeout
        self._finalize_drain = finalize_drain
        self._drain_budget = float(drain_budget_seconds)
        self._drain_poll = float(drain_poll_seconds)
        self._sleep = sleep
        self._monotonic = monotonic

    @property
    def finalize_drain(self) -> str:
        return self._finalize_drain

    @contextmanager
    def _read_cursor(self) -> Iterator[Any]:
        with closing(self._connect()) as connection:
            connection.set_session(isolation_level=ISOLATION_LEVEL_REPEATABLE_READ, readonly=True,
                                   autocommit=False)
            try:
                with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(f"SET LOCAL statement_timeout = '{self._statement_timeout}'")
                    yield cursor
            finally:
                connection.rollback()

    @staticmethod
    def _parameters(session_date: date, kind: str | None = None) -> dict[str, object]:
        return {"session": session_date, "alert_kind": _ALERT_KINDS.get(kind or "", "")}

    def read_rows(self, session_date: date, kind: str) -> Sequence[ArchiveRow]:
        if kind not in _EXTRACTS:
            raise ValueError(f"unsupported archive kind {kind}")
        parameters = self._parameters(session_date, kind)
        rows: list[ArchiveRow] = []
        with self._read_cursor() as cursor:
            for extract in _EXTRACTS[kind]:
                order = ", ".join(f"{extract.alias}.{column}" for column in extract.key_columns)
                cursor.execute(f"SELECT {extract.alias}.* {extract.source} ORDER BY {order}", parameters)
                for record in cursor.fetchall():
                    rows.append(ArchiveRow(
                        extract.relation,
                        tuple(_key_part(record[column]) for column in extract.key_columns),
                        dict(record),
                    ))
        return rows

    def count_rows(self, session_date: date, kind: str) -> Mapping[str, int]:
        if kind not in _EXTRACTS:
            raise ValueError(f"unsupported archive kind {kind}")
        parameters = self._parameters(session_date, kind)
        counts: dict[str, int] = {}
        with self._read_cursor() as cursor:
            for extract in _EXTRACTS[kind]:
                cursor.execute(f"SELECT count(*) AS n {extract.source}", parameters)
                counts[extract.relation] = int(cursor.fetchone()["n"])
        return counts

    def read_outcomes(self, session_date: date) -> Mapping[date, Sequence[ArchiveRow]]:
        """Every assessment of the alerts whose horizon closed, grouped by close date."""
        groups: dict[date, list[ArchiveRow]] = {}
        with self._read_cursor() as cursor:
            cursor.execute(
                f"{_CLOSING_CTE} SELECT c.horizon_close_date AS {_HORIZON_COLUMN}, m.* "
                "FROM closing c JOIN rt.alert_management_assessments m ON m.alert_id = c.alert_id "
                "WHERE c.horizon_close_date IS NOT NULL "
                "ORDER BY c.horizon_close_date, m.assessed_at, m.assessment_id",
                self._parameters(session_date),
            )
            for record in cursor.fetchall():
                document = dict(record)
                horizon = document.pop(_HORIZON_COLUMN)
                groups.setdefault(horizon, []).append(ArchiveRow(
                    "rt.alert_management_assessments", (str(document["assessment_id"]),), document))
        return groups

    def count_outcomes(self, session_date: date, horizon_close_date: date) -> Mapping[str, int]:
        with self._read_cursor() as cursor:
            cursor.execute(
                f"{_CLOSING_CTE} SELECT count(*) AS n "
                "FROM closing c JOIN rt.alert_management_assessments m ON m.alert_id = c.alert_id "
                "WHERE c.horizon_close_date = %(horizon)s",
                {**self._parameters(session_date), "horizon": horizon_close_date},
            )
            return {"rt.alert_management_assessments": int(cursor.fetchone()["n"])}

    def alert_horizons(self, session_date: date) -> Sequence[AlertHorizon]:
        with self._read_cursor() as cursor:
            cursor.execute(
                f"{_CLOSING_CTE} SELECT alert_id, horizon_close_date FROM closing ORDER BY alert_id",
                self._parameters(session_date),
            )
            return [AlertHorizon(str(row["alert_id"]), row["horizon_close_date"]) for row in cursor.fetchall()]

    def list_archives(self, session_date: date) -> Sequence[ArchiveRecord]:
        with self._read_cursor() as cursor:
            cursor.execute(
                "SELECT session_date, kind, horizon_close_date, uri, sha256, row_count, schema_version, "
                "build_id, verified_at FROM rt.session_archives WHERE session_date = %s "
                "ORDER BY kind, horizon_close_date NULLS FIRST, verified_at, sha256",
                (session_date,),
            )
            return [ArchiveRecord(
                session_date=row["session_date"], kind=row["kind"], uri=row["uri"], sha256=row["sha256"],
                row_count=int(row["row_count"]), schema_version=row["schema_version"],
                build_id=row["build_id"], verified_at=row["verified_at"],
                horizon_close_date=row["horizon_close_date"],
            ) for row in cursor.fetchall()]

    def record_archive(self, record: ArchiveRecord) -> bool:
        if record.verified_at is None:
            raise ValueError("only a verified archive is recorded")
        archive_id = _archive_id(record)
        with closing(self._connect()) as connection:
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "INSERT INTO rt.session_archives (archive_id, session_date, kind, horizon_close_date, "
                        "uri, sha256, row_count, schema_version, build_id, verified_at) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                        (str(archive_id), record.session_date, record.kind, record.horizon_close_date,
                         record.uri, record.sha256, record.row_count, record.schema_version,
                         record.build_id, record.verified_at),
                    )
                    inserted = cursor.rowcount == 1
                connection.commit()
            except Exception:
                connection.rollback()
                raise
        return inserted

    def partition_policy(self, relation: str) -> PartitionPolicy:
        return self._policy(relation)[0]

    def _policy(self, relation: str) -> tuple[PartitionPolicy, str]:
        with self._read_cursor() as cursor:
            cursor.execute(
                "SELECT retention_class, window_kind, window_value, requires_archive, archive_kinds, key_type "
                "FROM rt.partition_policies WHERE relation_name = %s", (relation,))
            row = cursor.fetchone()
        if row is None:
            raise LookupError(f"no partition policy for {relation}")
        policy = PartitionPolicy(
            row["retention_class"], row["window_kind"], int(row["window_value"]),
            bool(row["requires_archive"]), tuple(row["archive_kinds"] or ()),
        )
        return policy, row["key_type"]

    def partition_health(self, as_of_date: date) -> Sequence[PartitionHealth]:
        with self._read_cursor() as cursor:
            cursor.execute(
                "SELECT relation_name, scheme, horizon_date, days_ahead, status "
                "FROM rt.partition_health(%s) ORDER BY relation_name", (as_of_date,))
            return [PartitionHealth(row["relation_name"], row["scheme"], row["horizon_date"],
                                    int(row["days_ahead"]), row["status"]) for row in cursor.fetchall()]

    def partition_row_coverage(self, partition: PartitionInfo, sessions: Sequence[date]) -> tuple[int, int]:
        expression = _PARTITION_SESSION_DATE.get(partition.relation)
        if expression is None:
            raise LookupError(f"no session date expression for {partition.relation}")
        schema, _, _ = partition.relation.partition(".")
        statement = sql.SQL(
            "SELECT count(*) AS total, count(*) FILTER (WHERE {expression} = ANY(%s::date[])) AS covered "
            "FROM {child} x"
        ).format(expression=sql.SQL(expression), child=sql.Identifier(schema, partition.name))
        with self._read_cursor() as cursor:
            cursor.execute(statement, (list(sessions),))
            row = cursor.fetchone()
        return int(row["total"]), int(row["covered"])

    def partitions(self, relation: str) -> Sequence[PartitionInfo]:
        _, key_type = self._policy(relation)
        schema, _, name = relation.partition(".")
        with self._read_cursor() as cursor:
            cursor.execute(
                "SELECT c.relname AS name, pg_get_expr(c.relpartbound, c.oid) AS bound, "
                "i.inhdetachpending AS pending FROM pg_inherits i "
                "JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent "
                "JOIN pg_namespace pn ON pn.oid = p.relnamespace "
                "WHERE pn.nspname = %s AND p.relname = %s ORDER BY c.relname", (schema, name))
            found = cursor.fetchall()
        partitions: list[PartitionInfo] = []
        for row in found:
            match = _BOUND_PATTERN.fullmatch(row["bound"])
            if match is None:
                raise ValueError(f"unsupported partition bound on {row['name']}")
            partitions.append(PartitionInfo(
                relation, row["name"], _bound_date(match.group(1), key_type),
                _bound_date(match.group(2), key_type), row["bound"], bool(row["pending"]),
            ))
        return partitions

    def sessions_between(self, start: date, end: date) -> Sequence[date]:
        if end <= start:
            return ()
        index = _calendar().sessions_in_range(start.isoformat(), (end - timedelta(days=1)).isoformat())
        return tuple(stamp.date() for stamp in index)

    def session_window_start(self, as_of_session: date, window_sessions: int) -> date:
        if window_sessions < 1:
            raise ValueError("online window must cover at least one session")
        calendar = _calendar()
        session = calendar.date_to_session(as_of_session.isoformat(), direction="previous")
        return calendar.session_offset(session, -(window_sessions - 1)).date()

    def detach_and_drop(self, partition: PartitionInfo) -> None:
        """DETACH PARTITION ... CONCURRENTLY, then DROP, in autocommit.

        A pending detach left by an interrupted earlier attempt is finalized instead. The
        partition and its bound are checked in the catalog immediately before the DDL.
        With REALTIME_V2_RETENTION_FINALIZE_DRAIN RECORD / ON (r206) the drained path runs instead.
        """
        if self._finalize_drain != FINALIZE_DRAIN_OFF:
            self._detach_and_drop_drained(partition)
            return
        schema, _, parent_name = partition.relation.partition(".")
        parent = sql.Identifier(schema, parent_name)
        child = sql.Identifier(schema, partition.name)
        with closing(self._connect()) as connection:
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute("SET lock_timeout = '10s'")
                cursor.execute("SET statement_timeout = '120s'")
                cursor.execute(
                    "SELECT pg_get_expr(c.relpartbound, c.oid), i.inhdetachpending FROM pg_inherits i "
                    "JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace cn ON cn.oid = c.relnamespace "
                    "JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace pn ON pn.oid = p.relnamespace "
                    "WHERE pn.nspname = %s AND p.relname = %s AND cn.nspname = %s AND c.relname = %s",
                    (schema, parent_name, schema, partition.name))
                row = cursor.fetchone()
                if row is None:
                    raise RuntimeError(f"{partition.name} is not a partition of {partition.relation}")
                if row[0] != partition.bound_expression:
                    raise RuntimeError(f"{partition.name} bound changed since it was evaluated")
                mode = sql.SQL("FINALIZE") if row[1] else sql.SQL("CONCURRENTLY")
                cursor.execute(sql.SQL("ALTER TABLE {} DETACH PARTITION {} {}").format(parent, child, mode))
                try:
                    cursor.execute(sql.SQL("DROP TABLE {}").format(child))
                except Exception as error:
                    raise RuntimeError(
                        f"{partition.name} was detached but not dropped: {type(error).__name__}") from error

    # r206 maint: the drained detach path (REALTIME_V2_RETENTION_FINALIZE_DRAIN RECORD / ON).
    def _detach_state(self, cursor, schema: str, parent_name: str, partition: PartitionInfo) -> bool:
        """The base catalog check; returns whether the detach is pending."""
        cursor.execute(
            "SELECT pg_get_expr(c.relpartbound, c.oid), i.inhdetachpending FROM pg_inherits i "
            "JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace cn ON cn.oid = c.relnamespace "
            "JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace pn ON pn.oid = p.relnamespace "
            "WHERE pn.nspname = %s AND p.relname = %s AND cn.nspname = %s AND c.relname = %s",
            (schema, parent_name, schema, partition.name))
        row = cursor.fetchone()
        if row is None:
            raise RuntimeError(f"{partition.name} is not a partition of {partition.relation}")
        if row[0] != partition.bound_expression:
            raise RuntimeError(f"{partition.name} bound changed since it was evaluated")
        return bool(row[1])

    def _drain_snapshots(self, cursor, budget_seconds: float) -> SnapshotDrain:
        """Wait, holding no lock (autocommit polls), until every transaction that held a snapshot when the wait began
        has ended, or the budget is spent. Transactions that begin later are not waited for."""
        start = self._monotonic()
        cursor.execute(_SNAPSHOT_HOLDERS)
        holders = tuple(
            SnapshotHolder(int(row[0]), str(row[1]), str(row[2]), str(row[3]), str(row[4]),
                           None if row[5] is None else float(row[5]))
            for row in cursor.fetchall()
        )
        waiting = {(holder.pid, holder.virtualxid) for holder in holders}
        seen = {key: 0.0 for key in waiting}
        while waiting:
            elapsed = self._monotonic() - start
            if elapsed >= budget_seconds:
                break
            self._sleep(min(self._drain_poll, budget_seconds - elapsed))
            cursor.execute(_OPEN_VIRTUAL_TRANSACTIONS, (sorted({pid for pid, _ in waiting}),))
            present = {(int(pid), str(virtualxid)) for pid, virtualxid in cursor.fetchall()}
            now = self._monotonic() - start
            waiting &= present
            for key in waiting:
                seen[key] = now
        still_open = tuple(holder for holder in holders if (holder.pid, holder.virtualxid) in waiting)
        return SnapshotDrain(self._monotonic() - start, holders, seen, still_open)

    def _parent_lockers(self, cursor, relation: str) -> list[dict[str, object]]:
        cursor.execute(_PARENT_LOCKERS, (relation,))
        return [{"pid": int(pid), "application_name": str(name)} for pid, name in cursor.fetchall()]

    def _detach_and_drop_drained(self, partition: PartitionInfo) -> None:
        schema, _, parent_name = partition.relation.partition(".")
        parent = sql.Identifier(schema, parent_name)
        child = sql.Identifier(schema, partition.name)
        concurrently = sql.SQL("ALTER TABLE {} DETACH PARTITION {} CONCURRENTLY").format(parent, child)
        finalize = sql.SQL("ALTER TABLE {} DETACH PARTITION {} FINALIZE").format(parent, child)
        with closing(self._connect()) as connection:
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute("SET lock_timeout = '10s'")
                cursor.execute("SET statement_timeout = '120s'")
                pending = self._detach_state(cursor, schema, parent_name, partition)
                if not pending:
                    try:
                        cursor.execute(concurrently)
                    except Exception as error:
                        if not _is_lock_wait(error):
                            raise
                        # The second step of CONCURRENTLY waits for the parent's lockers; its timeout leaves the
                        # detach pending (the first step committed). A timeout of the first step leaves nothing.
                        pending = self._detach_state(cursor, schema, parent_name, partition)
                        if self._finalize_drain == FINALIZE_DRAIN_RECORD or not pending:
                            self._raise_recorded(cursor, partition, "CONCURRENTLY", error, pending)
                if pending:
                    if self._finalize_drain == FINALIZE_DRAIN_ON:
                        self._finalize_drained(cursor, partition, finalize)
                    else:
                        try:
                            cursor.execute(finalize)
                        except Exception as error:
                            if not _is_lock_wait(error):
                                raise
                            self._raise_recorded(cursor, partition, "FINALIZE", error, True)
                try:
                    cursor.execute(sql.SQL("DROP TABLE {}").format(child))
                except Exception as error:
                    raise RuntimeError(
                        f"{partition.name} was detached but not dropped: {type(error).__name__}") from error

    def _raise_recorded(self, cursor, partition: PartitionInfo, statement: str, error: BaseException,
                        pending: bool) -> None:
        """RECORD (and ON when CONCURRENTLY's first step timed out): the DDL outcome stays as before; the transactions
        that held it are named, and the lock-free drain shows how long ON would have waited."""
        lockers = self._parent_lockers(cursor, partition.relation)
        # Only a pending detach waits for snapshots (FINALIZE); otherwise the lockers of the parent are the story.
        drain = self._drain_snapshots(cursor, self._drain_budget if pending else self._drain_poll)
        blockers = drain.blockers(self._drain_poll)
        LOGGER.warning("retention_detach_lock_wait %s", json.dumps({
            "mode": self._finalize_drain, "relation": partition.relation, "partition": partition.name,
            "statement": statement, "pending_after": pending, "error": type(error).__name__,
            "parent_lockers": lockers, "snapshots": drain.as_dict(self._drain_poll),
            "on_would": ("FINALIZE after the drain" if pending and drain.drained
                         else "FINALIZE blocked past the budget" if pending else "retry next cycle"),
        }, sort_keys=True))
        outcome = (f"drained after {drain.waited_seconds:.0f}s" if drain.drained
                   else f"still open after {drain.waited_seconds:.0f}s")
        raise DetachFinalizeBlocked(
            f"{statement} {type(error).__name__}; {len(blockers)} snapshot(s) held it: "
            f"{_holder_summary(blockers, drain.seen_seconds)}; {outcome}; next cycle retries"
        ) from error

    def _finalize_drained(self, cursor, partition: PartitionInfo, finalize) -> None:
        """ON: drain (no lock held), then FINALIZE with the 10 s lock_timeout; retried within the budget."""
        start = self._monotonic()
        attempts = 0
        drains: list[SnapshotDrain] = []
        while True:
            remaining = max(self._drain_poll, self._drain_budget - (self._monotonic() - start))
            drains.append(self._drain_snapshots(cursor, remaining))
            attempts += 1
            try:
                cursor.execute(finalize)
            except Exception as error:
                if not _is_lock_wait(error):
                    raise
                elapsed = self._monotonic() - start
                if attempts < FINALIZE_DRAIN_ATTEMPTS and elapsed < self._drain_budget:
                    continue
                last = drains[-1]
                blockers = last.blockers(self._drain_poll) or last.holders
                LOGGER.warning("retention_detach_finalize_blocked %s", json.dumps({
                    "relation": partition.relation, "partition": partition.name, "attempts": attempts,
                    "waited_seconds": round(elapsed, 1), "error": type(error).__name__,
                    "snapshots": last.as_dict(self._drain_poll),
                    "parent_lockers": self._parent_lockers(cursor, partition.relation),
                    "next": "the partition stays pending; the next cycle retries",
                }, sort_keys=True))
                raise DetachFinalizeBlocked(
                    f"FINALIZE blocked {elapsed:.0f}s ({attempts} tries) by "
                    f"{_holder_summary(blockers, last.seen_seconds)}; next cycle retries"
                ) from error
            waited = self._monotonic() - start
            LOGGER.warning("retention_detach_finalized %s", json.dumps({
                "relation": partition.relation, "partition": partition.name, "attempts": attempts,
                "waited_seconds": round(waited, 1),
                "snapshots": [drain.as_dict(self._drain_poll) for drain in drains],
            }, sort_keys=True))
            return
