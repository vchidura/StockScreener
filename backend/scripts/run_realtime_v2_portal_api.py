"""Hardened stored-only V2 portal API factory."""
from __future__ import annotations

import os
import sys
import threading
import time
from contextlib import asynccontextmanager
from contextlib import contextmanager
from pathlib import Path

from psycopg2.pool import ThreadedConnectionPool

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.database_access import RealtimeDatabaseRole  # noqa: E402
from realtime.database_access_v2 import API_ROLE, V2AccessConfig, V2ConnectionProvider  # noqa: E402
from realtime.portal_api import (  # noqa: E402
    PortalReadCapacityTimeout, build_realtime_portal_repositories, create_realtime_portal_app,
)
from realtime.portal_api_serving import (  # noqa: E402
    DEFAULT_READ_SLOTS, DEFAULT_SLOT_WAIT_SECONDS, no_parallel_query_enabled, read_slots, record_transaction,
    slot_wait_seconds,
)
from realtime.stage_database_v2 import V2WorkerDatabase  # noqa: E402


def advanced_options_reads_enabled(environment) -> bool:
    value = str(
        environment.get(
            "REALTIME_V2_ADVANCED_OPTIONS_READS",
            "DISABLED",
        )
    ).strip().upper()
    if value not in {"DISABLED", "ENABLED"}:
        raise ValueError(
            "REALTIME_V2_ADVANCED_OPTIONS_READS must be "
            "DISABLED or ENABLED"
        )
    return value == "ENABLED"


class V2ApiDatabase(V2WorkerDatabase):
    def __init__(
        self,
        provider,
        role: RealtimeDatabaseRole,
        *,
        maximum_concurrent_transactions: int = 4,
        acquire_timeout_seconds: float = 30.0,
        no_parallel_query: bool = False,
    ) -> None:
        if maximum_concurrent_transactions <= 0 or acquire_timeout_seconds <= 0:
            raise ValueError("V2 API transaction limits must be positive")
        super().__init__(provider, role)
        self._transaction_slots = threading.BoundedSemaphore(
            maximum_concurrent_transactions
        )
        self._acquire_timeout_seconds = acquire_timeout_seconds
        self._no_parallel_query = no_parallel_query

    @contextmanager
    def transaction(
        self,
        *,
        read_only: bool | None = None,
        dict_cursor: bool = False,
        isolation_level: str | None = None,
    ):
        waiting_since = time.perf_counter()
        acquired = self._transaction_slots.acquire(
            timeout=self._acquire_timeout_seconds
        )
        acquired_at = time.perf_counter()
        if not acquired:
            record_transaction(acquired_at - waiting_since, 0.0)
            # R91: still a RuntimeError with the same message; the portal answers it with a 503 that says so.
            raise PortalReadCapacityTimeout("V2 API database transaction capacity timed out")
        try:
            with self._provider.transaction(
                API_ROLE,
                read_only=True,
                dict_cursor=dict_cursor,
                isolation_level=isolation_level,
            ) as unit_of_work:
                if self._no_parallel_query:
                    # Nov 24 (serving S2): a portal read never takes parallel workers from the windows.
                    unit_of_work.cursor.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                yield unit_of_work.cursor
        finally:
            self._transaction_slots.release()
            record_transaction(acquired_at - waiting_since, time.perf_counter() - acquired_at)


def create_app():
    dsn = os.getenv("REALTIME_V2_API_DSN", "").strip()
    if not dsn:
        raise RuntimeError("V2 portal API requires REALTIME_V2_API_DSN")
    # Nov 24 (serving S2): REALTIME_V2_API_READ_SLOTS / _SLOT_WAIT_SECONDS / _NO_PARALLEL_QUERY, read once. Unset keeps
    # 4 slots, the 1-4 pool and the 30 s wait. A set slot count also fixes the pool at that size, so connections are
    # kept instead of being closed and reopened under load.
    slots, wait_seconds = read_slots(), slot_wait_seconds()
    no_parallel = no_parallel_query_enabled()
    pool = ThreadedConnectionPool(1, 4, dsn=dsn) if slots is None else ThreadedConnectionPool(slots, slots, dsn=dsn)
    try:
        provider = V2ConnectionProvider(
            {API_ROLE: pool},
            V2AccessConfig(
                security_mode="hardened",
                role_prefix="stocks_realtime_v2",
                statement_timeout_ms=30_000,
            ),
        )
        provider.verify()
        database = V2ApiDatabase(
            provider, RealtimeDatabaseRole.READER,
            maximum_concurrent_transactions=DEFAULT_READ_SLOTS if slots is None else slots,
            acquire_timeout_seconds=DEFAULT_SLOT_WAIT_SECONDS if wait_seconds is None else wait_seconds,
            no_parallel_query=no_parallel,
        )
        options_reads_enabled = advanced_options_reads_enabled(os.environ)
        app = create_realtime_portal_app(
            build_realtime_portal_repositories(
                database,
                advanced_options_v2_enabled=options_reads_enabled,
            ),
            database_target="stocks_realtime_v2",
            advanced_options_v2_enabled=options_reads_enabled,
        )
    except Exception:
        pool.closeall()
        raise
    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        try:
            async with original_lifespan(application) as state:
                yield state
        finally:
            pool.closeall()

    app.router.lifespan_context = lifespan
    return app
