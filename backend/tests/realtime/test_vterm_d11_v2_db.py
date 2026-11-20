"""G106 D11 V-TERM (Nov 18 night; input fixed Nov 19 night, W1-A) on the real schema: the RECORD read runs as the
hardened app role in one REPEATABLE READ READ ONLY transaction (statement timeout and savepoints inside it), picks each
name's newest COMPLETE capture from rt.option_breadth_captures, reads that capture's rows from rt.option_breadth_current
(never the rows earlier captures left behind, never a capture a newer PARTIAL one overwrote), holds no SIRead lock and
writes nothing."""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

from realtime.advanced_options_vterm import (
    VTERM_RECORD_EVENT, VTERM_SETTING, prepare_vterm, read_term_cursor, record_vterm,
)
from realtime.database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
from realtime.security_v2 import build_role_names_v2, drop_disposable_roles_v2, harden_database_v2
from scripts.validate_realtime_v2_schema import _connect, _settings
from test_option_breadth_daily_v2_db import COLUMNS, _row, transaction
from v2_database import disposable_v2_database, requires_v2_database

pytestmark = requires_v2_database

UTC = timezone.utc
SESSION = date(2026, 11, 17)
CUTOFF = datetime(2026, 11, 17, 18, 0, tzinfo=UTC)
UPSERT = (
    f"INSERT INTO rt.option_breadth_current ({','.join(COLUMNS)}) VALUES ({','.join(['%s'] * len(COLUMNS))}) "
    "ON CONFLICT (session_date,contract_ticker) DO UPDATE SET "
    + ",".join(f"{name}=EXCLUDED.{name}" for name in COLUMNS if name not in ("session_date", "contract_ticker"))
    + " WHERE rt.option_breadth_current.observed_at<=EXCLUDED.observed_at"
)


def _chain(underlying, ivs, observed, *, strikes=(95, 100, 105), days=(4, 32, 60)):
    rows = []
    for out, iv in zip(days, ivs):
        expiry = SESSION + timedelta(days=out)
        for strike in strikes:
            call_delta = {95: 0.75, 100: 0.5, 105: 0.25, 110: 0.1}[strike]
            rows.append(_row(SESSION, underlying, "call", strike, delta=call_delta, iv=iv, expiry=expiry,
                             observed=observed))
            rows.append(_row(SESSION, underlying, "put", strike, delta=call_delta - 1, iv=iv, expiry=expiry,
                             observed=observed))
    return rows


def _capture(cursor, underlying, observed, rows, state="COMPLETE"):
    """As `persist_breadth_cursor`: the capture's rows replace the stored ones, and the capture is recorded."""
    for row in rows:
        cursor.execute(UPSERT, tuple(row[name] for name in COLUMNS))
    cursor.execute(
        "INSERT INTO rt.option_breadth_captures (capture_id,session_date,underlying,equity_cutoff,started_at,"
        "observed_at,state,pages,contracts,skipped_rows,response_bytes,reason) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,1,%s,0,1000,%s)",
        (str(uuid4()), SESSION, underlying, observed.replace(second=0, microsecond=0) - timedelta(minutes=2),
         observed - timedelta(seconds=2), observed, state, len(rows), None if state == "COMPLETE" else "DEADLINE"),
    )


def test_record_reads_as_the_app_role_in_a_snapshot_and_writes_nothing(monkeypatch):
    suffix = uuid4().hex[:8]
    roles = build_role_names_v2(f"test_rt_vterm_{suffix}")
    settings = _settings()
    try:
        with disposable_v2_database(f"test_realtime_v2_vterm_{suffix}") as pool:
            connection = pool.getconn()
            try:
                harden_database_v2(connection, roles)
            finally:
                pool.putconn(connection)
            db = SimpleNamespace(pool=pool, roles=roles)
            own = CUTOFF - timedelta(minutes=5)
            with transaction(db, "app") as cursor:
                # NVDA: the window's own capture, inverted front.
                _capture(cursor, "NVDA", own, _chain("NVDA", (1.2, 0.6, 0.55), own))
                # SPY: the window's capture (with strike 110) then the next one, landed after the cutoff without it:
                # the 110 rows stay behind at the older observed_at (what v1 read) and are never read.
                _capture(cursor, "SPY", own, _chain("SPY", (0.8, 0.8, 0.8), own, strikes=(95, 100, 105, 110)))
                after = CUTOFF + timedelta(seconds=90)
                _capture(cursor, "SPY", after, _chain("SPY", (0.8, 0.8, 0.8), after))
                # MU: a COMPLETE capture, then a newer PARTIAL one that replaced its 4-day expiry.
                _capture(cursor, "MU", own, _chain("MU", (0.9, 0.6, 0.5), own))
                partial = CUTOFF - timedelta(seconds=30)
                _capture(cursor, "MU", partial, _chain("MU", (0.9,), partial, days=(4,)), state="PARTIAL")
                # AMD: the newest COMPLETE capture is 700 s old at the cutoff.
                stale = CUTOFF - timedelta(seconds=700)
                _capture(cursor, "AMD", stale, _chain("AMD", (0.9, 0.6, 0.5), stale))
                # QQQ: only a PARTIAL capture.
                _capture(cursor, "QQQ", own, _chain("QQQ", (0.5, 0.5), own, days=(4, 32)), state="PARTIAL")
            provider = V2ConnectionProvider(
                {APP_ROLE: pool},
                V2AccessConfig(security_mode="hardened", role_prefix=f"test_rt_vterm_{suffix}",
                               statement_timeout_ms=30_000),
            )
            probes = []
            monkeypatch.setenv(VTERM_SETTING, "RECORD")
            # As the window service at start: RECORD loads the computation's modules (~5 s cold on --cpus=1), so the
            # first window's 2 s budget is not spent on imports.
            prepare_vterm()
            lines = []

            def emit(event, document):
                lines.append((event, document))

            def read(cursor, **kwargs):
                entries = read_term_cursor(cursor, **kwargs)
                cursor.execute(
                    "SELECT current_user,current_setting('transaction_isolation'),"
                    "current_setting('transaction_read_only'),"
                    "(SELECT count(*) FROM pg_locks WHERE mode='SIReadLock' AND pid=pg_backend_pid())")
                probes.append(tuple(cursor.fetchone()))
                return entries

            def counts():
                with transaction(db) as cursor:
                    cursor.execute("SELECT (SELECT count(*) FROM rt.option_breadth_current),"
                                   "(SELECT count(*) FROM rt.option_breadth_captures)")
                    return tuple(cursor.fetchone())

            before = counts()
            result = record_vterm(provider, session_date=SESSION, cutoff=CUTOFF,
                                  underlyings=("SPY", "NVDA", "TSLA", "MU", "AMD", "QQQ"), window_id="w-db",
                                  emit=emit, read=read)
            assert counts() == before == (18 + 24 + 18 + 18 + 12, 7)
            ((event, document),) = lines
            assert event == VTERM_RECORD_EVENT and result["status"] == "RECORDED"
            names = {row["underlyer"]: row for row in document["names"]}
            assert names["NVDA"]["status"] == "OK" and names["NVDA"]["inverted"] is True
            assert names["NVDA"]["ratio"] > 1.3 and names["NVDA"]["age_s"] == 300.0
            assert names["NVDA"]["after_cutoff"] is False and names["NVDA"]["rows"] == 18
            assert names["SPY"]["status"] == "OK" and names["SPY"]["inverted"] is False
            assert 0.9 < names["SPY"]["ratio"] < 1.3 and names["SPY"]["after_cutoff"] is True
            assert names["SPY"]["age_s"] == -90.0 and names["SPY"]["rows"] == names["SPY"]["contracts"] == 18
            assert names["MU"]["status"] == "PARTIAL_CAPTURE" and names["MU"]["newer_capture_state"] == "PARTIAL"
            assert names["MU"]["rows"] == 12 and names["MU"]["contracts"] == 18
            assert names["AMD"]["status"] == "STALE_CAPTURE" and names["AMD"]["age_s"] == 700.0
            assert names["QQQ"]["status"] == "PARTIAL_CAPTURE" and names["QQQ"]["capture_state"] == "PARTIAL"
            assert names["TSLA"]["status"] == "NO_CHAIN_CAPTURE"
            assert document["inverted"] == ["NVDA"] and document["available"] == 2
            assert document["available_after_cutoff"] == 1 and document["read_seconds"] < 2.0
            assert document["unavailable"] == {"NO_CHAIN_CAPTURE": 1, "PARTIAL_CAPTURE": 2, "STALE_CAPTURE": 1}
            assert all(row[0] == roles.name("app") for row in probes), probes
            assert all(row[1:] == ("repeatable read", "on", 0) for row in probes), probes
            print(f"VTERM_DB {document['names']}")
    finally:
        with closing(_connect(settings, "postgres")) as connection:
            connection.autocommit = True
            drop_disposable_roles_v2(connection, roles)
