"""G106 H2 on a disposable V2 database (STOCKS_V2_DB_TESTS=1): the builder's reads as the app role on a read-only
session - journal discovery (rt.stream_sessions), captures, current rows, the daily close and the flow role's stored
prints - the session refuses every write, and a full build from the fixture journal, chain copies and these tables
publishes the same datasets as the unit tests' fake."""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import psycopg2
import pytest
from psycopg2 import errors

import realtime.options_research_datasets as h2
from realtime.option_breadth_daily import BREADTH_COLUMNS
from realtime.security_v2 import build_role_names_v2, drop_disposable_roles_v2, harden_database_v2
from scripts.validate_realtime_v2_schema import _connect, _settings
from v2_database import disposable_v2_database, insert_cohort, requires_v2_database

import test_options_research_datasets_h2 as unit

pytestmark = requires_v2_database

UTC = timezone.utc
DATABASE = "test_realtime_v2_g106_h2_research"
ROLE_PREFIX = "test_rt_g106h2"


@pytest.fixture(scope="module")
def database(tmp_path_factory):
    roles = build_role_names_v2(ROLE_PREFIX)
    settings = _settings()
    world_dir = tmp_path_factory.mktemp("world")
    try:
        with disposable_v2_database(DATABASE) as pool:
            connection = pool.getconn()
            try:
                created, audit = harden_database_v2(connection, roles)
            finally:
                pool.putconn(connection)
            world = _world(world_dir)
            connection = pool.getconn()
            try:
                with connection.cursor() as cursor:
                    _seed(cursor, world)
                connection.commit()
            finally:
                pool.putconn(connection)
            dsn = world_dir / "dsn"
            dsn.write_text(f"host={settings['DB_HOST']} port={settings['DB_PORT']} dbname={DATABASE} "
                           f"user={settings['POSTGRES_ADMIN_USER']} password={settings['POSTGRES_ADMIN_PASSWORD']}",
                           encoding="utf-8")
            yield SimpleNamespace(pool=pool, roles=roles, audit=audit, world=world, dsn=dsn)
    finally:
        with closing(_connect(settings, "postgres")) as connection:
            connection.autocommit = True
            drop_disposable_roles_v2(connection, roles)


def _world(directory):
    spy_1 = [unit._chain_row("SPY", "call", 650, unit.OBS_1), unit._chain_row("SPY", "put", 600, unit.OBS_1)]
    spy_2 = [unit._chain_row("SPY", "call", 650, unit.OBS_2, bid="1.20", ask="1.30"),
             unit._chain_row("SPY", "put", 600, unit.OBS_2), unit._chain_row("SPY", "call", 700, unit.OBS_2)]
    qqq_1 = [unit._chain_row("QQQ", "call", 500, unit.OBS_1)]
    copies = directory / "chains"
    unit.write_copy(copies, "1435", "SPY", spy_1)
    unit.write_copy(copies, "1435", "QQQ", qqq_1)
    captures = [unit._capture(str(uuid4()), "SPY", unit.OBS_1, 2), unit._capture(str(uuid4()), "SPY", unit.OBS_2, 3),
                unit._capture(str(uuid4()), "QQQ", unit.OBS_1, 1)]
    journal_root = directory / "acq"
    journal = journal_root / str(unit.GENERATION) / "options.sqlite"
    journal.parent.mkdir(parents=True)
    unit.write_journal(journal)
    return SimpleNamespace(copies=copies, captures=captures, current=spy_2 + qqq_1, daily=spy_2 + qqq_1,
                           journal_root=journal_root)


def _seed(cursor, world):
    now = datetime(2026, 10, 12, 13, 0, tzinfo=UTC)
    cohort = insert_cohort(cursor, now)
    cursor.execute("SELECT manifest_id FROM rt.cohorts WHERE cohort_id=%s", (str(cohort),))
    manifest = cursor.fetchone()[0]
    cursor.execute(
        "INSERT INTO rt.stream_sessions (session_id, provider, feed, manifest_id, owner_id, owner_epoch, started_at, "
        "status, journal_generation, normalizer_version, authorization_reference, budget_scope_sha256, "
        "connection_attempt, connection_ceiling, decoded_byte_ceiling, received_frame_count, "
        "admitted_market_message_count, last_raw_offset, last_event_offset) "
        "VALUES (%s,'massive','OPTIONS',%s,%s,1,%s,'STOPPED',%s,%s,'fixture',%s,1,3,1000000,19,19,19,30)",
        (str(uuid4()), str(manifest), str(uuid4()), datetime(2026, 10, 12, 14, 29, tzinfo=UTC),
         str(unit.GENERATION), unit.VERSION, "a" * 64))
    for capture in world.captures:
        cursor.execute(
            f"INSERT INTO rt.option_breadth_captures ({','.join(h2._CAPTURE_COLUMNS)}) "
            f"VALUES ({','.join(['%s'] * len(h2._CAPTURE_COLUMNS))})",
            tuple(capture[name] for name in h2._CAPTURE_COLUMNS))
    for row in world.current:
        cursor.execute(
            f"INSERT INTO rt.option_breadth_current ({','.join(BREADTH_COLUMNS)}) "
            f"VALUES ({','.join(['%s'] * len(BREADTH_COLUMNS))})", tuple(row[name] for name in BREADTH_COLUMNS))
    names = BREADTH_COLUMNS + ("final_capture", "snapshot_at", "snapshot_source", "source_reference")
    for row in world.daily:
        values = {**row, "final_capture": True, "snapshot_at": unit.OBS_2 + timedelta(hours=7),
                  "snapshot_source": "CURRENT_TABLE", "source_reference": "rt.option_breadth_current"}
        cursor.execute(f"INSERT INTO rt.option_breadth_daily ({','.join(names)}) "
                       f"VALUES ({','.join(['%s'] * len(names))})", tuple(values[name] for name in names))


def _research_db(database):
    return h2.ResearchDatabase.connect(database.dsn, role=database.roles.name("app"))


def test_h2_db_01_reads_as_the_app_role_on_a_read_only_session(database):
    assert [name for name, status in database.audit if not status.startswith("PASS")] == []
    db = _research_db(database)
    try:
        facts = db.read_only_facts()
        assert facts == {"default_transaction_read_only": "on", "transaction_read_only": "on",
                         "role": database.roles.name("app")}
        journals = db.options_journals(unit.SESSION)
        assert [row["journal_generation"] for row in journals] == [str(unit.GENERATION)]
        assert journals[0]["admitted_market_message_count"] == 19
        db.end_transaction()
        captures = db.captures(unit.SESSION)
        assert sorted((row["underlying"], row["contracts"]) for row in captures) == [("QQQ", 1), ("SPY", 2), ("SPY", 3)]
        assert [row["observed_at"] for row in captures] == sorted(row["observed_at"] for row in captures)
        rows = db.current_rows(unit.SESSION, "SPY", unit.OBS_2)
        assert [row["contract_ticker"] for row in rows] == sorted(row["contract_ticker"] for row in database.world.current
                                                                  if row["underlying"] == "SPY")
        daily = list(db.daily_rows(unit.SESSION, batch=2))
        assert [row["underlying"] for row in daily] == ["QQQ", "SPY", "SPY", "SPY"]
        assert db.flow_events(unit.SESSION, [str(unit.GENERATION)]) == []
        for statement in ("INSERT INTO rt.option_breadth_captures (capture_id) VALUES (gen_random_uuid())",
                          "UPDATE rt.option_breadth_current SET bid=0", "CREATE TEMP TABLE scratch (x int)"):
            with pytest.raises(errors.ReadOnlySqlTransaction):
                with db._connection.cursor() as cursor:
                    cursor.execute(statement)
            db._connection.rollback()
    finally:
        db.close()


def test_h2_db_02_full_build_from_the_database(database, tmp_path):
    db = _research_db(database)
    try:
        request = h2.BuildRequest(session_date=unit.SESSION, output_root=tmp_path / "out",
                                  chain_copies=database.world.copies, journal_root=database.world.journal_root,
                                  fmt="parquet")
        result = h2.build_session(request, db=db, semantics=unit.semantics(), now=unit.AFTER_CLOSE)
    finally:
        db.close()
    assert result.status == "BUILT"
    datasets = result.manifest["datasets"]
    assert datasets["trades"]["rows"] == unit.PRINTS
    assert datasets["chain_snapshots"]["rows"] == 6
    stats = datasets["chain_snapshots"]["stats"]
    assert stats["coverage"] == {"COMPLETE": 3}
    assert stats["captures_by_source"] == {"CHAIN_COPY": 2, "CURRENT_TABLE": 1}
    assert stats["final_capture_copy_vs_current_table"] == {"captures": 1, "rows_equal": 1}
    assert datasets["chain_daily"]["rows"] == 4
    assert result.manifest["inputs"]["database"]["transaction_read_only"] == "on"
    assert result.manifest["inputs"]["stream_sessions"][0]["journal_generation"] == str(unit.GENERATION)
    # The same session from the unit tests' fake (same rows) is the same build, file for file.
    fake = unit.FakeDb(captures=database.world.captures, current=database.world.current,
                       daily=[{**row, "final_capture": True, "snapshot_at": unit.OBS_2 + timedelta(hours=7),
                               "snapshot_source": "CURRENT_TABLE", "source_reference": "rt.option_breadth_current"}
                              for row in database.world.daily])
    again = h2.build_session(h2.BuildRequest(session_date=unit.SESSION, output_root=tmp_path / "out",
                                             journals=(database.world.journal_root / str(unit.GENERATION)
                                                       / "options.sqlite",),
                                             chain_copies=database.world.copies, fmt="parquet"),
                             db=fake, semantics=unit.semantics(), now=unit.AFTER_CLOSE)
    assert again.status == "ALREADY_BUILT"
