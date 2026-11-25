"""G106 RB on the real schema (STOCKS_V2_DB_TESTS=1): migration 057 on a disposable database hardened with disposable
roles, then three scheduler windows as the app role with a fake provider transport: versioned observations, a broad
candidate, committed trade batches with an overlap, a late arrival, a provisional tail, a correction and identity
conflicts (also by changed conditions), the ledger rows, a batch read and its replay, a window's stored batch selection
(a batch that becomes visible later does not change it), a scheduler restart (coverage and resident candidates read
back), the session partitions with their retention policy, and the relations' immutability."""
from __future__ import annotations

import json
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from psycopg2 import errors

from realtime import advanced_options_activity_input as activity
from realtime import advanced_options_breadth as breadth
from realtime import options_broad_scan as scan
from realtime import options_rest_trades as rest
from realtime.database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
from realtime.security_v2 import build_role_names_v2, drop_disposable_roles_v2, harden_database_v2
from scripts.validate_realtime_v2_schema import _connect, _settings
from test_option_breadth_daily_v2_db import transaction
from v2_database import disposable_v2_database, insert_cohort, requires_v2_database

pytestmark = requires_v2_database

UTC = timezone.utc
SESSION = date(2026, 11, 24)
W1 = datetime(2026, 11, 24, 19, 2, 52, tzinfo=UTC)
W2, W3 = W1 + timedelta(minutes=5), W1 + timedelta(minutes=10)
W4, W5 = W1 + timedelta(minutes=15), W1 + timedelta(minutes=20)
A = "O:SPY261218C00700000"
B = "O:SPY261218C00705000"


def _captured(volumes, at):
    rows = tuple(
        breadth.BreadthRow(
            contract_ticker=ticker, underlying="SPY", contract_type="call", expiration_date=date(2026, 12, 18),
            strike_price=Decimal("700"), day_volume=volume, open_interest=400, last_trade_price=Decimal("2"),
            last_trade_at=at - timedelta(seconds=30), bid=Decimal("1.95"), ask=Decimal("2.05"),
            quote_at=at - timedelta(seconds=5), implied_volatility=None, delta=None, gamma=None, theta=None,
            vega=None, underlying_price=Decimal("700"), day_vwap=Decimal("2"),
            # B never trades after the first capture: its day block keeps its update time.
            day_last_updated=(W1 if ticker == B else at) - timedelta(seconds=30),
        ) for ticker, volume in volumes.items())
    return breadth.UnderlyingBreadth("SPY", rows, 1, 0, 100, "COMPLETE", None)


def _trade(at, sequence, *, size=10, price=2.0, **extra):
    return {"sip_timestamp": int(at.timestamp() * 1_000_000) * 1_000, "sequence_number": sequence, "price": price,
            "size": size, "conditions": [209], "exchange": 304, **extra}


def test_three_windows_end_to_end_as_the_app_role():
    suffix = uuid4().hex[:8]
    roles = build_role_names_v2(f"test_rt_rb_{suffix}")
    settings = _settings()
    try:
        with disposable_v2_database(f"test_realtime_v2_rb_{suffix}") as pool:
            connection = pool.getconn()
            try:
                harden_database_v2(connection, roles)
            finally:
                pool.putconn(connection)
            db = SimpleNamespace(pool=pool, roles=roles)
            with transaction(db) as cursor:
                cohort = insert_cohort(cursor, W1)
            provider = V2ConnectionProvider(
                {APP_ROLE: pool},
                V2AccessConfig(security_mode="hardened", role_prefix=f"test_rt_rb_{suffix}",
                               statement_timeout_ms=30_000),
            )
            now = [W1]
            pages: dict[str, dict] = {}
            calls = []

            class _Transport:
                def __init__(self, *_args, **_kwargs):
                    self.http_status = None

                def get(self, url, params):
                    calls.append((url, dict(params)))
                    self.http_status = 200
                    return SimpleNamespace(status_code=200, body=json.dumps(pages[url.rsplit("/", 1)[1]]).encode())

            lines = []
            emit = lambda event, document: lines.append((event, document))  # noqa: E731
            passes = rest.RestTradesRecorder("RECORD", emit=emit, fault=lambda **_: None)
            recorder = scan.BroadScanRecorder("RECORD", rest_trades=passes, emit=emit, fault=lambda **_: None)
            context = {"api_key": "k", "transport_factory": _Transport, "cohort_id": cohort,
                       "authorization_reference": "AUTH", "authorized_until": W1 + timedelta(hours=2)}

            def window(at, volumes):
                now[0] = at + timedelta(seconds=20)
                cutoff = at.replace(second=0, microsecond=0) - timedelta(minutes=2)
                recorder.observe_capture(_captured(volumes, at), capture_id=uuid4(), started_at=at, observed_at=at,
                                         equity_cutoff=cutoff)
                return recorder.record_window(provider, session_date=SESSION, equity_cutoff=cutoff,
                                              window_id=str(uuid4()), cohort_id=cohort, clock=lambda: now[0],
                                              rest_context=context)

            # Window 1: first sight of both contracts, nothing to select.
            first = window(W1, {A: 1000, B: 100})
            assert first["status"] == "RECORDED" and first["candidates"] == 0
            assert first["rest_trades"]["status"] == "NO_CANDIDATES" and calls == []

            # Window 2: A jumps by 600 (>= 500). Its first fetch covers 30 minutes plus the settle time.
            t = W2 - timedelta(minutes=3)
            pages[A] = {"results": [
                _trade(t, 1), _trade(t + timedelta(seconds=1), 2, size=20),
                _trade(t + timedelta(seconds=2), 3), _trade(t + timedelta(seconds=2), 4),   # same instant, 2 sequences
                _trade(t + timedelta(seconds=3), 5, size=500, correction=1),              # kept, not aggregated
                _trade(t + timedelta(seconds=4), 6, size=7), _trade(t + timedelta(seconds=4), 6, size=9),  # conflict
            ]}
            second = window(W2, {A: 1600, B: 100})
            assert second["selected_after_caps"] == 1 and second["rest_trades"]["state"] == "COMMITTED"
            assert second["rest_trades"]["trades_new"] == 7 and second["rest_trades"]["late_arrivals"] == 0
            fetch_to_2 = now[0].replace(microsecond=0)
            assert int(calls[0][1]["timestamp.lt"]) - int(calls[0][1]["timestamp.gte"]) == 1860 * 10**9
            freeze_between = now[0] + timedelta(seconds=30)

            # Window 3: the overlap returns four known executions again, one new settled one, one after the settled
            # boundary (provisional), and one the provider published late (older than what batch 1 had settled).
            late_at = fetch_to_2 - timedelta(seconds=75)
            pages[A] = {"results": [
                _trade(late_at, 7, size=40),
                _trade(W3 - timedelta(seconds=50), 8, size=5),
                _trade(W3 - timedelta(seconds=12), 9, size=3),
                *pages[A]["results"][:4],
            ]}
            third = window(W3, {A: 1700, B: 100})
            assert third["rest_trades"]["trades_new"] == 3 and third["rest_trades"]["late_arrivals"] == 1
            assert third["rest_trades"]["batch_sequence"] == 2 and len(calls) == 2
            # The second fetch starts 90 seconds before the covered end.
            assert int(calls[1][1]["timestamp.gte"]) == int((fetch_to_2 - timedelta(seconds=90)).timestamp()) * 10**9

            with transaction(db) as cursor:
                cursor.execute("SELECT contract_ticker,day_volume FROM rt.option_breadth_observations "
                               "ORDER BY observed_at,contract_ticker")
                # B's day block never changed: one row. A: three.
                assert cursor.fetchall() == [(A, 1000), (B, 100), (A, 1600), (A, 1700)]
                cursor.execute("SELECT count(*),count(*) FILTER (WHERE first_batch_sequence=2) "
                               "FROM rt.option_rest_trades")
                assert cursor.fetchone() == (10, 3)
                cursor.execute("SELECT count(*),count(*) FILTER (WHERE state='COMPLETE' AND outcome='OK'),"
                               "min(lane),min(endpoint_class) FROM rt.provider_request_ledger")
                assert cursor.fetchone() == (2, 2, "OPTIONS_ALIGNMENT", "OPTIONS_TRADES")
                cursor.execute("SELECT batch_sequence,state,candidates,requests,trades_received,trades_new,"
                               "late_arrivals FROM rt.option_rest_trade_batches ORDER BY batch_sequence")
                assert cursor.fetchall() == [(1, "COMMITTED", 1, 1, 7, 7, 0), (2, "COMMITTED", 1, 1, 7, 3, 1)]

                # An evaluation frozen between the two batches sees batch 1 only.
                view = rest.load_contract_activity_cursor(cursor, session_date=SESSION, freeze_at=freeze_between)
                assert view.manifest["batches"] == 1 and list(view.rows) == [A]
                row = view.rows[A]
                # 10 + 20 + 10 + 10 contracts in 4 trades; the correction and the two conflicting bodies are out.
                assert (row["window_5m_volume"], row["window_5m_trades"], row["window_30m_volume"]) == (50, 4, 50)
                assert row["window_30m_premium"] == Decimal("10000.0000")
                assert row["unclassified_premium"] == Decimal("10000.0000") and row["classified_fraction"] == 0
                assert row["detail"]["not_aggregated"] == {"conflicts": 1, "corrections": 1, "not_included": 0}
                assert (row["day_volume"], row["day_volume_state"], row["open_interest"]) == (1600, "SNAPSHOT", 400)
                assert row["sources"] == ["BROAD_JUMP"]              # open interest 400 is under the unusual rule's 500
                assert row["capabilities"] == ["CHAIN_SNAPSHOT", "REST_TRADES"]
                assert row["coverage_state"] == "COMPLETE" and row["covered_to"] == fetch_to_2
                # The replay of that evaluation passes the recorded batch ids and gets the same rows, although a later
                # batch and a late arrival now exist.
                replay = rest.load_contract_activity_cursor(cursor, session_date=SESSION,
                                                            batch_ids=view.manifest["batch_ids"])
                assert replay.rows == view.rows and replay.manifest["sha256"] == view.manifest["sha256"]
                assert row["window_end"] == fetch_to_2 - timedelta(seconds=60)
                assert row["detail"]["provisional_tail"] is None and row["detail"]["window_unknown"] == {}
                rebuilt = rest.aggregate_cursor(cursor, session_date=SESSION, tickers=[A], batch_sequence=1,
                                                fetch_to=fetch_to_2, window_end=fetch_to_2 - timedelta(seconds=60))
                assert rebuilt[A]["volume_1800"] == 50                 # batch 1 rebuilt exactly: no late arrival in it
                # A later evaluation sees the later revision, with the late arrival and the new execution.
                newer = rest.load_contract_activity_cursor(cursor, session_date=SESSION,
                                                           freeze_at=now[0] + timedelta(seconds=30))
                assert newer.manifest["batches"] == 2 and newer.manifest["newest_sequence"] == 2
                latest = newer.rows[A]
                assert latest["batch_sequence"] == 2 and latest["window_30m_volume"] == 95
                assert latest["sources"] == ["RETAINED"] and latest["day_volume"] == 1700
                # The execution 12 seconds before the capture is after the settled boundary: provisional, in no window.
                assert latest["detail"]["provisional_tail"]["volume"] == 3
                assert latest["detail"]["coverage"]["settled_to"] == latest["window_end"].isoformat()
                with pytest.raises(LookupError):
                    rest.load_contract_activity_cursor(cursor, session_date=SESSION, batch_ids=[str(UUID(int=1))])
            for statement in ("UPDATE rt.option_contract_activity SET day_volume=0",
                              "DELETE FROM rt.option_rest_trades", "DELETE FROM rt.option_rest_trade_batches",
                              "UPDATE rt.option_breadth_observations SET day_volume=0"):
                with pytest.raises(errors.Error):
                    with transaction(db) as cursor:
                        cursor.execute(statement)
            record = [document for event, document in lines if event == rest.REST_TRADES_RECORD_EVENT]
            assert [document["batch_sequence"] for document in record] == [1, 2]
            assert record[1]["late_arrival_max_seconds"] == 75.0 and record[0]["applied"] is False
            assert record[1]["load"]["max_in_flight"] == 1 and record[1]["load"]["store_chunks"] == 1
            assert record[1]["over_pass_seconds"] is False and record[1]["tasks"]["incremental"] == 1

            # ---- review Nov 25 ---------------------------------------------------------------------------------------
            # 6. The same execution delivered again with other conditions is a second body: the identity is no longer
            # aggregated and the conflict is counted (before: the first body stayed and was still counted).
            pages[A] = {"results": [_trade(t, 1, conditions=[233])]}
            fourth = window(W4, {A: 1800, B: 100})
            assert fourth["rest_trades"]["trades_new"] == 1 and fourth["rest_trades"]["batch_sequence"] == 3
            cutoff_4 = W4.replace(second=0, microsecond=0) - timedelta(minutes=2)
            with transaction(db) as cursor:
                cursor.execute("SELECT window_30m_volume,detail->'not_aggregated'->>'conflicts',"
                               "detail->'provisional_tail' FROM rt.option_contract_activity "
                               "WHERE contract_ticker=%s AND batch_sequence=3", (A,))
                # 95 - the 10 contracts of the conflicting identity + the 3 that are settled now.
                assert cursor.fetchone() == (88, "2", None)
                cursor.execute("SELECT count(*),count(DISTINCT body_hash) FROM rt.option_rest_trades WHERE "
                               "contract_ticker=%s AND sequence_number=1", (A,))
                assert cursor.fetchone() == (2, 2)

            # 7. A restarted scheduler (new recorders): the batch sequence, A's coverage and A's residence come back
            # from the committed rows. A's volume is unchanged, so it is a candidate only because it is still
            # resident, and it is fetched only for its unsettled tail: no second 30-minute first fetch.
            passes = rest.RestTradesRecorder("RECORD", emit=emit, fault=lambda **_: None)
            recorder = scan.BroadScanRecorder("RECORD", rest_trades=passes, emit=emit, fault=lambda **_: None)
            pages[A] = {"results": []}
            fifth = window(W5, {A: 1800, B: 100})
            assert fifth["candidates"] == 1 and fifth["rest_trades"]["batch_sequence"] == 4
            fetch_to_4 = W4 + timedelta(seconds=20)
            assert int(calls[-1][1]["timestamp.gte"]) == int((fetch_to_4 - timedelta(seconds=90)).timestamp()) * 10**9
            restart = [document for event, document in lines if event == rest.REST_TRADES_RECORD_EVENT][-1]
            assert restart["restored_coverage"] == 1 and restart["tasks"] == {"initial": 0, "incremental": 0, "tail": 1}
            scanned = [document for event, document in lines if event == scan.BROAD_SCAN_RECORD_EVENT][-1]
            assert scanned["retained_restored"] == 1 and scanned["by_source"] == {"RETAINED": 1}

            # 1. A window stores the batches its first assembly selected. Batches committed so far: 19:08:12, 19:13:12,
            # 19:18:12 and 19:23:12 on the scheduler's clock.
            on = {activity.OS_ACTIVITY_INPUT_SETTING: "ON"}
            cutoff = W1.replace(second=0, microsecond=0) + timedelta(minutes=8)          # 19:10:00 -> batch 1 only
            assert activity.pin_activity_selection(provider, session_date=SESSION, cohort_id=cohort, cutoff=cutoff,
                                                   environ=on) == "PINNED"
            empty_cutoff = W1.replace(second=0, microsecond=0)                           # 19:02:00 -> no batch yet
            assert activity.pin_activity_selection(provider, session_date=SESSION, cohort_id=cohort,
                                                   cutoff=empty_cutoff, environ=on) == "PINNED"

            def read(at, cohort_id=cohort):
                with provider.transaction(APP_ROLE, read_only=True) as unit:
                    return activity.read_activity_cursor(unit.cursor, session_date=SESSION, cutoff=at,
                                                         underlyings=["SPY"], cohort_id=cohort_id)

            first_read, first_empty = read(cutoff), read(empty_cutoff)
            assert (first_read.status, first_read.manifest["batches"], list(first_read.rows)) == ("OK", 1, [A])
            assert first_read.rows[A]["batch_sequence"] == 1
            assert (first_empty.status, first_empty.rows) == ("NO_BATCH", {})
            # The review's case: a batch becomes visible AFTER the first assembly although its committed_at is before
            # both freeze times (a slow commit). A time rule would now return it; the stored selections do not.
            with transaction(db) as cursor:
                cursor.execute(
                    "INSERT INTO rt.option_rest_trade_batches (batch_id,session_date,batch_sequence,equity_cutoff,"
                    "state,started_at,fetch_to,complete_through,committed_at,candidates,requests,trades_received,"
                    "trades_new,late_arrivals,policy_sha256,feature_revision,detail) VALUES "
                    "(%s,%s,99,%s,'COMMITTED',%s,%s,%s,%s,0,0,0,0,0,%s,'late-visible','{}')",
                    (str(uuid4()), SESSION, empty_cutoff, W1 - timedelta(minutes=2), W1 - timedelta(minutes=2),
                     W1 - timedelta(minutes=3), W1 - timedelta(minutes=2), rest.POLICY_SHA256))
                cursor.execute("SELECT count(*) FROM rt.option_rest_trade_batches WHERE session_date=%s AND "
                               "committed_at<=%s", (SESSION, empty_cutoff - timedelta(seconds=5)))
                assert cursor.fetchone() == (1,)                 # what a read by commit time would see now
            again, again_empty = read(cutoff), read(empty_cutoff)
            assert (again.status, again.manifest["sha256"], again.rows) == (
                "OK", first_read.manifest["sha256"], first_read.rows)
            assert (again_empty.status, again_empty.manifest["sha256"]) == ("NO_BATCH", first_empty.manifest["sha256"])
            assert activity.pin_activity_selection(provider, session_date=SESSION, cohort_id=cohort, cutoff=cutoff,
                                                   environ=on) == "KEPT"
            # A window without a stored selection never uses the activity.
            assert read(cutoff + timedelta(minutes=5)).status == "NOT_PINNED"
            assert read(cutoff, cohort_id=uuid4()).status == "NOT_PINNED"

            for statement in ("DELETE FROM rt.option_activity_selections",
                              "UPDATE rt.option_activity_selections SET batch_ids='{}'"):
                with pytest.raises(errors.Error):                # a stored selection is never changed
                    with transaction(db) as cursor:
                        cursor.execute(statement)

            # 8. Retention: daily session partitions with a 14-day policy the ordinary retention worker owns.
            with transaction(db) as cursor:
                cursor.execute("SELECT relation_name,scheme,key_column,retention_class,window_kind,window_value "
                               "FROM rt.partition_policies WHERE relation_name=ANY(%s) ORDER BY 1", (list(scan.TABLES),))
                assert cursor.fetchall() == [(name, "DAILY", "session_date", "HOT_TTL", "CALENDAR_DAYS", 14)
                                             for name in sorted(scan.TABLES)]
                for name in scan.TABLES:
                    cursor.execute("SELECT to_regclass(%s) IS NOT NULL",
                                   (f"{name}_p{SESSION:%Y%m%d}",))
                    assert cursor.fetchone() == (True,), name
                cursor.execute("SELECT count(*) FROM rt.option_rest_trades_p20261124")
                assert cursor.fetchone() == (11,)
                cursor.execute("SELECT status FROM rt.partition_health(%s) WHERE relation_name=ANY(%s)",
                               (SESSION, list(scan.TABLES)))
                assert {row[0] for row in cursor.fetchall()} == {"OK"}
            # Day volume 1,600 on open interest 400 with a trade in the last minutes: the participation gates pass.
            assert record[0]["shadow"]["os_participation"]["contracts"] == [A]
            print(f"RB_DB second={second} third={third}")
    finally:
        with closing(_connect(settings, "postgres")) as connection:
            connection.autocommit = True
            drop_disposable_roles_v2(connection, roles)
