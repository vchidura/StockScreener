"""G106 W1-D U-SCAN (D17) and V-SKEW (D12) on the real schema (STOCKS_V2_DB_TESTS=1): each lane's window read runs as
the hardened app role in one read-only transaction, reads only the window's COMPLETE capture rows (a row left by an
earlier capture is not mixed in, G102 R55), V-SKEW also the daily close history (final capture rows of earlier sessions
only), and nothing is written."""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

from realtime import option_breadth_daily as daily
from realtime.advanced_options_uscan import USCAN_RECORD_EVENT, UscanRecorder
from realtime.advanced_options_vskew import VSKEW_HISTORY_EVENT, VSKEW_RECORD_EVENT, VskewRecorder
from realtime.database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
from realtime.security_v2 import build_role_names_v2, drop_disposable_roles_v2, harden_database_v2
from scripts.validate_realtime_v2_schema import _connect, _settings
from test_option_breadth_daily_v2_db import COLUMNS, _contract, _row, transaction
from v2_database import disposable_v2_database, requires_v2_database

pytestmark = requires_v2_database

UTC = timezone.utc
SESSION = date(2026, 11, 19)
CUTOFF = datetime(2026, 11, 19, 18, 0, tzinfo=UTC)
OBSERVED = datetime(2026, 11, 19, 18, 1, 15, tzinfo=UTC)
HISTORY = (date(2026, 11, 17), date(2026, 11, 18))


def _skew_rows(session, observed, *, put_shift=0.0):
    """Puts at -.30 / -.20 and calls at .30 / .20 for expiries 5 / 12 / 26 / 33 days after `session` (spot 600: strikes
    whose vega passes the IV comparability policy)."""
    rows = []
    for days in (5, 12, 26, 33):
        expiry = session + timedelta(days=days)
        for kind, strike, delta, iv in (("put", 590, -0.30, 0.31), ("put", 580, -0.20, 0.33),
                                        ("call", 610, 0.30, 0.19), ("call", 620, 0.20, 0.21)):
            rows.append(_row(session, "SPY", kind, strike, delta=delta, iv=iv + (put_shift if kind == "put" else 0.0),
                             expiry=expiry, observed=observed, spot="600"))
    return rows


def _unusual(kind, strike, *, days=7, volume=20000, oi=1000, observed=OBSERVED, bid="2.00", ask="2.04", delta=0.45):
    # |delta| .45: AL10-tradable, outside the V-SKEW band (.10-.40), so the skew rows alone make the 25-delta IVs.
    return _row(SESSION, "SPY", kind, strike, delta=delta, iv=0.3, expiry=SESSION + timedelta(days=days),
                observed=observed, volume=volume, oi=oi, bid=bid, ask=ask, spot="600")


class ProbedProvider:
    def __init__(self, inner):
        self.inner, self.probes = inner, []

    @contextmanager
    def transaction(self, role, **kwargs):
        with self.inner.transaction(role, **kwargs) as unit:
            yield unit
            unit.cursor.execute("SELECT current_user,current_setting('transaction_read_only'),"
                                "current_setting('statement_timeout')")
            self.probes.append(tuple(unit.cursor.fetchone()))


def _counts(db):
    with transaction(db) as cursor:
        cursor.execute("SELECT (SELECT count(*) FROM rt.option_breadth_current),"
                       "(SELECT count(*) FROM rt.option_breadth_captures),"
                       "(SELECT count(*) FROM rt.option_breadth_daily)")
        return cursor.fetchone()


def test_both_lanes_read_the_complete_capture_as_the_app_role_and_write_nothing():
    suffix = uuid4().hex[:8]
    roles = build_role_names_v2(f"test_rt_w1d_{suffix}")
    settings = _settings()
    try:
        with disposable_v2_database(f"test_realtime_v2_w1d_{suffix}") as pool:
            connection = pool.getconn()
            try:
                harden_database_v2(connection, roles)
            finally:
                pool.putconn(connection)
            db = SimpleNamespace(pool=pool, roles=roles)
            current = _skew_rows(SESSION, OBSERVED, put_shift=0.04) + [
                _unusual("call", 601),                                   # observed (SPY ETF: 5,000 / $1M)
                _unusual("put", 599, delta=-0.45, volume=9000, bid="3.00", ask="3.10"),  # observed, watched
                _unusual("call", 602, volume=4000),                      # 4x but below the ETF volume minimum
                _unusual("put", 598, days=0, volume=90000),              # same day: apart
                _unusual("call", 603, volume=2000),                      # 2x: not unusual
            ]
            earlier = OBSERVED - timedelta(minutes=5)
            stale = _unusual("call", 609, observed=earlier, volume=80000)  # a row the latest capture did not replace
            with transaction(db) as cursor:
                for row in current + [stale]:
                    cursor.execute(
                        f"INSERT INTO rt.option_breadth_current ({','.join(COLUMNS)}) "
                        f"VALUES ({','.join(['%s'] * len(COLUMNS))})", tuple(row[name] for name in COLUMNS))
                for underlying, state, observed, cutoff in (
                        ("SPY", "COMPLETE", earlier, CUTOFF - timedelta(minutes=5)),
                        ("SPY", "COMPLETE", OBSERVED, CUTOFF), ("QQQ", "PARTIAL", OBSERVED, CUTOFF)):
                    cursor.execute(
                        "INSERT INTO rt.option_breadth_captures (capture_id,session_date,underlying,equity_cutoff,"
                        "started_at,observed_at,state,pages,contracts,skipped_rows,response_bytes,reason) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,1,%s,0,1000,NULL)",
                        (str(uuid4()), SESSION, underlying, cutoff, observed - timedelta(seconds=20), observed, state,
                         len(current) if underlying == "SPY" else 0))
                columns = COLUMNS + ("final_capture", "snapshot_at", "snapshot_source", "source_reference")
                for session in HISTORY:
                    close = datetime(session.year, session.month, session.day, 20, 57, tzinfo=UTC)
                    for final, rows in ((True, _skew_rows(session, close)),
                                        (False, [_row(session, "SPY", "put", 595, delta=-0.25, iv=2.0,
                                                      expiry=session + timedelta(days=12), observed=close,
                                                      spot="600")])):
                        for row in rows:
                            cursor.execute(
                                f"INSERT INTO rt.option_breadth_daily ({','.join(columns)}) "
                                f"VALUES ({','.join(['%s'] * len(columns))})",
                                tuple(row[name] for name in COLUMNS) + (final, close + timedelta(minutes=30),
                                                                         daily.CURRENT_TABLE_SOURCE,
                                                                         daily.CURRENT_TABLE_REFERENCE))
            provider = ProbedProvider(V2ConnectionProvider(
                {APP_ROLE: pool},
                V2AccessConfig(security_mode="hardened", role_prefix=f"test_rt_w1d_{suffix}",
                               statement_timeout_ms=30_000),
            ))
            before = _counts(db)
            lines = []

            def emit(event, document):
                lines.append((event, document))

            watched = (_contract("SPY", SESSION + timedelta(days=7), "put", 599),)
            breadth = {"SPY": {"state": "COMPLETE"}, "QQQ": {"state": "PARTIAL"}}
            uscan_result = UscanRecorder("RECORD", emit=emit, fault=lambda **_: None).record_window(
                provider, session_date=SESSION, equity_cutoff=CUTOFF, window_id="w-db", watched=watched,
                breadth=breadth)
            vskew_result = VskewRecorder("RECORD", emit=emit, fault=lambda **_: None).record_window(
                provider, session_date=SESSION, equity_cutoff=CUTOFF, window_id="w-db", breadth=breadth)
            after = _counts(db)

            assert before == after
            assert provider.probes == [(roles.name("app"), "on", "20s"), (roles.name("app"), "on", "20s")]
            assert uscan_result["status"] == "RECORDED" and uscan_result["observed"] == 2, lines
            assert uscan_result["outside_watched"] == 1 and uscan_result["zero_dte"] == 1
            (uscan_line,) = [document for event, document in lines if event == USCAN_RECORD_EVENT]
            listed = [dict(zip(uscan_line["columns"], values)) for values in uscan_line["observations"]]
            assert [item["contract"] for item in listed] == [_contract("SPY", SESSION + timedelta(days=7), "call", 601),
                                                             _contract("SPY", SESSION + timedelta(days=7), "put", 599)]
            assert [item["promote"] for item in listed] == [True, False]
            assert [item["watched"] for item in listed] == [False, True]
            spy = uscan_line["names"]["SPY"]
            assert spy["contracts"] == len(current) and spy["unusual"] == 4
            assert (spy["zero_dte"], spy["below_tier"], spy["observed"]) == (1, 1, 2)
            assert uscan_line["unavailable"] == {"QQQ": "PARTIAL"}
            assert uscan_line["read_seconds"] < 2.0

            assert vskew_result["status"] == "RECORDED" and vskew_result["recorded"] == 1, lines
            assert vskew_result["available_7d"] == 1 and vskew_result["available_30d"] == 1
            assert vskew_result["history_sessions"] == 2
            (history,) = [document for event, document in lines if event == VSKEW_HISTORY_EVENT]
            assert history["sessions"] == ["2026-11-17", "2026-11-18"] and history["rows"] == 32
            (vskew_line,) = [document for event, document in lines if event == VSKEW_RECORD_EVENT]
            week = vskew_line["names"]["SPY"]["7"]
            assert week["skew"] > max(value for value in history["names"]["SPY"]["7"])  # puts 4 vol points richer
            assert week["pct"] == 100.0 and week["n"] == 2 and week["extreme_reason"] == "HISTORY_SHORT:2"
            assert vskew_line["unavailable"] == {"QQQ": "PARTIAL"} and vskew_line["read_seconds"] < 2.0
            print(f"W1D_DB uscan={uscan_result} vskew={vskew_result}")
    finally:
        with closing(_connect(settings, "postgres")) as connection:
            connection.autocommit = True
            drop_disposable_roles_v2(connection, roles)
