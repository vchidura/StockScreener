"""G106 RB selector v2 on the real schema (STOCKS_V2_DB_TESTS=1): the scan recorder with the v2 selector as the app
role on a disposable hardened database. Delta and implied volatility are stored with the observations, the trailing
15 minutes come from four captures, the relative route finds its baseline bucket by delta, and after a scheduler
restart the trail is read back from the stored observations so the first window is not without it."""
from __future__ import annotations

import json
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

from realtime import advanced_options_breadth as breadth
from realtime import options_broad_scan as scan
from realtime import options_broad_selector as v2
from realtime.database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
from realtime.security_v2 import build_role_names_v2, drop_disposable_roles_v2, harden_database_v2
from scripts.validate_realtime_v2_schema import _connect, _settings
from test_option_breadth_daily_v2_db import transaction
from v2_database import disposable_v2_database, insert_cohort, requires_v2_database

pytestmark = requires_v2_database

UTC = timezone.utc
SESSION = date(2026, 11, 24)
W1 = datetime(2026, 11, 24, 18, 47, 52, tzinfo=UTC)          # 13:47 New York
A = "O:SPY261218C00700000"
B = "O:SPY261218C00705000"


def _captured(volumes, at):
    rows = tuple(
        breadth.BreadthRow(
            contract_ticker=ticker, underlying="SPY", contract_type="call", expiration_date=date(2026, 12, 18),
            strike_price=Decimal("700"), day_volume=volume, open_interest=100000, last_trade_price=Decimal("2"),
            last_trade_at=at - timedelta(seconds=30), bid=Decimal("1.95"), ask=Decimal("2.05"),
            quote_at=at - timedelta(seconds=5), implied_volatility=0.21, delta=0.45, gamma=None, theta=None,
            vega=None, underlying_price=Decimal("700"), day_vwap=Decimal("2"),
            # B does not trade until its volume leaves 500: its day block keeps its update time.
            day_last_updated=(W1 if ticker == B and volume == 500 else at) - timedelta(seconds=30),
        ) for ticker, volume in volumes.items())
    return breadth.UnderlyingBreadth("SPY", rows, 1, 0, 100, "COMPLETE", None)


def _all_on():
    document = json.loads(json.dumps(v2.load_policy().document))
    document["routes"] = {name: "ON" for name in document["routes"]}
    document["version"] = "test-all-on"
    return v2.SelectorPolicy.from_document(document)


def test_the_v2_selector_in_the_recorder_as_the_app_role():
    suffix = uuid4().hex[:8]
    roles = build_role_names_v2(f"test_rt_sel_{suffix}")
    settings = _settings()
    policy = _all_on()
    baseline = v2.load_baseline(policy)
    try:
        with disposable_v2_database(f"test_realtime_v2_sel_{suffix}") as pool:
            connection = pool.getconn()
            try:
                harden_database_v2(connection, roles)
            finally:
                pool.putconn(connection)
            db = SimpleNamespace(pool=pool, roles=roles)
            with transaction(db) as cursor:
                cohort = insert_cohort(cursor, W1)
                # The chain capture's own rows (the recorder only observes it here): the restart read needs them.
                cursor.execute("SELECT column_name FROM information_schema.columns WHERE table_schema='rt' AND "
                               "table_name='option_breadth_observations' AND column_name IN ('delta',"
                               "'implied_volatility') ORDER BY 1")
                assert [row[0] for row in cursor.fetchall()] == ["delta", "implied_volatility"]
            provider = V2ConnectionProvider(
                {APP_ROLE: pool},
                V2AccessConfig(security_mode="hardened", role_prefix=f"test_rt_sel_{suffix}",
                               statement_timeout_ms=30_000),
            )
            lines = []
            emit = lambda event, document: lines.append((event, document))  # noqa: E731

            def recorder():
                return scan.BroadScanRecorder("RECORD", emit=emit, fault=lambda **_: None, selector="V2",
                                              selector_policy=policy, selector_baseline=baseline)

            def window(current, at, volumes):
                cutoff = at.replace(second=0, microsecond=0) - timedelta(minutes=2)
                capture_id = uuid4()
                current.observe_capture(_captured(volumes, at), capture_id=capture_id, started_at=at, observed_at=at,
                                        equity_cutoff=cutoff)
                with transaction(db) as cursor:   # what the chain capture itself records per underlying
                    cursor.execute(
                        "INSERT INTO rt.option_breadth_captures (capture_id,session_date,underlying,equity_cutoff,"
                        "started_at,observed_at,state,pages,contracts,skipped_rows,response_bytes) VALUES "
                        "(%s,%s,'SPY',%s,%s,%s,'COMPLETE',1,%s,0,100)",
                        (str(capture_id), SESSION, cutoff, at, at, len(volumes)))
                result = current.record_window(provider, session_date=SESSION, equity_cutoff=cutoff,
                                               window_id=str(uuid4()), cohort_id=cohort,
                                               clock=lambda: at + timedelta(seconds=20))
                assert result["status"] == "RECORDED", result
                return [document for event, document in lines if event == scan.BROAD_SCAN_RECORD_EVENT][-1]

            first = recorder()
            steps = [W1 + timedelta(minutes=5 * index) for index in range(5)]
            # A trades steadily; B sits still, then trades in the last capture only.
            for at, volumes in zip(steps[:4], ({A: 1000, B: 500}, {A: 1300, B: 500}, {A: 1700, B: 500},
                                               {A: 6000, B: 500})):
                line = window(first, at, volumes)
            assert line["selector_version"] == "V2" and line["selector"]["version"] == "test-all-on"
            assert line["selector"]["baseline"]["version"] == "rb_relative_baseline_legacy_v1"
            # The fourth capture is 15 minutes after the first: the trailing window exists and the bucket is found by
            # the provider's delta (SPY call, 14:00 slot, 22-60 DTE, |delta| .40-.60).
            assert line["relative_inputs"].get("BASELINE_DELTA") == 1, line["relative_inputs"]
            assert line["pools"]["ETF_OTHER"]["triggered"] == 1 and line["by_source"]["BROAD_JUMP"] == 1
            with transaction(db) as cursor:
                cursor.execute("SELECT contract_ticker,day_volume,delta,implied_volatility FROM "
                               "rt.option_breadth_observations WHERE contract_ticker=%s ORDER BY observed_at", (A,))
                assert cursor.fetchall() == [(A, 1000, Decimal("0.45000000"), Decimal("0.21000000")),
                                             (A, 1300, Decimal("0.45000000"), Decimal("0.21000000")),
                                             (A, 1700, Decimal("0.45000000"), Decimal("0.21000000")),
                                             (A, 6000, Decimal("0.45000000"), Decimal("0.21000000"))]
                cursor.execute("SELECT count(*) FROM rt.option_breadth_observations WHERE contract_ticker=%s", (B,))
                assert cursor.fetchone() == (1,)              # B's day block never changed: one row

            # A restarted scheduler: the newest states are seeded and the states at the last captures are read back,
            # so the trailing 15 minutes are known at once. B (one stored row, unchanged for 20 minutes) now trades.
            second = recorder()
            line = window(second, steps[4], {A: 6100, B: 2500})
            assert line["seeded_from_store"] == 2 and line["trail_restored"] == 2
            points = second.history.trail.points(B)
            assert [(point.at, point.volume) for point in points][-4:] == [
                (steps[1], 500), (steps[2], 500), (steps[3], 500), (steps[4], 2500)]
            trailing = v2.trailing_activity(points, policy=policy, session_date=SESSION)
            assert (trailing.state, trailing.seconds, trailing.volume) == ("OK", 900.0, 2000.0)
            assert line["relative_inputs"].get("BASELINE_DELTA") == 2
            assert line["by_source"]["BROAD_JUMP"] == 1          # B: 2,000 in five minutes, an ETF jump
    finally:
        with closing(_connect(settings, "postgres")) as connection:
            connection.autocommit = True
            drop_disposable_roles_v2(connection, roles)
