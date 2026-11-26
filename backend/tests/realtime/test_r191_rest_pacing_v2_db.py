"""r191 REST pacing on the real schema (STOCKS_V2_DB_TESTS=1): the whole sql_v2 chain on a disposable database hardened
with disposable roles, then two scheduler windows as the app role with a fake provider transport that pages three times.
Unpaced, the record line is r190's (no `pacing`); paced at 5 requests / second, the three request starts are 0.2 s apart
and the record line says so."""
from __future__ import annotations

import json
import time
from contextlib import closing
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest

from realtime import options_broad_scan as scan
from realtime import options_rest_trades as rest
from realtime.database_access_v2 import APP_ROLE, V2AccessConfig, V2ConnectionProvider
from realtime.security_v2 import build_role_names_v2, drop_disposable_roles_v2, harden_database_v2
from scripts.validate_realtime_v2_schema import _connect, _settings
from test_option_breadth_daily_v2_db import transaction
from test_options_rest_breadth_rb_v2_db import SESSION, W1, W2, A, B, _captured, _trade
from v2_database import disposable_v2_database, insert_cohort, requires_v2_database

pytestmark = requires_v2_database


@pytest.mark.parametrize("rate", [None, 5])
def test_two_windows_paced_and_unpaced_as_the_app_role(monkeypatch, rate):
    if rate is None:
        monkeypatch.delenv(rest.MAX_REQUESTS_PER_SECOND_ENV, raising=False)
    else:
        monkeypatch.setenv(rest.MAX_REQUESTS_PER_SECOND_ENV, str(rate))
    suffix = uuid4().hex[:8]
    roles = build_role_names_v2(f"test_rt_pace_{suffix}")
    settings = _settings()
    try:
        with disposable_v2_database(f"test_realtime_v2_pace_{suffix}") as pool:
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
                V2AccessConfig(security_mode="hardened", role_prefix=f"test_rt_pace_{suffix}",
                               statement_timeout_ms=30_000),
            )
            now = [W1]
            pages: dict[str, dict] = {}
            starts = []

            class _Transport:
                def __init__(self, *_args, **_kwargs):
                    self.http_status = None

                def get(self, url, params):
                    starts.append(time.monotonic())
                    self.http_status = 200
                    return SimpleNamespace(status_code=200, body=json.dumps(pages[url.rsplit("/", 1)[1]]).encode())

            lines = []
            emit = lambda event, document: lines.append((event, document))  # noqa: E731
            passes = rest.RestTradesRecorder("RECORD", emit=emit, fault=lambda **_: None)
            passes.start()                                   # what the scheduler does at start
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

            assert window(W1, {A: 1000, B: 100})["rest_trades"]["status"] == "NO_CANDIDATES"
            t = W2 - timedelta(minutes=3)
            base = "https://api.massive.com/v3/trades/"
            pages[A] = {"results": [_trade(t, 1)], "next_url": f"{base}{A}?cursor=p2"}
            pages[f"{A}?cursor=p2"] = {"results": [_trade(t + timedelta(seconds=1), 2)],
                                       "next_url": f"{base}{A}?cursor=p3"}
            pages[f"{A}?cursor=p3"] = {"results": [_trade(t + timedelta(seconds=2), 3)]}
            second = window(W2, {A: 1600, B: 100})
            assert second["rest_trades"]["state"] == "COMMITTED" and second["rest_trades"]["requests"] == 3
            assert second["rest_trades"]["trades_new"] == 3 and len(starts) == 3

            (start_line,) = [doc for event, doc in lines if event == rest.REST_TRADES_SETTING_EVENT]
            (record,) = [doc for event, doc in lines if event == rest.REST_TRADES_RECORD_EVENT]
            assert record["policy_sha256"] == start_line["policy_sha256"] == rest.pass_policy()[1]
            if rate is None:
                assert "pacing" not in record and record["policy_sha256"] == rest.POLICY_SHA256
            else:
                gaps = [b - a for a, b in zip(starts, starts[1:])]
                assert min(gaps) >= 0.2 * 0.95, gaps
                assert record["pacing"]["max_requests_per_second"] == 5 and record["pacing"]["waits"] == 2
                assert 0.3 <= record["pacing"]["wait_seconds"] <= 0.41
                assert start_line["policy"]["max_requests_per_second"] == 5
            with transaction(db) as cursor:
                cursor.execute("SELECT count(*),count(*) FILTER (WHERE state='COMPLETE' AND outcome='OK') "
                               "FROM rt.provider_request_ledger")
                assert cursor.fetchone() == (3, 3)      # pacing changes when a request starts, not what is counted
    finally:
        with closing(_connect(settings, "postgres")) as connection:
            connection.autocommit = True
            drop_disposable_roles_v2(connection, roles)
