"""G106 X5 on the real schema (STOCKS_V2_DB_TESTS=1): migration 058 applied with the whole sql_v2 chain on a disposable
database and hardened with disposable roles (a clean audit; app SELECT / INSERT, API SELECT; immutable rows), then
RECORD windows run as the app role with a fake provider transport:
- window 1: five promotion contracts (one wanted twice): a quote 0.4 s before K, one 3 s before, an empty answer, a
  503 retried into a quote 10 s before, a timeout; the ledger has every attempt under the X5 scope; the pin names all
  five outcomes; coverage 1 / 2 / 3 within 1 / 5 / 15 s;
- the same window again (the next assembly, a retried attempt, a restart): KEPT, nothing fetched, nothing written;
- a fetch that lands after the freeze (another process): its rows are stored but the pin is unchanged, and a pin cannot
  be updated; every replay reads the same quotes by id; only the 0.4 s quote makes a REST cutoff mark;
- window 2: a 429 stops the fetch, the contracts not started are NOT_FETCHED_RATE_LIMIT without a request;
- window 3: the distinct session budget ends the fetch (NOT_FETCHED_BUDGET);
- the session partitions and their 14-day retention policy, the CHECK on a quote after the cutoff."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from psycopg2 import errors
from requests import Timeout

from realtime import advanced_options_activity_input as activity
from realtime import options_rest_cutoff_quotes as x5
from realtime.database_access_v2 import API_ROLE, APP_ROLE, V2AccessConfig, V2ConnectionProvider
from realtime.migrations import V2_MIGRATIONS_DIR, load_realtime_migrations
from realtime.security_v2 import build_role_names_v2, harden_database_v2
from test_option_breadth_daily_v2_db import transaction
from v2_database import disposable_v2_database, insert_cohort, insert_service_plan, requires_v2_database

pytestmark = requires_v2_database

UTC = timezone.utc
SESSION = date(2026, 11, 25)
K1 = datetime(2026, 11, 25, 15, 2, 30, 123456, tzinfo=UTC)
K2, K3 = K1 + timedelta(minutes=5), K1 + timedelta(minutes=10)
STREAMED = "O:NVDA261204C00145000"
A, B, C, D, E, F, G, H = (f"O:NVDA261204C00{strike}000" for strike in (150, 155, 160, 165, 170, 175, 180, 185))
ENVIRON = {x5.SETTING: "RECORD", activity.OS_ACTIVITY_INPUT_SETTING: "ON", "REALTIME_V3_OS_PARTICIPATION": "ON",
           "POLYGON_API_KEY": "test-key"}


def _quote(seconds_before, cutoff, *, request_id="req"):
    return json.dumps({"status": "OK", "request_id": request_id, "results": [{
        "sip_timestamp": x5.to_ns(cutoff) - int(seconds_before * 1e9), "sequence_number": 7, "bid_price": 2.10,
        "ask_price": 2.20, "bid_size": 3, "ask_size": 4, "bid_exchange": 316, "ask_exchange": 323}]}).encode()


class _Transport:
    answers: dict = {}
    calls: list = []

    def __init__(self, api_key, **kwargs):
        assert api_key == "test-key" and kwargs["timeout_seconds"] == 3
        self.http_status = None

    def get(self, url, params):
        ticker = url.rsplit("/", 1)[1]
        _Transport.calls.append((ticker, dict(params)))
        answer = _Transport.answers[ticker].pop(0)
        if isinstance(answer, BaseException):
            raise answer
        self.http_status = 200 if isinstance(answer, bytes) else answer
        return SimpleNamespace(status_code=self.http_status,
                               body=answer if isinstance(answer, bytes) else b'{"status":"ERROR"}')


def _plan(cohort, cutoff):
    budget = SimpleNamespace(authorization_reference="AUTH-X5", provider_authorization_reference="AUTH-X5",
                             authorized_until=cutoff + timedelta(hours=6))
    return SimpleNamespace(
        cutoff=cutoff,
        control_plane=SimpleNamespace(session_date=SESSION, cohort_id=cohort, provider_budget=budget),
        enrollment=SimpleNamespace(activity_selection=SimpleNamespace(
            contracts=(SimpleNamespace(contract_ticker=STREAMED),))))


def _rb5(cohort, cutoff, contracts):
    activity._WINDOW.update(key=(str(cohort), cutoff.isoformat(), ("NVDA",)), read=None, document={
        "status": "OK", "needs_stream_promotion_count": len(contracts),
        "needs_stream_promotion": [{"contract": ticker, "ratio": ratio} for ticker, ratio in contracts]})


def test_record_windows_end_to_end_as_the_app_role(monkeypatch):
    migrations = load_realtime_migrations(V2_MIGRATIONS_DIR)
    assert migrations[-1].version == "058_g106_option_rest_cutoff_quotes"
    suffix = uuid4().hex[:8]
    roles = build_role_names_v2(f"test_rt_x5_{suffix}")
    x5._PROCESS.update(unavailable_said=False, partitions=set())
    with disposable_v2_database(f"test_realtime_v2_x5_{suffix}") as pool:
        connection = pool.getconn()
        try:
            _created, audit = harden_database_v2(connection, roles)
        finally:
            pool.putconn(connection)
        assert audit and all(status.startswith("PASS") for _name, status in audit), [
            item for item in audit if not item[1].startswith("PASS")]
        db = SimpleNamespace(pool=pool, roles=roles)
        with transaction(db) as cursor:
            for table in x5.TABLES:
                # The registry's append-only grants (as 057): app SELECT / INSERT (its UPDATE grant meets the
                # immutability trigger below), API SELECT only, no DELETE.
                cursor.execute(
                    "SELECT has_table_privilege(%s,%s,'SELECT'),has_table_privilege(%s,%s,'INSERT'),"
                    "has_table_privilege(%s,%s,'DELETE'),has_table_privilege(%s,%s,'SELECT'),"
                    "has_table_privilege(%s,%s,'INSERT')",
                    (roles.name("app"), table, roles.name("app"), table, roles.name("app"), table,
                     roles.name("api"), table, roles.name("api"), table))
                assert cursor.fetchone() == (True, True, False, True, False)
                cursor.execute("SELECT scheme,retention_class,window_kind,window_value FROM rt.partition_policies "
                               "WHERE relation_name=%s", (table,))
                assert cursor.fetchone() == ("DAILY", "HOT_TTL", "CALENDAR_DAYS", 14)
            cohort = insert_cohort(cursor, K1)
            plan_id = insert_service_plan(cursor, cohort, ("REFERENCE", "EQUITY_INGEST", "EQUITY_EVIDENCE"), K1)
            window = uuid4()
            cursor.execute(
                "INSERT INTO rt.window_runs (window_id,plan_id,cohort_id,provider_tier,window_key,release_at,cutoff,"
                "deadline) VALUES (%s,%s,%s,'MASSIVE_ADVANCED',%s,%s,%s,%s)",
                (str(window), str(plan_id), str(cohort), f"E:{K1.isoformat()}", K1, K1, K1 + timedelta(minutes=5)))
        provider = V2ConnectionProvider(
            {APP_ROLE: pool, API_ROLE: pool},
            V2AccessConfig(security_mode="hardened", role_prefix=f"test_rt_x5_{suffix}", statement_timeout_ms=30_000))
        now = [K1 + timedelta(seconds=8)]
        lines = []

        def run(plan, window_id=None):
            return x5.run_window_rest_cutoff_quotes(
                provider, plan, window_id=window_id, environ=ENVIRON, clock=lambda: now[0],
                transport_factory=_Transport, emit=lambda event, document: lines.append((event, document)),
                fault=lambda **kwargs: lines.append(("FAULT", kwargs)))

        # ---- window 1 --------------------------------------------------------------------------------------------
        _rb5(cohort, K1, [(A, 9.0), (A, 7.0), (B, 6.0), (C, 5.0), (D, 4.0), (E, 3.0), (STREAMED, 99.0)])
        _Transport.calls = []
        _Transport.answers = {A: [_quote(0.4, K1, request_id="ra")], B: [_quote(3, K1)],
                              C: [json.dumps({"status": "OK", "results": []}).encode()],
                              D: [503, _quote(10, K1)], E: [Timeout("read timed out")]}
        first = run(_plan(cohort, K1), window_id=window)
        assert first["status"] == "PINNED", lines
        event, line = lines[-1]
        assert event == x5.RECORD_EVENT and line["status"] == "PINNED" and line["applied"] is False
        assert line["promotion"]["unique_contracts"] == 5 and line["promotion"]["dropped"] == {"ALL_LEGS_STREAMED": 1}
        assert line["promotion"]["sources"]["monitored"] == {"status": "OK", "requests": 0}   # the read ran
        assert line["fetch"]["requests"] == 6 and line["fetch"]["retries"] == 1 and line["fetch"]["stopped"] is None
        assert line["fetch"]["started_after_cutoff_s"] == 8.0
        coverage = line["coverage"]
        assert (coverage["contracts"], coverage["quoted"], coverage["within_1s"], coverage["within_5s"],
                coverage["within_15s"], coverage["cutoff_mark_eligible"]) == (5, 3, 1, 2, 3, 1)
        assert coverage["failures"] == {"EMPTY": 1, "TIMEOUT": 1}
        assert line["budget"]["session_request_ceiling"] == 2400 and line["budget"]["session_requests_reserved"] == 6
        assert [item["contract"] for item in line["contracts"]] == [A, B, C, D, E]
        assert "test-key" not in json.dumps(lines, default=str)
        assert {params["timestamp.lte"] for _ticker, params in _Transport.calls} == {str(x5.to_ns(K1))}
        assert sorted(ticker for ticker, _params in _Transport.calls) == sorted([A, B, C, D, D, E])

        with transaction(db) as cursor:
            cursor.execute("SELECT contract_ticker,status,attempts,cardinality(ledger_request_ids),"
                           "provider_request_id,quote_at<=cutoff,received_at>=cutoff,sources FROM "
                           "rt.option_rest_cutoff_quotes WHERE cutoff=%s ORDER BY contract_ticker", (K1,))
            stored = {row[0]: row[1:] for row in cursor.fetchall()}
            assert stored[A] == ("OK", 1, 1, "ra", True, True, ["NEEDS_STREAM_PROMOTION"])
            assert stored[C][:3] == ("EMPTY", 1, 1) and stored[D][:3] == ("OK", 2, 2) and stored[E][:3] == ("TIMEOUT", 1, 1)
            cursor.execute("SELECT state,outcome,http_status,window_id::text,budget_scope_sha256 FROM "
                           "rt.provider_request_ledger WHERE endpoint_class=%s ORDER BY completed_at,state",
                           (x5.ENDPOINT_CLASS,))
            ledger = cursor.fetchall()
            assert len(ledger) == 6 and {row[3] for row in ledger} == {str(window)}
            assert sorted((row[0], row[1], row[2]) for row in ledger) == sorted([
                ("COMPLETE", "OK", 200), ("COMPLETE", "OK", 200), ("COMPLETE", "OK", 200), ("COMPLETE", "OK", 200),
                ("FAILED", "HTTP_ERROR", 503), ("FAILED", "TIMEOUT", None)])
            assert {row[4] for row in ledger} == {line["budget"]["scope_sha256"]}
            cursor.execute("SELECT contract_tickers,cardinality(quote_ids),selection_sha256,freeze_at,"
                           "freeze_at>=(SELECT max(received_at) FROM rt.option_rest_cutoff_quotes WHERE cutoff=%s) "
                           "FROM rt.option_rest_cutoff_quote_selections WHERE cutoff=%s", (K1, K1))
            tickers, count, pinned_sha, freeze_at, after_receipts = cursor.fetchone()
            assert tickers == [A, B, C, D, E] and count == 5 and after_receipts and freeze_at >= K1

        # ---- the next assembly / a retried attempt / a restart: KEPT, nothing fetched ------------------------------
        x5._PROCESS.update(unavailable_said=False, partitions=set())            # a fresh process
        _Transport.calls, _Transport.answers = [], {A: [_quote(0.1, K1)]}
        now[0] = K1 + timedelta(seconds=40)
        again = run(_plan(cohort, K1), window_id=window)
        assert again["status"] == "KEPT" and _Transport.calls == []
        assert lines[-1][1]["pin"]["selection_sha256"] == pinned_sha

        # ---- a fetch that lands after the freeze cannot change the window -----------------------------------------
        step = x5._WindowStep(provider, _plan(cohort, K1), window_id=None, environ=ENVIRON, clock=lambda: now[0],
                              transport_factory=_Transport, emit=lambda *_a: None, fault=None,
                              policy=x5.load_policy(), mode=x5.RestCutoffQuotesMode.RECORD)
        late = x5.QuoteOutcome(A, "OK", attempts=1, ledger_request_ids=[uuid4()], sip_timestamp_ns=x5.to_ns(K1) - 100,
                               bid=Decimal("9"), ask=Decimal("9.1"), bid_size=1, ask_size=1, bid_exchange=1,
                               ask_exchange=1, requested_at=now[0], received_at=now[0])
        promotion = x5.build_promotion_set([x5.PromotionRequest(x5.SOURCE_PROMOTION, "OS:A", (A,))], bound=(), cap=20)
        lost = step.store(promotion, x5.FetchReport([late]), budget=x5.cutoff_quotes_budget(
            session_date=SESSION, authorization_reference="AUTH-X5", provider_authorization_reference="AUTH-X5",
            authorized_until=K1 + timedelta(hours=6), ceiling=2400, policy=x5.load_policy()), documents={})
        assert lost["status"] == "PIN_LOST_TO_EARLIER"
        with transaction(db, "app") as cursor:
            with pytest.raises(errors.RaiseException):
                cursor.execute("UPDATE rt.option_rest_cutoff_quote_selections SET freeze_at=freeze_at "
                               "WHERE cutoff=%s", (K1,))
        reads = []
        for _ in range(2):  # every replay, in its own snapshot, as the app role and as the API role
            for role in (APP_ROLE, API_ROLE):
                with provider.transaction(role, read_only=True, isolation_level="REPEATABLE READ",
                                          dict_cursor=True) as unit:
                    reads.append(x5.read_pinned_cutoff_quotes_cursor(unit.cursor, session_date=SESSION,
                                                                      cohort_id=cohort, cutoff=K1))
        assert {read.status for read in reads} == {"OK"} and {read.selection_sha256 for read in reads} == {pinned_sha}
        assert len({tuple(sorted((ticker, str(row["quote_id"])) for ticker, row in read.quotes.items()))
                    for read in reads}) == 1
        pinned = reads[0]
        assert pinned.quotes[A]["bid"] != Decimal("9")                        # not the late fetch's quote
        assert pinned.quotes[A]["bid"] == Decimal("2.10") and pinned.identity == (x5.CONSUMER, x5.load_policy().sha256,
                                                                                  pinned_sha)
        marks = {ticker: x5.rest_cutoff_mark(row, cutoff=K1, selection_sha256=pinned.selection_sha256,
                                             policy=x5.load_policy()) for ticker, row in pinned.quotes.items()}
        assert [ticker for ticker, (mark, _reasons) in marks.items() if mark is not None] == [A]
        assert marks[B][1] == ("REST_QUOTE_STALE",) and marks[C][1] == ("REST_QUOTE_EMPTY",)
        with provider.transaction(API_ROLE, read_only=True) as unit:
            unit.cursor.execute("SELECT count(*) FROM rt.option_rest_cutoff_quotes WHERE cutoff=%s", (K1,))
            assert unit.cursor.fetchone()[0] == 6                                # the late row is kept, unselected
        with transaction(db, "api") as cursor:
            with pytest.raises(errors.InsufficientPrivilege):
                cursor.execute("INSERT INTO rt.option_rest_cutoff_quote_selections (session_date,cohort_id,cutoff,"
                               "consumer,policy_sha256,quote_ids,contract_tickers,selection_sha256,freeze_at,"
                               "selected_at,detail) VALUES (%s,%s,%s,'X',%s,'{}','{}',%s,%s,now(),'{}')",
                               (SESSION, str(cohort), K1, "a" * 64, "b" * 64, K1))
        with transaction(db, "app") as cursor:
            with pytest.raises(errors.CheckViolation):              # an OK quote must be at or before the cutoff
                cursor.execute(
                    "INSERT INTO rt.option_rest_cutoff_quotes (session_date,quote_id,cohort_id,cutoff,contract_ticker,"
                    "sources,status,attempts,ledger_request_ids,sip_timestamp_ns,quote_at,requested_at,received_at,"
                    "policy_sha256,detail) VALUES (%s,%s,%s,%s,%s,ARRAY['CHAIN_ONLY'],'OK',1,ARRAY[%s]::uuid[],%s,"
                    "%s,%s,%s,%s,'{}')",
                    (SESSION, str(uuid4()), str(cohort), K1, A, str(uuid4()), x5.to_ns(K1) + 10_000,
                     K1 + timedelta(seconds=1), K1 + timedelta(seconds=5), K1 + timedelta(seconds=6), "c" * 64))

        # ---- window 2: a 429 stops the fetch ---------------------------------------------------------------------
        _rb5(cohort, K2, [(F, 50.0), (A, 9.0), (B, 8.0), (C, 7.0), (D, 6.0), (E, 5.0), (G, 4.0), (H, 3.0)])
        _Transport.calls = []
        _Transport.answers = {F: [429], **{ticker: [_quote(0.2, K2)] for ticker in (A, B, C, D, E, G, H)}}
        now[0] = K2 + timedelta(seconds=7)
        second = run(_plan(cohort, K2))
        assert second["status"] == "PINNED" and second["fetch"]["stopped"] == "HTTP_429"
        assert len(_Transport.calls) == 6                                       # the first group was in flight
        with transaction(db) as cursor:
            cursor.execute("SELECT contract_ticker,status,attempts,received_at IS NULL FROM rt.option_rest_cutoff_quotes "
                           "WHERE cutoff=%s ORDER BY contract_ticker", (K2,))
            rows = {row[0]: row[1:] for row in cursor.fetchall()}
            assert rows[F] == ("HTTP_429", 1, False)
            assert [rows[ticker] for ticker in (G, H)] == [("NOT_FETCHED_RATE_LIMIT", 0, True)] * 2
            cursor.execute("SELECT count(*) FROM rt.provider_request_ledger WHERE endpoint_class=%s AND outcome="
                           "'HTTP_429'", (x5.ENDPOINT_CLASS,))
            assert cursor.fetchone()[0] == 1

        # ---- window 3: the distinct session budget ends the fetch ---------------------------------------------------
        document = json.loads(x5.POLICY_PATH.read_text(encoding="utf-8"))
        document["session_request_ceiling"] = {"default": 3, "minimum": 1, "maximum": 10}
        small = x5.policy_from_document(document)
        monkeypatch.setattr(x5, "load_policy", lambda *_a, **_k: small)
        _rb5(cohort, K3, [(A, 9.0), (B, 8.0), (C, 7.0), (D, 6.0), (E, 5.0)])
        _Transport.calls = []
        _Transport.answers = {ticker: [_quote(0.2, K3)] for ticker in (A, B, C, D, E)}
        now[0] = K3 + timedelta(seconds=7)
        third = run(_plan(cohort, K3))
        assert third["status"] == "PINNED" and third["fetch"]["stopped"] == "SESSION_BUDGET"
        assert len(_Transport.calls) == 3 and lines[-1][1]["budget"]["session_requests_reserved"] == 3
        assert [item["status"] for item in lines[-1][1]["contracts"]] == ["OK"] * 3 + ["NOT_FETCHED_BUDGET"] * 2

        # ---- the session's partitions -----------------------------------------------------------------------------
        with transaction(db, "app") as cursor:
            for table in x5.TABLES:
                cursor.execute("SELECT rt.ensure_partitions(%s,%s)", (table, SESSION))   # idempotent as the app
                cursor.execute("SELECT to_regclass(%s) IS NOT NULL",
                               (f"{table}_p{SESSION.strftime('%Y%m%d')}",))
                assert cursor.fetchone()[0]
        assert not [item for item in lines if item[0] == "FAULT"]
