"""Nov 28 2026 (fix session, P1-3): the batch routes' set-based read equals the per-member reads.

The in-memory store of the ticker vertical slice answers the per-ticker statements; `SetStore` answers the set
statements by asking it once per member, so both paths read the same rows."""
import json
import logging
from contextlib import contextmanager

import pytest
from fastapi.testclient import TestClient

import realtime.ticker_batch_reads as batch_reads
from realtime.corporate_action_drift import corporate_action_drift_member_sql, corporate_action_drift_sql
from realtime.portal_api import RealtimePortalRepositories, create_realtime_portal_app
from realtime.portal_compatibility_repository import SNAPSHOT_RELATION
from realtime.ticker_repository import (
    STORE_QUOTE_BY_INSTRUMENT_SQL, STORE_QUOTE_SQL, RealtimeTickerWorkspaceRepository, _CURRENT_SCREENING_JOIN,
    _snapshot_identity_statement,
)
from tests.realtime.test_ticker_vertical_slice import (
    COHORT_ID, OBSERVED_AT, TickerStore, ticker_fixture, ticker_projection, ticker_snapshots,
)
from realtime.ticker_projection import produce_realtime_ticker_workspace_summary
import realtime.ticker_repository as ticker_repository

SWITCH = batch_reads.BATCH_SET_READS_SWITCH


class SetStore(TickerStore):
    """Answers the set statements of `ticker_batch_reads` member by member through the per-ticker answers."""

    def __init__(self):
        super().__init__()
        self.transactions = 0
        self.stored_quotes = {}
        self.outer = []  # the statements the readers sent (not the per-member answers behind a set statement)

    @contextmanager
    def cursor(self):
        self.transactions += 1
        yield self

    def _single(self, sql, params):
        super().execute(sql, params)
        return [dict(row) for row in self.result]

    def execute(self, sql, params=()):
        self.outer.append(sql)
        if sql.startswith(("SAVEPOINT", "RELEASE SAVEPOINT", "ROLLBACK TO SAVEPOINT")):
            self.statements.append(sql)
            self.result = []
            return
        if sql.startswith("SELECT snapshot.snapshot_id, snapshot.payload_sha256") and "=ANY(%s::text[])" in sql:
            rows = []
            for snapshot_id in params[-1]:
                row = self.snapshots.get(snapshot_id)
                if row is None or row["snapshot_key"] not in params[2]:
                    continue
                single = (*params[:2], row["snapshot_key"], *params[3:-1], snapshot_id)
                rows += [dict(found, batch_snapshot_key=row["snapshot_key"]) for found in self._single(sql, single)]
            self.statements.append(sql)
            self.result = rows
        elif sql.startswith("SELECT member.position, revision.revision_id"):
            rows = []
            for position, (security, ticker, cutoff) in enumerate(zip(*params), start=1):
                rows += [dict(found, position=position) for found in self._single(
                    "SELECT revision_id, payload_sha256 FROM ref.security_revisions", (security, ticker, cutoff, cutoff, cutoff))]
            self.statements.append(sql)
            self.result = rows
        elif sql.startswith("SELECT member.position, (EXISTS"):
            self.statements.append(sql)
            self.result = [dict(position=position, action_drift=self.action_drift)
                           for position in range(1, len(params[0]) + 1)]
        elif sql.startswith("SELECT member.position, store.close_price"):
            self.statements.append(sql)
            self.result = [dict(self.stored_quotes[ticker], position=position)
                           for position, ticker in enumerate(params[0], start=1) if ticker in self.stored_quotes]
        elif sql.startswith("SELECT close_price, bar_end FROM rt.bar_revisions"):
            self.statements.append(sql)
            ticker = params[1] if "instrument_id IN" in sql else params[0]
            self.result = [self.stored_quotes[ticker]] if ticker in self.stored_quotes else []
        else:
            super().execute(sql, params)


def _app(clock=lambda: OBSERVED_AT):
    store = SetStore()
    snapshots = tuple(ticker_snapshots())
    for snapshot in snapshots:
        store.publish(snapshot)
    store.publish(produce_realtime_ticker_workspace_summary(ticker_fixture(), snapshots, ticker_projection().summary_charts))
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    app = create_realtime_portal_app(RealtimePortalRepositories(None, None, None, ticker_workspace=reader), clock=clock)
    return app, store, reader


def _per_member(reader, tickers, contract, **params):
    values, failed = {}, {}
    for ticker in tickers:
        try:
            values[ticker] = reader.read(ticker, contract, available_by=OBSERVED_AT, cohort_id=COHORT_ID, **params)
        except Exception as error:  # noqa: BLE001
            failed[ticker] = type(error).__name__
    return values, failed


def _same(left, right):
    return json.dumps(list(left), default=str) == json.dumps(list(right), default=str)


MEMBERS = tuple(sorted(snapshot.snapshot_key for snapshot in ticker_snapshots()))
SETS = (MEMBERS, MEMBERS[:2], ("ZZZZ", MEMBERS[0]), ("bad symbol!", MEMBERS[-1]), (), (MEMBERS[0].lower(),))
CONTRACTS = (("quote", {}), ("chart", {"interval": "5m", "period": "1d"}), ("chart", {"interval": "1d", "period": "1y"}))


@pytest.mark.parametrize("read_mode", ["retained", "current"])
@pytest.mark.parametrize("contract,params", CONTRACTS)
def test_set_based_read_equals_the_per_member_reads(read_mode, contract, params):
    _, _, off = _app()
    _, _, on = _app()
    for tickers in SETS:
        for _ in range(2):  # cold, then warm caches
            expected = _per_member(off, tickers, contract, read_mode=read_mode, **params)
            answer = on.read_batch(tickers, contract, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                                   read_mode=read_mode, **params)
            assert _same(answer, expected), (tickers, answer[1], expected[1])


@pytest.mark.parametrize("toggle", ["reference_drift", "action_drift", "reference_expired", "missing_evidence"])
@pytest.mark.parametrize("read_mode", ["retained", "current"])
def test_failures_and_retained_states_equal_the_per_member_reads(toggle, read_mode):
    for contract, params in CONTRACTS[:2]:
        _, off_store, off = _app()
        _, on_store, on = _app()
        setattr(off_store, toggle, True)
        setattr(on_store, toggle, True)
        expected = _per_member(off, MEMBERS, contract, read_mode=read_mode, **params)
        answer = on.read_batch(MEMBERS, contract, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                               read_mode=read_mode, **params)
        assert _same(answer, expected), (toggle, answer[1], expected[1])


def test_revised_and_retired_bars_draw_the_same_chart():
    for control in ("revised_bars", "retired_bars"):
        _, off_store, off = _app()
        _, on_store, on = _app()
        for store in (off_store, on_store):
            getattr(store, control).add((MEMBERS[0], "5m"))
        expected = _per_member(off, MEMBERS, "chart", read_mode="retained", interval="5m", period="1d")
        answer = on.read_batch(MEMBERS, "chart", available_by=OBSERVED_AT, cohort_id=COHORT_ID, read_mode="retained",
                               interval="5m", period="1d")
        assert _same(answer, expected)


def test_one_transaction_and_set_statements_replace_the_per_member_reads():
    _, store, reader = _app()
    before = store.transactions
    reader.read_batch(MEMBERS, "quote", available_by=OBSERVED_AT, cohort_id=COHORT_ID, read_mode="retained")
    assert store.transactions - before == 1
    warm_before = len(store.outer)
    reader.read_batch(MEMBERS, "quote", available_by=OBSERVED_AT, cohort_id=COHORT_ID, read_mode="retained")
    warm = [sql for sql in store.outer[warm_before:] if not sql.startswith(("SAVEPOINT", "RELEASE"))]
    assert sum(sql.startswith("SELECT snapshot.snapshot_id, snapshot.payload_sha256") for sql in warm) == 1
    assert sum(sql.startswith("SELECT member.position, revision.revision_id") for sql in warm) == 2
    assert sum(sql.startswith("SELECT member.position, (EXISTS") for sql in warm) == 1
    per_member_before = len(store.outer)
    _per_member(reader, MEMBERS, "quote", read_mode="retained")
    assert len(store.outer) - per_member_before > 4 * len(warm)  # what the set statements replace


def test_uncovered_reads_return_none_so_the_route_reads_per_member():
    _, _, reader = _app()
    assert reader.read_batch(MEMBERS, "quote", available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                             read_mode="session_close") is None
    assert reader.read_batch(MEMBERS, "profile", available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                             read_mode="retained") is None
    assert reader.read_batch(MEMBERS, "quote", available_by=OBSERVED_AT, cohort_id=None, read_mode="retained") is None


@pytest.mark.parametrize("path", ["/api/stocks/quotes", "/api/stocks/session-bars"])
@pytest.mark.parametrize("read_mode", ["retained", "current", "session_close"])
def test_routes_answer_byte_for_byte_the_same_with_the_switch_off_record_and_on(monkeypatch, caplog, path, read_mode):
    bodies = {}
    for mode in ("OFF", "RECORD", "ON"):
        monkeypatch.setenv(SWITCH, mode)
        app, _, _ = _app()
        with TestClient(app, raise_server_exceptions=False) as client:
            with caplog.at_level(logging.WARNING):
                response = client.get(path, params=dict(cohort_id=str(COHORT_ID), read_mode=read_mode))
        bodies[mode] = (response.status_code, response.content)
    assert bodies["OFF"] == bodies["RECORD"] == bodies["ON"]
    lines = [record.getMessage() for record in caplog.records if "API_BATCH_SET_READS_RECORD" in record.getMessage()]
    if read_mode == "session_close":
        assert not lines  # not covered: per member only
    else:
        assert len(lines) == 1 and json.loads(lines[0].split(" ", 1)[1])["equal"] is True


def test_the_switch_reads_off_record_on_and_refuses_anything_else(monkeypatch):
    assert batch_reads.batch_set_reads_mode({}) == "OFF"
    assert batch_reads.batch_set_reads_mode({SWITCH: " record "}) == "RECORD"
    assert batch_reads.batch_set_reads_mode({SWITCH: "on"}) == "ON"
    with pytest.raises(ValueError):
        batch_reads.batch_set_reads_mode({SWITCH: "yes"})
    monkeypatch.setenv(SWITCH, "yes")
    app, _, _ = _app()
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/api/stocks/quotes", params=dict(cohort_id=str(COHORT_ID))).status_code == 503


def test_a_failing_set_read_is_the_batch_503_and_off_never_calls_it(monkeypatch):
    app, _, reader = _app()
    calls = []

    def broken(*args, **kwargs):
        calls.append(1)
        raise RuntimeError("database gone")

    monkeypatch.setattr(reader, "read_batch", broken)
    with TestClient(app, raise_server_exceptions=False) as client:
        monkeypatch.setenv(SWITCH, "OFF")
        assert client.get("/api/stocks/quotes", params=dict(cohort_id=str(COHORT_ID))).status_code == 200
        assert calls == []
        monkeypatch.setenv(SWITCH, "RECORD")  # RECORD never changes today's answer
        assert client.get("/api/stocks/quotes", params=dict(cohort_id=str(COHORT_ID))).status_code == 200
        monkeypatch.setenv(SWITCH, "ON")
        assert client.get("/api/stocks/quotes", params=dict(cohort_id=str(COHORT_ID))).status_code == 503


def test_the_single_identity_statement_is_unchanged():
    for read_mode in ("current", "retained"):
        expected = (
            "SELECT snapshot.snapshot_id, snapshot.payload_sha256, snapshot.source_manifest_sha256, "
            "snapshot.generated_at, snapshot.provider_tier, snapshot.source_generation, "
            "manifest.manifest_id AS cohort_manifest_id, "
            "manifest.manifest_sha256 AS cohort_manifest_sha256, "
            "history_binding.binding_sha256 AS history_binding_sha256, "
            "snapshot.source_manifest->'reference' AS reference, "
            "snapshot.source_manifest->>'version' AS manifest_version, "
            "snapshot.source_manifest->>'cohort_id' AS manifest_cohort_id, "
            "snapshot.source_manifest->>'source_manifest_sha256' AS manifest_cohort_sha256, "
            "snapshot.source_manifest->>'history_binding_sha256' "
            "AS manifest_history_binding_sha256, "
            "snapshot.source_manifest->>'provider_tier' AS manifest_provider_tier, "
            "(snapshot.source_manifest->>'source_generation')::integer AS manifest_source_generation, "
            "snapshot.source_manifest->>'identity_continuity_sha256' "
            "AS manifest_identity_continuity_sha256, "
            "snapshot.source_manifest->>'known_by' AS manifest_known_by, "
            "snapshot.source_manifest->'history_scope_chain' "
            "AS manifest_history_scope_chain "
            ", snapshot.source_manifest->'reconstruction' AS reconstruction, snapshot.session_date, "
            "snapshot.payload->'quote'->>'as_of' AS market_time "
            "FROM " + SNAPSHOT_RELATION + " "
            "JOIN rt.cohorts AS cohort ON cohort.cohort_id=snapshot.cohort_id "
            "JOIN rt.subscription_manifests AS manifest ON manifest.manifest_id=cohort.manifest_id "
            "LEFT JOIN rt.cohort_history_bindings AS history_binding "
            "ON history_binding.target_cohort_id=cohort.cohort_id "
            + (_CURRENT_SCREENING_JOIN if read_mode == "current" else "") +
            "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_key=%s "
            "AND snapshot.generated_at<=%s AND cohort.created_at<=%s AND cohort.effective_at<=%s "
            "AND manifest.created_at<=%s "
        )
        if read_mode == "current":
            expected += "AND screening.generated_at<=%s AND snapshot.provider_tier=screening.provider_tier "
        expected += " AND snapshot.snapshot_id=%s"
        assert _snapshot_identity_statement(read_mode) == expected
        many = _snapshot_identity_statement(read_mode, many=True)
        assert many.replace(", snapshot.snapshot_key AS batch_snapshot_key ", "").replace(
            "=ANY(%s::text[]) ", "=%s ").replace("=ANY(%s::uuid[])", "=%s") == expected


def test_the_set_statements_hold_the_single_statements():
    member = corporate_action_drift_member_sql("member.security_id", "member.since", "member.until")
    for column in ("member.security_id", "member.since", "member.until"):
        member = member.replace(column, "%s")
    assert member == corporate_action_drift_sql(single=True)
    for by_instrument, single in ((True, STORE_QUOTE_BY_INSTRUMENT_SQL), (False, STORE_QUOTE_SQL)):
        lateral = batch_reads._store_quote_lateral_sql(by_instrument)
        inner = lateral[lateral.index("CROSS JOIN LATERAL (") + len("CROSS JOIN LATERAL ("):-len(") AS store")]
        assert inner.replace("member.member_ticker", "%s") == single
    assert ticker_repository._store_quote_value(
        dict(price=100.0, trade_date="2026-11-26", source="daily"),
        dict(close_price=101.5, bar_end=OBSERVED_AT), "2026-11-27",
    )["change_percent"] == 1.5


def _drop_five_minute_chart(store, ticker):
    """The member's stored workspace as the Nov 27 15:30-15:54 windows published it: no 5m chart, raw history
    incomplete (digest recomputed so the stored identity still verifies)."""
    from realtime.contracts import canonical_sha256

    for row in store.snapshots.values():
        if row["snapshot_key"] == ticker and row["snapshot_type"] == "TICKER_WORKSPACE_V1":
            payload = json.loads(json.dumps(row["payload"]))
            payload["chart_refs"].pop("5m")
            payload["chart_market_times"].pop("5m")
            payload["missing_producers"]["raw_history"] = "NATIVE_5M_HISTORY_INCOMPLETE"
            row["payload"], row["payload_sha256"] = payload, canonical_sha256(payload)


@pytest.mark.parametrize("gap_mode", ["OFF", "RECORD", "ON"])
def test_gap_fallback_charts_equal_in_both_paths(monkeypatch, gap_mode):
    monkeypatch.setenv("REALTIME_V2_API_CHART_GAP_FALLBACK", gap_mode)
    _, off_store, off = _app()
    _, on_store, on = _app()
    for store in (off_store, on_store):
        _drop_five_minute_chart(store, MEMBERS[0])
    expected = _per_member(off, MEMBERS, "chart", read_mode="retained", interval="5m", period="1d")
    answer = on.read_batch(MEMBERS, "chart", available_by=OBSERVED_AT, cohort_id=COHORT_ID, read_mode="retained",
                           interval="5m", period="1d")
    assert _same(answer, expected)
    if gap_mode == "ON":
        assert MEMBERS[0] in answer[0] and MEMBERS[0] not in answer[1]
    else:
        assert answer[1][MEMBERS[0]] == "TickerPublicationUnavailable"
