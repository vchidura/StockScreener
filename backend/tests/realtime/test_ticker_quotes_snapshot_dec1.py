"""r202 (Dec 1 2026): TICKER_QUOTES_V1, the compact read snapshot of the batch quote / 5m chart reads.

Writer: persist_realtime_ticker_cycle_cursor adds it to the window's release.
Reader: ticker_batch_reads.read_members_compact, dispatched by `ticker_batch`.
The reader's answers must equal the per-member / set-based reads for every member; anything it cannot serve falls back
to them. Both are permanent since r205 (Dec 3; REALTIME_V2_TICKER_QUOTES_SNAPSHOT and REALTIME_V2_API_BATCH_READ_MODEL
are no longer read, a value still set is ignored): the switch-parsing, OFF and RECORD tests are gone."""
import json
import logging
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

import realtime.ticker_batch_reads as batch_reads
import realtime.ticker_repository as ticker_repository
from realtime.contracts import canonical_sha256
from realtime.portal_api import RealtimePortalRepositories, create_realtime_portal_app
from realtime.portal_projection import build_portal_snapshot
from realtime.portal_projection_repository import PortalReleaseReceipt, publish_portal_release_cursor
from realtime.ticker_projection import (
    TICKER_QUOTES_VERSION, TICKER_WORKSPACE_VERSION, produce_realtime_ticker_quotes_snapshot,
    produce_realtime_ticker_workspace_summary,
)
from realtime.ticker_repository import RealtimeTickerWorkspaceRepository, TickerCycle, persist_realtime_ticker_cycle_cursor
from tests.realtime.test_api_batch_set_reads_nov28 import SetStore
from tests.realtime.test_portal_projection_repository import _recording_cursor
from tests.realtime.test_ticker_vertical_slice import (
    COHORT_ID, OBSERVED_AT, ticker_fixture, ticker_projection, ticker_snapshots,
)

# r205: retired keys (no longer read; a value still set is ignored)
TICKER_QUOTES_SNAPSHOT_SWITCH = "REALTIME_V2_TICKER_QUOTES_SNAPSHOT"
MODEL = "REALTIME_V2_API_BATCH_READ_MODEL"
SET_READS = "REALTIME_V2_API_BATCH_SET_READS"
MEMBERS = tuple(sorted(snapshot.snapshot_key for snapshot in ticker_snapshots()))
SETS = (MEMBERS, MEMBERS[:2], ("ZZZZ", MEMBERS[0]), ("bad symbol!", MEMBERS[-1]), (), (MEMBERS[0].lower(),),
        (MEMBERS[1], MEMBERS[1]))
CONTRACTS = (("quote", {}), ("chart", {"interval": "5m", "period": "1d"}))


def _summary(snapshots=None):
    return produce_realtime_ticker_workspace_summary(
        ticker_fixture(), tuple(snapshots or ticker_snapshots()), ticker_projection().summary_charts)


def _quotes(snapshots=None, summary=None):
    snapshots = tuple(snapshots or ticker_snapshots())
    return produce_realtime_ticker_quotes_snapshot(ticker_fixture(), snapshots, summary or _summary())


class QuotesStore(SetStore):
    """SetStore that also answers the snapshot read's one statement from the catalog + body it holds."""

    def __init__(self):
        super().__init__()
        self.quotes_reads = 0

    def execute(self, sql, params=()):
        if sql.startswith("SELECT snapshot.snapshot_id AS quotes_snapshot_id"):
            self.outer.append(sql)
            self.statements.append(sql)
            self.quotes_reads += 1
            row = self.snapshots.get(params[0])
            self.result = [] if row is None or (str(row["cohort_id"]), row["snapshot_type"]) != (
                str(params[1]), params[2]) else [dict(row, quotes_snapshot_id=row["snapshot_id"])]
            return
        super().execute(sql, params)


def _store(snapshots=None, *, quotes=True, quotes_from=None):
    """A store holding the cycle's workspaces, summary and (optionally) the quotes snapshot built from `quotes_from`
    (default: the same workspaces)."""
    store = QuotesStore()
    snapshots = tuple(snapshots or ticker_snapshots())
    for snapshot in snapshots:
        store.publish(snapshot)
    summary = _summary(snapshots)
    store.publish(summary)
    if quotes:
        store.publish(_quotes(quotes_from or snapshots, summary))
    return store


def _reader(store):
    return RealtimeTickerWorkspaceRepository(store.cursor)


def _per_member(reader, tickers, contract, **params):
    values, failed = {}, {}
    for ticker in tickers:
        try:
            values[ticker] = reader.read(ticker, contract, available_by=OBSERVED_AT, cohort_id=COHORT_ID, **params)
        except Exception as error:  # noqa: BLE001
            failed[ticker] = type(error).__name__
    return values, failed


def _compact(reader, tickers, contract, report=None, **params):
    return reader.read_batch_compact(tickers, contract, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                                     report=report, **params)


def _same(left, right):
    return json.dumps(list(left), default=str) == json.dumps(list(right), default=str)


def _reworked(snapshot, *, payload=None, generation_step=1):
    """The member's workspace as a later publication of the same window would carry it (a new snapshot id)."""
    manifest = dict(snapshot.source_manifest, source_generation=snapshot.source_generation + generation_step)
    return build_portal_snapshot(
        cohort_id=snapshot.cohort_id, provider_tier=snapshot.provider_tier, snapshot_type=snapshot.snapshot_type,
        snapshot_key=snapshot.snapshot_key, source_generation=snapshot.source_generation + generation_step,
        source_manifest=manifest, payload=payload or snapshot.payload, generated_at=snapshot.generated_at,
    )


# ---- writer


def test_the_snapshot_holds_each_members_quote_and_5m_chart_source_with_its_workspace_identity():
    snapshots, summary = ticker_snapshots(), _summary()
    quotes = _quotes(snapshots, summary)
    inputs = ticker_fixture()
    assert (quotes.snapshot_type, quotes.snapshot_key) == (TICKER_QUOTES_VERSION, "PLATFORM")
    assert (quotes.cohort_id, quotes.provider_tier, quotes.source_generation, quotes.generated_at) == (
        inputs.cohort_id, inputs.provider_tier, inputs.source_generation, inputs.cutoff)
    # the same workspace set the summary names, so both describe exactly one window's workspaces
    assert quotes.source_manifest["workspace_set"] == summary.source_manifest["workspace_set"]
    assert quotes.payload["summary"] == dict(snapshot_id=str(summary.snapshot_id), payload_sha256=summary.payload_sha256)
    assert [member["ticker"] for member in quotes.payload["members"]] == list(MEMBERS)
    by_key = {snapshot.snapshot_key: snapshot for snapshot in snapshots}
    for member in quotes.payload["members"]:
        snapshot = by_key[member["ticker"]]
        payload, manifest = snapshot.payload, snapshot.source_manifest
        assert (member["snapshot_id"], member["source_manifest_sha256"], member["payload_sha256"]) == (
            str(snapshot.snapshot_id), snapshot.source_manifest_sha256, snapshot.payload_sha256)
        assert member["payload"] == dict(ticker=payload["ticker"], quote=payload["quote"])
        assert member["provider_tier"] == manifest["provider_tier"]
        assert member["reference"] == dict(instrument_id=manifest["reference"]["instrument_id"],
                                           security_id=str(manifest["reference"]["security_id"]),
                                           ticker=manifest["reference"]["ticker"])
        chart = member["chart_5m"]
        assert chart["chart_refs"] == {"5m": payload["chart_refs"]["5m"]}
        assert chart["chart_market_times"] == {"5m": payload["chart_market_times"]["5m"]}
        assert chart["groups"] == {"5m:RAW_UNADJUSTED": manifest["bar_lineage"]["groups"]["5m:RAW_UNADJUSTED"]}
    # small: about 1.2 KB per member, deterministic
    assert len(json.dumps(quotes.payload)) < 1600 * len(MEMBERS)
    assert _quotes(snapshots, summary).snapshot_id == quotes.snapshot_id


def test_a_member_without_chart_references_or_a_verified_lineage_head_has_no_5m_chart_row():
    base = ticker_snapshots()[0]
    embedded = dict(base.payload)
    embedded.pop("chart_refs")
    broken = dict(base.source_manifest, bar_lineage=dict(base.source_manifest["bar_lineage"], sha256="0" * 64))
    for snapshot in (replace(base, payload=embedded), replace(base, source_manifest=broken)):
        member = produce_realtime_ticker_quotes_snapshot(ticker_fixture(), (snapshot,), _summary()).payload["members"][0]
        assert member["chart_5m"] is None and member["payload"]["quote"] == base.payload["quote"]


def _cycle():
    snapshots = ticker_snapshots()
    pattern = build_portal_snapshot(
        cohort_id=COHORT_ID, provider_tier=snapshots[0].provider_tier, snapshot_type="PATTERN_WATCH_V1",
        snapshot_key="PLATFORM", source_generation=snapshots[0].source_generation, source_manifest={"v": 1},
        payload={"rows": []}, generated_at=snapshots[0].generated_at)
    return TickerCycle(ticker_fixture(), SimpleNamespace(snapshots=snapshots), _summary(), pattern)


def _types(store):
    return sorted({row["snapshot_type"] for row in store.snapshots.values()})


class SplitQuotesStore(QuotesStore):
    """r205: the writer always splits the pages (permanent page split), so the publication asks the catalog which
    slow parts it holds already; QuotesStore itself is left as the r203 parity harness uses it."""

    def execute(self, sql, params=()):
        if sql.startswith("SELECT snapshot_id FROM rt.snapshot_catalog WHERE snapshot_id=ANY"):
            self.statements.append(sql)
            self.result = [dict(snapshot_id=value) for value in params[0] if value in self.snapshots]
            return
        super().execute(sql, params)


def _pages_as_published(cycle, pages):
    """The workspace pages of `cycle` as the release names them: each by its parts, under its page id."""
    from realtime.ticker_page_split import REPRESENTATION_SPLIT

    snapshots = cycle.projection.snapshots
    assert [page.snapshot_id for page in pages] == [snapshot.snapshot_id for snapshot in snapshots]
    assert all(getattr(page, "representation", None) == REPRESENTATION_SPLIT for page in pages)
    return True


@pytest.mark.parametrize("retired", ["OFF", "yes"])
def test_the_retired_writer_key_is_ignored(monkeypatch, retired):
    monkeypatch.delenv(TICKER_QUOTES_SNAPSHOT_SWITCH, raising=False)
    cycle = _cycle()
    unset = persist_realtime_ticker_cycle_cursor(SplitQuotesStore(), cycle)
    monkeypatch.setenv(TICKER_QUOTES_SNAPSHOT_SWITCH, retired)
    store = SplitQuotesStore()
    assert persist_realtime_ticker_cycle_cursor(store, cycle) == unset
    assert unset[0][-1].snapshot_type == TICKER_QUOTES_VERSION and TICKER_QUOTES_VERSION in _types(store)


def test_writer_persists_one_hot_row_and_names_it_in_the_release(monkeypatch):
    monkeypatch.delenv(TICKER_QUOTES_SNAPSHOT_SWITCH, raising=False)
    cycle, store = _cycle(), SplitQuotesStore()
    published, kept = persist_realtime_ticker_cycle_cursor(store, cycle)
    quotes = published[-1]
    pages = len(cycle.projection.snapshots)
    assert _pages_as_published(cycle, published[:pages])
    assert published[pages:-1] == (cycle.summary, cycle.pattern_publication) and kept == ()
    assert quotes == produce_realtime_ticker_quotes_snapshot(cycle.inputs, cycle.projection.snapshots, cycle.summary)
    row = store.snapshots[str(quotes.snapshot_id)]
    assert row["snapshot_class"] == "EPHEMERAL_PORTAL" and row["payload"] == json.loads(json.dumps(quotes.payload))
    # the release of the window names it next to the workspaces it describes
    receipt = PortalReleaseReceipt(UUID(int=5), COHORT_ID,
                                   cycle.inputs.provider_tier, cycle.inputs.cutoff, "9" * 64)
    # the catalog rows the release checks: a split page's fast and slow parts, every other snapshot itself
    stored = [part for row in published for part in ((row.fast, row.slow) if hasattr(row, "fast") else (row,))]
    cursor, _ = _recording_cursor(stored)
    release = publish_portal_release_cursor(cursor, receipt, published)
    entries = {(entry["snapshot_type"], entry["snapshot_key"]): entry for entry in release.manifest["snapshots"]}
    assert entries[(TICKER_QUOTES_VERSION, "PLATFORM")]["snapshot_id"] == str(quotes.snapshot_id)
    assert len([key for key in entries if key[0] == TICKER_WORKSPACE_VERSION]) == len(MEMBERS)
    # a later release of another lane that does not republish it carries it forward unchanged
    other = build_portal_snapshot(
        cohort_id=COHORT_ID, provider_tier=cycle.inputs.provider_tier, snapshot_type="STOCK_ALERTS_V1",
        snapshot_key="PLATFORM", source_generation=cycle.inputs.source_generation, source_manifest={"v": 1},
        payload={"alerts": []}, generated_at=cycle.inputs.cutoff)
    cursor, _ = _recording_cursor((other,), previous=(
        str(release.release_id), release.session_date, cycle.inputs.cutoff, release.publication_generation,
        str(UUID(int=8)), None, release.manifest))
    later = publish_portal_release_cursor(cursor, receipt, (other,))
    assert later.publication_disposition == "CURRENT"
    carried = {(entry["snapshot_type"], entry["snapshot_key"]): entry for entry in later.manifest["snapshots"]}
    assert carried[(TICKER_QUOTES_VERSION, "PLATFORM")] == entries[(TICKER_QUOTES_VERSION, "PLATFORM")]


def test_writer_session_close_keeps_no_copy(monkeypatch):
    cycle = _cycle()
    calls = []
    monkeypatch.setattr(ticker_repository, "persist_portal_snapshot_cursor",
                        lambda cursor, snapshot, **kwargs: calls.append((snapshot.snapshot_type, kwargs)) or snapshot)
    published, kept = persist_realtime_ticker_cycle_cursor(SplitQuotesStore(), cycle, session_close=True)
    assert published[-1].snapshot_type == TICKER_QUOTES_VERSION
    assert TICKER_QUOTES_VERSION not in {snapshot.snapshot_type for snapshot in kept}
    assert calls[-1] == (TICKER_QUOTES_VERSION, {})  # hot only


def test_a_failing_build_never_fails_the_publication(monkeypatch, caplog):
    import realtime.ticker_projection as ticker_projection_module

    cycle, store = _cycle(), SplitQuotesStore()
    expected = persist_realtime_ticker_cycle_cursor(SplitQuotesStore(), cycle)[0][:-1]
    monkeypatch.setattr(ticker_projection_module, "produce_realtime_ticker_quotes_snapshot",
                        lambda *args: (_ for _ in ()).throw(KeyError("quote")))
    with caplog.at_level(logging.WARNING):
        published, _ = persist_realtime_ticker_cycle_cursor(store, cycle)
    assert published == expected  # the pages, summary and Pattern Watch, without TICKER_QUOTES_V1
    assert any("TICKER_QUOTES_SNAPSHOT_SKIPPED" in record.getMessage() for record in caplog.records)


# ---- reader


@pytest.mark.parametrize("read_mode", ["retained", "current"])
@pytest.mark.parametrize("contract,params", CONTRACTS)
def test_the_snapshot_read_equals_the_per_member_and_set_based_reads(read_mode, contract, params):
    off = _reader(_store())
    on_store = _store()
    on = _reader(on_store)
    for tickers in SETS:
        for _ in range(2):  # cold, then warm caches
            expected = _per_member(off, tickers, contract, read_mode=read_mode, **params)
            report = {}
            answer = _compact(on, tickers, contract, report, read_mode=read_mode, **params)
            assert _same(answer, expected), (tickers, answer and answer[1], expected[1])
            assert _same(answer, off.read_batch(tickers, contract, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                                                read_mode=read_mode, **params))
            valid = {ticker for ticker in tickers if ticker.strip().upper() in MEMBERS}
            assert report["reason"] == "SERVED" and report["payload_members"] == 0
            assert report["compact_members"] == len(valid)
    # no member payload was ever loaded on the snapshot reader, and its one row was read once (then cached)
    assert not any(sql.startswith("SELECT snapshot.*") for sql in on_store.outer)
    assert on_store.quotes_reads == 1


def test_one_transaction_and_no_payload_load_for_a_cold_snapshot_read():
    store = _store()
    reader = _reader(store)
    before = store.transactions
    _compact(reader, MEMBERS, "quote", read_mode="retained")
    assert store.transactions - before == 1
    statements = [sql for sql in store.outer if not sql.startswith(("SAVEPOINT", "RELEASE"))]
    assert sum(sql.startswith("SELECT snapshot.snapshot_id AS quotes_snapshot_id") for sql in statements) == 1
    assert not any(sql.startswith("SELECT snapshot.*") for sql in statements)
    assert not reader._snapshot_cache._items  # the payload cache is not filled by this path


@pytest.mark.parametrize("toggle", ["reference_drift", "action_drift", "reference_expired"])
@pytest.mark.parametrize("read_mode", ["retained", "current"])
def test_identity_failures_and_retained_states_equal_the_per_member_reads(toggle, read_mode):
    for contract, params in CONTRACTS:
        off_store, on_store = _store(), _store()
        setattr(off_store, toggle, True)
        setattr(on_store, toggle, True)
        expected = _per_member(_reader(off_store), MEMBERS, contract, read_mode=read_mode, **params)
        answer = _compact(_reader(on_store), MEMBERS, contract, read_mode=read_mode, **params)
        assert _same(answer, expected), (toggle, answer[1], expected[1])


def test_first_load_evidence_checks_are_the_documented_difference():
    """The payload path verifies a workspace's setup evidence when it first loads the payload (afterwards it serves
    the cached payload without them); the snapshot path loads no payload, so it does not refuse a member whose
    evidence rows are gone - neither contract serves evidence."""
    off_store, on_store = _store(), _store()
    off_store.missing_evidence = on_store.missing_evidence = True
    expected = _per_member(_reader(off_store), MEMBERS, "quote", read_mode="retained")
    answer = _compact(_reader(on_store), MEMBERS, "quote", read_mode="retained")
    assert set(expected[1]) == set(MEMBERS) and answer[1] == {}
    assert answer[0] == _per_member(_reader(_store()), MEMBERS, "quote", read_mode="retained")[0]


def test_revised_and_retired_bars_draw_the_same_chart():
    for control in ("revised_bars", "retired_bars"):
        off_store, on_store = _store(), _store()
        for store in (off_store, on_store):
            getattr(store, control).add((MEMBERS[0], "5m"))
        expected = _per_member(_reader(off_store), MEMBERS, "chart", read_mode="retained", interval="5m", period="1d")
        answer = _compact(_reader(on_store), MEMBERS, "chart", read_mode="retained", interval="5m", period="1d")
        assert _same(answer, expected)


@pytest.mark.parametrize("gap_mode", ["OFF", "RECORD", "ON"])
def test_a_workspace_without_its_5m_chart_answers_the_same_from_the_snapshot(monkeypatch, gap_mode):
    """Nov 27 15:30-15:54: a workspace published without a 5m chart (raw history incomplete) - the snapshot carries the
    missing-producer keys and the lineage group the gap fallback reads."""
    monkeypatch.setenv("REALTIME_V2_API_CHART_GAP_FALLBACK", gap_mode)
    snapshots = list(ticker_snapshots())
    payload = deepcopy(snapshots[0].payload)
    payload["chart_refs"].pop("5m")
    payload["chart_market_times"].pop("5m")
    payload["missing_producers"]["raw_history"] = "NATIVE_5M_HISTORY_INCOMPLETE"
    snapshots[0] = _reworked(snapshots[0], payload=payload, generation_step=0)
    expected = _per_member(_reader(_store(snapshots)), MEMBERS, "chart", read_mode="retained", interval="5m",
                           period="1d")
    report = {}
    answer = _compact(_reader(_store(snapshots)), MEMBERS, "chart", report, read_mode="retained", interval="5m",
                      period="1d")
    assert _same(answer, expected) and report["payload_members"] == 0
    if gap_mode == "ON":
        assert MEMBERS[0] in answer[0]
    else:
        assert answer[1][MEMBERS[0]] == "TickerPublicationUnavailable"


def test_members_the_snapshot_does_not_describe_are_read_from_their_payloads():
    snapshots = list(ticker_snapshots())
    quote = dict(snapshots[1].payload["quote"], price=snapshots[1].payload["quote"]["price"] + 1)
    later = _reworked(snapshots[1], payload=dict(snapshots[1].payload, quote=quote))
    store = _store(snapshots, quotes_from=snapshots[2:])  # built without members 0 and 1
    store.publish(later)  # member 1's release entry moves on to a later workspace
    expected_store = _store(snapshots)
    expected_store.publish(later)
    for contract, params in CONTRACTS:
        report = {}
        answer = _compact(_reader(store), MEMBERS, contract, report, read_mode="retained", **params)
        assert _same(answer, _per_member(_reader(expected_store), MEMBERS, contract, read_mode="retained", **params))
        assert (report["compact_members"], report["payload_members"]) == (len(MEMBERS) - 2, 2)
    assert answer is not None


def test_a_chart_member_without_a_5m_chart_row_is_read_from_its_payload():
    snapshots = list(ticker_snapshots())
    broken = dict(snapshots[0].source_manifest,
                  bar_lineage=dict(snapshots[0].source_manifest["bar_lineage"], sha256="0" * 64))
    quotes = produce_realtime_ticker_quotes_snapshot(
        ticker_fixture(), (replace(snapshots[0], source_manifest=broken), *snapshots[1:]), _summary())
    assert quotes.payload["members"][0]["chart_5m"] is None
    store = _store(snapshots, quotes=False)
    store.publish(quotes)
    report = {}
    answer = _compact(_reader(store), MEMBERS, "chart", report, read_mode="retained", interval="5m", period="1d")
    assert _same(answer, _per_member(_reader(_store()), MEMBERS, "chart", read_mode="retained", interval="5m",
                                     period="1d"))
    assert report["payload_members"] == 1


def test_a_release_without_a_usable_snapshot_returns_none_with_its_reason():
    report = {}
    assert _compact(_reader(_store(quotes=False)), MEMBERS, "quote", report, read_mode="retained") is None
    assert report["reason"] == "NO_SNAPSHOT"
    store = _store()
    quotes_id = next(key for key, row in store.snapshots.items() if row["snapshot_type"] == TICKER_QUOTES_VERSION)
    store.snapshots[quotes_id]["payload"]["members"][0]["payload"]["quote"]["price"] = 1.0  # body no longer its hash
    reader = _reader(store)
    for _ in range(2):  # the verdict is cached by the content-addressed id: read once
        report = {}
        assert _compact(reader, MEMBERS, "quote", report, read_mode="retained") is None
        assert report["reason"] == "SNAPSHOT_MISMATCH"
    assert store.quotes_reads == 1
    for covered, kwargs in ((False, dict(read_mode="session_close")), (False, dict(read_mode="retained", interval="1d")),
                            (False, dict(read_mode="current", report_limit=3))):
        report = {}
        contract = "chart" if "interval" in kwargs else "quote"
        assert _compact(_reader(_store()), MEMBERS, contract, report, **kwargs) is None
        assert report["reason"] == "NOT_COVERED"
    report = {}
    assert _reader(_store()).read_batch_compact(MEMBERS, "quote", available_by=OBSERVED_AT, cohort_id=None,
                                                read_mode="retained", report=report) is None
    assert report["reason"] == "NOT_COVERED"


def test_a_snapshot_generated_after_the_read_cutoff_is_not_served():
    store = _store()
    from datetime import timedelta

    report = {}
    answer = _reader(store).read_batch_compact(MEMBERS, "quote", available_by=OBSERVED_AT - timedelta(minutes=1),
                                               cohort_id=COHORT_ID, read_mode="retained", report=report)
    assert answer is None and report["reason"] == "SNAPSHOT_AFTER_CUTOFF"


# ---- the batch routes


def _app(store):
    reader = _reader(store)
    return create_realtime_portal_app(RealtimePortalRepositories(None, None, None, ticker_workspace=reader),
                                      clock=lambda: OBSERVED_AT), reader


def _get(store, path, read_mode="retained"):
    app, _ = _app(store)
    with TestClient(app, raise_server_exceptions=False) as client:
        return client.get(path, params=dict(cohort_id=str(COHORT_ID), read_mode=read_mode))


@pytest.mark.parametrize("path", ["/api/stocks/quotes", "/api/stocks/session-bars"])
@pytest.mark.parametrize("read_mode", ["retained", "current", "session_close"])
def test_routes_answer_from_the_snapshot_as_the_set_based_read_does(monkeypatch, caplog, path, read_mode):
    """r205: the snapshot read answers (the body names it in `read_model`) and equals the set-based answer of the same
    release without the snapshot; the retired keys (OFF, RECORD or an invalid value) are ignored, no RECORD line."""
    for key in (MODEL, SET_READS):
        monkeypatch.delenv(key, raising=False)
    without = _get(_store(quotes=False), path, read_mode)
    # this store holds no session-close views: that read mode answers 503 whatever path reads it
    assert without.status_code == (503 if read_mode == "session_close" else 200)
    bodies = {}
    for retired in (None, "OFF", "RECORD", "yes"):
        for key in (MODEL, SET_READS):
            if retired is None:
                monkeypatch.delenv(key, raising=False)
            else:
                monkeypatch.setenv(key, retired)
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            response = _get(_store(), path, read_mode)
        assert not [record for record in caplog.records if "_RECORD " in record.getMessage()]
        bodies[retired] = (response.status_code, response.content)
    assert bodies[None] == bodies["OFF"] == bodies["RECORD"] == bodies["yes"]
    if read_mode == "session_close":  # not covered by the snapshot read: answered as before
        assert bodies[None] == (without.status_code, without.content)
        return
    on = json.loads(bodies[None][1])
    label = on.pop("read_model", None)
    assert on == without.json() and "read_model" not in without.json()
    assert label == dict(source=TICKER_QUOTES_VERSION, snapshot_id=label["snapshot_id"],
                         compact_members=len(MEMBERS), payload_members=0)


def test_without_a_snapshot_the_set_based_read_answers_and_says_why_once(monkeypatch, caplog):
    monkeypatch.delenv(MODEL, raising=False)
    # the note is once per process, release and reason: earlier route tests read this release without a snapshot
    monkeypatch.setitem(batch_reads._READ_MODEL_NOTES, "cache", None)
    app, _ = _app(_store(quotes=False))
    with TestClient(app, raise_server_exceptions=False) as client:
        with caplog.at_level(logging.WARNING):
            first = client.get("/api/stocks/quotes", params=dict(cohort_id=str(COHORT_ID)))
            second = client.get("/api/stocks/quotes", params=dict(cohort_id=str(COHORT_ID)))
    assert first.status_code == 200 and first.json() == second.json() and "read_model" not in first.json()
    notes = [record.getMessage() for record in caplog.records
             if record.getMessage().startswith("API_BATCH_READ_MODEL_FALLBACK") and "NO_SNAPSHOT" in record.getMessage()]
    assert len(notes) == 1


def test_a_failing_snapshot_read_falls_back_and_a_full_read_slot_is_the_503(monkeypatch):
    from realtime.portal_api import PortalReadCapacityTimeout

    monkeypatch.delenv(MODEL, raising=False)
    params = dict(cohort_id=str(COHORT_ID))
    expected = _get(_store(quotes=False), "/api/stocks/quotes")
    assert expected.status_code == 200
    app, reader = _app(_store())
    calls = []

    def broken(*args, **kwargs):
        calls.append(1)
        raise RuntimeError("snapshot read broke")

    monkeypatch.setattr(reader, "read_batch_compact", broken)
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/api/stocks/quotes", params=params).content == expected.content
        monkeypatch.setenv(MODEL, "OFF")  # r205: ignored, the snapshot read is still tried (and fails)
        assert client.get("/api/stocks/quotes", params=params).content == expected.content
        assert len(calls) == 2

        def full(*args, **kwargs):
            raise PortalReadCapacityTimeout("no read slot")

        monkeypatch.setattr(reader, "read_batch_compact", full)
        assert client.get("/api/stocks/quotes", params=params).status_code == 503


def test_the_snapshot_payload_hash_is_its_body_hash():
    quotes = _quotes()
    assert quotes.payload_sha256 == canonical_sha256(quotes.payload)
