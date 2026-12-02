"""r203 (Dec 1 2026): the Ticker Workspace page split (`realtime/ticker_page_split.py`, REALTIME_V2_TICKER_PAGE_SPLIT).

Sections:
1. OFF is r202, byte for byte: every writer and reader of the OFF-parity scenario (`r203_off_parity.py`) against the
   golden recorded on the r202 tree, with the switch unset and OFF; the split module is never asked to split.
2. The switch: values, and an invalid value refuses before any write / at API start.
3. Split and compose: byte-identical pages, the ids, the overlay, the slow part's stability across cutoffs.
4. Writer: DUAL and ON publication, the release (`representation: SPLIT`), refusals, carry-forward, mode switches.
5. The compute stage writes new slow parts once; rehydration writes nothing; the r202 warm-up never splits or writes.
6. Reader: composed pages answer every route byte-for-byte as the full pages do (OFF API reading an ON release, DUAL
   shadow, ON with full entries, missing / mismatching parts).
7. No SQL reads workspace pages by type outside the readers that know the split; the scripts follow the split.
"""
from __future__ import annotations

import ast
import json
import logging
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.ticker_page_split as split_module
import realtime.ticker_repository as ticker_repository
from realtime.contracts import canonical_json, canonical_sha256
from realtime.database_access import RealtimeDatabaseRole
from realtime.portal_projection import build_portal_snapshot
from realtime.portal_projection_repository import (
    HOT_MANIFEST_LIMIT_BYTES, RELEASE_CLASS_SESSION_CLOSE, PortalReleaseReceipt, publish_portal_release_cursor,
)
from realtime.ticker_page_split import (
    FAST_PAYLOAD_PATHS, KNOWN_SLOW_PARTS, PAGE_SPLIT_VERSION, TICKER_PAGE_FAST_VERSION, TICKER_PAGE_SLOW_VERSION,
    TICKER_PAGE_SPLIT_SWITCH, WORKSPACE_SNAPSHOT_TYPE, PageSplitError, RealtimeSplitPagePublication, compose_page,
    fast_snapshot_id, jsonb_order, page_snapshot_id, split_cycle_pages, split_workspace_snapshot,
    ticker_page_split_mode,
)
from realtime.ticker_projection import TICKER_WORKSPACE_VERSION, project_realtime_ticker_workspace
from realtime.ticker_repository import (
    RealtimeTickerWorkspaceRepository, TickerCycle, TickerPublicationUnavailable, persist_realtime_ticker_cycle_cursor,
)
from realtime.worker_database import RealtimeProcessDatabase
from tests.realtime import r203_off_parity
from tests.realtime.portal_v2_support import release_rows
from tests.realtime.test_portal_projection_repository import _recording_cursor
from tests.realtime.test_ticker_quotes_snapshot_dec1 import QuotesStore, _cycle, _quotes, _summary
from tests.realtime.test_ticker_vertical_slice import (
    COHORT_ID, OBSERVED_AT, ticker_fixture, ticker_projection, ticker_snapshots,
)

SWITCH = TICKER_PAGE_SPLIT_SWITCH
BACKEND = Path(__file__).resolve().parents[2]
MEMBERS = tuple(sorted(snapshot.snapshot_key for snapshot in ticker_snapshots()))
# r204 (Dec 2): the OFF reference is now r204-base (= live r203a). The r203a line changed ticker_projection.py, whose source
# hash is part of every page manifest, so the r202 golden no longer applies; r204_off_parity_base.json was produced with this
# harness from the r204-base worktree (r203 + the repaired vertical-slice test + the r203a line), and r204-merged with every
# r204 switch unset produced the identical file.
GOLDEN = Path(__file__).with_name("r204_off_parity_base.json")
CLOCK = dict(available_by=OBSERVED_AT, cohort_id=COHORT_ID)


@pytest.fixture(autouse=True)
def _switch_unset(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    KNOWN_SLOW_PARTS.clear()
    yield
    KNOWN_SLOW_PARTS.clear()


def _parts():
    return split_cycle_pages(ticker_snapshots())


def _refuse(*_args, **_kwargs):
    raise AssertionError("the page split must not run with the switch OFF")


# ---- 1. OFF is r202, byte for byte ---------------------------------------------------------------------------------

@pytest.mark.parametrize("raw", [None, "OFF", " off ", ""], ids=["unset", "OFF", "off-spaced", "blank"])
def test_off_writers_and_readers_are_byte_identical_to_r202(monkeypatch, raw):
    """The OFF-parity scenario on this tree equals the golden recorded on the r202 tree (r202-merged worktree, same
    file): for both switch profiles, every writer's statements, parameters and return values, the release manifests,
    the compute / rehydration transactions and every reader's answers and statements. The split module's writer
    functions refuse to run, so OFF cannot reach them."""
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    profiles = {name: (dict(profile) if raw is None else dict(profile, **{SWITCH: raw}))
                for name, profile in r203_off_parity.PROFILES.items()}
    monkeypatch.setattr(r203_off_parity, "PROFILES", profiles)
    for name in ("split_cycle_pages", "split_workspace_snapshot", "persist_slow_parts", "stored_snapshot_ids_cursor"):
        monkeypatch.setattr(split_module, name, _refuse)
    result = r203_off_parity.run()
    assert set(result) == set(golden)
    for profile in golden:
        assert len(result[profile]) == len(golden[profile]) > 300
        differing = sorted(key for key in golden[profile] if result[profile].get(key) != golden[profile][key])
        assert differing == [], (profile, differing[:20])


def test_the_golden_covers_every_writer_and_reader():
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    for profile in ("unset", "live"):
        keys = set(golden[profile])
        for name in ("persist.calls", "persist.release", "persist_close.calls", "persist_close.close_release",
                     "compute.log", "compute.result", "rehydrate.log", "workspace_publication.current",
                     "materialization_status"):
            assert any(key.endswith(name) for key in keys), name
        assert sum(key.endswith(".pinned") for key in keys) == len(MEMBERS) * 12
        assert any(key.startswith("read.batch.") for key in keys) and any(key.startswith("read.compact.") for key in keys)


def test_off_release_entries_have_no_representation_key(monkeypatch):
    cycle, store = _cycle(), QuotesStore()
    published, _ = persist_realtime_ticker_cycle_cursor(store, cycle)
    receipt = PortalReleaseReceipt(UUID(int=5), COHORT_ID, cycle.inputs.provider_tier, cycle.inputs.cutoff, "9" * 64)
    cursor, calls = _recording_cursor(published)
    release = publish_portal_release_cursor(cursor, receipt, published)
    assert all("representation" not in entry for entry in release.manifest["snapshots"])
    catalog = [parameters for statement, parameters in calls if "FROM rt.snapshot_catalog" in statement]
    assert catalog == [([str(row.snapshot_id) for row in published],)]


# ---- 2. the switch -------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,mode", [(None, "OFF"), ("", "OFF"), ("  ", "OFF"), ("off", "OFF"), ("OFF", "OFF"),
                                      ("dual", "DUAL"), (" DUAL ", "DUAL"), ("ON", "ON"), ("on", "ON")])
def test_switch_values(raw, mode):
    assert ticker_page_split_mode({} if raw is None else {SWITCH: raw}) == mode


@pytest.mark.parametrize("raw", ["RECORD", "yes", "1", "TRUE", "ON,DUAL"])
def test_an_invalid_switch_refuses_before_any_write_and_at_api_start(monkeypatch, raw):
    with pytest.raises(ValueError, match=SWITCH):
        ticker_page_split_mode({SWITCH: raw})
    monkeypatch.setenv(SWITCH, raw)
    store = QuotesStore()
    with pytest.raises(ValueError, match=SWITCH):
        persist_realtime_ticker_cycle_cursor(store, _cycle())
    assert store.snapshots == {}
    log, database = _database(RealtimeDatabaseRole.COMPUTE)
    with pytest.raises(ValueError, match=SWITCH):
        ticker_repository.compute_realtime_ticker_cycle(database, cohort_id=COHORT_ID)
    assert log == []  # nothing loaded, nothing written
    with pytest.raises(ValueError, match=SWITCH):
        RealtimeTickerWorkspaceRepository(QuotesStore().cursor)


# ---- 3. split and compose ------------------------------------------------------------------------------------------

def test_split_and_compose_rebuild_every_page_byte_for_byte():
    for page in ticker_snapshots():
        part = split_workspace_snapshot(page)
        assert part.fast.snapshot_id == fast_snapshot_id(page.snapshot_id)
        assert part.fast.snapshot_type == TICKER_PAGE_FAST_VERSION and part.slow.snapshot_type == TICKER_PAGE_SLOW_VERSION
        assert part.fast.source_manifest == page.source_manifest
        assert part.fast.source_manifest_sha256 == page.source_manifest_sha256
        assert part.slow.snapshot_id == build_portal_snapshot(
            cohort_id=page.cohort_id, provider_tier=page.provider_tier, snapshot_type=TICKER_PAGE_SLOW_VERSION,
            snapshot_key=page.snapshot_key, source_generation=page.source_generation,
            source_manifest=part.slow.source_manifest, payload=part.slow.payload,
            generated_at=page.generated_at).snapshot_id
        header = part.fast.payload["split"]
        assert header == dict(version=PAGE_SPLIT_VERSION, page_snapshot_id=str(page.snapshot_id),
                              page_payload_sha256=page.payload_sha256, slow_snapshot_id=str(part.slow.snapshot_id),
                              slow_payload_sha256=part.slow.payload_sha256,
                              slow_manifest_sha256=part.slow.source_manifest_sha256)
        # as Postgres returns the stored bodies: jsonb key order
        stored = {name: jsonb_order(json.loads(canonical_json(value)))
                  for name, value in (("page", page.payload), ("slow", part.slow.payload), ("fast", part.fast.payload))}
        composed = compose_page(stored["slow"], stored["fast"])
        assert json.dumps(composed) == json.dumps(stored["page"])
        assert canonical_sha256(composed) == page.payload_sha256
        assert page_snapshot_id(page.cohort_id, page.snapshot_key, part.fast.source_manifest_sha256,
                                canonical_sha256(composed)) == page.snapshot_id


def test_the_fast_part_holds_the_fast_leaves_at_their_page_paths_and_the_slow_part_none_of_them():
    page = ticker_snapshots()[0]
    part = split_workspace_snapshot(page)
    fast, slow = part.fast.payload, part.slow.payload
    for name in ("quote", "chart_refs", "chart_market_times", "missing_producers"):
        assert fast[name] == page.payload[name] and name not in slow
    assert fast["multi"]["as_of"] == page.payload["multi"]["as_of"] and "as_of" not in slow["multi"]
    assert all("computed_at" not in setup for setup in slow["multi"]["setups"].values())
    assert set(fast["multi"]["setups"]) == set(page.payload["multi"]["setups"])
    assert "available_at" not in slow["context"]["cohort"] and fast["context"]["rows"][0]["frames"]
    assert slow["version"] == TICKER_WORKSPACE_VERSION == WORKSPACE_SNAPSHOT_TYPE
    assert part.slow.source_manifest["version"] == TICKER_PAGE_SLOW_VERSION
    assert part.slow.source_manifest["ticker"] == page.snapshot_key
    assert len(canonical_json(part.slow.source_manifest)) < HOT_MANIFEST_LIMIT_BYTES
    assert len(canonical_json(fast)) < len(canonical_json(page.payload)) / 5
    assert split_module.FAST_PATHS_SHA256 == canonical_sha256([list(path) for path in FAST_PAYLOAD_PATHS])


def test_the_slow_part_stays_the_same_while_only_the_clock_moves():
    """DESIGN.md risk 3: a cutoff-stamped field outside the catalogue would make every slow part new every window."""
    inputs = ticker_fixture()
    first = split_cycle_pages(project_realtime_ticker_workspace(inputs).snapshots)
    later = split_cycle_pages(project_realtime_ticker_workspace(
        replace(inputs, cutoff=inputs.cutoff + timedelta(minutes=5))).snapshots)
    assert len(first.parts) == len(later.parts) == len(MEMBERS) and not first.failed and not later.failed
    assert [part.slow.snapshot_id for part in first.parts] == [part.slow.snapshot_id for part in later.parts]
    assert all(a.page.snapshot_id != b.page.snapshot_id for a, b in zip(first.parts, later.parts))


def test_a_page_that_cannot_be_split_publishes_in_full_and_is_reported(caplog):
    page = ticker_snapshots()[0]
    odd = build_portal_snapshot(
        cohort_id=page.cohort_id, provider_tier=page.provider_tier, snapshot_type=page.snapshot_type,
        snapshot_key=page.snapshot_key, source_generation=page.source_generation,
        source_manifest=page.source_manifest, payload=dict(page.payload, split={"a": 1}),
        generated_at=page.generated_at)
    with pytest.raises(PageSplitError):
        split_workspace_snapshot(odd)
    # a fast path whose parent is not an object is simply not there: that subtree stays slow and the page splits
    leaf = build_portal_snapshot(
        cohort_id=page.cohort_id, provider_tier=page.provider_tier, snapshot_type=page.snapshot_type,
        snapshot_key=page.snapshot_key, source_generation=page.source_generation,
        source_manifest=page.source_manifest, payload=dict(page.payload, calendar="leaf"),
        generated_at=page.generated_at)
    assert split_workspace_snapshot(leaf).slow.payload["calendar"] == "leaf"
    with caplog.at_level(logging.WARNING):
        split = split_cycle_pages((odd, *ticker_snapshots()[1:]))
    assert [ticker for ticker, _reason in split.failed] == [page.snapshot_key]
    assert len(split.parts) == len(MEMBERS) - 1
    assert any("PAGE_SPLIT_FALLBACK" in record.getMessage() for record in caplog.records)


def test_the_compose_refuses_a_leaf_on_both_sides():
    with pytest.raises(PageSplitError):
        compose_page({"quote": 1}, {"quote": 2})
    with pytest.raises(PageSplitError):
        compose_page({"rows": [{}]}, {"rows": [{"a": 1}, {"b": 2}]})


# ---- 4. writer -----------------------------------------------------------------------------------------------------

def _receipt(cycle):
    return PortalReleaseReceipt(UUID(int=5), COHORT_ID, cycle.inputs.provider_tier, cycle.inputs.cutoff, "9" * 64)


def _types(store):
    counts = {}
    for row in store.snapshots.values():
        counts[row["snapshot_type"]] = counts.get(row["snapshot_type"], 0) + 1
    return counts


def _release(cycle, published, stored_rows, previous=None):
    cursor, calls = _recording_cursor(stored_rows, previous=previous)
    return publish_portal_release_cursor(cursor, _receipt(cycle), published), calls


def test_dual_writes_the_full_pages_and_every_part_and_publishes_todays_release(monkeypatch):
    off_cycle, off_store = _cycle(), QuotesStore()
    off_published, off_kept = persist_realtime_ticker_cycle_cursor(off_store, off_cycle)
    monkeypatch.setenv(SWITCH, "DUAL")
    cycle, store = _cycle(), SplitStore()
    published, kept = persist_realtime_ticker_cycle_cursor(store, cycle)
    assert published == off_published and kept == off_kept
    types = _types(store)
    assert types[TICKER_WORKSPACE_VERSION] == types[TICKER_PAGE_FAST_VERSION] == len(MEMBERS)
    assert types[TICKER_PAGE_SLOW_VERSION] == len(MEMBERS)  # no compute stage ran: the publication wrote them
    release, _ = _release(cycle, published, published)
    off_release, _ = _release(off_cycle, off_published, off_published)
    assert release.manifest == off_release.manifest


def test_on_names_each_page_by_its_parts_and_writes_no_full_page(monkeypatch):
    monkeypatch.setenv(SWITCH, "ON")
    cycle, store = _cycle(), SplitStore()
    cycle = replace(cycle, page_parts=_parts())
    published, kept = persist_realtime_ticker_cycle_cursor(store, cycle)
    assert kept == ()
    types = _types(store)
    assert TICKER_WORKSPACE_VERSION not in types
    assert types[TICKER_PAGE_FAST_VERSION] == types[TICKER_PAGE_SLOW_VERSION] == len(MEMBERS)
    pages = [row for row in published if isinstance(row, RealtimeSplitPagePublication)]
    assert [row.snapshot_id for row in pages] == [snapshot.snapshot_id for snapshot in cycle.projection.snapshots]
    assert published[len(pages):] == (cycle.summary, cycle.pattern_publication)
    stored = [part.fast for part in cycle.page_parts.parts] + [part.slow for part in cycle.page_parts.parts] + [
        cycle.summary, cycle.pattern_publication]
    release, calls = _release(cycle, published, stored)
    entries = {(entry["snapshot_type"], entry["snapshot_key"]): entry for entry in release.manifest["snapshots"]}
    for snapshot in cycle.projection.snapshots:
        entry = entries[(TICKER_WORKSPACE_VERSION, snapshot.snapshot_key)]
        assert entry == dict(snapshot_id=str(snapshot.snapshot_id), snapshot_class="EPHEMERAL_PORTAL",
                             snapshot_type=TICKER_WORKSPACE_VERSION, snapshot_key=snapshot.snapshot_key,
                             source_generation=snapshot.source_generation,
                             generated_at=snapshot.generated_at.astimezone(timezone.utc).isoformat(),
                             representation="SPLIT")
    assert "representation" not in entries[(cycle.summary.snapshot_type, "PLATFORM")]
    looked_up = next(parameters[0] for statement, parameters in calls if "FROM rt.snapshot_catalog" in statement)
    assert str(cycle.page_parts.parts[0].fast.snapshot_id) in looked_up
    assert str(cycle.projection.snapshots[0].snapshot_id) not in looked_up


def test_on_writes_only_the_slow_parts_the_catalog_lacks_and_a_failed_split_publishes_in_full(monkeypatch):
    monkeypatch.setenv(SWITCH, "ON")
    parts = _parts()
    store = SplitStore()
    for part in parts.parts[:4]:
        store.publish(part.slow)
    before = len([sql for sql in store.statements if sql.startswith("INSERT INTO rt.snapshot_catalog")])
    failed = replace(parts, parts=parts.parts[1:], failed=((parts.parts[0].page.snapshot_key, "x"),))
    cycle = replace(_cycle(), page_parts=failed)
    published, _ = persist_realtime_ticker_cycle_cursor(store, cycle)
    inserts = [sql for sql in store.statements if sql.startswith("INSERT INTO rt.snapshot_catalog")][before:]
    # 3 missing slow parts (the first ticker's is not split now, 4 were stored), 8 fast parts, 1 full page, 2 others
    assert len(inserts) == (len(MEMBERS) - 4) + (len(MEMBERS) - 1) + 1 + 2
    assert published[0] is cycle.projection.snapshots[0]
    assert all(isinstance(row, RealtimeSplitPagePublication) for row in published[1:len(MEMBERS)])


def test_on_at_the_session_close_keeps_only_the_summary_and_pattern_watch(monkeypatch):
    off_cycle = _cycle()
    _, off_kept = persist_realtime_ticker_cycle_cursor(QuotesStore(), off_cycle, session_close=True)
    monkeypatch.setenv(SWITCH, "ON")
    cycle = _cycle()
    published, kept = persist_realtime_ticker_cycle_cursor(SplitStore(), cycle, session_close=True)
    assert [row.snapshot_id for row in kept] == [row.snapshot_id for row in off_kept]
    cursor, _ = _recording_cursor(kept, classes={row.snapshot_key: "SESSION_CLOSE" for row in kept})
    close = publish_portal_release_cursor(cursor, _receipt(cycle), kept, release_class=RELEASE_CLASS_SESSION_CLOSE,
                                          session_date=cycle.inputs.session)
    assert {entry["snapshot_type"] for entry in close.manifest["snapshots"]} == {
        cycle.summary.snapshot_type, cycle.pattern_publication.snapshot_type}
    split = next(row for row in published if isinstance(row, RealtimeSplitPagePublication))
    cursor, _ = _recording_cursor((split.fast, split.slow), classes={})
    with pytest.raises(ValueError, match="not persisted as published"):
        publish_portal_release_cursor(cursor, _receipt(cycle), (split,), release_class=RELEASE_CLASS_SESSION_CLOSE,
                                      session_date=cycle.inputs.session)


@pytest.mark.parametrize("damage", ["no_fast", "no_slow", "fast_digest", "slow_digest", "manifest", "kept_class"])
def test_the_release_refuses_a_split_page_whose_parts_are_not_stored_as_named(damage):
    part = _parts().parts[0]
    publication = RealtimeSplitPagePublication.of(part)
    rows = {"fast": part.fast, "slow": part.slow}
    classes = {}
    if damage == "no_fast":
        rows.pop("fast")
    elif damage == "no_slow":
        rows.pop("slow")
    elif damage == "fast_digest":
        rows["fast"] = replace(part.fast, payload_sha256="0" * 64)
    elif damage == "slow_digest":
        rows["slow"] = replace(part.slow, payload_sha256="0" * 64)
    elif damage == "manifest":
        rows["fast"] = replace(part.fast, source_manifest_sha256="0" * 64)
    cursor, _ = _recording_cursor(tuple(rows.values()), classes=classes)
    if damage == "kept_class":
        cursor.fetchall.return_value = [(row.snapshot_id, "SESSION_CLOSE", row.source_manifest_sha256,
                                         row.payload_sha256, row.generated_at) for row in rows.values()]
    with pytest.raises(ValueError, match="not persisted as published"):
        publish_portal_release_cursor(cursor, _receipt(_cycle()), (publication,))


def test_split_entries_are_carried_forward_and_a_mode_switch_replaces_them_by_page_id():
    cycle = _cycle()
    parts = _parts()
    publications = tuple(RealtimeSplitPagePublication.of(part) for part in parts.parts)
    stored = [part.fast for part in parts.parts] + [part.slow for part in parts.parts]
    release, _ = _release(cycle, publications, stored)
    previous = (str(release.release_id), release.session_date, cycle.inputs.cutoff, release.publication_generation,
                str(UUID(int=8)), None, release.manifest)
    # another lane (Stock Alerts) publishes: the split entries are carried unchanged
    other = build_portal_snapshot(
        cohort_id=COHORT_ID, provider_tier=cycle.inputs.provider_tier, snapshot_type="STOCK_ALERTS_V1",
        snapshot_key="PLATFORM", source_generation=cycle.inputs.source_generation, source_manifest={"v": 1},
        payload={"alerts": []}, generated_at=cycle.inputs.cutoff)
    later, _ = _release(cycle, (other,), (other,), previous=previous)
    split_entries = [entry for entry in release.manifest["snapshots"] if entry.get("representation") == "SPLIT"]
    assert len(split_entries) == len(MEMBERS)
    assert all(entry in later.manifest["snapshots"] for entry in split_entries)
    # the same window republished with the switch back at DUAL / OFF: the full entries replace them (same page ids)
    full, _ = _release(cycle, cycle.projection.snapshots, cycle.projection.snapshots, previous=previous)
    workspaces = [entry for entry in full.manifest["snapshots"] if entry["snapshot_type"] == TICKER_WORKSPACE_VERSION]
    assert len(workspaces) == len(MEMBERS) and all("representation" not in entry for entry in workspaces)
    assert sorted(entry["snapshot_id"] for entry in workspaces) == sorted(entry["snapshot_id"] for entry in split_entries)


# ---- 5. compute stage, rehydration, warm-up ------------------------------------------------------------------------

class _Cursor:
    def __init__(self, log, stored):
        self.log, self.stored, self.result = log, stored, []

    def execute(self, sql, params=()):
        self.log.append(["SQL", sql.split(" (")[0][:60]])
        if sql.startswith("SELECT snapshot_id FROM rt.snapshot_catalog"):
            self.result = [{"snapshot_id": value} for value in params[0] if value in self.stored]
        elif sql.startswith("INSERT INTO rt.snapshot_catalog"):
            self.stored.add(params[0])
            self.result = []
        elif sql.startswith("SELECT snapshot_id, cohort_id, provider_tier, snapshot_class"):
            written = self.pending  # the INSERT's parameters, in the catalog read-back's column order
            self.result = [(*written[:6], written[7], written[8], written[9], written[10], written[6])]
        else:
            self.result = []
        self.pending = list(params) if sql.startswith("INSERT INTO rt.snapshot_catalog") else getattr(self, "pending", [])

    def fetchone(self):
        return self.result[0] if self.result else None

    def fetchall(self):
        return self.result


def _database(role, stored=None):
    log = []
    stored = set() if stored is None else stored

    class Database(RealtimeProcessDatabase):
        def __init__(self):
            self._process_plan = SimpleNamespace(role=role)
            self._connection_provider = None

        @contextmanager
        def transaction(self, *, read_only=None, dict_cursor=False, isolation_level=None):
            log.append(["BEGIN", read_only])
            yield _Cursor(log, stored)
            log.append(["COMMIT"])

    return log, Database()


@pytest.fixture
def _halves(monkeypatch):
    inputs, projection, cycle = ticker_fixture(), ticker_projection(), _cycle()
    monkeypatch.setattr(ticker_repository, "_project_ticker_cycle",
                        lambda database, **kwargs: (inputs, projection, cycle.summary, cycle.pattern_publication))
    monkeypatch.setattr(ticker_repository, "shard_pool", lambda: None)
    monkeypatch.setattr(ticker_repository, "persist_realtime_equity_materialization_batch_cursor",
                        lambda cursor, writes: None)
    monkeypatch.setattr(ticker_repository, "persist_screening_generation_cursor", lambda cursor, generation: None)
    monkeypatch.setattr(ticker_repository, "verify_realtime_equity_materializations_persisted_cursor",
                        lambda cursor, writes: None)
    return inputs


@pytest.mark.parametrize("mode", ["DUAL", "ON"])
def test_the_compute_stage_writes_each_new_slow_part_once_before_publication(monkeypatch, _halves, mode, caplog):
    log, database = _database(RealtimeDatabaseRole.COMPUTE)
    off = ticker_repository.compute_realtime_ticker_cycle(database, cohort_id=_halves.cohort_id, cutoff=_halves.cutoff)
    assert off.page_parts is None
    baseline = len([entry for entry in log if entry[0] == "BEGIN" and not entry[1]])  # evidence and screening
    monkeypatch.setenv(SWITCH, mode)
    monkeypatch.setattr(split_module, "SLOW_PART_WRITE_CHUNK", 4)
    stored = set()
    log, database = _database(RealtimeDatabaseRole.COMPUTE, stored)
    with caplog.at_level(logging.WARNING, logger="realtime.ticker_page_split"):
        cycle = ticker_repository.compute_realtime_ticker_cycle(database, cohort_id=_halves.cohort_id,
                                                                cutoff=_halves.cutoff)
    assert isinstance(cycle, TickerCycle) and len(cycle.page_parts.parts) == len(MEMBERS)
    slow_ids = {str(part.slow.snapshot_id) for part in cycle.page_parts.parts}
    assert slow_ids <= stored and len(stored) == len(slow_ids)
    writes = [entry for entry in log if entry[0] == "BEGIN" and not entry[1]]
    assert len(writes) == baseline + 3  # then 9 slow parts in chunks of 4
    line = next(record.getMessage() for record in caplog.records if "stage=compute" in record.getMessage())
    assert f"mode={mode}" in line and f"split={len(MEMBERS)} failed=0" in line and f"slow_new={len(MEMBERS)}" in line
    # the next window of the cohort: known slow parts are neither looked up nor written again
    log.clear()
    again = ticker_repository.compute_realtime_ticker_cycle(database, cohort_id=_halves.cohort_id, cutoff=_halves.cutoff)
    assert len(again.page_parts.parts) == len(MEMBERS)
    assert not any(entry[0] == "SQL" and "snapshot_catalog" in entry[1] for entry in log)
    # a fresh process looks them up once and writes nothing
    KNOWN_SLOW_PARTS.clear()
    log.clear()
    ticker_repository.compute_realtime_ticker_cycle(database, cohort_id=_halves.cohort_id, cutoff=_halves.cutoff)
    lookups = [entry for entry in log if entry[0] == "SQL" and "snapshot_catalog" in entry[1]]
    assert len(lookups) == 1 and lookups[0][1].startswith("SELECT snapshot_id FROM rt.snapshot_catalog")
    assert len([entry for entry in log if entry[0] == "BEGIN" and not entry[1]]) == baseline


def test_a_caller_that_never_publishes_splits_nothing(monkeypatch, _halves):
    monkeypatch.setenv(SWITCH, "ON")
    monkeypatch.setattr(split_module, "split_cycle_pages", _refuse)
    log, database = _database(RealtimeDatabaseRole.COMPUTE)
    cycle = ticker_repository.compute_realtime_ticker_cycle(database, split_pages=False, cohort_id=_halves.cohort_id)
    assert cycle.page_parts is None
    source = (BACKEND / "realtime" / "equity_portal_projection_worker.py").read_text(encoding="utf-8")
    assert "split_pages=False" in source


def test_rehydration_splits_the_same_way_and_writes_nothing(monkeypatch, _halves):
    from realtime.lineage_head import inputs_sha256, reference_set

    monkeypatch.setenv(SWITCH, "ON")
    log, database = _database(RealtimeDatabaseRole.PUBLICATION)
    cycle = ticker_repository.rehydrate_realtime_ticker_cycle(
        database, input_sha256=inputs_sha256(_halves), universe_sha256=reference_set(_halves.members)["sha256"],
        cohort_id=_halves.cohort_id)
    assert [part.slow.snapshot_id for part in cycle.page_parts.parts] == [
        part.slow.snapshot_id for part in _parts().parts]
    assert all(entry[1] for entry in log if entry[0] == "BEGIN")
    # its publication writes the slow parts the catalog lacks, inside the publication transaction
    store = SplitStore()
    persist_realtime_ticker_cycle_cursor(store, replace(_cycle(), page_parts=cycle.page_parts))
    assert _types(store)[TICKER_PAGE_SLOW_VERSION] == len(MEMBERS)


def test_the_first_window_warm_up_never_splits_or_writes_with_the_switch_on(monkeypatch):
    """r202's activation warm-up (equity_first_window_warmup) is read-only: it projects through
    `project_realtime_ticker_workspace`, never through the compute or publication halves, so slow parts are written only
    by the window's own compute stage (or its publication)."""
    from tests.realtime import test_equity_first_window_warmup_dec1 as warm_tests

    monkeypatch.setenv(SWITCH, "ON")
    for name in ("split_cycle_pages", "split_workspace_snapshot", "persist_slow_parts", "stored_snapshot_ids_cursor"):
        monkeypatch.setattr(split_module, name, _refuse)
    monkeypatch.setattr(ticker_repository, "persist_portal_snapshot_cursor", _refuse)
    monkeypatch.setattr(ticker_repository, "compute_realtime_ticker_cycle", _refuse)
    fixture = warm_tests.FIXTURES[next(iter(warm_tests.FIXTURES))]()
    pair, _loads, _generations, database = warm_tests._compute(fixture)
    assert pair.report["workspaces"] == len(fixture.first.members)
    tree = ast.parse((BACKEND / "realtime" / "equity_first_window_warmup.py").read_text(encoding="utf-8"))
    names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)} | {
        alias.name for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) for alias in node.names}
    assert not names & {"compute_realtime_ticker_cycle", "_project_ticker_cycle", "persist_realtime_ticker_cycle_cursor",
                        "persist_portal_snapshot_cursor", "persist_slow_parts", "split_cycle_pages",
                        "publish_realtime_portal_cycle_atomic"}


# ---- 6. reader -----------------------------------------------------------------------------------------------------

class SplitStore(QuotesStore):
    """QuotesStore whose bodies come back in jsonb key order (as Postgres returns them), that can hold pages by their
    parts with SPLIT release entries, and that answers the r203 statements."""

    def __init__(self):
        super().__init__()
        self.split_entries = {}

    def portal_execute(self, sql, params):
        handled = super().portal_execute(sql, params)
        if handled and sql.startswith(("INSERT INTO rt.portal_snapshot_hot", "INSERT INTO rt.portal_snapshot_kept")):
            row = self.snapshots[params[0]]
            row["source_manifest"], row["payload"] = jsonb_order(row["source_manifest"]), jsonb_order(row["payload"])
        return handled

    def publish_split(self, part, *, entry=True):
        for snapshot in (part.slow, part.fast):
            ticker_repository.persist_portal_snapshot_cursor(self, snapshot)
        if entry:
            page = part.page
            self.split_entries[(str(page.cohort_id), page.snapshot_key)] = dict(
                snapshot_id=str(page.snapshot_id), snapshot_class="EPHEMERAL_PORTAL",
                snapshot_type=TICKER_WORKSPACE_VERSION, snapshot_key=page.snapshot_key,
                source_generation=page.source_generation,
                generated_at=page.generated_at.astimezone(timezone.utc).isoformat(), representation="SPLIT")

    def _synthesized_release(self, cohort_id):
        from uuid import NAMESPACE_URL, uuid5

        entries = {}
        for (cohort, kind, key), identity in sorted(self.current.items()):
            row = self.snapshots.get(identity)
            if cohort == cohort_id and row is not None:
                entries[(kind, key)] = dict(
                    snapshot_id=identity, snapshot_class=row["snapshot_class"], snapshot_type=row["snapshot_type"],
                    snapshot_key=row["snapshot_key"], source_generation=row["source_generation"],
                    generated_at=row["generated_at"].astimezone(timezone.utc).isoformat())
        for (cohort, key), entry in self.split_entries.items():
            if cohort == cohort_id:
                entries[(TICKER_WORKSPACE_VERSION, key)] = dict(entry)
        if not entries:
            return None
        cutoff = max(datetime.fromisoformat(entry["generated_at"]) for entry in entries.values())
        draft = release_rows(None, cohort_id, list(entries.values()), cutoff=cutoff, session_date=cutoff.date())[1]
        release_id = str(uuid5(NAMESPACE_URL, "fake-release:" + draft["manifest_sha256"]))
        pointer, release = release_rows(release_id, cohort_id, list(entries.values()), cutoff=cutoff,
                                        session_date=cutoff.date())
        self._releases[release_id] = release
        return pointer

    def _rows(self, ids, *, cohort, kind, cutoff=None):
        rows = []
        for value in ids:
            row = self.snapshots.get(str(value))
            if (row is not None and str(row["cohort_id"]) == str(cohort) and row["snapshot_type"] == kind
                    and (cutoff is None or row["generated_at"] <= cutoff) and row.get("payload") is not None):
                rows.append(dict(row))
        return rows

    def execute(self, sql, params=()):
        if sql.startswith(ticker_repository._SPLIT_IDENTITY_COLUMNS):
            self.statements.append(sql)
            self.execute(sql.replace(ticker_repository._SPLIT_IDENTITY_COLUMNS, ticker_repository._IDENTITY_COLUMNS, 1),
                         params)
            rows = []
            for row in self.result:
                header = self.snapshots[str(row["snapshot_id"])]["payload"]["split"]
                rows.append(dict(row, snapshot_id=header["page_snapshot_id"],
                                 payload_sha256=header["page_payload_sha256"]))
            self.result = rows
            return
        if sql == ticker_repository._SLOW_PART_SQL:
            ids, cohort, kind, cutoff = params
            self.statements.append(sql)
            self.result = self._rows(ids, cohort=cohort, kind=kind, cutoff=cutoff)
            return
        if sql == ticker_repository._FAST_PARTS_SQL:
            cohort, kind, ids, cutoff = params
            self.statements.append(sql)
            self.result = self._rows(ids, cohort=cohort, kind=kind, cutoff=cutoff)
            return
        if sql.startswith("SELECT snapshot.snapshot_key AS ticker, snapshot.snapshot_id, snapshot.manifest_sha256"):
            cohort, kind, ids, cutoff = params
            self.statements.append(sql)
            self.result = sorted((dict(ticker=row["snapshot_key"], snapshot_id=row["snapshot_id"],
                                       manifest_sha256=row["source_manifest_sha256"])
                                  for row in self._rows(ids, cohort=cohort, kind=kind, cutoff=cutoff)),
                                 key=lambda row: row["ticker"])
            return
        if sql.startswith("SELECT snapshot.snapshot_key AS ticker, snapshot.source_manifest->'reference'"):
            cohort, kind, ids = params
            self.statements.append(sql)
            self.result = [dict(ticker=row["snapshot_key"], reference=row["source_manifest"]["reference"])
                           for row in self._rows(ids, cohort=cohort, kind=kind)]
            return
        if sql.startswith("SELECT snapshot_id FROM rt.snapshot_catalog WHERE snapshot_id=ANY"):
            self.statements.append(sql)
            self.result = [dict(snapshot_id=value) for value in params[0] if value in self.snapshots]
            return
        if sql.startswith("SELECT DISTINCT ON (") and "snapshot.snapshot_type=ANY(%s::text[])" in sql:
            self.statements.append(sql)
            fast, cohort, kinds, symbol, first, last, cutoff, closes, _fast, current, _again = params
            selected = {}
            for row in self.snapshots.values():
                quote = (row.get("payload") or {}).get("quote")
                if (str(row["cohort_id"]) != str(cohort) or row["snapshot_type"] not in kinds
                        or row["snapshot_key"] != symbol or row["generated_at"] > cutoff or quote is None
                        or datetime.fromisoformat(quote["as_of"]) not in closes):
                    continue
                session = datetime.fromisoformat(quote["trade_date"]).date()
                if not first <= session <= last:
                    continue
                page = (row["payload"]["split"]["page_snapshot_id"] if row["snapshot_type"] == fast
                        else str(row["snapshot_id"]))
                rank = (page == str(current), row["generated_at"], row["source_generation"], page)
                if session not in selected or rank > selected[session][0]:
                    selected[session] = (rank, dict(session_date=session, snapshot_id=page, market_time=quote["as_of"]))
            self.result = [selected[session][1] for session in sorted(selected)][:21]
            return
        super().execute(sql, params)


def _full_store(*, parts=False):
    """Today's store: full pages, full entries (with `parts`, also every page's parts - a DUAL writer)."""
    store = SplitStore()
    snapshots = tuple(ticker_snapshots())
    for snapshot in snapshots:
        store.publish(snapshot)
    if parts:
        for part in _parts().parts:
            store.publish_split(part, entry=False)
    summary = _summary(snapshots)
    store.publish(summary)
    store.publish(_quotes(snapshots, summary))
    return store


def _split_store(*, full=()):
    """An ON writer's store: every page by its parts, SPLIT entries, no full page (`full`: these tickers' pages are
    stored and named in full - a page whose split failed, or a writer switched in the middle of a cohort)."""
    store = SplitStore()
    for part in _parts().parts:
        if part.page.snapshot_key in full:
            store.publish(part.page)
        else:
            store.publish_split(part)
    snapshots = tuple(ticker_snapshots())
    summary = _summary(snapshots)
    store.publish(summary)
    store.publish(_quotes(snapshots, summary))
    return store


CONTRACTS = (
    ("publication", {}), ("profile", {}), ("calendar", {}), ("multi", {}), ("context", {}), ("cross_patterns", {}),
    ("quote", {}), ("chart", {"interval": "1d", "period": "1y"}), ("chart", {"interval": "5m", "period": "1d"}),
    ("patterns", {"interval": "1h"}), ("channel", {"interval": "1d"}), ("sessions", {}),
)


def _answer(call):
    try:
        return json.dumps(["OK", call()], default=str)
    except Exception as error:  # noqa: BLE001
        return json.dumps(["ERR", type(error).__name__, str(error)])


def _answers(store):
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    pins = {snapshot.snapshot_key: snapshot.snapshot_id for snapshot in ticker_snapshots()}
    out = {}
    for ticker in MEMBERS:
        for contract, params in CONTRACTS:
            label = f"{ticker}.{contract}.{params.get('interval', '')}"
            for read_mode in ("current", "retained"):
                out[f"{label}.{read_mode}"] = _answer(lambda: reader.read(ticker, contract, read_mode=read_mode,
                                                                          **CLOCK, **params))
            out[f"{label}.pinned"] = _answer(lambda: reader.read(ticker, contract, snapshot_id=pins[ticker],
                                                                 read_mode="retained", **CLOCK, **params))
        out[f"{ticker}.closing"] = _answer(lambda: reader.read(ticker, "publication", read_mode="session_close",
                                                               **CLOCK))
    for read_mode in ("current", "retained"):
        out[f"publication.{read_mode}"] = _answer(lambda: reader.workspace_publication(read_mode=read_mode, **CLOCK))
        for contract, params in (("quote", {}), ("chart", {"interval": "5m", "period": "1d"})):
            out[f"batch.{contract}.{read_mode}"] = _answer(lambda: reader.read_batch(
                MEMBERS, contract, read_mode=read_mode, **CLOCK, **params))
            out[f"compact.{contract}.{read_mode}"] = _answer(lambda: reader.read_batch_compact(
                MEMBERS, contract, read_mode=read_mode, **CLOCK, **params))
    out["materialization"] = _answer(lambda: reader.materialization_status(**CLOCK))
    out["tickers"] = _answer(lambda: reader.list_tickers(**CLOCK))
    return out, reader


def test_an_off_api_reads_a_release_an_on_writer_made_byte_for_byte():
    full, _ = _answers(_full_store())
    split, reader = _answers(_split_store())
    assert sum(value.startswith('["OK"') for value in full.values()) > len(full) * 0.9
    assert [key for key in full if full[key] != split[key]] == []
    assert len(reader._slow_cache) == len(MEMBERS)


def test_a_release_naming_some_pages_in_full_and_some_by_their_parts_reads_byte_for_byte():
    full, _ = _answers(_full_store())
    mixed, _ = _answers(_split_store(full=MEMBERS[::2]))
    assert [key for key in full if full[key] != mixed[key]] == []


def test_a_split_read_never_reads_a_full_page_and_reuses_each_slow_part(monkeypatch):
    monkeypatch.setattr(RealtimeTickerWorkspaceRepository, "_full_page_row", _refuse)
    store = _split_store()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    for ticker in MEMBERS:
        reader.read(ticker, "multi", **CLOCK)
    slow_reads = [sql for sql in store.statements if sql == ticker_repository._SLOW_PART_SQL]
    assert len(slow_reads) == len(MEMBERS)
    reader._snapshot_cache = type(reader._snapshot_cache)(512)  # a new window: pages cold, slow parts warm
    for ticker in MEMBERS:
        reader.read(ticker, "multi", **CLOCK)
    assert len([sql for sql in store.statements if sql == ticker_repository._SLOW_PART_SQL]) == len(MEMBERS)


def test_the_summary_and_market_board_reads_resolve_split_members(monkeypatch):
    import realtime.equity_bar_repository as bars

    store = _split_store()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    publication = reader.workspace_publication(**CLOCK)
    assert sorted(publication["setup_evidence_refs"]) == list(MEMBERS)
    seen = []
    monkeypatch.setattr(bars, "load_bar_range_cursor",
                        lambda cursor, **kwargs: seen.append(sorted(kwargs["instrument_ids"])) or {})
    reader.cohort_chart_series(snapshot_ids=[snapshot.snapshot_id for snapshot in ticker_snapshots()],
                               lookbacks={"1d": timedelta(days=30)}, **CLOCK)
    assert seen == [sorted(int(snapshot.source_manifest["reference"]["instrument_id"])
                           for snapshot in ticker_snapshots())]


def test_dual_api_compares_each_full_page_with_its_composed_page(monkeypatch, caplog):
    monkeypatch.setenv(SWITCH, "DUAL")
    expected, _ = _answers(_full_store())
    with caplog.at_level(logging.WARNING, logger="realtime.ticker_repository"):
        dual, _ = _answers(_full_store(parts=True))
    assert dual == expected
    lines = [record.getMessage() for record in caplog.records if "ticker_page_split_shadow" in record.getMessage()]
    assert len(lines) >= len(MEMBERS) and all("equal=true" in line for line in lines)


def test_on_api_serves_composed_pages_where_the_parts_exist(monkeypatch, caplog):
    expected, _ = _answers(_full_store())
    monkeypatch.setenv(SWITCH, "ON")
    store = _full_store(parts=True)
    full_reads = []
    original = RealtimeTickerWorkspaceRepository._full_page_row
    monkeypatch.setattr(RealtimeTickerWorkspaceRepository, "_full_page_row",
                        lambda self, *args: full_reads.append(args[0]) or original(self, *args))
    on, reader = _answers(store)
    assert on == expected
    assert full_reads == [] and len(reader._slow_cache) == len(MEMBERS)
    # without parts (an OFF writer) the full pages answer, silently
    store = _full_store()
    with caplog.at_level(logging.WARNING, logger="realtime.ticker_repository"):
        without, _ = _answers(store)
    assert without == expected and len(full_reads) >= len(MEMBERS)
    assert not any("FULL_FALLBACK" in record.getMessage() for record in caplog.records)


def test_on_api_falls_back_to_the_full_page_on_a_mismatching_part(monkeypatch, caplog):
    expected, _ = _answers(_full_store())
    monkeypatch.setenv(SWITCH, "ON")
    store = _full_store(parts=True)
    slow = next(row for row in store.snapshots.values() if row["snapshot_type"] == TICKER_PAGE_SLOW_VERSION)
    slow["payload"] = dict(slow["payload"], pattern_policy="tampered")
    with caplog.at_level(logging.WARNING, logger="realtime.ticker_repository"):
        on, _ = _answers(store)
    assert on == expected
    assert any("source=FULL_FALLBACK" in record.getMessage() and "SLOW_MISMATCH" in record.getMessage()
               for record in caplog.records)


@pytest.mark.parametrize("damage", ["slow_missing", "slow_tampered", "fast_tampered", "fast_missing"])
def test_a_split_page_with_a_missing_or_mismatching_part_is_unavailable_never_substituted(damage):
    store = _split_store()
    ticker = MEMBERS[0]
    part = next(part for part in _parts().parts if part.page.snapshot_key == ticker)
    if damage == "slow_missing":
        store.expire(part.slow.snapshot_id)
    elif damage == "slow_tampered":
        row = store.snapshots[str(part.slow.snapshot_id)]
        row["payload"] = dict(row["payload"], pattern_policy="tampered")
    elif damage == "fast_tampered":
        row = store.snapshots[str(part.fast.snapshot_id)]
        row["payload"] = dict(row["payload"], quote=dict(row["payload"]["quote"], price=1.0))
    else:
        store.expire(part.fast.snapshot_id)
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    with pytest.raises((TickerPublicationUnavailable, ValueError)):
        reader.read(ticker, "multi", **CLOCK)
    assert reader.read(MEMBERS[1], "multi", **CLOCK)["setups"]


def test_a_pinned_page_id_finds_its_parts_and_an_expired_pin_still_reads_the_current_view():
    store = _split_store()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    page = ticker_snapshots()[0]
    pinned = reader.read(page.snapshot_key, "publication", snapshot_id=page.snapshot_id, read_mode="retained",
                         **CLOCK)
    assert pinned["snapshot_id"] == str(page.snapshot_id) and pinned["payload_sha256"] == page.payload_sha256
    current = reader.read(page.snapshot_key, "publication", snapshot_id=UUID(int=99), **CLOCK)
    assert current["notice_code"] == "PINNED_WORKSPACE_EXPIRED" and current["snapshot_id"] == str(page.snapshot_id)


# ---- 7. readers by SQL and scripts ---------------------------------------------------------------------------------

# Functions allowed to name the workspace snapshot type in SQL (each follows `representation` / reads fast parts).
APPROVED_WORKSPACE_SQL = {
    "realtime/ticker_repository.py": {
        "cohort_chart_series", "closing_sessions", "materialization_status", "_summary_snapshot",
        "workspace_publication", "_snapshot_identity_ex", "_full_page_row", "_composed_page_row", "_load_snapshot",
    },
    "realtime/ticker_batch_reads.py": {"identities"},
    "scripts/audit_realtime_ticker_history.py": {"<module>"},
    "scripts/inspect_advanced_equity_p11_release.py": {"main"},
    "scripts/report_realtime_v2_advanced_status.py": {"main"},
}


def _workspace_sql_sites(path):
    """(function, line) of every function that executes SQL naming the workspace type: a string constant holding
    'TICKER_WORKSPACE_V1' in SQL, or `TICKER_WORKSPACE_VERSION` next to an execute call."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    sites = []

    def visit(node, scope):
        for child in ast.iter_child_nodes(node):
            name = child.name if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) else scope
            if isinstance(child, ast.Constant) and isinstance(child.value, str) and "TICKER_WORKSPACE_V1" in child.value \
                    and any(word in child.value for word in ("SELECT", "snapshot_type", "WHERE", "FROM")):
                sites.append((scope, child.lineno))
            visit(child, name)

    visit(tree, "<module>")
    for function in ast.walk(tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        executes = any(isinstance(node, ast.Attribute) and node.attr == "execute" for node in ast.walk(function))
        names = any(isinstance(node, ast.Name) and node.id == "TICKER_WORKSPACE_VERSION" for node in ast.walk(function))
        if executes and names:
            sites.append((function.name, function.lineno))
    return sites


def test_no_sql_reads_workspace_pages_by_type_outside_the_approved_readers():
    unapproved = []
    for folder in ("realtime", "scripts"):
        for path in sorted((BACKEND / folder).glob("*.py")):
            relative = path.relative_to(BACKEND).as_posix()
            for function, line in _workspace_sql_sites(path):
                if function not in APPROVED_WORKSPACE_SQL.get(relative, set()):
                    unapproved.append(f"{relative}:{line} {function}")
    assert unapproved == [], (
        "SQL naming TICKER_WORKSPACE_V1 outside the readers that follow the page split (r203): make it read pages "
        "published by their parts (`representation: SPLIT`, fast part `fast_snapshot_id(P)`), then approve it here")


def test_the_history_audit_follows_split_entries():
    from tests.realtime.test_realtime_v2_audit_scripts import (
        RecordingCursor, _assert_select_only_with_matching_parameters, _control,
    )
    from scripts import audit_realtime_ticker_history as history

    page = ticker_snapshots()[0]

    class SplitRecording(RecordingCursor):
        def fetchall(self):
            statement = self.statements[-1][0]
            if statement == history._SPLIT_ENTRIES:
                return [{"snapshot_id": str(page.snapshot_id), "ticker": page.snapshot_key}]
            return []

    cursor = SplitRecording()
    report = history.build_report(cursor, _control(), cohort_id=UUID(int=7), session_date=datetime(2026, 10, 9).date())
    _assert_select_only_with_matching_parameters(cursor)
    integrity = report["by_reference_integrity"]
    assert integrity["split_workspaces"] == 1 and integrity["split_workspaces_without_parts"] == [page.snapshot_key]
    split_statements = [(statement, parameters) for statement, parameters in cursor.statements
                        if "TICKER_PAGE_FAST_V1" in statement]
    assert len(split_statements) == 2
    for _statement, parameters in split_statements:
        assert parameters[1] == [str(page.snapshot_id)] and parameters[2] == [str(fast_snapshot_id(page.snapshot_id))]


def test_the_status_report_and_the_one_shot_tool_tolerate_split_pages():
    report = (BACKEND / "scripts" / "report_realtime_v2_advanced_status.py").read_text(encoding="utf-8")
    assert "catalog.snapshot_type IN ('TICKER_WORKSPACE_V1','TICKER_PAGE_FAST_V1')" in report
    one_shot = (BACKEND / "scripts" / "run_advanced_realtime_one_shot.py").read_text(encoding="utf-8")
    # the release payload read inner-joins the catalog by the entry's id: a split page's id has no catalog row, so it
    # is left out; only Stock Alerts and the strategies are used.
    assert ('"JOIN rt.snapshot_catalog AS catalog "\n                "ON catalog.snapshot_id="\n'
            '                "(entry.value->>\'snapshot_id\')::uuid "') in one_shot.replace("\r\n", "\n")
    assert 'by_key.get(("STOCK_ALERTS_V1", "PLATFORM"))' in one_shot


def test_the_p11_inspector_reads_a_split_page_from_its_fast_part(monkeypatch, capsys):
    from scripts import inspect_advanced_equity_p11_release as inspector

    page = ticker_snapshots()[0]
    manifest = jsonb_order(json.loads(canonical_json(page.source_manifest)))
    asked = []

    class Cursor:
        def execute(self, sql, params=()):
            asked.append((sql, params))

        def fetchone(self):
            sql = asked[-1][0]
            if "FROM rt.portal_releases" in sql:
                return {"cohort_id": str(COHORT_ID), "cutoff": page.generated_at,
                        "snapshot_id": str(page.snapshot_id), "representation": "SPLIT"}
            return {"snapshot_id": str(fast_snapshot_id(page.snapshot_id)), "provider_tier": page.provider_tier.value,
                    "source_generation": page.source_generation, "generated_at": page.generated_at,
                    "session_date": page.generated_at.date(), "source_manifest": manifest,
                    "payload": {"quote": dict(page.payload["quote"])}, "cohort_manifest_id": None,
                    "cohort_manifest_sha256": manifest["source_manifest_sha256"], "history_binding_sha256": None}

    @contextmanager
    def transaction(*_args, **_kwargs):
        yield SimpleNamespace(cursor=Cursor())

    monkeypatch.setattr(inspector, "_provider", lambda: (SimpleNamespace(transaction=transaction),
                                                         SimpleNamespace(closeall=lambda: None)))
    inspector.main(["--release-id", str(UUID(int=3)), "--ticker", page.snapshot_key])
    printed = json.loads(capsys.readouterr().out)
    assert asked[1][1] == (str(fast_snapshot_id(page.snapshot_id)),)
    assert printed["representation"] == "SPLIT" and printed["page_snapshot_id"] == str(page.snapshot_id)
