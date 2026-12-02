"""r203 (Dec 1): the OFF-parity scenario - every writer and reader of Ticker Workspace pages, recorded.

With REALTIME_V2_TICKER_PAGE_SPLIT unset the r203 tree must write and read exactly what r202 wrote and read. This
module runs one deterministic scenario on the in-memory stores of the existing tests (no database) and returns, per
item, the SHA-256 of what it observed: the statements and parameters a writer sent and what it returned, the release
manifest, the transactions of the compute and rehydration halves, and every reader's answer (or exception) plus the
statements it sent. It uses only APIs r202 already had, so the same file runs on the r202 tree:

    cd <r202 tree>/backend && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. python -B <this file> > r203_off_parity_r202.json

`tests/realtime/test_ticker_page_split_dec1.py` runs it on this tree and requires the r202 golden
(`r203_off_parity_r202.json`, produced that way from the r202-merged worktree) item for item. Profiles: `unset` (every
switch unset) and `live` (the r202 switches the Dec 1 deployment sets ON).
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from contextlib import contextmanager
from types import SimpleNamespace

PROFILES = {
    "unset": {},
    "live": {
        "REALTIME_V2_API_BATCH_SET_READS": "ON",
        "REALTIME_V2_API_READ_CACHE_V2": "ON",
        "REALTIME_V2_API_LIVE_1M_QUOTES": "ON",
        "REALTIME_V2_API_QUOTE_BY_INSTRUMENT": "ON",
        "REALTIME_V2_API_BATCH_READ_MODEL": "ON",
        "REALTIME_V2_TICKER_QUOTES_SNAPSHOT": "ON",
    },
}
SWITCHES = sorted({name for profile in PROFILES.values() for name in profile} | {"REALTIME_V2_TICKER_PAGE_SPLIT"})


def _digest(value) -> str:
    return hashlib.sha256(json.dumps(value, default=str).encode("utf-8")).hexdigest()


def _outcome(call):
    try:
        return ["OK", call()]
    except Exception as error:  # noqa: BLE001 - the exception is part of the answer
        return ["ERR", type(error).__name__, str(error)]


@contextmanager
def _environment(profile):
    saved = {name: os.environ.get(name) for name in SWITCHES}
    for name in SWITCHES:
        os.environ.pop(name, None)
    os.environ.update(PROFILES[profile])
    try:
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@contextmanager
def _patched(module, **values):
    saved = {name: getattr(module, name) for name in values}
    for name, value in values.items():
        setattr(module, name, value)
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(module, name, value)


def _identities(rows):
    return [[row.snapshot_type, row.snapshot_key, str(row.snapshot_id), row.payload_sha256] for row in rows]


def _writer(out):
    from realtime.portal_projection_repository import (
        RELEASE_CLASS_SESSION_CLOSE, PortalReleaseReceipt, publish_portal_release_cursor,
    )
    from realtime.ticker_repository import persist_realtime_ticker_cycle_cursor
    from tests.realtime.test_portal_projection_repository import _recording_cursor
    from tests.realtime.test_ticker_quotes_snapshot_dec1 import QuotesStore, _cycle
    from tests.realtime.test_ticker_vertical_slice import COHORT_ID
    from uuid import UUID

    class Recording(QuotesStore):
        def __init__(self):
            super().__init__()
            self.calls = []

        def execute(self, sql, params=()):
            self.calls.append([sql, json.dumps(list(params), default=str)])
            super().execute(sql, params)

    for session_close in (False, True):
        cycle, store = _cycle(), Recording()
        result = _outcome(lambda: persist_realtime_ticker_cycle_cursor(store, cycle, session_close=session_close))
        name = "persist_close" if session_close else "persist"
        out[name + ".calls"] = _digest(store.calls)
        out[name + ".call_count"] = len(store.calls)
        if result[0] != "OK":
            out[name + ".result"] = _digest(result)
            continue
        published, kept = result[1]
        out[name + ".published"] = _digest(_identities(published))
        out[name + ".kept"] = _digest(_identities(kept))
        receipt = PortalReleaseReceipt(UUID(int=5), COHORT_ID, cycle.inputs.provider_tier, cycle.inputs.cutoff,
                                       "9" * 64)
        cursor, calls = _recording_cursor(published)
        release = _outcome(lambda: publish_portal_release_cursor(cursor, receipt, published).manifest)
        out[name + ".release"] = _digest(release)
        out[name + ".release_calls"] = _digest([[sql, json.dumps(list(params), default=str)] for sql, params in calls])
        if session_close:
            cursor, calls = _recording_cursor(kept, classes={row.snapshot_key: "SESSION_CLOSE" for row in kept})
            close = _outcome(lambda: publish_portal_release_cursor(
                cursor, receipt, kept, release_class=RELEASE_CLASS_SESSION_CLOSE,
                session_date=cycle.inputs.session).manifest)
            out[name + ".close_release"] = _digest(close)


def _halves(out):
    """compute_realtime_ticker_cycle and rehydrate_realtime_ticker_cycle around a recorded fake database (the
    projection itself is the fixture's: what is compared is what the halves write and return)."""
    import realtime.ticker_repository as repository
    from realtime.database_access import RealtimeDatabaseRole
    from realtime.lineage_head import inputs_sha256, reference_set
    from realtime.worker_database import RealtimeProcessDatabase
    from tests.realtime.test_ticker_quotes_snapshot_dec1 import _cycle
    from tests.realtime.test_ticker_vertical_slice import ticker_fixture, ticker_projection

    log = []

    class Cursor:
        def execute(self, sql, params=()):
            log.append(["SQL", sql, json.dumps(list(params), default=str)])

        def fetchone(self):
            return None

        def fetchall(self):
            return []

    class Database(RealtimeProcessDatabase):
        def __init__(self, role):
            self._process_plan = SimpleNamespace(role=role)
            self._connection_provider = None

        @contextmanager
        def transaction(self, *, read_only=None, dict_cursor=False, isolation_level=None):
            log.append(["BEGIN", read_only, dict_cursor, isolation_level])
            yield Cursor()
            log.append(["COMMIT"])

    inputs, projection = ticker_fixture(), ticker_projection()
    cycle = _cycle()

    def project(database, **kwargs):
        log.append(["PROJECT", sorted(kwargs)])
        return inputs, projection, cycle.summary, cycle.pattern_publication

    def describe(result):
        return dict(type=type(result).__name__, inputs=result.inputs is inputs,
                    snapshots=_identities(result.projection.snapshots),
                    summary=str(result.summary.snapshot_id), pattern=str(result.pattern_publication.snapshot_id),
                    generation=result.projection.screening_generation, parts=getattr(result, "page_parts", None))

    with _patched(repository, _project_ticker_cycle=project, shard_pool=lambda: None,
                  persist_realtime_equity_materialization_batch_cursor=lambda cursor, writes: log.append(
                      ["EVIDENCE", len(writes)]),
                  persist_screening_generation_cursor=lambda cursor, generation: log.append(
                      ["SCREENING", str(generation.generation_id)]),
                  verify_realtime_equity_materializations_persisted_cursor=lambda cursor, writes: log.append(
                      ["VERIFY", len(writes)])):
        log.clear()
        computed = _outcome(lambda: describe(repository.compute_realtime_ticker_cycle(
            Database(RealtimeDatabaseRole.COMPUTE), cohort_id=inputs.cohort_id, cutoff=inputs.cutoff)))
        out["compute.result"] = _digest(computed)
        out["compute.log"] = _digest(log)
        log.clear()
        rehydrated = _outcome(lambda: describe(repository.rehydrate_realtime_ticker_cycle(
            Database(RealtimeDatabaseRole.PUBLICATION), input_sha256=inputs_sha256(inputs),
            universe_sha256=reference_set(inputs.members)["sha256"], cohort_id=inputs.cohort_id,
            cutoff=inputs.cutoff)))
        out["rehydrate.result"] = _digest(rehydrated)
        out["rehydrate.log"] = _digest(log)


def _reader(out):
    from tests.realtime.test_ticker_quotes_snapshot_dec1 import _reader as reader_of, _store
    from tests.realtime.test_ticker_vertical_slice import COHORT_ID, OBSERVED_AT, ticker_snapshots

    snapshots = tuple(ticker_snapshots())
    members = tuple(sorted(snapshot.snapshot_key for snapshot in snapshots))
    pins = {snapshot.snapshot_key: snapshot.snapshot_id for snapshot in snapshots}
    store = _store()
    reader = reader_of(store)
    clock = dict(available_by=OBSERVED_AT, cohort_id=COHORT_ID)
    contracts = (
        ("publication", {}), ("profile", {}), ("calendar", {}), ("multi", {}), ("context", {}),
        ("cross_patterns", {}), ("quote", {}), ("chart", {"interval": "1d", "period": "1y"}),
        ("chart", {"interval": "5m", "period": "1d"}), ("patterns", {"interval": "1h"}),
        ("channel", {"interval": "1d"}), ("sessions", {}),
    )

    def item(name, call):
        before = len(store.statements)
        result = _outcome(call)
        out["read." + name] = _digest([result, store.statements[before:]])

    for ticker in members:
        for contract, params in contracts:
            label = f"{ticker}.{contract}.{params.get('interval', '')}"
            for read_mode in ("current", "retained"):
                item(f"{label}.{read_mode}", lambda: reader.read(ticker, contract, read_mode=read_mode, **clock,
                                                                 **params))
            item(f"{label}.pinned", lambda: reader.read(ticker, contract, snapshot_id=pins[ticker],
                                                        read_mode="retained", **clock, **params))
        item(f"{ticker}.closing_view", lambda: reader.read(ticker, "publication", read_mode="session_close", **clock))
    for read_mode in ("current", "retained"):
        item(f"workspace_publication.{read_mode}", lambda: reader.workspace_publication(read_mode=read_mode, **clock))
        for contract, params in (("quote", {}), ("chart", {"interval": "5m", "period": "1d"}),
                                 ("chart", {"interval": "1d", "period": "1y"})):
            name = f"{contract}.{params.get('interval', '')}.{read_mode}"
            item("batch." + name, lambda: reader.read_batch(members, contract, read_mode=read_mode, **clock, **params))
            item("compact." + name, lambda: reader.read_batch_compact(members, contract, read_mode=read_mode, **clock,
                                                                      **params))
    item("materialization_status", lambda: reader.materialization_status(**clock))
    item("list_tickers", lambda: reader.list_tickers(**clock))
    item("workspace_closing_sessions", lambda: reader.workspace_closing_sessions(**clock))
    item("pattern_closing_sessions", lambda: reader.pattern_closing_sessions(**clock))
    item("scan_patterns", lambda: reader.scan_patterns(interval="1h", limit=50, **clock))
    item("cohort_chart_series", lambda: reader.cohort_chart_series(
        snapshot_ids=[pins[ticker] for ticker in members], lookbacks={}, **clock))
    out["read.statement_count"] = len(store.statements)


def run() -> dict:
    result = {}
    for profile in PROFILES:
        out = {}
        with _environment(profile):
            _writer(out)
            _halves(out)
            _reader(out)
        result[profile] = out
    return result


if __name__ == "__main__":
    import logging

    logging.disable(logging.CRITICAL)
    json.dump(run(), sys.stdout, indent=1, sort_keys=True)
