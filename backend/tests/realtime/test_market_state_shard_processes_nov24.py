"""Nov 24 (DESIGN pipeline-concurrency 2.8): REALTIME_V3_MARKET_STATE_SHARD_PROCESSES.

OFF (unset) is the one-loop market-state role, untouched. ON: one child per shard reads only its own shard's journal
records; the parent keeps the router and writes the window completion from the stored shard checkpoints. What must
hold: at every barrier offset each shard's state and checkpoint bytes equal the one-loop path's; a shard with no events
of its own still reaches the barrier; and the role does the same writes."""
import threading
from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_p8_roles as roles_module
from realtime import advanced_options_consumers as consumers
from realtime.advanced_options_consumers import AdvancedOptionsMarketStateConsumer
from realtime.advanced_options_ingress import AdvancedOptionsJournalSource
from realtime.contracts import MarketChannel
from realtime.journal import PersistentRawJournalReader, RawJournalReader
from realtime.materialization import (
    MaterializerShardMap, initial_materializer_state, materialize_shard_batch, materialize_shard_filtered,
)
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5
from tests.realtime.test_advanced_options_consumers import NOW, _normalized_record, _source

SWITCH = roles_module.MARKET_STATE_SHARD_PROCESSES_ENVIRONMENT
_REAL_PAYLOAD = roles_module._market_state_shard_child_payload
# Since r189 the late start (R67) is permanent with the V3 loop, so the role reads the journal's age and late point at
# start. These role tests start from the checkpoints (as before r189, when late start was off by default) unless a test
# stubs the two reads itself (test_market_state_shard_start_paths_nov24.py); same stubs as test_advanced_options_p8_docker_runtime.
_REAL_FIRST_FRAME = roles_module.options_first_frame_start
_REAL_LATE_POINT = roles_module.options_late_start_point
INSTRUMENTS = (101, 102, 103, 104, 105, 106)


def _map(shard_count, instruments=INSTRUMENTS):
    return MaterializerShardMap(
        "advanced-options-market-state-v1", shard_count,
        tuple((instrument, index % shard_count) for index, instrument in enumerate(instruments)),
    )


def _records(shard_map, count=120, only=None):
    rows = []
    for offset in range(1, count + 1):
        pool = only or INSTRUMENTS
        instrument = pool[(offset * 7) % len(pool)]
        event_at = NOW + timedelta(milliseconds=(offset * 37) % 500 + offset)
        kind = MarketChannel.TRADE if offset % 4 == 0 else MarketChannel.QUOTE
        record = _normalized_record(
            offset, f"O:SPY{instrument}", kind, event_at,
            size=Decimal(offset % 5 + 1) if kind is MarketChannel.TRADE else None,
        )
        rows.append(replace(
            record, instrument_id=instrument, shard_id=shard_map.shard_for(instrument),
            bid=Decimal("1.00") + Decimal(offset % 4) / 100, ask=Decimal("1.10") + Decimal(offset % 3) / 100,
        ))
    return tuple(rows)


def _consumers(tmp_path, shard_map):
    control, source = _source(tmp_path)
    registration = replace(
        source.registration, shard_ids=tuple(range(shard_map.shard_count)), shard_map_sha256=shard_map.sha256,
    )
    source = AdvancedOptionsJournalSource(
        root=source.path.parent, registration=registration, source_flow=control.source_flow,
    )
    return {
        shard_id: AdvancedOptionsMarketStateConsumer(
            source=source, cohort_id=control.cohort_id, shard_map=shard_map, owner_epoch=1,
            owned_shard_ids=(shard_id,), clock=lambda: NOW,
        )
        for shard_id in range(shard_map.shard_count)
    }


def _at_barrier(owned):
    return {
        shard_id: (consumer.committed_offset, consumer.states)
        for shard_id, consumer in owned.items()
    }


def _checkpoint_bytes(planned):
    return tuple((c.shard_id, c.committed_offset, c.state_hash, c.state_payload) for c in planned.checkpoints)


def _one_loop(tmp_path, shard_map, records, barriers, step):
    """Today's per-shard path: every consumer materializes the shared read; the hold stops the read at a barrier."""
    owned = _consumers(tmp_path, shard_map)
    seen, dirty, last = [], {s: set() for s in owned}, {}
    for barrier in barriers:
        while min(consumer.committed_offset for consumer in owned.values()) < barrier:
            offset = min(consumer.committed_offset for consumer in owned.values())
            shared = tuple(r for r in records if offset < r.event_offset <= barrier)[:step]
            for shard_id, consumer in owned.items():
                planned = consumer.plan_slice(
                    maximum_records=10_000,
                    records=tuple(r for r in shared if r.event_offset > consumer.committed_offset),
                )
                consumer.commit_slice(planned)
                dirty[shard_id] |= set(planned.dirty_instrument_ids[0])
                last[shard_id] = _checkpoint_bytes(planned)
        seen.append((_at_barrier(owned), {s: frozenset(d) for s, d in dirty.items()}, dict(last)))
        dirty = {s: set() for s in owned}
    return seen


def _shard_processes(tmp_path, shard_map, records, barriers, limit, head_step):
    """The shard children's path: each shard reads only its own records, up to the journal head as it grows
    (`head_step` events per pass) and never past the barrier; the slice ends at the offset scanned through."""
    owned = _consumers(tmp_path, shard_map)
    seen, dirty, last = [], {s: set() for s in owned}, {}
    head = 0
    for barrier in barriers:
        while min(consumer.committed_offset for consumer in owned.values()) < barrier:
            head = min(barrier, head + head_step)
            for shard_id, consumer in owned.items():
                mine = tuple(
                    r for r in records
                    if r.shard_id == shard_id and consumer.committed_offset < r.event_offset <= head
                )[:limit]
                through = mine[-1].event_offset if len(mine) == limit else head
                if through <= consumer.committed_offset:
                    continue
                planned = consumer.plan_slice(maximum_records=10_000, records=mine, filtered_through=through)
                assert (planned.start_offset, planned.end_offset, planned.record_count) == (
                    consumer.committed_offset, through, len(mine))
                consumer.commit_slice(planned)
                dirty[shard_id] |= set(planned.dirty_instrument_ids[0])
                last[shard_id] = _checkpoint_bytes(planned)
        seen.append((_at_barrier(owned), {s: frozenset(d) for s, d in dirty.items()}, dict(last)))
        dirty = {s: set() for s in owned}
    return seen


# ---- the switch

def test_switch_values():
    mode = roles_module.market_state_shard_processes_mode
    assert mode({}) == "OFF" and mode(None) == "OFF"
    for value in ("", " off ", "OFF"):
        assert mode({SWITCH: value}) == "OFF"
    assert mode({SWITCH: " on "}) == "ON"
    with pytest.raises(ValueError, match=SWITCH):
        mode({SWITCH: "3"})


# ---- state and checkpoint parity at barriers

@pytest.mark.parametrize("shard_count", [1, 2, 3])
@pytest.mark.parametrize("step,limit,head_step", [(7, 10_000, 5), (120, 10_000, 120), (1, 3, 11), (13, 1, 40)])
@pytest.mark.parametrize("hash_mode", ["CANONICAL", "CHECKPOINT"])
def test_shard_filtered_path_equals_the_one_loop_path_at_every_barrier(
    tmp_path, monkeypatch, shard_count, step, limit, head_step, hash_mode,
):
    monkeypatch.setenv(consumers.MARKET_STATE_HASH_SWITCH, hash_mode)
    shard_map = _map(shard_count)
    records = _records(shard_map)
    barriers = (1, 13, 40, 41, 97, 120)
    one_loop = _one_loop(tmp_path / "a", shard_map, records, barriers, step)
    children = _shard_processes(tmp_path / "b", shard_map, records, barriers, limit, head_step)
    assert len(one_loop) == len(children) == len(barriers)
    for barrier, expected, actual in zip(barriers, one_loop, children):
        assert actual[0] == expected[0]                    # every shard's offset and full state
        assert all(offset == barrier for offset, _states in actual[0].values())
        assert actual[1] == expected[1]                    # the instruments written since the last barrier
        assert actual[2] == expected[2]                    # checkpoint offset, state hash and stored payload bytes


def test_a_shard_with_no_events_of_its_own_still_reaches_the_barrier(tmp_path):
    shard_map = _map(3)
    quiet = tuple(i for i in INSTRUMENTS if shard_map.shard_for(i) != 2)    # shard 2 never trades or quotes
    records = _records(shard_map, only=quiet)
    assert not any(record.shard_id == 2 for record in records)
    barriers = (30, 120)
    one_loop = _one_loop(tmp_path / "a", shard_map, records, barriers, step=9)
    children = _shard_processes(tmp_path / "b", shard_map, records, barriers, limit=10_000, head_step=17)
    assert children == one_loop
    assert [seen[0][2][0] for seen in children] == [30, 120]
    assert children[-1][0][2][1][0].quotes == () and children[-1][0][2][1][0].trades == ()


# ---- the filtered materializer and plan_slice refuse what they must

def test_filtered_materializer_checks_its_input():
    shard_map = _map(3)
    records = _records(shard_map, count=30)
    state = initial_materializer_state(shard_map, 0)
    mine = tuple(r for r in records if r.shard_id == 0)
    full = materialize_shard_batch(state, shard_map, records)
    assert materialize_shard_filtered(state, shard_map, mine, scanned_offset=30) == full
    assert materialize_shard_filtered(state, shard_map, (), scanned_offset=0) is state
    assert materialize_shard_filtered(state, shard_map, (), scanned_offset=9).scanned_offset == 9
    with pytest.raises(ValueError, match="another shard"):
        materialize_shard_filtered(state, shard_map, records[:3], scanned_offset=30)
    with pytest.raises(ValueError, match="increasing"):
        materialize_shard_filtered(state, shard_map, (mine[1], mine[0]), scanned_offset=30)
    with pytest.raises(ValueError, match="increasing"):
        materialize_shard_filtered(state, shard_map, mine, scanned_offset=mine[-1].event_offset - 1)
    with pytest.raises(ValueError, match="move the scanned offset back"):
        materialize_shard_filtered(full, shard_map, (), scanned_offset=29)
    with pytest.raises(ValueError, match="increasing"):
        materialize_shard_filtered(full, shard_map, mine[-1:], scanned_offset=40)       # replays an old event
    wrong = replace(mine[0], instrument_id=next(i for i in INSTRUMENTS if shard_map.shard_for(i) == 1))
    with pytest.raises(ValueError, match="does not match the active shard map"):
        materialize_shard_filtered(state, shard_map, (wrong,), scanned_offset=30)


def test_plan_slice_filtered_needs_one_shard_its_records_and_no_precomputed_states(tmp_path):
    shard_map = _map(2)
    owned = _consumers(tmp_path, shard_map)
    records = _records(shard_map, count=10)
    mine = tuple(r for r in records if r.shard_id == 0)
    with pytest.raises(ValueError, match="filtered market-state slice"):
        owned[0].plan_slice(maximum_records=10_000, filtered_through=10)
    with pytest.raises(ValueError, match="filtered market-state slice"):
        owned[0].plan_slice(maximum_records=10_000, records=mine, next_states=owned[0].states, filtered_through=10)
    with pytest.raises(ValueError, match="record bound"):
        owned[0].plan_slice(maximum_records=2, records=mine, filtered_through=10)
    with pytest.raises(ValueError, match="another shard"):
        owned[1].plan_slice(maximum_records=10_000, records=mine, filtered_through=10)
    planned = owned[0].plan_slice(maximum_records=10_000, records=mine, filtered_through=10)
    owned[0].commit_slice(planned)
    assert owned[0].committed_offset == 10
    with pytest.raises(ValueError, match="does not follow committed state"):
        owned[0].commit_slice(planned)


# ---- the journal read through the (shard_id, event_offset) index

@pytest.mark.parametrize("reader_type", [RawJournalReader, PersistentRawJournalReader])
def test_reader_returns_one_shards_events_and_the_offset_scanned_through(tmp_path, reader_type):
    _control, source = _source(tmp_path)
    reader = reader_type(source.path, fast_read=True)
    every = reader.read_normalized_after(0, limit=1000)
    head = every[-1].event_offset
    assert head >= 2 and {record.shard_id for record in every} == {0}
    assert reader.read_normalized_shard_after(0, shard_id=0, limit=1000) == (every, head)
    assert reader.read_normalized_shard_after(0, shard_id=1, limit=1000) == ((), head)       # no events: still the head
    assert reader.read_normalized_shard_after(0, shard_id=0, limit=1) == (every[:1], every[0].event_offset)
    assert reader.read_normalized_shard_after(0, shard_id=0, limit=1000, maximum_event_offset=1) == (every[:1], 1)
    assert reader.read_normalized_shard_after(0, shard_id=1, limit=1000, maximum_event_offset=1) == ((), 1)
    assert reader.read_normalized_shard_after(head, shard_id=0, limit=1000) == ((), head)
    assert reader.read_normalized_shard_after(1, shard_id=0, limit=1000, maximum_event_offset=1) == ((), 1)
    for bad in (dict(shard_id=-1), dict(shard_id=0, limit=0), dict(shard_id=0, limit=10_001)):
        with pytest.raises(ValueError):
            reader.read_normalized_shard_after(0, **bad)
    if reader_type is PersistentRawJournalReader:
        reader.close()


def test_source_applies_the_hold_and_the_same_identity_checks(tmp_path):
    _control, source = _source(tmp_path)
    every = tuple(source.read_normalized_after(0, limit=1000))
    head = every[-1].event_offset
    assert source.read_normalized_shard_after(0, shard_id=0, limit=1000) == (every, head)
    assert source.read_normalized_shard_after(0, shard_id=1, limit=1000) == ((), head)
    source.set_read_limits(raw_offset=None, event_offset=1)
    assert source.read_normalized_shard_after(0, shard_id=0, limit=1000) == (every[:1], 1)
    assert source.read_normalized_shard_after(0, shard_id=1, limit=1000) == ((), 1)
    assert source.read_normalized_shard_after(1, shard_id=0, limit=1000) == ((), 1)       # held at the barrier
    source.set_read_limits(raw_offset=None, event_offset=None)
    source.registration = replace(source.registration, normalized_committed_offset=head - 1)
    with pytest.raises(ValueError, match="exceeds durable offset"):
        source.read_normalized_shard_after(0, shard_id=0, limit=1000)
    source.registration = replace(source.registration, normalized_committed_offset=head, normalizer_version="other")
    with pytest.raises(ValueError, match="identity mismatch"):
        source.read_normalized_shard_after(0, shard_id=0, limit=1000)


# ---- the role: OFF is the one loop; ON does the same writes through children and one completion writer

class _ThreadChildren:
    """Stands in for `_MarketStateShardChildren`: each shard child's real loop on a thread of this process."""

    instances: list = []

    def __init__(self, payload, shard_ids):
        self.payload, self.shard_ids = payload, tuple(shard_ids)
        self.stop, self.finish = threading.Event(), threading.Event()
        self.restarts = {shard_id: 0 for shard_id in self.shard_ids}
        self.threads, self.errors, self.closed = {}, [], None
        type(self).instances.append(self)

    def supervise(self):
        for shard_id in self.shard_ids:
            if shard_id not in self.threads:
                def run(shard_id=shard_id):
                    try:
                        roles_module._run_market_state_shard_child(
                            provider=self.payload["provider_for_test"], payload=self.payload, shard_id=shard_id,
                            stop=self.stop, finish=self.finish)
                    except BaseException as error:  # noqa: BLE001
                        self.errors.append(error)
                self.threads[shard_id] = threading.Thread(target=run, daemon=True)
                self.threads[shard_id].start()

    def close(self, *, finished):
        self.closed = finished
        (self.finish if finished else self.stop).set()
        for thread in self.threads.values():
            thread.join(10)
        return {shard_id: 0 for shard_id in self.shard_ids}


def _run_role(monkeypatch, tmp_path, environment, *, shards=2, payload_ok=True):
    _ThreadChildren.instances = []
    cohort_id = UUID("11111111-1111-1111-1111-111111111111")
    generation = UUID("22222222-2222-2222-2222-222222222222")
    shard_map = MaterializerShardMap(
        "test-isolated-market-state-v1", shards, tuple((101 + index, index) for index in range(shards)))
    registration = SimpleNamespace(journal_generation=generation, normalized_committed_offset=1, status="DRAINING")
    source = SimpleNamespace(
        registration=registration, path=tmp_path / "options.sqlite",
        read_normalized_after=lambda *_args, **_kwargs: (),
        read_normalized_shard_after=lambda offset, **_kwargs: ((), 1),
        set_read_limits=lambda **_kwargs: None)
    binding = SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(
        cohort_id=cohort_id, source_flow=SimpleNamespace(journal_generation=generation))))
    selection_plan = SimpleNamespace(generation_id=UUID("44444444-4444-4444-4444-444444444444"),
                                     admission_profile_version="test-no-router")
    layout = roles_module._C6ShardLayout(shard_map, tuple(
        SimpleNamespace(shard_id=UUID(int=0x5555 + index)) for index in range(shards)))
    effects, lock, stored = [], threading.Lock(), {}

    def effect(*item):
        with lock:
            effects.append(item)

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Leases:
        def __init__(self, _provider):
            pass

        def acquire(self, resource, *_args, **_kwargs):
            effect("acquire", resource)
            return 1

        def renew(self, *_args, **_kwargs):
            return True

        def release(self, resource, _owner_id, _owner_epoch):
            effect("release", resource)

    class Consumer:
        def __init__(self, *args, owned_shard_ids, **kwargs):
            self.shard_id = owned_shard_ids[0]
            self.committed_offset = 0
            self.states = ({"shard_id": self.shard_id, "committed_offset": 0},)

        def plan_slice(self, *, maximum_records, **shared):
            effect("plan", self.shard_id, "filtered" if "filtered_through" in shared else "shared")
            return SimpleNamespace(record_count=int(self.committed_offset == 0),
                                   states=(SimpleNamespace(shard_id=self.shard_id),),
                                   checkpoints=(SimpleNamespace(committed_offset=1),),
                                   dirty_instrument_ids=(frozenset(),), shard_map=shard_map,
                                   state_sha256=f"state-{self.shard_id}")

        def commit_slice(self, _planned):
            self.committed_offset = 1
            self.states = ({"shard_id": self.shard_id, "committed_offset": 1},)

    def persist(*_args, planned, lease_resource_key, **_kwargs):
        shard_id = planned.states[0].shard_id
        with lock:
            stored[shard_id] = 1
        effect("persist", shard_id, lease_resource_key)

    class KeptOpenReader:
        def __init__(self, *_args, **_kwargs):
            pass

        def close(self):
            pass

    provider = Provider()
    owner_id = UUID("33333333-3333-3333-3333-333333333333")

    real_payload = _REAL_PAYLOAD

    def payload(**kwargs):
        if not payload_ok:
            return None
        built = real_payload(**kwargs)           # the real payload: plain values, pickled and compared
        assert built is not None and built["shard_map_sha256"] == shard_map.sha256
        assert built["persistent_shard_ids"] == tuple(shard.shard_id for shard in layout.persistent_shards)
        return {**built, "provider_for_test": provider}

    for name, value in {
        "_lease": lambda *_a, **_k: (owner_id, 1),
        "_wait_registration": lambda *_a, **_k: registration,
        "_registration": lambda *_a, **_k: registration,
        "_journal_root": lambda *_a, **_k: tmp_path,
        "AdvancedOptionsJournalSource": lambda **_k: source,
        "_selection_plan": lambda *_a, **_k: selection_plan,
        "_shard_layout": lambda *_a, **_k: layout,
        "AdvancedOptionsPostgresLeasePort": Leases,
        "load_advanced_options_market_state_cursor":
            lambda *_a, shard_ids=None, **_k: None if shard_ids is not None and len(shard_ids) == 1 and not stored
            else tuple({"shard_id": shard_id, "committed_offset": 1} for shard_id in (shard_ids or ())) or None,
        "load_advanced_options_detector_routing_state_cursor": lambda *_a, **_k: None,
        "AdvancedOptionsMarketStateConsumer": Consumer,
        "persist_advanced_options_market_state_slice_cursor": persist,
        "persist_c6_shard_state_cursor": lambda *_a, **k: effect("shard_state", k.get("shard_id")),
        "persist_c6_consumer_state_cursor": lambda *_a, **_k: None,
        "_persist_c6_market_progress_cursor":
            lambda *_a, **k: effect("progress", k["planned"].states[0].shard_id, str(k["state"])),
        "_snapshot_v3_resident_windows": lambda *_a, **k: effect("snapshot", k["normalized_offset"]),
        "_record_v3_resident_completion": lambda *_a, **_k: effect("completion"),
        "RawJournalReader": lambda *_a, **_k: object(),
        "PersistentRawJournalReader": KeptOpenReader,
        "_ResidentConsumerHoldController": lambda *_a, **_k: SimpleNamespace(apply=lambda _source: None),
        "_MarketStateShardChildren": _ThreadChildren,
        "_market_state_shard_child_payload": payload,
        "_market_state_checkpoint_offsets":
            lambda _p, _c, _g, shard_ids: {shard_id: stored.get(shard_id, 0) for shard_id in shard_ids},
        "canonical_sha256": lambda value: "sha-of-states",
    }.items():
        monkeypatch.setattr(roles_module, name, value)
    if roles_module.options_first_frame_start is _REAL_FIRST_FRAME:
        monkeypatch.setattr(roles_module, "options_first_frame_start", lambda *_a, **_k: (False, None))
    if roles_module.options_late_start_point is _REAL_LATE_POINT:
        monkeypatch.setattr(roles_module, "options_late_start_point", lambda *_a, **_k: None)
    report = roles_module._run_market_state(
        package={}, bundle={"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}}, binding=binding,
        provider=provider, environment=environment, stop_event=threading.Event(), session_state=object())
    return report, effects


def _writes(effects, shards):
    """What the role wrote, per shard, in each shard's own order, plus the completion offsets it reported."""
    per_shard = {
        shard_id: [item for item in effects
                   if item[0] in ("persist", "progress") and item[1] == shard_id]
        for shard_id in range(shards)
    }
    leases = sorted(item for item in effects if item[0] in ("acquire", "release"))
    snapshots = [item[1] for item in effects if item[0] == "snapshot"]
    return per_shard, leases, snapshots


@pytest.mark.parametrize("shards", [2, 3])
def test_role_with_the_switch_on_writes_what_the_one_loop_role_writes(monkeypatch, tmp_path, shards):
    off_report, off = _run_role(monkeypatch, tmp_path, {"REALTIME_V3_MARKET_STATE_LOOP": "V3"}, shards=shards)
    assert _ThreadChildren.instances == []                                   # unset: no children at all
    assert {item[2] for item in off if item[0] == "plan"} == {"shared"}
    on_report, on = _run_role(
        monkeypatch, tmp_path, {"REALTIME_V3_MARKET_STATE_LOOP": "V3", SWITCH: "ON"}, shards=shards)
    (children,) = _ThreadChildren.instances
    assert children.errors == [] and children.closed is True                 # drained: children told to finish
    assert {item[2] for item in on if item[0] == "plan"} == {"filtered"}
    off_writes, on_writes = _writes(off, shards), _writes(on, shards)
    assert on_writes[0] == off_writes[0]              # per shard: the slice under the same lease key, then READY
    assert on_writes[1] == off_writes[1]              # the same shard leases taken and released
    for shard_id in range(shards):
        assert [item[0] for item in on_writes[0][shard_id]] == ["persist", "progress", "progress"]
    # one completion writer: never an offset above the lowest stored shard checkpoint, and it ends at the same one
    assert set(on_writes[2]) <= {0, 1} and on_writes[2][-1] == off_writes[2][-1] == 1
    assert on_writes[2] == sorted(on_writes[2])
    expected = dict(off_report, state_sha256="sha-of-states")
    assert {key: value for key, value in on_report.items() if key != "shard_processes"} == expected
    assert on_report["shard_processes"] == {
        "restarts": {str(shard_id): 0 for shard_id in range(shards)},
        "exit_codes": {str(shard_id): 0 for shard_id in range(shards)},
    }


def test_role_without_the_v3_loop_or_with_an_unpicklable_payload_runs_the_one_loop(monkeypatch, tmp_path):
    _report, effects = _run_role(monkeypatch, tmp_path, {"REALTIME_V3_MARKET_STATE_LOOP": "P8", SWITCH: "ON"})
    assert _ThreadChildren.instances == [] and {item[2] for item in effects if item[0] == "plan"} == {"shared"}
    _report, effects = _run_role(
        monkeypatch, tmp_path, {"REALTIME_V3_MARKET_STATE_LOOP": "V3", SWITCH: "ON"}, payload_ok=False)
    assert _ThreadChildren.instances == [] and {item[2] for item in effects if item[0] == "plan"} == {"shared"}


def test_role_refuses_an_invalid_value(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match=SWITCH):
        _run_role(monkeypatch, tmp_path, {"REALTIME_V3_MARKET_STATE_LOOP": "V3", SWITCH: "TRUE"})


def _payload_arguments(source_flow):
    shard_map = _map(3)
    return dict(
        bundle={"a": 1}, environment={"X": "1"}, owner_id=UUID(int=1), journal_generation=UUID(int=2), late_point=None,
        binding=SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(
            cohort_id=UUID(int=3), source_flow=source_flow))),
        selection_plan=SimpleNamespace(generation_id=UUID(int=4), unpicklable=lambda: None),
        layout=roles_module._C6ShardLayout(shard_map, tuple(
            SimpleNamespace(shard_id=UUID(int=10 + index), unpicklable=lambda: None) for index in range(3))),
    )


def test_payload_carries_plain_values_only_and_a_child_rebuilds_the_same_layout():
    import pickle

    arguments = _payload_arguments(("flow", UUID(int=5)))
    payload = _REAL_PAYLOAD(**arguments)      # the plan and the shards hold unpicklable things: none of it is sent
    assert payload is not None and pickle.loads(pickle.dumps(payload)) == payload
    assert set(payload) == {
        "bundle", "environment", "journal_fast_read", "owner_id", "journal_generation", "late_point", "cohort_id",
        "source_flow", "shard_map", "shard_map_sha256", "persistent_shard_ids", "selection_generation_id"}
    assert payload["selection_generation_id"] == UUID(int=4) and payload["cohort_id"] == UUID(int=3)
    layout = roles_module._market_state_shard_child_layout(payload)
    assert layout.shard_map == arguments["layout"].shard_map
    assert [shard.shard_id for shard in layout.persistent_shards] == [UUID(int=10 + index) for index in range(3)]
    with pytest.raises(RuntimeError, match="another shard map"):
        roles_module._market_state_shard_child_layout(dict(payload, shard_map_sha256="0" * 64))
    without_plan = _REAL_PAYLOAD(**dict(arguments, selection_plan=None))
    assert without_plan["selection_generation_id"] is None


def test_a_spawned_child_reads_the_journal_the_way_its_parent_role_does(monkeypatch):
    """Nov 26 port onto main: r189 made the journal fast read a process flag the market-state role sets at start (no
    environment switch any more). A spawned child starts with fresh module state, so the payload carries the parent's
    setting and the child applies it before any reader is built."""
    import realtime.journal as journal

    monkeypatch.setattr(journal, "_PROCESS_FAST_READ", True)
    payload = _REAL_PAYLOAD(**_payload_arguments(("flow", UUID(int=5))))
    assert payload["journal_fast_read"] is True
    monkeypatch.setattr(journal, "_PROCESS_FAST_READ", False)      # what a freshly spawned child has
    assert roles_module._market_state_shard_child_read_mode(payload) is True
    assert journal.journal_fast_read_in_process() is True

    monkeypatch.setattr(journal, "_PROCESS_FAST_READ", False)      # a parent without it: the child stays as it is
    slow = _REAL_PAYLOAD(**_payload_arguments(("flow", UUID(int=5))))
    assert slow["journal_fast_read"] is False
    assert roles_module._market_state_shard_child_read_mode(slow) is False
    assert journal.journal_fast_read_in_process() is False


def test_payload_that_cannot_be_pickled_is_reported_and_refused(caplog):
    assert _REAL_PAYLOAD(**_payload_arguments(lambda: None)) is None
    assert "PAYLOAD_NOT_PICKLABLE" in caplog.text


# ---- the stop / finish signals: a child that died while waiting must not block the parent

def _wait_then_die(flag, ready):
    ready.set()
    flag.wait(60)


def test_setting_a_flag_never_blocks_after_a_child_was_killed_while_waiting_on_it():
    """The stage-2 finding: with multiprocessing.Event this `set()` never returned."""
    import multiprocessing
    import os
    import signal
    import time

    context = multiprocessing.get_context("spawn")
    flag, ready = roles_module._SharedFlag(), context.Event()
    child = context.Process(target=_wait_then_die, args=(flag, ready), daemon=True)
    child.start()
    assert ready.wait(60)
    time.sleep(0.3)                                    # it is inside flag.wait() now
    if hasattr(signal, "SIGKILL"):
        os.kill(child.pid, signal.SIGKILL)
    else:
        child.terminate()
    child.join(30)
    assert not child.is_alive()
    done = threading.Event()
    threading.Thread(target=lambda: (flag.set(), done.set()), daemon=True).start()
    assert done.wait(5), "set() blocked on a dead waiter"
    assert flag.is_set()


def test_flag_is_seen_by_a_spawned_child_and_wait_is_bounded():
    import multiprocessing
    import time

    flag = roles_module._SharedFlag()
    assert not flag.is_set()
    started = time.monotonic()
    assert flag.wait(0.2) is False and 0.15 <= time.monotonic() - started < 2
    context = multiprocessing.get_context("spawn")
    ready = context.Event()
    child = context.Process(target=_wait_then_die, args=(flag, ready), daemon=True)
    child.start()
    assert ready.wait(60)
    flag.set()
    child.join(30)
    assert child.exitcode == 0 and flag.wait(0) is True       # the child saw the parent's byte and left its wait


def test_supervisor_signals_are_shared_flags_not_events():
    children = roles_module._MarketStateShardChildren({"p": 1}, (0,), target=print, context=_FakeContext())
    assert type(children.stop) is roles_module._SharedFlag and type(children.finish) is roles_module._SharedFlag


# ---- the supervisor: restarts are logged with the shard and backed off

class _FakeProcess:
    def __init__(self, *, target, args, name, daemon):
        self.args, self.name, self.pid, self.exitcode, self._alive = args, name, 4242, None, False
        self.terminated = False

    def start(self):
        self._alive = True

    def is_alive(self):
        return self._alive

    def join(self, timeout=None):
        pass

    def terminate(self):
        self.terminated, self._alive, self.exitcode = True, False, -15

    def die(self, code):
        self._alive, self.exitcode = False, code


class _FakeContext:
    def __init__(self):
        self.processes = []

    def Process(self, **kwargs):
        process = _FakeProcess(**kwargs)
        self.processes.append(process)
        return process


def test_supervisor_restarts_a_dead_child_with_backoff_and_logs_each_restart(monkeypatch, caplog):
    clock = [100.0]
    monkeypatch.setattr(roles_module.time, "monotonic", lambda: clock[0])
    context = _FakeContext()
    children = roles_module._MarketStateShardChildren({"p": 1}, (0, 1, 2), target=print, context=context)
    children.supervise()
    assert [process.name for process in context.processes] == [f"market-state-shard-{n}" for n in (0, 1, 2)]
    assert all(process.args[:2] == ({"p": 1}, shard) for shard, process in enumerate(context.processes))
    children.supervise()
    assert len(context.processes) == 3                                         # alive: nothing started
    context.processes[1].die(1)
    children.supervise()                                                       # death seen, restart in 1 s
    assert len(context.processes) == 3 and children.restarts == {0: 0, 1: 1, 2: 0}
    assert "shard_child_exit shard=1 exitcode=1 restart=1 next_in=1s" in caplog.text
    clock[0] += 0.5
    children.supervise()
    assert len(context.processes) == 3
    clock[0] += 0.6
    children.supervise()
    assert len(context.processes) == 4 and context.processes[3].args[1] == 1
    assert "shard_child_start shard=1 pid=4242 restart=1" in caplog.text
    delays = []
    for _ in range(6):                                                         # it keeps dying: 2, 4, 8, 16, 30, 30 s
        context.processes[-1].die(3)
        children.supervise()
        delays.append(caplog.text.rsplit("next_in=", 1)[1].split("s")[0])
        clock[0] += 31
        children.supervise()
    assert delays == ["2", "4", "8", "16", "30", "30"] and children.restarts[1] == 7
    clock[0] += 61                                                             # a minute alive: back to 1 s
    children.supervise()
    context.processes[-1].die(9)
    children.supervise()
    assert caplog.text.rsplit("next_in=", 1)[1].startswith("1s")
    codes = children.close(finished=True)
    # shard 1 is waiting for its restart, so it has no process to report; the two live ones are stopped
    assert children.finish.is_set() and children.stop.is_set() and set(codes) == {0, 2}
    assert all(process.terminated for process in context.processes[:1] + context.processes[2:3])
