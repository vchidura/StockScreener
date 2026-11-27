"""Nov 24, gate (a) for REALTIME_V3_MARKET_STATE_SHARD_PROCESSES: where the shard children start.

The start point is the R67 late start (permanent with the V3 loop since r189): two minutes before now, offset 0 for an
empty journal. Since switch batch 2 there is no first-frame start any more (REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME
is ignored: it never applied live). The decision is made once, in the role, before the shard-process branch.

Written during the stage-2 gate; part of the image from the build that added the start-path log lines.
"""
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_p8_roles as roles_module
from realtime.materialization import MaterializerShardMap
from tests.realtime import test_market_state_shard_processes_nov24 as base

UTC = timezone.utc
SWITCH = roles_module.MARKET_STATE_SHARD_PROCESSES_ENVIRONMENT
FIRST_FRAME_KEY = "REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME"  # retired (switch batch 2): ignored
ON = {"REALTIME_V3_MARKET_STATE_LOOP": "V3", SWITCH: "ON", "REALTIME_V3_OPTIONS_LATE_START": "ON",
      FIRST_FRAME_KEY: "ON"}
STARTED = datetime(2026, 11, 24, 14, 30, 5, tzinfo=UTC)
LATE = (datetime(2026, 11, 24, 15, 58, tzinfo=UTC), 40, 70)      # cutoff, raw offset, event offset


def _start(monkeypatch, *, late=LATE):
    calls = {"late_point": 0}

    def late_point(_path):
        calls["late_point"] += 1
        return late

    # Late start is permanent with the V3 loop since r189 (there is no options_late_start_enabled any more), and the
    # first-frame start is gone since switch batch 2 (no options_first_frame_start any more).
    assert not hasattr(roles_module, "options_first_frame_start")
    monkeypatch.setattr(roles_module, "options_late_start_point", late_point)
    return calls


def test_an_empty_journal_gives_no_late_point_and_every_child_starts_at_offset_zero(monkeypatch, tmp_path):
    calls = _start(monkeypatch, late=(LATE[0], 0, 0))
    report, effects = base._run_role(monkeypatch, tmp_path, dict(ON), shards=3)
    (children,) = base._ThreadChildren.instances
    assert calls == {"late_point": 1}                               # decided once, in the parent
    assert children.payload["late_point"] is None                   # every child: no late point -> offset 0
    assert children.errors == [] and report["status"] == "COMPLETE"
    assert sorted(item[1] for item in effects if item[0] == "persist") == [0, 1, 2]     # first slices of every shard


@pytest.mark.parametrize("old", [None, "OFF", "ON", "junk"])
def test_the_late_point_is_computed_once_and_handed_to_every_child_whatever_the_retired_key_says(monkeypatch, tmp_path,
                                                                                                 old):
    calls = _start(monkeypatch)
    environment = {key: value for key, value in ON.items() if key != FIRST_FRAME_KEY}
    if old is not None:
        environment[FIRST_FRAME_KEY] = old
    report, _effects = base._run_role(monkeypatch, tmp_path, environment, shards=3)
    (children,) = base._ThreadChildren.instances
    assert calls == {"late_point": 1}                               # once, however many shards
    assert children.payload["late_point"] == LATE and children.errors == [] and report["status"] == "COMPLETE"


# ---- one child, driven directly: which offset it starts reading at

def _child(monkeypatch, tmp_path, *, late_point, stored_offset):
    shard_map = MaterializerShardMap("test-isolated-market-state-v1", 2, ((101, 0), (202, 1)))
    generation = UUID(int=2)
    registration = SimpleNamespace(journal_generation=generation, normalized_committed_offset=500, status="WRITING")
    reads, built = [], {}
    stop, finish = threading.Event(), threading.Event()

    def read(offset, *, shard_id, limit):
        reads.append((offset, shard_id))
        stop.set()                                                 # one pass is enough
        return (), offset

    source = SimpleNamespace(registration=registration, path=tmp_path / "options.sqlite",
                             read_normalized_shard_after=read, set_read_limits=lambda **_k: None)

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Leases:
        def __init__(self, _provider):
            pass

        def acquire(self, *_a, **_k):
            return 4

        def renew(self, *_a, **_k):
            return True

        def release(self, *_a, **_k):
            built["released"] = True

    class Consumer:
        def __init__(self, *, states, owned_shard_ids, owner_epoch, **_kwargs):
            built["states"], built["owner_epoch"] = states, owner_epoch
            self.committed_offset = 0 if states is None else states[0].scanned_offset

    stored = None if stored_offset is None else (SimpleNamespace(scanned_offset=stored_offset, shard_id=1),)
    for name, value in {
        "_registration": lambda *_a, **_k: registration,
        "_journal_root": lambda *_a, **_k: tmp_path,
        "AdvancedOptionsJournalSource": lambda **_k: source,
        "AdvancedOptionsPostgresLeasePort": Leases,
        "load_advanced_options_market_state_cursor": lambda *_a, **_k: stored,
        "AdvancedOptionsMarketStateConsumer": Consumer,
    }.items():
        monkeypatch.setattr(roles_module, name, value)
    payload = {
        "bundle": {"orchestration": {}}, "environment": {}, "owner_id": UUID(int=3), "journal_generation": generation,
        "late_point": late_point, "cohort_id": UUID(int=1), "source_flow": SimpleNamespace(journal_generation=generation),
        "shard_map": (shard_map.version, shard_map.shard_count, shard_map.assignments),
        "shard_map_sha256": shard_map.sha256, "persistent_shard_ids": (UUID(int=5), UUID(int=6)),
        "selection_generation_id": UUID(int=4),
    }
    roles_module._run_market_state_shard_child(provider=Provider(), payload=payload, shard_id=1, stop=stop, finish=finish)
    return reads, built


def test_child_without_a_checkpoint_and_without_a_late_point_starts_at_offset_zero(monkeypatch, tmp_path):
    reads, built = _child(monkeypatch, tmp_path, late_point=None, stored_offset=None)
    assert built["states"] is None and reads == [(0, 1)] and built["released"]


def test_child_without_a_checkpoint_starts_at_the_late_point(monkeypatch, tmp_path):
    reads, built = _child(monkeypatch, tmp_path, late_point=LATE, stored_offset=None)
    (state,) = built["states"]
    assert (state.shard_id, state.scanned_offset, state.quotes, state.trades) == (1, 70, (), ())
    assert reads == [(70, 1)]                                       # the first read follows the late point


def test_child_with_a_checkpoint_resumes_from_it_and_ignores_the_late_point(monkeypatch, tmp_path):
    reads, built = _child(monkeypatch, tmp_path, late_point=LATE, stored_offset=333)
    assert built["states"][0].scanned_offset == 333 and reads == [(333, 1)] and built["owner_epoch"] == 4


# ---- the parent: windows cut before a late start are left alone, as in the one-loop role

def _parent(monkeypatch, tmp_path, *, late_point, stored):
    shard_map = MaterializerShardMap("test-isolated-market-state-v1", 2, ((101, 0), (202, 1)))
    generation = UUID(int=2)
    registration = SimpleNamespace(journal_generation=generation, normalized_committed_offset=1, status="DRAINING")
    snapshots = []

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Children:
        def __init__(self, payload, shard_ids):
            self.restarts = {shard_id: 0 for shard_id in shard_ids}

        def supervise(self):
            stored.update({0: 1, 1: 1})                             # both shards reach the journal's end

        def close(self, *, finished):
            return {0: 0, 1: 0}

    class Reader:
        def __init__(self, *_a, **_k):
            pass

        def close(self):
            pass

    for name, value in {
        "_registration": lambda *_a, **_k: registration,
        "_market_state_checkpoint_offsets": lambda _p, _c, _g, shard_ids: {s: stored.get(s, 0) for s in shard_ids},
        "_snapshot_v3_resident_windows": lambda *_a, **k: snapshots.append(
            (k["normalized_offset"], k.get("minimum_cutoff"))),
        "_record_v3_resident_completion": lambda *_a, **_k: None,
        "load_advanced_options_market_state_cursor": lambda *_a, **_k: ("s0", "s1"),
        "PersistentRawJournalReader": Reader, "RawJournalReader": Reader,
        "canonical_sha256": lambda _value: "sha",
    }.items():
        monkeypatch.setattr(roles_module, name, value)
    binding = SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(cohort_id=UUID(int=1))))
    report = roles_module._run_market_state_shard_parent(
        payload={}, bundle={"orchestration": {}}, binding=binding, provider=Provider(), stop_event=threading.Event(),
        owner_epoch=1, registration=registration,
        source=SimpleNamespace(path=tmp_path / "options.sqlite", registration=registration),
        hold_controller=None, hold_recorder=None, selection_plan=None,
        layout=roles_module._C6ShardLayout(shard_map, ()), detector_router=None, late_point=late_point,
        late_cutoff=None, single_pass=False, children_factory=Children)
    return report, snapshots


def test_parent_skips_windows_cut_before_a_late_start_when_a_shard_had_no_checkpoint(monkeypatch, tmp_path):
    report, snapshots = _parent(monkeypatch, tmp_path, late_point=LATE, stored={})
    assert report["status"] == "COMPLETE" and snapshots and all(cutoff == LATE[0] for _offset, cutoff in snapshots)


def test_parent_keeps_every_window_when_the_shards_resume_from_checkpoints(monkeypatch, tmp_path):
    _report, snapshots = _parent(monkeypatch, tmp_path, late_point=LATE, stored={0: 1, 1: 1})
    assert snapshots and all(cutoff is None for _offset, cutoff in snapshots)      # nothing is skipped on a restart


def test_parent_with_no_late_point_skips_nothing(monkeypatch, tmp_path):
    _report, snapshots = _parent(monkeypatch, tmp_path, late_point=None, stored={})
    assert snapshots and all(cutoff is None for _offset, cutoff in snapshots)
