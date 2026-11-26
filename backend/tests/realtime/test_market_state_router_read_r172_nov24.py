"""Nov 24 (r172): REALTIME_V3_MARKET_STATE_ROUTER_READ.

With shard processes ON the parent reads the stream a second time for the detector router; in the Nov 20 replay that
read made the parent the busiest process (61 % of the one loop's CPU). LEAN feeds the router from a read of only the
columns it uses. Unset / FULL is r171 as gated. The router's state must be the same either way."""
import threading
from contextlib import contextmanager
from dataclasses import fields, replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_p8_roles as roles_module
from realtime.advanced_options_consumers import (
    AdvancedOptionsBoundedDetectorRouter, advanced_options_detector_routing_state_payload,
)
from realtime.contracts import MarketChannel
from realtime.journal import NormalizedJournalRecord, PersistentRawJournalReader, RawJournalReader
from realtime.materialization import MaterializerShardMap
from tests.realtime.test_advanced_options_consumers import NOW, _normalized_record, _routing_allocation, _source

SWITCH = roles_module.MARKET_STATE_ROUTER_READ_ENVIRONMENT
ROUTER_FIELDS = ("event_offset", "provider_symbol", "event_kind", "event_at", "size", "details_json")
KEPT = ROUTER_FIELDS + ("normalizer_version",)


def _view(record):
    """What the lean read returns for an event: the router's fields and the normalizer version, nothing else."""
    return NormalizedJournalRecord(**{
        field.name: getattr(record, field.name) if field.name in KEPT else None
        for field in fields(NormalizedJournalRecord)
    })


def test_switch_values():
    mode = roles_module.market_state_router_read_mode
    assert mode({}) == "FULL" and mode(None) == "FULL"
    for value in ("", " full ", "FULL"):
        assert mode({SWITCH: value}) == "FULL"
    assert mode({SWITCH: " lean "}) == "LEAN"
    with pytest.raises(ValueError, match=SWITCH):
        mode({SWITCH: "ON"})


@pytest.mark.parametrize("reader_factory", [RawJournalReader, PersistentRawJournalReader])
def test_lean_read_returns_the_same_events_with_only_the_router_fields(tmp_path, reader_factory):
    _control, source = _source(tmp_path)
    source._reader = reader_factory(source.path, fast_read=True)
    full = tuple(source.read_normalized_after(0, limit=1000))
    lean = tuple(source.read_normalized_router_view_after(0, limit=1000))
    assert len(lean) == len(full) >= 2
    for record, view in zip(full, lean):
        assert isinstance(view, NormalizedJournalRecord)
        assert view == _view(record)                      # the kept fields equal the full read's, the rest None
        assert view.event_at.tzinfo is not None and view.event_kind in (MarketChannel.QUOTE, MarketChannel.TRADE)
    assert {view.event_kind for view in lean} == {MarketChannel.QUOTE, MarketChannel.TRADE}
    assert any(view.size is not None and type(view.size) is Decimal for view in lean)
    # the same paging as the full read
    assert tuple(source.read_normalized_router_view_after(0, limit=1)) == lean[:1]
    assert tuple(source.read_normalized_router_view_after(lean[0].event_offset, limit=1000)) == lean[1:]
    assert tuple(source.read_normalized_router_view_after(lean[-1].event_offset, limit=1000)) == ()
    for bad in (dict(limit=0), dict(limit=10_001)):
        with pytest.raises(ValueError):
            source.read_normalized_router_view_after(0, **bad)
    with pytest.raises(ValueError):
        source.read_normalized_router_view_after(-1, limit=10)


def test_lean_read_applies_the_hold_and_the_identity_checks_of_the_full_read(tmp_path):
    _control, source = _source(tmp_path)
    full = tuple(source.read_normalized_after(0, limit=1000))
    head = full[-1].event_offset
    source.set_read_limits(raw_offset=None, event_offset=1)
    assert [r.event_offset for r in source.read_normalized_router_view_after(0, limit=1000)] == [1]
    assert tuple(source.read_normalized_router_view_after(1, limit=1000)) == ()               # held at the barrier
    source.set_read_limits(raw_offset=None, event_offset=None)
    source.registration = replace(source.registration, normalized_committed_offset=head - 1)   # DRAINING fixture
    with pytest.raises(ValueError, match="exceeds durable offset"):
        source.read_normalized_router_view_after(0, limit=1000)
    with pytest.raises(ValueError, match="exceeds durable offset"):
        tuple(source.read_normalized_after(0, limit=1000))                                     # as the full read does
    source.registration = replace(source.registration, normalized_committed_offset=head, normalizer_version="other")
    with pytest.raises(ValueError, match="identity mismatch"):
        source.read_normalized_router_view_after(0, limit=1000)
    source.registration = replace(source.registration, normalizer_version=full[0].normalizer_version)
    source.generation = UUID(int=7)                                                            # another journal
    with pytest.raises(ValueError, match="identity mismatch"):
        source.read_normalized_router_view_after(0, limit=1000)


def test_router_reaches_the_same_state_from_the_lean_view_as_from_full_records():
    allocation, first, second, third = _routing_allocation()
    records = []
    for offset in range(1, 61):
        ticker = (first, second, third)[offset % 3].contract_ticker
        kind = MarketChannel.TRADE if offset % 4 == 0 else MarketChannel.QUOTE
        records.append(_normalized_record(
            offset, ticker, kind, NOW + timedelta(milliseconds=offset * 90),
            size=Decimal(offset % 7 + 1) if kind is MarketChannel.TRADE else None,
        ))
    records = tuple(records)
    views = tuple(_view(record) for record in records)

    def run(batches):
        router = AdvancedOptionsBoundedDetectorRouter(allocation=allocation)
        invocations = []
        for batch in batches:
            routed = router.process(batch)
            invocations.extend(routed.invocations)
            router = AdvancedOptionsBoundedDetectorRouter(allocation=allocation, state=routed.state)
        return router.state, tuple(invocations)

    full_state, full_invocations = run((records[:25], records[25:26], records[26:]))
    lean_state, lean_invocations = run((views[:25], views[25:26], views[26:]))
    assert lean_state == full_state and lean_invocations == full_invocations
    assert advanced_options_detector_routing_state_payload(lean_state) == \
        advanced_options_detector_routing_state_payload(full_state)
    assert full_state.scanned_event_count == 60 and full_state.detector_invocation_counts
    assert full_state.processed_detail_bytes == 60 * len('{"fixture":true}')
    mixed_state, _ = run((records[:30], views[30:]))                 # a restart from FULL into LEAN mid-session
    assert mixed_state == full_state


# ---- the parent picks the read by the switch; nothing else of the role changes

def _parent(monkeypatch, tmp_path, router_read):
    allocation, first, second, third = _routing_allocation()
    shard_map = MaterializerShardMap("test-isolated-market-state-v1", 2, ((101, 0), (202, 1)))
    generation = UUID(int=2)
    registration = SimpleNamespace(journal_generation=generation, normalized_committed_offset=4, status="DRAINING")
    records = tuple(
        _normalized_record(offset, (first, second, third)[offset % 3].contract_ticker, MarketChannel.QUOTE,
                           NOW + timedelta(milliseconds=offset * 120))
        for offset in range(1, 5))
    calls, persisted = [], []

    def reader(name, rows):
        def read(offset, *, limit):
            calls.append((name, offset))
            return tuple(row for row in rows if row.event_offset > offset)[:limit]
        return read

    source = SimpleNamespace(
        path=tmp_path / "options.sqlite", registration=registration,
        read_normalized_after=reader("FULL", records),
        read_normalized_router_view_after=reader("LEAN", tuple(_view(record) for record in records)))

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Children:
        def __init__(self, payload, shard_ids):
            self.restarts = {shard_id: 0 for shard_id in shard_ids}

        def supervise(self):
            pass

        def close(self, *, finished):
            return {0: 0, 1: 0}

    class Reader:
        def __init__(self, *_a, **_k):
            pass

        def close(self):
            pass

    for name, value in {
        "_registration": lambda *_a, **_k: registration,
        "_market_state_checkpoint_offsets": lambda _p, _c, _g, shard_ids: {s: 4 for s in shard_ids},
        "_snapshot_v3_resident_windows": lambda *_a, **_k: None,
        "_record_v3_resident_completion": lambda *_a, **_k: None,
        "load_advanced_options_market_state_cursor": lambda *_a, **_k: ("s0", "s1"),
        "persist_advanced_options_detector_routing_state_cursor": lambda _cursor, *, state, **_k: persisted.append(state),
        "PersistentRawJournalReader": Reader, "RawJournalReader": Reader,
    }.items():
        monkeypatch.setattr(roles_module, name, value)
    binding = SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(cohort_id=UUID(int=1))))
    report = roles_module._run_market_state_shard_parent(
        payload={}, bundle={"orchestration": {}}, binding=binding, provider=Provider(), stop_event=threading.Event(),
        owner_epoch=1, registration=registration, source=source, hold_controller=None, hold_recorder=None,
        selection_plan=SimpleNamespace(generation_id=UUID(int=9)),
        layout=roles_module._C6ShardLayout(shard_map, ()),
        detector_router=AdvancedOptionsBoundedDetectorRouter(allocation=allocation),
        late_point=None, late_cutoff=None, single_pass=False, children_factory=Children,
        **({} if router_read is None else {"router_read": router_read}))
    return report, calls, persisted


def test_parent_feeds_the_router_from_the_full_read_by_default_and_from_the_lean_read_when_set(monkeypatch, tmp_path, caplog):
    default_report, default_calls, default_states = _parent(monkeypatch, tmp_path, None)
    full_report, full_calls, full_states = _parent(monkeypatch, tmp_path, "FULL")
    assert {name for name, _offset in default_calls} == {name for name, _offset in full_calls} == {"FULL"}
    assert "router_read" not in caplog.text                         # r171's lines only
    lean_report, lean_calls, lean_states = _parent(monkeypatch, tmp_path, "LEAN")
    assert {name for name, _offset in lean_calls} == {"LEAN"}
    assert [offset for _name, offset in lean_calls] == [offset for _name, offset in full_calls]
    assert "advanced_options_market_state_router_read mode=LEAN" in caplog.text
    assert lean_states == full_states == default_states and len(full_states) == 1
    assert lean_states[0].committed_event_offset == 4 and lean_states[0].scanned_event_count == 4
    assert lean_report == full_report == default_report            # evidence, router counters included
    assert full_report["detector_routing"]["scanned_event_count"] == 4


def test_role_refuses_an_invalid_router_read_value_only_when_shard_processes_are_on(monkeypatch, tmp_path):
    from tests.realtime import test_market_state_shard_processes_nov24 as base

    shards_switch = roles_module.MARKET_STATE_SHARD_PROCESSES_ENVIRONMENT
    with pytest.raises(ValueError, match=SWITCH):
        base._run_role(monkeypatch, tmp_path, {"REALTIME_V3_MARKET_STATE_LOOP": "V3", shards_switch: "ON", SWITCH: "FAST"})
    # the one-loop role never reads the switch
    report, _effects = base._run_role(monkeypatch, tmp_path, {"REALTIME_V3_MARKET_STATE_LOOP": "V3", SWITCH: "FAST"})
    assert report["status"] == "COMPLETE" and base._ThreadChildren.instances == []
