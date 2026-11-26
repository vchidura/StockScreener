"""G102 R102 follow-up (Nov 19 night): role-loop parity of REALTIME_V3_RESIDENT_HOLD_RECORD OFF vs RECORD.

The real `_run_market_state` (P8 and V3 loops) and `_run_flow` loops run with the stages_v5 catalog (so the resident hold
is applied every pass) and a scripted hold controller, once with the key OFF and once with RECORD. Everything the loop
does must be identical: the returned report/evidence, persisted slices and progress, flushes, lease releases and hold
applications. RECORD only adds RESIDENT_HOLD_RECORD lines and, when the consumer is past the applied hold, one FAULT."""

import json
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_p8_roles as roles_module
from realtime.advanced_options_hold_record import RESIDENT_HOLD_RECORD_EVENT, RESIDENT_HOLD_RECORD_SETTING
from realtime.advanced_options_resident_barrier import ResidentConsumerHold
from realtime.fault_journal import parse_fault_line
from realtime.materialization import MaterializerShardMap
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5

UTC = timezone.utc
WINDOW = UUID("d6bc781e-60c0-5d42-a5a5-02a66343a295")
CUTOFF = datetime.now(UTC) - timedelta(seconds=30)  # past: the hold is fixed


def _hold(raw, event):
    return ResidentConsumerHold(equity_cutoff=CUTOFF - timedelta(minutes=5), target_window_id=WINDOW, cutoff=CUTOFF,
                                deadline=CUTOFF + timedelta(minutes=5), raw_offset=raw, normalized_offset=event)


class _Controller:
    """Stands in for `_ResidentConsumerHoldController`: the same hold every pass, every application logged."""

    calls: list = []
    hold = None

    def __init__(self, provider, bundle, source):
        pass

    def apply(self, source):
        type(self).calls.append(("apply", None if self.hold is None else self.hold.normalized_offset))
        return self.hold


def _without_record(err):
    return [line for line in err.splitlines()
            if not line.startswith(RESIDENT_HOLD_RECORD_EVENT + " ") and not parse_fault_line(line)]


def _split(err):
    lines = err.splitlines()
    records = [json.loads(line.split(" ", 1)[1]) for line in lines if line.startswith(RESIDENT_HOLD_RECORD_EVENT + " ")]
    faults = [parse_fault_line(line) for line in lines if parse_fault_line(line)]
    return records, faults


# --- market-state ------------------------------------------------------------------------------------------------------

def _run_market_state(monkeypatch, tmp_path, loop, mode, hold):
    if mode is None:
        monkeypatch.delenv(RESIDENT_HOLD_RECORD_SETTING, raising=False)
    else:
        monkeypatch.setenv(RESIDENT_HOLD_RECORD_SETTING, mode)
    _Controller.calls, _Controller.hold = [], hold
    cohort_id = UUID("11111111-1111-1111-1111-111111111111")
    generation = UUID("22222222-2222-2222-2222-222222222222")
    shard_map = MaterializerShardMap("test-isolated-market-state-v1", 2, ((101, 0), (202, 1)))
    registration = SimpleNamespace(journal_generation=generation, normalized_committed_offset=1, status="DRAINING")
    source = SimpleNamespace(registration=registration, path=tmp_path / "options.sqlite",
                             read_normalized_after=lambda *_args, **_kwargs: ())
    binding = SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(
        cohort_id=cohort_id, source_flow=SimpleNamespace(journal_generation=generation))))
    selection_plan = SimpleNamespace(generation_id=UUID("44444444-4444-4444-4444-444444444444"),
                                     admission_profile_version="test-no-router")
    layout = roles_module._C6ShardLayout(shard_map, (
        SimpleNamespace(shard_id=UUID("55555555-5555-5555-5555-555555555555")),
        SimpleNamespace(shard_id=UUID("66666666-6666-6666-6666-666666666666"))))
    effects = []

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Leases:
        def __init__(self, _provider):
            pass

        def acquire(self, *_args, **_kwargs):
            return 1

        def renew(self, *_args, **_kwargs):
            return True

        def release(self, resource, _owner_id, _owner_epoch):
            effects.append(("release", resource))

    class Consumer:
        def __init__(self, *args, owned_shard_ids, **kwargs):
            self.shard_id = owned_shard_ids[0]
            self.committed_offset = 0
            self.states = ({"shard_id": self.shard_id, "committed_offset": 0},)

        def plan_slice(self, *, maximum_records, **shared):
            return SimpleNamespace(record_count=int(self.committed_offset == 0),
                                   states=(SimpleNamespace(shard_id=self.shard_id),),
                                   checkpoints=(SimpleNamespace(committed_offset=1),),
                                   dirty_instrument_ids=(frozenset(),), shard_map=shard_map,
                                   state_sha256=f"state-{self.shard_id}")

        def commit_slice(self, _planned):
            self.committed_offset = 1
            self.states = ({"shard_id": self.shard_id, "committed_offset": 1},)

    monotonic = [0.0]

    def next_monotonic():
        monotonic[0] += 2.0
        return monotonic[0]

    class KeptOpenReader:
        def __init__(self, *_args, **_kwargs):
            pass

        def close(self):
            pass

    owner_id = UUID("33333333-3333-3333-3333-333333333333")
    for name, value in {
        "_lease": lambda *_a, **_k: (owner_id, 1),
        "_wait_registration": lambda *_a, **_k: registration,
        "_registration": lambda *_a, **_k: registration,
        "_journal_root": lambda *_a, **_k: tmp_path,
        "AdvancedOptionsJournalSource": lambda **_k: source,
        "_selection_plan": lambda *_a, **_k: selection_plan,
        "_shard_layout": lambda *_a, **_k: layout,
        "AdvancedOptionsPostgresLeasePort": Leases,
        "load_advanced_options_market_state_cursor": lambda *_a, **_k: None,
        "load_advanced_options_detector_routing_state_cursor": lambda *_a, **_k: None,
        "AdvancedOptionsMarketStateConsumer": Consumer,
        "persist_advanced_options_market_state_slice_cursor":
            lambda *_a, planned, **_k: effects.append(("persist", planned.states[0].shard_id)),
        "persist_c6_shard_state_cursor": lambda *_a, **k: effects.append(("shard_state", k.get("shard_id"))),
        "persist_c6_consumer_state_cursor": lambda *_a, **_k: None,
        "_persist_c6_market_progress_cursor":
            lambda *_a, **k: effects.append(("progress", k["planned"].states[0].shard_id, str(k["state"]))),
        "_snapshot_v3_resident_windows":
            lambda *_a, **k: effects.append(("snapshot", k["normalized_offset"])),
        "_record_v3_resident_completion": lambda *_a, **_k: effects.append(("completion",)),
        "RawJournalReader": lambda *_a, **_k: object(),
        "PersistentRawJournalReader": KeptOpenReader,
        "_ResidentConsumerHoldController": _Controller,
        # The R67 late start is permanent on the V3 loop since r189: an empty journal (no late point, no first-frame
        # start) skips no window, so the V3 loop keeps the P8 loop's outcome.
        "options_first_frame_start": lambda *_a, **_k: (False, None),
        "options_late_start_point": lambda *_a, **_k: None,
    }.items():
        monkeypatch.setattr(roles_module, name, value)
    monkeypatch.setattr(roles_module.time, "monotonic", next_monotonic)
    report = roles_module._run_market_state(
        package={}, bundle={"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}}, binding=binding,
        provider=Provider(), environment={"REALTIME_V3_MARKET_STATE_LOOP": loop}, stop_event=threading.Event(),
        session_state=object())
    return report, effects, list(_Controller.calls)


@pytest.mark.parametrize("loop", ["P8", "V3"])
@pytest.mark.parametrize("hold_event", [0, 1])  # 0: the consumer passes the applied hold; 1: it stops on it
def test_market_state_loop_is_the_same_with_the_record_on(monkeypatch, tmp_path, capsys, loop, hold_event):
    hold = _hold(raw=1, event=hold_event)
    off = _run_market_state(monkeypatch, tmp_path, loop, None, hold)
    off_err = capsys.readouterr().err
    assert _without_record(off_err) == off_err.splitlines()  # OFF: not one record or fault line
    explicit_off = _run_market_state(monkeypatch, tmp_path, loop, "OFF", hold)
    assert capsys.readouterr().err == off_err
    record = _run_market_state(monkeypatch, tmp_path, loop, "RECORD", hold)
    record_err = capsys.readouterr().err
    assert _without_record(record_err) == off_err.splitlines()  # the role's own output unchanged
    records, faults = _split(record_err)
    assert off == explicit_off == record  # report, every effect in order, every hold application
    assert off[0]["normalized_end_offset"] == 1 and off[2] and all(call == ("apply", hold_event) for call in off[2])
    assert records[0]["event"] == "TARGET" and records[0]["role"] == "MARKET_STATE"
    if hold_event == 0:
        assert [record["event"] for record in records] == ["TARGET", "CONSUMER_PAST_HOLD"]
        assert len(faults) == 1 and faults[0]["kind"] == "CONSUMER_PAST_HOLD"
        assert records[1]["past"] == [{"offset": "normalized", "consumer": 1, "limit": 0}]
    else:
        assert [record["event"] for record in records] == ["TARGET"] and faults == []


def test_market_state_role_refuses_an_invalid_value(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match=RESIDENT_HOLD_RECORD_SETTING):
        _run_market_state(monkeypatch, tmp_path, "V3", "ON", _hold(raw=1, event=1))


# --- flow --------------------------------------------------------------------------------------------------------------

def _run_flow(monkeypatch, tmp_path, mode, hold):
    if mode is None:
        monkeypatch.delenv(RESIDENT_HOLD_RECORD_SETTING, raising=False)
    else:
        monkeypatch.setenv(RESIDENT_HOLD_RECORD_SETTING, mode)
    _Controller.calls, _Controller.hold = [], hold
    generation = UUID("22222222-2222-2222-2222-222222222222")
    registration = SimpleNamespace(journal_generation=generation, normalized_committed_offset=7,
                                   raw_committed_offset=3, status="DRAINING")
    source = SimpleNamespace(registration=registration, path=tmp_path / "options.sqlite")
    effects = []

    class Consumer:
        fed_offset = 0
        checkpointed_offset = 0

        def backlog(self):
            return 0

        def flush(self, *, reason, full):
            effects.append(("flush", reason, self.fed_offset))
            self.checkpointed_offset = self.fed_offset

        def finish(self):
            effects.append(("finish", self.fed_offset))
            self.checkpointed_offset = self.fed_offset

    consumer = Consumer()
    session = SimpleNamespace(consumer=consumer, late_cutoff=None)
    runner_environment = SimpleNamespace(options_flow_state=SimpleNamespace(session=None),
                                         options_flow_settings=SimpleNamespace(shard_count=2))

    def runner(_context):
        runner_environment.options_flow_state.session = session
        consumer.fed_offset = min(consumer.fed_offset + 1, 3)
        effects.append(("run", consumer.fed_offset))
        return SimpleNamespace(state="COMPLETE", reason_codes=(), evidence_ref=None)

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Reconciler:
        def __init__(self, **_kwargs):
            self.minimum_snapshot_at = None

        def apply(self, _consumer):
            return []

    class KeptOpenReader:
        def __init__(self, *_args, **_kwargs):
            pass

        def close(self):
            pass

    control = SimpleNamespace(
        source_flow=SimpleNamespace(journal_generation=generation), plan_id=UUID(int=5), cohort_id=UUID(int=6),
        receipts=SimpleNamespace(options_input_ready=SimpleNamespace(spec=SimpleNamespace(cutoff=CUTOFF))))
    binding = SimpleNamespace(window_id=UUID(int=7), enrollment=SimpleNamespace(control_plane=control))
    for name, value in {
        "_lease": lambda *_a, **_k: (UUID(int=8), 1),
        "_wait_registration": lambda *_a, **_k: registration,
        "_registration": lambda *_a, **_k: registration,
        "_journal_root": lambda *_a, **_k: tmp_path,
        "AdvancedOptionsJournalSource": lambda **_k: source,
        "_selection_plan": lambda *_a, **_k: None,
        "_shard_layout": lambda *_a, **_k: None,
        "_flow_environment": lambda *_a, **_k: (runner_environment, SimpleNamespace(),
                                                SimpleNamespace(sha256="policy")),
        "_flow_unavailable_payload": lambda *_a, **_k: [],
        "PostgresOrchestrationRepository": lambda *_a, **_k: SimpleNamespace(load_plan=lambda *_a: object()),
        "StageContext": lambda **kwargs: SimpleNamespace(**kwargs),
        "WindowRecord": lambda *args: args,
        "options_flow_runner": lambda *_a, **_k: runner,
        "flow_loop_mode": lambda *_a, **_k: "V3",
        "_FlowVolumeBaselineReconciler": Reconciler,
        "PersistentRawJournalReader": KeptOpenReader,
        "RawJournalReader": lambda *_a, **_k: object(),
        "_snapshot_v3_resident_windows":
            lambda *_a, **k: effects.append(("snapshot", k["raw_offset"], k.get("flow_checkpoint_offset"))),
        "_persist_c6_flow_consumers_cursor":
            lambda *_a, **k: effects.append(("c6_flow", k["committed_offset"])),
        "_record_v3_resident_completion": lambda *_a, **_k: effects.append(("completion",)),
        "_ResidentConsumerHoldController": _Controller,
    }.items():
        monkeypatch.setattr(roles_module, name, value)
    stop = threading.Event()
    monkeypatch.setattr(stop, "wait", lambda *_a, **_k: False)
    evidence = roles_module._run_flow(
        package={"package_nonce": "n", "window": {"stop_utc": (CUTOFF + timedelta(hours=1)).isoformat()}},
        bundle={"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}}, binding=binding,
        provider=Provider(), environment={}, stop_event=stop, session_state=None)
    return evidence, effects, list(_Controller.calls)


@pytest.mark.parametrize("hold_raw", [2, 3])  # 2: the consumer is fed past the applied hold; 3: it stops on it
def test_flow_loop_is_the_same_with_the_record_on(monkeypatch, tmp_path, capsys, hold_raw):
    hold = _hold(raw=hold_raw, event=7)
    off = _run_flow(monkeypatch, tmp_path, None, hold)
    off_err = capsys.readouterr().err
    assert _without_record(off_err) == off_err.splitlines()
    explicit_off = _run_flow(monkeypatch, tmp_path, "OFF", hold)
    assert capsys.readouterr().err == off_err
    record = _run_flow(monkeypatch, tmp_path, "RECORD", hold)
    record_err = capsys.readouterr().err
    assert _without_record(record_err) == off_err.splitlines()
    records, faults = _split(record_err)
    assert off == explicit_off == record  # evidence, every effect in order (incl. the barrier flush), every application
    assert off[0]["raw_end_offset"] == 3 and off[0]["checkpoint_end_offset"] == 3
    assert ("flush", "HOLD_BARRIER", hold_raw) in off[1]
    assert records[0]["event"] == "TARGET" and records[0]["role"] == "FLOW"
    if hold_raw == 2:
        assert [record["event"] for record in records] == ["TARGET", "CONSUMER_PAST_HOLD"]
        assert len(faults) == 1 and records[1]["past"] == [{"offset": "raw", "consumer": 3, "limit": 2}]
    else:
        assert [record["event"] for record in records] == ["TARGET"] and faults == []


def test_flow_role_refuses_an_invalid_value(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match=RESIDENT_HOLD_RECORD_SETTING):
        _run_flow(monkeypatch, tmp_path, "YES", _hold(raw=3, event=7))
