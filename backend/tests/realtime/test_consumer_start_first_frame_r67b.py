"""G102 R67 follow-up (Nov 21, OP5 companion): REALTIME_V3_CONSUMER_START_FROM_FIRST_FRAME on market-state and flow.

ON: a consumer with no stored checkpoint in a journal younger than five minutes (the earlier of its registration and its
first frame) starts at offset 0, the stream's first frame, instead of the R67 late-start point (now - 120 s). An older
journal still starts late, a stored checkpoint still resumes, and OFF (unset, blank) reads nothing new and does what
the role did before. The real `_run_market_state` loop (V3) and the real flow stage `_start_session` run on fakes with
a real SQLite journal for the journal's age; the late-start point itself is scripted (the frames it would skip are not
the subject here)."""

import inspect
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_p8_roles as roles_module
import realtime.stage_runners_options as runners
from option_flow_runner_support import FakeOptionsDatabase, harness, scenario_feed, settings
from realtime.contracts import MarketFeed, RawMessageEnvelope
from realtime.journal import RawJournalReader, RawJournalWriter
from realtime.materialization import MaterializerShardMap, MaterializerShardState
from realtime.option_flow.consumer import ConsumerLimits
from realtime.option_flow.volume import BaselineKind
from realtime.options_late_start import (
    CONSUMER_START_FIRST_FRAME_MAX_JOURNAL_AGE,
    CONSUMER_START_FROM_FIRST_FRAME_SETTING,
    CONSUMER_START_FROM_FIRST_FRAME_SETTING_EVENT,
    WARMING_LATE_START,
    consumer_start_from_first_frame_mode,
    log_consumer_start_from_first_frame_setting,
    options_first_frame_start,
)
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5

UTC = timezone.utc
GENERATION = UUID("22222222-2222-2222-2222-222222222222")
STREAM = UUID("77777777-7777-7777-7777-777777777777")
LATE_CUTOFF = datetime(2026, 11, 23, 14, 36, tzinfo=UTC)
LATE_RAW, LATE_EVENT = 40, 70
YOUNG, OLD = timedelta(minutes=1), timedelta(minutes=10)


def _journal(path, age, *, frame_age=None):
    """A real Options journal registered `age` ago, with one frame received `frame_age` ago (None: no frame)."""
    created = datetime.now(UTC) - age
    with RawJournalWriter(path, generation=GENERATION, clock=lambda: created) as writer:
        if frame_age is not None:
            writer.append_batch((RawMessageEnvelope(
                stream_session_id=STREAM, message_number=0, feed=MarketFeed.OPTIONS,
                received_at=datetime.now(UTC) - frame_age, received_monotonic_ns=1, payload=b'[{"ev":"status"}]'),))
    return path


def _set(monkeypatch, name, value):
    if value is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, value)


# --- the switch and the journal's age ---------------------------------------------------------------------------------

@pytest.mark.parametrize(("raw", "mode"), ((None, "OFF"), ("", "OFF"), ("  ", "OFF"), ("off", "OFF"), ("OFF", "OFF"),
                                           ("ON", "ON"), (" on ", "ON")))
def test_the_switch_reads_off_and_on(monkeypatch, raw, mode):
    monkeypatch.delenv(CONSUMER_START_FROM_FIRST_FRAME_SETTING, raising=False)
    environ = {} if raw is None else {CONSUMER_START_FROM_FIRST_FRAME_SETTING: raw}
    assert consumer_start_from_first_frame_mode(environ) == mode


@pytest.mark.parametrize("raw", ("1", "TRUE", "YES", "RECORD", "ENABLED", "ONN"))
def test_an_unknown_value_refuses(raw):
    with pytest.raises(ValueError, match=CONSUMER_START_FROM_FIRST_FRAME_SETTING):
        consumer_start_from_first_frame_mode({CONSUMER_START_FROM_FIRST_FRAME_SETTING: raw})


def test_a_role_environment_without_the_key_reads_the_process_environment_like_the_late_start(monkeypatch):
    monkeypatch.setenv(CONSUMER_START_FROM_FIRST_FRAME_SETTING, "ON")
    assert consumer_start_from_first_frame_mode({}) == "ON"
    assert consumer_start_from_first_frame_mode({CONSUMER_START_FROM_FIRST_FRAME_SETTING: "OFF"}) == "OFF"
    assert consumer_start_from_first_frame_mode() == "ON"


def test_the_journal_starts_at_the_earlier_of_its_registration_and_its_first_frame(tmp_path):
    empty = _journal(tmp_path / "empty.sqlite", timedelta(minutes=3))
    started = RawJournalReader(empty).started_at()
    assert timedelta(minutes=3) <= datetime.now(UTC) - started < timedelta(minutes=4)
    framed = _journal(tmp_path / "framed.sqlite", timedelta(minutes=2), frame_age=timedelta(minutes=1))
    assert timedelta(minutes=2) <= datetime.now(UTC) - RawJournalReader(framed).started_at() < timedelta(minutes=3)
    early_frame = _journal(tmp_path / "early.sqlite", timedelta(minutes=2), frame_age=timedelta(minutes=7))
    assert timedelta(minutes=7) <= datetime.now(UTC) - RawJournalReader(early_frame).started_at() < timedelta(minutes=8)


def test_off_reads_nothing_and_on_starts_from_the_first_frame_only_in_a_young_journal(tmp_path):
    missing = tmp_path / "missing.sqlite"
    assert options_first_frame_start(missing, "OFF") == (False, None)  # OFF: the journal is not even opened
    young = _journal(tmp_path / "young.sqlite", YOUNG, frame_age=YOUNG)
    first_frame, started = options_first_frame_start(young, "ON")
    assert first_frame is True and started is not None
    old = _journal(tmp_path / "old.sqlite", OLD, frame_age=OLD)
    first_frame, started = options_first_frame_start(old, "ON")
    assert first_frame is False and datetime.now(UTC) - started >= OLD
    # the bound is strict: a journal exactly five minutes old starts late
    at = RawJournalReader(young).started_at()
    assert options_first_frame_start(young, "ON", now=at + CONSUMER_START_FIRST_FRAME_MAX_JOURNAL_AGE)[0] is False
    assert options_first_frame_start(
        young, "ON", now=at + CONSUMER_START_FIRST_FRAME_MAX_JOURNAL_AGE - timedelta(milliseconds=1))[0] is True
    with pytest.raises(ValueError):
        options_first_frame_start(young, "MAYBE")


def test_the_setting_line_names_the_mode(capsys):
    log_consumer_start_from_first_frame_setting("ON", "MARKET_STATE")
    line = capsys.readouterr().err.strip()
    assert line.startswith(CONSUMER_START_FROM_FIRST_FRAME_SETTING_EVENT + " ")
    assert '"mode":"ON"' in line and '"max_journal_age_seconds":300' in line and '"role":"MARKET_STATE"' in line


def test_the_market_state_and_flow_services_check_the_switch_at_start():
    from scripts import run_advanced_options_v3_production as script

    source = inspect.getsource(script)
    assert "consumer_start_from_first_frame_mode()" in source
    assert "log_consumer_start_from_first_frame_setting(" in source


# --- market-state (the real V3 loop) ----------------------------------------------------------------------------------

class _Router:
    created: list = []

    def __init__(self, *, allocation, state):
        type(self).created.append(state)
        # past the journal's end, so the loop can finish; the start state is what the test reads
        self.state = SimpleNamespace(
            committed_event_offset=10**9, allocation_sha256=allocation.allocation_sha256, first_event_ns=None,
            last_event_ns=None, scanned_event_count=0, processed_detail_bytes=0, detector_invocation_counts=(),
            irrelevant_event_count=0, cadence_skip_count=0, readiness_skip_count=0, quote_contract_tickers=(),
            factual_volume=())
        self.allocation = allocation
        self.route_entry_count = 0


def _run_market_state(monkeypatch, tmp_path, *, first_frame, late_start, journal_age, stored=None,
                      loop="V3", router=False):
    # `late_start`: ignored. The R67 late start is permanent since r189 (was REALTIME_V3_OPTIONS_LATE_START=ON); the
    # old key is set as given to show it has no effect.
    _set(monkeypatch, CONSUMER_START_FROM_FIRST_FRAME_SETTING, first_frame)
    _set(monkeypatch, "REALTIME_V3_OPTIONS_LATE_START", late_start)
    _Router.created = []
    path = tmp_path / "options.sqlite"
    if journal_age is not None and not path.exists():
        _journal(path, journal_age, frame_age=journal_age)
    cohort_id = UUID("11111111-1111-1111-1111-111111111111")
    shard_map = MaterializerShardMap("test-isolated-market-state-v1", 2, ((101, 0), (202, 1)))
    registration = SimpleNamespace(journal_generation=GENERATION, normalized_committed_offset=1, status="DRAINING")
    source = SimpleNamespace(registration=registration, path=path, read_normalized_after=lambda *_a, **_k: ())
    binding = SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(
        cohort_id=cohort_id, source_flow=SimpleNamespace(journal_generation=GENERATION))))
    selection_plan = SimpleNamespace(generation_id=UUID("44444444-4444-4444-4444-444444444444"),
                                     admission_profile_version="test-router" if router else "test-no-router",
                                     allocation_document={})
    layout = roles_module._C6ShardLayout(shard_map, (
        SimpleNamespace(shard_id=UUID("55555555-5555-5555-5555-555555555555")),
        SimpleNamespace(shard_id=UUID("66666666-6666-6666-6666-666666666666"))))
    effects, starts, late_reads = [], {}, []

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
        def __init__(self, *args, owned_shard_ids, states, **kwargs):
            self.shard_id = owned_shard_ids[0]
            starts[self.shard_id] = None if not states else tuple(state.scanned_offset for state in states)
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

    class KeptOpenReader:
        def __init__(self, *_args, **_kwargs):
            pass

        def close(self):
            pass

    def late_point(read_path):
        late_reads.append(read_path)
        return LATE_CUTOFF, LATE_RAW, LATE_EVENT

    def restored(*_args, shard_ids, **_kwargs):
        if stored is None:
            return None
        return tuple(MaterializerShardState(shard_id, shard_map.sha256, stored) for shard_id in shard_ids)

    monotonic = [0.0]

    def next_monotonic():
        monotonic[0] += 2.0
        return monotonic[0]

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
        "load_advanced_options_market_state_cursor": restored,
        "load_advanced_options_detector_routing_state_cursor": lambda *_a, **_k: None,
        "AdvancedOptionsMarketStateConsumer": Consumer,
        "persist_advanced_options_market_state_slice_cursor":
            lambda *_a, planned, **_k: effects.append(("persist", planned.states[0].shard_id)),
        "persist_c6_shard_state_cursor": lambda *_a, **k: effects.append(("shard_state", k.get("shard_id"))),
        "persist_c6_consumer_state_cursor": lambda *_a, **_k: None,
        "persist_advanced_options_detector_routing_state_cursor": lambda *_a, **_k: None,
        "_persist_c6_market_progress_cursor":
            lambda *_a, **k: effects.append(("progress", k["planned"].states[0].shard_id, str(k["state"]))),
        "_snapshot_v3_resident_windows":
            lambda *_a, **k: effects.append(("snapshot", k["normalized_offset"], k.get("minimum_cutoff"))),
        "_record_v3_resident_completion": lambda *_a, **_k: effects.append(("completion",)),
        "RawJournalReader": lambda *_a, **_k: object(),
        "PersistentRawJournalReader": KeptOpenReader,
        "_ResidentConsumerHoldController": lambda *_a, **_k: SimpleNamespace(apply=lambda _source: None),
        "options_late_start_point": late_point,
        "_ROUTED_ADMISSION_PROFILES": frozenset({"test-router"}),
        "activity_momentum_allocation_from_payload": lambda _document: SimpleNamespace(allocation_sha256="a" * 64),
        "AdvancedOptionsBoundedDetectorRouter": _Router,
    }.items():
        monkeypatch.setattr(roles_module, name, value)
    monkeypatch.setattr(roles_module.time, "monotonic", next_monotonic)
    report = roles_module._run_market_state(
        package={}, bundle={"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}}, binding=binding,
        provider=Provider(), environment={"REALTIME_V3_MARKET_STATE_LOOP": loop}, stop_event=threading.Event(),
        session_state=object())
    router_start = [None if state is None else state.committed_event_offset for state in _Router.created]
    return report, effects, starts, router_start, late_reads


def _messages(caplog):
    messages = [record.getMessage() for record in caplog.records]
    caplog.clear()
    return messages


def _without_first_frame_line(messages):
    return [message for message in messages if "first_frame_start" not in message]


@pytest.mark.parametrize("router", (False, True))
def test_market_state_off_starts_late_as_before(monkeypatch, tmp_path, capsys, caplog, router):
    unset = _run_market_state(monkeypatch, tmp_path, first_frame=None, late_start="ON", journal_age=YOUNG,
                              router=router)
    unset_err, unset_log = capsys.readouterr().err, _messages(caplog)
    explicit_off = _run_market_state(monkeypatch, tmp_path, first_frame="OFF", late_start="ON", journal_age=YOUNG,
                                     router=router)
    assert capsys.readouterr().err == unset_err and _messages(caplog) == unset_log
    assert unset == explicit_off
    report, effects, starts, router_start, late_reads = unset
    assert starts == {0: (LATE_EVENT,), 1: (LATE_EVENT,)}  # R67: no checkpoint -> the late point
    assert router_start == ([LATE_EVENT] if router else [])
    snapshots = [effect for effect in effects if effect[0] == "snapshot"]
    # the loop's barrier snapshots skip windows cut before the late point (the final snapshot never had a minimum)
    assert len(snapshots) >= 2 and [effect[2] for effect in snapshots] == [LATE_CUTOFF] * (len(snapshots) - 1) + [None]
    assert len(late_reads) == 1
    assert any("advanced_options_market_state_late_start" in message for message in unset_log)
    assert _without_first_frame_line(unset_log) == unset_log


@pytest.mark.parametrize("router", (False, True))
def test_market_state_on_young_journal_without_checkpoint_starts_at_offset_zero(monkeypatch, tmp_path, caplog, router):
    report, effects, starts, router_start, late_reads = _run_market_state(
        monkeypatch, tmp_path, first_frame="ON", late_start="ON", journal_age=YOUNG, router=router)
    assert starts == {0: None, 1: None}  # no restored state: each shard consumer starts at offset 0, the first frame
    assert router_start == ([None] if router else [])  # the router too (no routing state: offset 0)
    assert late_reads == []  # the late-start point is not even computed
    snapshots = [effect for effect in effects if effect[0] == "snapshot"]
    assert snapshots and all(effect[2] is None for effect in snapshots)  # no window is skipped
    assert report["normalized_end_offset"] == 1
    messages = _messages(caplog)
    assert any("advanced_options_market_state_first_frame_start from_first_frame=True" in message
               for message in messages)
    assert not any("advanced_options_market_state_late_start" in message for message in messages)


def test_market_state_on_old_journal_keeps_the_late_start(monkeypatch, tmp_path, capsys, caplog):
    off = _run_market_state(monkeypatch, tmp_path, first_frame="OFF", late_start="ON", journal_age=OLD, router=True)
    off_err, off_log = capsys.readouterr().err, _messages(caplog)
    on = _run_market_state(monkeypatch, tmp_path, first_frame="ON", late_start="ON", journal_age=OLD, router=True)
    on_err, on_log = capsys.readouterr().err, _messages(caplog)
    assert on == off  # report, effects, start points, router start and the late read: as OFF
    assert on[2] == {0: (LATE_EVENT,), 1: (LATE_EVENT,)} and on[3] == [LATE_EVENT]
    assert on_err == off_err and _without_first_frame_line(on_log) == off_log
    assert any("first_frame_start from_first_frame=False" in message for message in on_log)


@pytest.mark.parametrize("first_frame", (None, "ON"))
@pytest.mark.parametrize("router", (False, True))
def test_market_state_a_stored_checkpoint_resumes(monkeypatch, tmp_path, first_frame, router):
    report, effects, starts, router_start, late_reads = _run_market_state(
        monkeypatch, tmp_path, first_frame=first_frame, late_start="ON", journal_age=YOUNG, stored=33, router=router)
    assert starts == {0: (33,), 1: (33,)}  # the stored states, as loaded


def test_market_state_p8_loop_never_late_starts_and_reads_nothing(monkeypatch, tmp_path, capsys, caplog):
    # R67 is V3-only: the P8 loop starts at 0 and never opens the journal (no journal file at all here)
    off = _run_market_state(monkeypatch, tmp_path, first_frame=None, late_start=None, journal_age=None, loop="P8",
                            router=True)
    off_err, off_log = capsys.readouterr().err, _messages(caplog)
    on = _run_market_state(monkeypatch, tmp_path, first_frame="ON", late_start="ON", journal_age=None, loop="P8",
                           router=True)
    assert on == off and capsys.readouterr().err == off_err and _messages(caplog) == off_log
    assert off[2] == {0: None, 1: None} and off[3] == [None] and off[4] == []


@pytest.mark.parametrize("old_key", (None, "OFF", "ON", "junk"))
def test_market_state_late_start_is_permanent_whatever_the_old_key_says(monkeypatch, tmp_path, old_key):
    reference = _run_market_state(monkeypatch, tmp_path, first_frame="OFF", late_start="ON", journal_age=YOUNG,
                                  router=True)
    other = _run_market_state(monkeypatch, tmp_path, first_frame="OFF", late_start=old_key, journal_age=YOUNG,
                              router=True)
    assert other == reference and reference[4]  # the late point was read: the late start ran


def test_market_state_role_refuses_an_invalid_value(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match=CONSUMER_START_FROM_FIRST_FRAME_SETTING):
        _run_market_state(monkeypatch, tmp_path, first_frame="YES", late_start=None, journal_age=None)
    with pytest.raises(ValueError, match=CONSUMER_START_FROM_FIRST_FRAME_SETTING):  # before the binding is even read
        roles_module._run_market_state(package={}, bundle={}, binding=None, provider=None,
                                       environment={CONSUMER_START_FROM_FIRST_FRAME_SETTING: "1"},
                                       stop_event=threading.Event())


# --- flow (the real stage start) --------------------------------------------------------------------------------------

class _PathSource:
    """The mock feed behind a journal path (the role's AdvancedOptionsJournalSource has both)."""

    def __init__(self, feed, path):
        self._feed = feed
        self.generation = feed.generation
        self.path = path

    def read_after(self, offset, *, limit=1000):
        return self._feed.read_after(offset, limit=limit)

    def last_offset(self):
        return self._feed.last_offset()


def _flow(monkeypatch, tmp_path, *, first_frame, late_start, journal_age, database=None, cohort_id=None):
    # `late_start`: ignored (permanent since r189); the old key is set "OFF" when False to show it has no effect.
    _set(monkeypatch, CONSUMER_START_FROM_FIRST_FRAME_SETTING, first_frame)
    _set(monkeypatch, "REALTIME_V3_OPTIONS_LATE_START", None if late_start else "OFF")
    late_reads = []

    def late_point(path):
        late_reads.append(path)
        return LATE_CUTOFF, 5, 9

    monkeypatch.setattr(runners, "options_late_start_point", late_point)
    path = tmp_path / {YOUNG: "flow-young.sqlite", OLD: "flow-old.sqlite", None: "flow-none.sqlite"}[journal_age]
    if journal_age is not None and not path.exists():
        _journal(path, journal_age, frame_age=journal_age)
    feed = scenario_feed()
    world = harness(_PathSource(feed, path), database=database, cohort_id=cohort_id, flow_settings=settings(
        initial_baseline=BaselineKind.WARMING, limits=ConsumerLimits(batch_size=3, max_messages=15, max_seconds=1e6)))
    outcome = world.tick()
    session = world.environment.options_flow_state.session
    return world, outcome, session, late_reads


def _flow_view(outcome, session, late_reads):
    return (outcome.state, outcome.reason_codes, outcome.evidence_ref, session.start, session.late_cutoff,
            len(late_reads))


def test_flow_off_starts_late_as_before(monkeypatch, tmp_path, caplog):
    unset = _flow(monkeypatch, tmp_path, first_frame=None, late_start=True, journal_age=YOUNG)
    explicit_off = _flow(monkeypatch, tmp_path, first_frame="OFF", late_start=True, journal_age=YOUNG)
    assert _flow_view(*unset[1:]) == _flow_view(*explicit_off[1:])
    _world, outcome, session, late_reads = unset
    assert session.start.offset == 5 and session.start.reason == WARMING_LATE_START
    assert session.late_cutoff == LATE_CUTOFF and len(late_reads) == 1
    assert f"OPTIONS_FLOW_WARMING:{WARMING_LATE_START}" in outcome.reason_codes
    assert "first-frame" not in caplog.text


def test_flow_on_young_journal_without_checkpoint_starts_at_offset_zero(monkeypatch, tmp_path, caplog):
    world, outcome, session, late_reads = _flow(monkeypatch, tmp_path, first_frame="ON", late_start=True,
                                                journal_age=YOUNG)
    assert session.start.offset == 0 and session.start.reason == "NO_CHECKPOINT"
    assert session.late_cutoff is None and late_reads == []
    assert outcome.reason_codes == ("OPTIONS_FLOW_WARMING:NO_CHECKPOINT",)
    assert "options flow first-frame start from_first_frame=True" in caplog.text


def test_flow_on_old_journal_keeps_the_late_start(monkeypatch, tmp_path):
    off = _flow(monkeypatch, tmp_path, first_frame="OFF", late_start=True, journal_age=OLD)
    on = _flow(monkeypatch, tmp_path, first_frame="ON", late_start=True, journal_age=OLD)
    assert _flow_view(*on[1:]) == _flow_view(*off[1:])
    assert on[2].start.offset == 5 and on[2].late_cutoff == LATE_CUTOFF


@pytest.mark.parametrize("first_frame", (None, "ON"))
def test_flow_a_stored_checkpoint_resumes(monkeypatch, tmp_path, first_frame):
    database = FakeOptionsDatabase()
    first, _outcome, first_session, _reads = _flow(monkeypatch, tmp_path, first_frame=None, late_start=False,
                                                   journal_age=YOUNG, database=database)
    covered = first_session.consumer.checkpointed_offset
    assert covered > 0
    _world, outcome, session, late_reads = _flow(monkeypatch, tmp_path, first_frame=first_frame, late_start=True,
                                                 journal_age=YOUNG, database=database,
                                                 cohort_id=first.plan.cohort_id)
    assert "start=RESTORED" in outcome.evidence_ref and session.start.offset == covered
    assert session.late_cutoff is None and late_reads == []


def test_flow_late_start_is_permanent_with_the_old_key_off(monkeypatch, tmp_path):
    on = _flow(monkeypatch, tmp_path, first_frame=None, late_start=True, journal_age=YOUNG)
    old_off = _flow(monkeypatch, tmp_path, first_frame=None, late_start=False, journal_age=YOUNG)
    assert _flow_view(*old_off[1:]) == _flow_view(*on[1:]) and on[2].start.reason == WARMING_LATE_START


def test_flow_stage_fails_its_start_on_an_invalid_value(monkeypatch, tmp_path, caplog):
    # the role refuses first (below); the stage itself never starts a session on an invalid value
    _world, outcome, session, late_reads = _flow(monkeypatch, tmp_path, first_frame="YES", late_start=True,
                                                 journal_age=YOUNG)
    assert outcome.state != "COMPLETE" and session is None and late_reads == []
    assert CONSUMER_START_FROM_FIRST_FRAME_SETTING in caplog.text


def test_the_flow_role_refuses_an_invalid_value(monkeypatch):
    monkeypatch.delenv(CONSUMER_START_FROM_FIRST_FRAME_SETTING, raising=False)
    with pytest.raises(ValueError, match=CONSUMER_START_FROM_FIRST_FRAME_SETTING):  # before the binding is even read
        roles_module._run_flow(package={}, bundle={}, binding=None, provider=None,
                               environment={CONSUMER_START_FROM_FIRST_FRAME_SETTING: "YES"},
                               stop_event=threading.Event())
